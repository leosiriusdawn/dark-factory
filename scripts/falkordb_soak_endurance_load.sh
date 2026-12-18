#!/bin/sh
# Endurance load for the FalkorDB replica-route re-soak (task 14521,
# plans/falkordb-replica-route-resoak-prd.md). Runs inside a FalkorDB-image
# container (POSIX sh, redis-cli, awk, date only), launched by
# scripts/falkordb_soak_container.py::start_load.
#
# Per tick: one episode-shaped MERGE-by-uuid write to the master, over a
# bounded slot pool, and LOAD_READS_PER_TICK read-only reads spread over the
# servers. Per cycle: one indexed scratch graph created and GRAPH.DELETEd, one
# INFO memory sample per server (memory.jsonl), one ops tally (ops.jsonl).
# It never copies a graph (FalkorDB#4118) and never uses an IN-list (#3348).

LOAD_MASTER=${LOAD_MASTER:?LOAD_MASTER names the master host}
LOAD_SERVERS=${LOAD_SERVERS:-$LOAD_MASTER}
LOAD_GRAPH=${LOAD_GRAPH:?LOAD_GRAPH names the soaked graph}
LOAD_TICK_SECS=${LOAD_TICK_SECS:-1}
LOAD_READS_PER_TICK=${LOAD_READS_PER_TICK:-5}
LOAD_TICKS_PER_CYCLE=${LOAD_TICKS_PER_CYCLE:-60}
LOAD_WRITE_POOL=${LOAD_WRITE_POOL:-3600}
LOAD_CYCLES=${LOAD_CYCLES:-0}
LOAD_DIR=${LOAD_DIR:-/tmp/soak-load}
SCRATCH_GRAPH=soak_load_scratch

mkdir -p "$LOAD_DIR" || exit 1
MEMORY_FILE="$LOAD_DIR/memory.jsonl"
OPS_FILE="$LOAD_DIR/ops.jsonl"

server_count=0
for server in $LOAD_SERVERS; do server_count=$((server_count + 1)); done

nth_server() {
    wanted=$(($1 % server_count))
    index=0
    for server in $LOAD_SERVERS; do
        if [ "$index" -eq "$wanted" ]; then
            echo "$server"
            return
        fi
        index=$((index + 1))
    done
}

cli() {
    host=$1
    shift
    redis-cli -e -h "$host" "$@" > /dev/null 2>&1
}

reset_tally() {
    write_ok=0; write_error=0
    fulltext_read_ok=0; fulltext_read_error=0
    range_read_ok=0; range_read_error=0
    scratch_graph_ok=0; scratch_graph_error=0
}

episode_write() {
    slot=$1
    now=$(date +%s)
    cli "$LOAD_MASTER" GRAPH.QUERY "$LOAD_GRAPH" "MERGE (ep:Episodic {uuid: 'soak-load-episode-$slot'}) \
SET ep.name = 'soak load $slot', ep.content = 'soak load episode $slot', ep.group_id = 'soak_load', \
ep.source = 'text', ep.created_at = $now, ep.valid_at = $now \
MERGE (a:Entity {uuid: 'soak-load-entity-$slot-a'}) SET a.name = 'soak entity $slot a', a.group_id = 'soak_load', \
a.summary = 'soak load entity', a.created_at = $now \
MERGE (b:Entity {uuid: 'soak-load-entity-$slot-b'}) SET b.name = 'soak entity $slot b', b.group_id = 'soak_load', \
b.summary = 'soak load entity', b.created_at = $now \
MERGE (ep)-[:MENTIONS {uuid: 'soak-load-mentions-$slot-a'}]->(a) \
MERGE (ep)-[:MENTIONS {uuid: 'soak-load-mentions-$slot-b'}]->(b) \
MERGE (a)-[r:RELATES_TO {uuid: 'soak-load-relates-$slot'}]->(b) \
SET r.name = 'SOAK_LOAD', r.fact = 'soak entity $slot a relates to soak entity $slot b', r.group_id = 'soak_load', \
r.created_at = $now"
}

fulltext_read() {
    cli "$1" GRAPH.RO_QUERY "$LOAD_GRAPH" \
        "CALL db.idx.fulltext.queryNodes('Entity', 'soak') YIELD node RETURN node.uuid LIMIT 10"
}

range_read() {
    cli "$1" GRAPH.RO_QUERY "$LOAD_GRAPH" \
        "MATCH (n:Entity {uuid: 'soak-load-entity-$2-a'}) RETURN n.uuid, n.name"
}

scratch_graph() {
    cli "$LOAD_MASTER" GRAPH.QUERY "$SCRATCH_GRAPH" "CREATE INDEX FOR (n:Entity) ON (n.uuid)" \
        && cli "$LOAD_MASTER" GRAPH.QUERY "$SCRATCH_GRAPH" \
            "UNWIND range(1, 100) AS i CREATE (:Entity {uuid: 'soak-load-scratch-' + toString(i)})" \
        && cli "$LOAD_MASTER" GRAPH.DELETE "$SCRATCH_GRAPH"
}

memory_sample() {
    server=$1
    cycle=$2
    now=$(date +%s)
    if reply=$(redis-cli -e -h "$server" INFO memory 2> /dev/null); then
        fields=$(printf '%s\n' "$reply" | awk -F: '
            { sub(/\r$/, "", $2) }
            $1 == "used_memory" { used = $2 }
            $1 == "used_memory_rss" { rss = $2 }
            END { if (used ~ /^[0-9]+$/ && rss ~ /^[0-9]+$/) print used, rss }')
        if [ -n "$fields" ]; then
            set -- $fields
            printf '{"t":%s,"cycle":%s,"server":"%s","used_memory":%s,"used_memory_rss":%s}\n' \
                "$now" "$cycle" "$server" "$1" "$2" >> "$MEMORY_FILE"
            return
        fi
        error=unparsed
    else
        error=unreachable
    fi
    printf '{"t":%s,"cycle":%s,"server":"%s","error":"%s"}\n' "$now" "$cycle" "$server" "$error" >> "$MEMORY_FILE"
}

# One printf per line, so a stop mid-append can tear only the final line (collect-load drops it).
ops_tally() {
    printf '{"t":%s,"cycle":%s,"ops":{"write":{"ok":%s,"error":%s},"fulltext_read":{"ok":%s,"error":%s},"range_read":{"ok":%s,"error":%s},"scratch_graph":{"ok":%s,"error":%s}}}\n' \
        "$(date +%s)" "$1" "$write_ok" "$write_error" "$fulltext_read_ok" "$fulltext_read_error" \
        "$range_read_ok" "$range_read_error" "$scratch_graph_ok" "$scratch_graph_error" >> "$OPS_FILE"
}

sequence=0
read_sequence=0
cycle=0
while [ "$LOAD_CYCLES" -eq 0 ] || [ "$cycle" -lt "$LOAD_CYCLES" ]; do
    cycle=$((cycle + 1))
    reset_tally
    tick=0
    while [ "$tick" -lt "$LOAD_TICKS_PER_CYCLE" ]; do
        slot=$((sequence % LOAD_WRITE_POOL))
        if episode_write "$slot"; then write_ok=$((write_ok + 1)); else write_error=$((write_error + 1)); fi
        read_index=0
        while [ "$read_index" -lt "$LOAD_READS_PER_TICK" ]; do
            host=$(nth_server "$read_sequence")
            if [ $((read_index % 2)) -eq 0 ]; then
                if fulltext_read "$host"; then
                    fulltext_read_ok=$((fulltext_read_ok + 1))
                else
                    fulltext_read_error=$((fulltext_read_error + 1))
                fi
            elif range_read "$host" $((read_sequence % LOAD_WRITE_POOL)); then
                range_read_ok=$((range_read_ok + 1))
            else
                range_read_error=$((range_read_error + 1))
            fi
            read_index=$((read_index + 1))
            read_sequence=$((read_sequence + 1))
        done
        sequence=$((sequence + 1))
        tick=$((tick + 1))
        if [ "$LOAD_TICK_SECS" != 0 ]; then sleep "$LOAD_TICK_SECS"; fi
    done
    if scratch_graph; then
        scratch_graph_ok=$((scratch_graph_ok + 1))
    else
        scratch_graph_error=$((scratch_graph_error + 1))
        cli "$LOAD_MASTER" GRAPH.DELETE "$SCRATCH_GRAPH"
    fi
    for server in $LOAD_SERVERS; do memory_sample "$server" "$cycle"; done
    ops_tally "$cycle"
done
