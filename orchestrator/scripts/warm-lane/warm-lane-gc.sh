#!/usr/bin/env bash
# scripts/warm-lane-gc.sh — Task-side GC for the warm-lane CoW pool.
# Reclaims divergent FREE lanes (reset via α seed primitive) and removes
# orphan cold worktrees; respects inv.preserve (dirty/unlanded/live-consumer).
#
# Part of PRD docs/prds/warm-lane-pool-space-safety.md §8.4, §10 δ.
# Consumer: dark-factory ε (invokes reclaim on the disk-pressure path).
#
# Usage:
#   scripts/warm-lane-gc.sh reclaim \
#       --mount WORKTREE_BASE \
#       [--worktrees-dir DIR] \
#       [--base-target SYMLINK] \
#       [--main-ref REF] \
#       [--lane-glob GLOB] \
#       [--protect-glob GLOB] \
#       [--seed-script PATH] \
#       [--disk-pressure]
#
#   OR (legacy / explicit form):
#   scripts/warm-lane-gc.sh reclaim \
#       --worktrees-dir DIR \
#       --base-target SYMLINK \
#       [...]
#
# Subcommands:
#   reclaim   Scan worktrees-dir; reset reclaimable lanes via α seed primitive;
#             remove reclaimable orphan worktrees; preserve dirty/unlanded/live lanes.
#
# Options:
#   --mount WORKTREE_BASE  Warm-lane WORKTREES base dir — the same value dark-factory
#                          passes as str(self.worktree_base) to BOTH warm-lane scripts
#                          (git_ops.py _run_warm_lane_gc_reclaim line 1401 and
#                          _run_warm_lane_disk_guard line 1364).  This is the WORKTREES
#                          DIR (/home/leo/src/warm-lanes/worktrees), NOT the XFS mount
#                          point (/home/leo/src/warm-lanes).
#                          Derives: WORKTREES_DIR=$MOUNT (lanes live directly under it),
#                                   BASE_TARGET=<parent of $MOUNT>/base/target
#                                   (the XFS-sibling base dir, one level up from
#                                   the worktrees-dir).
#                          The two scripts consume the shared value differently:
#                            warm-lane-disk-guard.sh: df's a path on the XFS volume
#                              (any path on the volume suffices for disk-space checks).
#                            warm-lane-gc.sh (this script): treats it as the
#                              worktrees-dir and derives BASE_TARGET from its PARENT.
#                          The worktrees-dir satisfies both because it is simultaneously
#                          on the XFS volume AND the directory that holds the lanes.
#                          Explicit --worktrees-dir / --base-target override the derived
#                          defaults, so all existing callers that pass both explicit
#                          flags are unchanged.
#                          Default: $REIFY_WARM_LANE_WORKTREES, else
#                          $REIFY_WARM_LANE_MOUNT/worktrees (reify task 8635).
#                          DESTRUCTIVE AMBIENT DEFAULT: with REIFY_WARM_LANE_WORKTREES
#                          or REIFY_WARM_LANE_MOUNT exported (provision-warm-lane-fs.sh
#                          instructs the latter), `reclaim` without --mount reclaims
#                          that live pool instead of exiting 2. The env default never
#                          fills HALF of the explicit pair: an explicit --worktrees-dir
#                          or --base-target flag switches it off (README "Delta 21").
#   --worktrees-dir DIR    Directory holding lane/worktree entries.
#                          Required unless --mount (or its env default) is given.
#   --base-target SYMLINK  Symlink at <base>/target → <base>/target.gen.N.
#                          Required unless --mount (or its env default) is given.
#                          Resolved to its concrete .gen.N dir per lane,
#                          immediately before each α reseed.
#   --main-ref REF         Git ref for "main" branch (default: main).
#   --lane-glob GLOB       Glob matching pool-lane entries (default: _lane-*,_spec-*).
#                          Matched entries are reset via α, not removed.
#   --protect-glob GLOB    Glob matching entries to never touch. Matched entries
#                          are skipped entirely. The DEFAULT is the full set of
#                          orchestrator-managed non-pool worktree kinds
#                          dark-factory mints directly under the warm-lane mount,
#                          RENDERED from the registry (git_ops.py
#                          PROTECTED_PREFIXES) via lib_lane_state.sh's
#                          lane_protect_glob, minus the pool bands this sweep
#                          owns; none of those kinds may ever be orphan-removed
#                          by Pass 2 — e.g. _mainprobe-*/_mainsweep-* must
#                          survive while a background integrity sweep is live
#                          (task 5221). Run `lane_protect_glob _lane- _spec-` to
#                          see the effective set for this deployment; it honours
#                          REIFY_WARM_LANE_IACT_PREFIX. A failed render warns and
#                          degrades to lib_lane_state.sh's static backstop, never
#                          to an empty glob (task 3292).
#   --extra-protect-glob GLOB
#                          Additive protect glob (opt-in): ADDS to (never
#                          replaces) the --protect-glob set above, comma-joined,
#                          so a caller can protect extra entries WITHOUT
#                          restating the default list (avoids a G7
#                          lockstep-duplication hit). Matched entries are
#                          skipped entirely (Pass 1 reset AND Pass 2 remove) and
#                          counted as preserved, exactly like --protect-glob.
#                          An EXPLICIT-PIN escape hatch: the caller names the
#                          entries. It is NOT the liveness guard — a live
#                          process reference is detected by the script itself,
#                          per entry, in both passes (task 5572), so no caller
#                          needs to compute or pass one. Default:
#                          REIFY_WARM_LANE_GC_EXTRA_PROTECT_GLOB (any non-empty
#                          value = on). Off by default.
#   --seed-script PATH     Path to the α seed primitive (default: sibling seed-warm-lane.sh).
#                          Overridable for hermetic testing. A seed script that
#                          is missing or not executable is never invoked and
#                          never discards: the lane is preserved with target/
#                          untouched (README.md "Delta 13").
#   --disk-pressure        Fast-path: reclaim a lane by `rm -rf <lane>/target`
#                          instead of invoking the α reflink-reseed clone — no
#                          transient 2×-space requirement. Valid because
#                          acquire_lane always re-seeds from base (D10 §9.5).
#                          Applies to every flock-free lane in Pass 1
#                          (always-reclaim); counted as `reset` in the
#                          summary. ALSO DOWNGRADES the Pass-1 record gate: an
#                          assigned/in_use record stops being decisive and the
#                          lane falls through to the LIVE-REFERENCE gate
#                          instead of being preserved outright (task 5504).
#                          The emergency therefore trades an AUTHORITATIVE
#                          preserve for a PROBED one, never for none — a live
#                          build is still protected. Default:
#                          REIFY_WARM_LANE_GC_DISK_PRESSURE (any non-empty
#                          value = on). Off by default.
#   --max-record-age-days N
#                          Upper bound on how old an assigned/in_use record may
#                          be and still be decisive. A record whose `updated_at`
#                          is older than N days is DOWNGRADED exactly as under
#                          --disk-pressure: the lane falls through to the
#                          live-reference gate instead of being preserved
#                          (task 5504). N is a plain non-negative integer of at
#                          most 5 digits with NO leading zero; anything else
#                          exits 2 rather than risk meaning something other
#                          than what was typed. `0` disables the bound — the
#                          explicit escape hatch back to an unbounded
#                          preserve. Default:
#                          REIFY_WARM_LANE_GC_MAX_RECORD_AGE_DAYS, else 14 —
#                          twice dark-factory's stock lane_stale_report_days
#                          (7.0), so the daily digest's `## Stale lane
#                          assignments` census reports a lane for a fortnight
#                          before this sweep acts on it.
#   -h, --help             Print this message and exit.
#
# Exit codes:
#   0  — Completed sweep (best-effort; per-candidate failures warn + continue).
#   1  — Runtime error: could not resolve required argument (e.g. base-target symlink).
#   2  — Usage/WIRING error: unknown flag, missing subcommand, missing required
#        option, a retired worktrees env name set (any name in
#        WARM_LANE_WORKTREES_RETIRED, scripts/lib_warm_lane_worktrees.sh), or a
#        missing sibling library
#        (scripts/lib_live_refs.sh, scripts/lib_lane_state.sh,
#        scripts/lib_lane_seed.sh, scripts/lib_warm_lane_worktrees.sh,
#        scripts/lib_lane_lock.sh, scripts/lib_lane_entry.sh). The library case
#        is a wiring error, not a runtime one: nothing about the invocation could
#        have avoided it and no retry will fix it — the deployment is incomplete.
#        Same class as an unknown flag, hence 2.
#
# Env knobs (all overridable by flags):
#   REIFY_WARM_LANE_WORKTREES           — default --mount (the worktrees dir;
#                                         else $REIFY_WARM_LANE_MOUNT/worktrees).
#                                         Its retired aliases exit 2 (exit codes
#                                         above).
#   REIFY_WARM_LANE_GC_BASE_TARGET      — default --base-target
#   REIFY_WARM_LANE_GC_MAIN_REF         — default --main-ref (default: main)
#   REIFY_WARM_LANE_GC_LANE_GLOB        — default --lane-glob
#   REIFY_WARM_LANE_GC_PROTECT_GLOB     — default --protect-glob. Any non-empty
#                                         value also SHORT-CIRCUITS the registry
#                                         render before it runs (task 3292).
#   REIFY_WARM_LANE_GC_EXTRA_PROTECT_GLOB — default --extra-protect-glob (any
#                                         non-empty value = on); off by default
#   REIFY_WARM_LANE_GC_SEED_SCRIPT      — default --seed-script
#   REIFY_WARM_LANE_GC_DISK_PRESSURE    — default --disk-pressure (any non-empty
#                                         value = on); off by default
#   REIFY_WARM_LANE_GC_MAX_RECORD_AGE_DAYS
#                                       — default --max-record-age-days
#                                         (default: 14; `0` disables the bound)
#
# Design notes:
#   - --mount is the dark-factory consumer interface.  Dark-factory passes the same
#     value (str(self.worktree_base)) to both warm-lane scripts; this script and
#     warm-lane-disk-guard.sh consume it differently:
#       THIS script (gc.sh): --mount = the WORKTREES DIR.  The value is assigned to
#         WORKTREES_DIR directly, and BASE_TARGET is derived from its PARENT:
#           WORKTREES_DIR  = <--mount value>
#           BASE_TARGET    = <parent of the --mount value>/base/target
#         On the real host: --mount = /home/leo/src/warm-lanes/worktrees, so
#           WORKTREES_DIR = /home/leo/src/warm-lanes/worktrees
#           BASE_TARGET   = /home/leo/src/warm-lanes/base/target
#       warm-lane-disk-guard.sh: --mount = any path on the XFS volume; it is passed
#         to df for disk-space checks, so the worktrees-dir works equally well.
#     The worktrees-dir satisfies both contracts because it is simultaneously ON the
#     XFS volume (so disk-guard's df finds the right filesystem) AND the directory
#     that holds the lanes (so gc.sh's WORKTREES_DIR assignment is correct).
#     Explicit --worktrees-dir / --base-target override the derived values, so the
#     hermetic test harness continues to use arbitrary temp paths without change.
#   - Pass-1 reclaimability is decided by dark-factory's OWN durable lane record
#     at <worktrees-dir>/.lane-state/<lane>.json, read PER LANE through
#     scripts/lib_lane_state.sh (task 3075, reify esc-5334-6). `assigned` and
#     `in_use` preserve the lane; `released`/`seed`/`registered`, `quarantined`,
#     and every unknown, unreadable or corrupt reading fall through to the gates
#     below and then to reclaim.
#     This REPLACES the rule that stood here until task 3075 — "reclaimability is
#     computed purely from filesystem + git + flock; dark-factory FREE/ASSIGNED
#     state is NOT consulted; FREE/idle ≈ no live consumer holding the lane
#     flock". That rule adopted the wrong repo boundary and was false in BOTH
#     halves: the inv.2 flock is held only across the acquire reseed and across
#     run_scoped_verification, never across the implement phase, so for most of
#     an ASSIGNED lane's life the flock is free and task 5326's always-reclaim —
#     written for "a FREE pool lane" — fired on lanes dark-factory had assigned
#     to a live task. It is deleted rather than softened.
#     FAIL-OPEN, and the direction is not negotiable: an unknown/unreadable/
#     corrupt record reclaims. Preserving on unknown would freeze reclaim the
#     moment .lane-state/ is absent or unreadable, re-creating the 2026-07-10
#     ENOSPC accretion outage. A corrupt record additionally warns
#     (_preserve_if_assigned), because it means an assigned lane has silently
#     degraded back to the pre-3075 regime; a merely ABSENT record does not,
#     because that is the ordinary reading for every _iact-* and manual operator
#     worktree and a per-entry warn would drown the signal.
#   - inv.preserve shared predicate (_is_reclaimable): skip on dirty tracked changes
#     (git status --porcelain), unlanded ahead-of-main (merge-base --is-ancestor),
#     or live consumer (<dir>.lock cannot be taken: lib_lane_lock.sh).
#     A fourth preserve reason sits OUTSIDE that predicate, in the per-entry gate
#     both passes share: a live PROCESS REFERENCE at or under the entry (cwd /
#     open fd / mmap; live_ref_present, task 5572). Its share of the preserved
#     count is reported separately as preserved_live_ref=.
#   - Per-entry gate (task 14403, a port of reify task 8668): every lane (Pass 1)
#     and orphan (Pass 2) goes through _with_entry_gate — lane lock → precheck →
#     live-reference check → act — and yields exactly one outcome token;
#     _print_reclaim_summary is the single tally that turns the tokens into the
#     summary line. Pass 1's (precheck, act) pair is chosen once per run from
#     --disk-pressure.
#   - Always-reclaim (Pass 1 only, task 5326): a FREE pool lane whose
#     live-consumer flock is free is reclaimed REGARDLESS of dirty tracked
#     changes, ahead-of-main tip, or backing-task status. acquire_lane ALWAYS
#     re-seeds from base (§9.5), so a FREE lane's divergent target/ is never
#     reused; committed work lives on refs/heads/task/NNNN and reset touches
#     only target/, never the source tree or branch (sizing-lifecycle T1).
#     Preserving a flock-free lane's target/ thus yields zero warm-cache value
#     and only accretes disk. Task 5326's rule survives VERBATIM for a lane that
#     is genuinely FREE; what task 3075 changed is that FREE is now DETERMINED
#     from dark-factory's record rather than APPROXIMATED from the flock.
#     Pass 1 has FOUR gates, checked in this order: (1) the
#     live-consumer flock (inv.2); (2) the durable LANE RECORD (task 3075,
#     _preserve_if_assigned); (3) SKIP-UNCHANGED, a lane nothing has written to
#     since its last seed on the current gen (task 7859, off under
#     --disk-pressure; README.md "Delta 14"); (4) a live PROCESS REFERENCE at or
#     under the lane dir (cwd / open fd / mmap — task 5572). This subsumes the
#     former Tier-3 terminal-task reclaim (task 5167): the rebase-orphan
#     ahead-of-main lane it targeted is now reclaimed by the general rule. Pass 2
#     keeps the clean+landed _is_reclaimable rule.
#   - PASS 2 IS DELIBERATELY UNCHANGED — it does NOT read the lane record, and
#     the scoping is substantive rather than an oversight. Pass 2's candidates
#     are exactly the entries matching NEITHER --lane-glob NOR --protect-glob,
#     i.e. not pool lanes, so the orchestrator mints no LaneLifecycle record for
#     them by construction. A read there would be dead code that returns
#     `unknown` for every candidate while implying a coverage that does not
#     exist. live_ref_present remains their liveness guard
#     (test_warm_lane_gc.sh Block Q pins it).
#   - Live-reference gate (task 5572, both passes): the inv.2 flock is held only
#     across the ACQUIRE reseed, NOT across the consumer's long cargo verify
#     build, so during that build the flock is FREE and always-reclaim would wipe
#     <lane>/target out from under a live build (esc-5375-1). The check lives
#     HERE, in the primitive, rather than in a wrapper, because there are TWO
#     entry points and only one of them ever passed --extra-protect-glob:
#     warm-lane-gc-sweep.sh (the δ systemd backstop) did; dark-factory's ε path
#     (git_ops.py _run_warm_lane_gc_reclaim) invokes `warm-lane-gc.sh reclaim
#     --mount <base>` and never has. Every caller now inherits the guard with no
#     dark-factory change. Where it runs, and why there: _with_entry_gate.
#     Since task 3075 it is Pass 1's LAST gate and the RECORDLESS FALLBACK
#     (PRD warm-lane-infra-repatriation §D7): SUPERSEDED as the primary liveness
#     oracle by the durable record, RETAINED because `_iact-*` and manual
#     operator worktrees carry no record at all — and retained UNCONDITIONALLY
#     for record-carrying lanes too. It is NOT gated on "record absent". Gating
#     it that way would create a NEW under-preserving path: a lane whose record
#     reads `released` while a straggler build process is still live would be
#     reset — esc-5375-1 reopened, and precisely the failure class this work
#     closes. Records are written at release time; processes can outlive the
#     write. Running it for every lane the record did not already preserve costs
#     nothing versus the pre-3075 behaviour, where it ran on every flock-free
#     lane. (This answers PRD §11 open question 3, answered in place there too.)
#   - COST REVERSAL, stated explicitly (task 5572 review). Moving from ONE batch
#     /proc scan to a PER-ENTRY scan is O(entries × /proc), and the sweep comment
#     this replaced called a per-entry scan "too costly for the hot path". That
#     claim is hereby SUPERSEDED, not silently contradicted — with measurements:
#       * one live_ref_present call ......... ~1.9s  (find+awk over /proc ~1.5s
#                                                     + grep over /proc/*/maps
#                                                     ~0.38s), on 1159 live
#                                                     processes / 11527 fd+cwd
#                                                     symlinks
#       * a 93-entry pool, Pass 1 + Pass 2 ... ~2-3 min of added wall clock
#     measured 2026-07-28 on the live host. This lands on dark-factory's ε
#     admission path (git_ops.py _run_warm_lane_gc_reclaim), which imposes NO
#     timeout, against a reclaim pass that already runs 25-40 minutes.
#     Accepted, because the alternatives are worse:
#       * a batch scan is what created the TOCTOU this gate exists to close;
#       * "only flock-FREE entries pay the walk" is TRUE but nearly vacuous — in
#         a pool at rest almost every lane is flock-free, so budget for the full
#         entries × 1.9s, not for a fraction of it;
#       * awk's early exit only fires once EVERY candidate is found, so the
#         common case (free entry, about to be reclaimed) always pays the full
#         walk — and that is exactly the verdict that must be fresh.
#     AMENDED by task 3075: every measurement above STANDS, but the per-lane
#     budget changed and the reversal now runs the OTHER WAY. Pass 1 pays a ~1ms
#     record read (one file read + a couple of seds) for EVERY lane, and the
#     ~1.9s walk only for lanes the record did not already preserve — an
#     ASSIGNED lane short-circuits before it. So the third bullet above ("in a
#     pool at rest almost every lane is flock-free, budget for the full
#     entries × 1.9s") is now the WORST case, reached when the pool is idle, and
#     a BUSY pool gets cheaper the busier it is. That is the opposite direction
#     to the reversal task 5572 had to accept, and it is bought with an
#     AUTHORITATIVE predicate rather than a probe.
#     What IS bought back, cheaply: live_ref_present short-circuits after the
#     cwd/fd pass (~1.5s instead of ~1.9s for a live entry), and Pass 2 runs the
#     ~18ms _is_reclaimable git pair BEFORE the walk so only an orphan that would
#     actually be removed pays it. An up-front batch classification used only to
#     pre-mark live entries was CONSIDERED and rejected: it costs one extra full
#     scan and only breaks even once ≥2 entries are live at pass start, which a
#     pool at rest never is.
#     AMENDED by task 8089: the fd/cwd walk is narrowed and live_ref_present
#     re-measured, superseding the per-call live_ref_present figures above
#     (~1.9s; ~1.5s cwd/fd, ~0.38s maps), and so leaving the ~2-3 min pool
#     figure, which scales with them, stale (not re-measured); current
#     per-call figures: lib_live_refs.sh's MEASURED COST. The ~1ms record read
#     and the ~18ms _is_reclaimable git pair are unaffected.
#   - α reuse: the base symlink is resolved to its concrete gen PER LANE, and
#     flock -s is held on that gen during that lane's α call (D8 reader-refcount
#     seam; same contract as the acquire path). The project's
#     refresh-warm-base.sh creates <gen>.lock with the gen and removes it last
#     when it reaps the gen, so gc opens it without creating it and a missing one
#     means the gen cannot be pinned. If no gen can be pinned the seed is not
#     invoked and the lane is left cold (reset_cold). Rationale for the per-lane
#     pin and the re-check once locked: test_warm_lane_gc.sh Block T.
#   - Safety-ranked order: reset lanes first (cheap), then remove orphans (destructive).
#   - Stdout: machine-readable summary line only —
#     `reclaim: reset=N removed=N preserved=N preserved_live_ref=N
#     preserved_assigned=N downgraded_assigned=N reset_cold=N
#     skipped_unchanged=N`. New fields are APPENDED so prefix-matching
#     consumers keep working.
#     Stderr: all diagnostics (info/ok/warn/err).

set -euo pipefail

# dirname by PARAMETER EXPANSION, not a fork: a PATH without dirname yields an
# EMPTY substitution, `cd ""` succeeds as a no-op, and SCRIPT_DIR silently becomes
# the CALLER'S CWD. See README.md "Delta 7".
_src="${BASH_SOURCE[0]}"
_dir='.'
case "$_src" in
    */*) _dir="${_src%/*}"
         [ -n "$_dir" ] || _dir='/' ;;
esac
SCRIPT_DIR="$(cd "$_dir" && pwd)"
unset _src _dir

# Shared live-reference /proc scanner (live_ref_present). Fail LOUDLY if it is
# missing: a silently-absent liveness guard is precisely the failure mode task
# 5572 exists to remove. Exit 2 (usage/WIRING), not 1 (runtime) — an incomplete
# deployment, in the same class as an unknown flag; see the exit-code table.
if [ ! -f "$SCRIPT_DIR/lib_live_refs.sh" ]; then
    echo "warm-lane-gc.sh: ERROR — scripts/lib_live_refs.sh not found next to warm-lane-gc.sh" >&2
    exit 2
fi
# shellcheck source=scripts/lib_live_refs.sh
source "$SCRIPT_DIR/lib_live_refs.sh"

# Shared durable-lane-record reader (lane_state_read / lane_state_class), task
# 3074. Pass 1's reclaimability gate consults dark-factory's own lane record
# through it — see the Pass-1 record gate below. Fail LOUDLY if it is missing,
# for the same reason as the guard above and with the same exit code: a
# silently-absent lane-state reader would degrade reclaim back to exactly the
# `FREE ≈ flock-free` approximation this dependency exists to remove, and would
# do it invisibly. Exit 2 (usage/WIRING), not 1 (runtime) — nothing about the
# invocation could have avoided it and no retry will fix it; the deployment is
# incomplete, the same class as an unknown flag.
#
# Ordered AFTER the lib_live_refs.sh guard deliberately: a copy carrying neither
# sibling must still report the live-refs one first, which is what
# test_warm_lane_gc.sh A9's asserted message pins.
if [ ! -f "$SCRIPT_DIR/lib_lane_state.sh" ]; then
    echo "warm-lane-gc.sh: ERROR — scripts/lib_lane_state.sh not found next to warm-lane-gc.sh" >&2
    exit 2
fi
# shellcheck source=scripts/lib_lane_state.sh
source "$SCRIPT_DIR/lib_lane_state.sh"

# The Pass-1 skip-unchanged predicate (lane_seed_unchanged), task 7859. Same
# guard, same exit 2, for the same reason; ordered after the two above so each
# missing sibling still names itself (test_warm_lane_gc_native.sh A12).
if [ ! -f "$SCRIPT_DIR/lib_lane_seed.sh" ]; then
    echo "warm-lane-gc.sh: ERROR — scripts/lib_lane_seed.sh not found next to warm-lane-gc.sh" >&2
    exit 2
fi
# shellcheck source=scripts/lib_lane_seed.sh
source "$SCRIPT_DIR/lib_lane_seed.sh"

# The worktrees-dir input contract (env default, the retired alias names), task
# 14277. Same guard, same exit 2; ordered after the three above so each missing
# sibling still names itself (test_warm_lane_gc.sh A13).
if [ ! -f "$SCRIPT_DIR/lib_warm_lane_worktrees.sh" ]; then
    echo "warm-lane-gc.sh: ERROR — scripts/lib_warm_lane_worktrees.sh not found next to warm-lane-gc.sh" >&2
    exit 2
fi
# shellcheck source=scripts/lib_warm_lane_worktrees.sh
source "$SCRIPT_DIR/lib_warm_lane_worktrees.sh"

# Both passes' lane lock (lane_lock_path / lane_lock_acquire / lane_lock_release,
# on LANE_LOCK_FD 8), task 14403. Same guard, same exit 2, ordered after the
# older ones (test_warm_lane_gc.sh A9b).
if [ ! -f "$SCRIPT_DIR/lib_lane_lock.sh" ]; then
    echo "warm-lane-gc.sh: ERROR — scripts/lib_lane_lock.sh not found next to warm-lane-gc.sh" >&2
    exit 2
fi
# shellcheck source=scripts/lib_lane_lock.sh
source "$SCRIPT_DIR/lib_lane_lock.sh"

# The enumeration loop's two predicates (lane_entry_matches_glob,
# lane_entry_is_git_worktree), task 14403. Same guard, same exit 2, last in the
# order (test_warm_lane_gc_native.sh A15).
if [ ! -f "$SCRIPT_DIR/lib_lane_entry.sh" ]; then
    echo "warm-lane-gc.sh: ERROR — scripts/lib_lane_entry.sh not found next to warm-lane-gc.sh" >&2
    exit 2
fi
# shellcheck source=scripts/lib_lane_entry.sh
source "$SCRIPT_DIR/lib_lane_entry.sh"

# ── log helpers (all write to stderr) ─────────────────────────────────────────
info()  { printf '\033[1;34m[info]\033[0m  %s\n' "$*" >&2; }
ok()    { printf '\033[1;32m[ok]\033[0m    %s\n' "$*" >&2; }
warn()  { printf '\033[1;33m[warn]\033[0m  %s\n' "$*" >&2; }
err()   { printf '\033[1;31m[error]\033[0m %s\n' "$*" >&2; }

# ── usage ──────────────────────────────────────────────────────────────────────
_usage() {
    # The retired names render from the lib's array, their one home.
    local retired sep=$',\n         '
    printf -v retired "%s${sep}" "${WARM_LANE_WORKTREES_RETIRED[@]}"
    retired="${retired%"$sep"}"
    cat >&2 <<EOF
Usage: $(basename "$0") reclaim --mount WORKTREE_BASE [OPTIONS]
   or: $(basename "$0") reclaim --worktrees-dir DIR --base-target SYMLINK [OPTIONS]

  Task-side GC for the warm-lane CoW pool.
  Reclaims divergent FREE lanes (reset via α seed primitive) and removes
  orphan cold worktrees; respects inv.preserve (dirty/unlanded/live-consumer).

  Subcommands:
    reclaim   Scan worktrees-dir; reset reclaimable lanes; remove orphan worktrees.

  Required options (one of):
    --mount WORKTREE_BASE  Worktrees base dir (DF consumer interface); derives
                           --worktrees-dir and --base-target automatically.
                           Default: \$REIFY_WARM_LANE_WORKTREES, else
                           \$REIFY_WARM_LANE_MOUNT/worktrees.
                           DESTRUCTIVE AMBIENT DEFAULT: with REIFY_WARM_LANE_WORKTREES
                           or REIFY_WARM_LANE_MOUNT exported (provision-warm-lane-fs.sh
                           instructs the latter), \`reclaim\` without --mount
                           reclaims that live pool instead of exiting 2.
    --worktrees-dir DIR    Directory holding lane/worktree entries (explicit).
    --base-target SYMLINK  Symlink <base>/target → <base>/target.gen.N (explicit).
    Validation: --mount OR (both --worktrees-dir AND --base-target). Either
    explicit flag switches the env default off, so one of them without the
    other and without --mount exits 2 even with the env exported.

  Optional options:
    --main-ref REF        Git ref for 'main' (default: main).
    --lane-glob GLOB      Glob for pool-lane entries (default: _lane-*,_spec-*).
    --protect-glob GLOB   Glob for protected entries. Default: the full set of
                          orchestrator-managed non-pool worktree kinds, rendered
                          from the registry (see lane_protect_glob in
                          lib_lane_state.sh), which must never be orphan-removed
                          (e.g. ephemeral verify/sweep worktrees while a
                          background integrity sweep is live).
    --extra-protect-glob GLOB
                          Additive protect glob: ADDS to (never replaces) the
                          --protect-glob set, so a caller protects extra entries
                          without restating the default list (default:
                          REIFY_WARM_LANE_GC_EXTRA_PROTECT_GLOB). Off by default.
    --seed-script PATH    Path to α seed primitive (default: sibling seed-warm-lane.sh).
                          A missing or non-executable seed script is never
                          invoked and never discards: the lane is preserved
                          with target/ untouched (README.md "Delta 13").
    --disk-pressure       Fast-path: reclaim via \`rm -rf <lane>/target\` instead
                          of the α reflink-reseed clone (default:
                          REIFY_WARM_LANE_GC_DISK_PRESSURE). Off by default.
                          ALSO downgrades the Pass-1 record gate: an
                          assigned/in_use record stops being decisive and the
                          lane falls through to the live-reference gate rather
                          than being preserved. Never reclaims an assigned lane
                          outright — a live build keeps its /proc backstop, and
                          the lane flock is untouched.
    --max-record-age-days N
                          Downgrade an assigned/in_use record whose \`updated_at\`
                          is older than N days, the same way --disk-pressure
                          does (default: REIFY_WARM_LANE_GC_MAX_RECORD_AGE_DAYS,
                          else 14 — twice dark-factory's stock
                          lane_stale_report_days, so the digest's stale-lane
                          census reports a lane for a fortnight first). N is a
                          plain non-negative integer of at most 5 digits with
                          NO leading zero — \`08\` and \`010\` are rejected rather
                          than read as octal, and an overflowing magnitude is
                          rejected rather than wrapped. \`0\` disables the bound.
    -h, --help            Print this message and exit.

  Exit codes:
    0  — Completed sweep (per-candidate failures warn + continue).
    1  — Runtime error (e.g. base-target symlink unresolvable).
    2  — Usage/wiring error, including a missing sibling scripts/lib_*.sh
         (lib_warm_lane_worktrees.sh included) and any of these retired
         worktrees env names set:
         ${retired}.

  Output:
    stdout: machine-readable summary:
            reclaim: reset=N removed=M preserved=K preserved_live_ref=L preserved_assigned=A downgraded_assigned=D reset_cold=C skipped_unchanged=S
            (L is the share of K held back by a live process reference — the
             only preserve reason that can shield an entry indefinitely)
            (A is the share of K held back by dark-factory's own durable lane
             record reading assigned/in_use — the only preserve reason that is
             AUTHORITATIVE rather than a probe. It self-clears only when the
             release's DURABLE WRITE succeeds, which a full disk can stop it
             doing; --disk-pressure (acute) and --max-record-age-days (chronic)
             are the two bounds that keep such a record from holding the ENOSPC
             valve shut. Both land in D. Full account: README.md "Delta 10".)
            (D is the count of lanes whose assigned/in_use record was
             DOWNGRADED — read, believed, and then deliberately made
             non-decisive. Downgrade means the lane FALLS THROUGH to the
             live-reference gate; it is NOT a reclaim, so a downgraded lane
             ended the pass in one of FOUR states: reset (warm, or cold —
             see C), preserved via preserved_live_ref, preserved because
             the reset did not happen — the disk-pressure rm failed, the seed
             script was not invocable, or the discard after a refusing seed
             failed — or skipped unchanged (see S).
             A and D partition the assigned lanes that REACHED the Pass-1
             record gate — an assigned lane the protect glob skipped in the
             enumeration loop, or the flock gate preserved first, is in
             NEITHER, so A+D is not the pass's whole assigned population.)
            (C is the share of N left COLD because the α seed REFUSED — its
             uncertified target/ discarded here, or nothing staged to
             discard — or because no base generation could be pinned to seed
             from; reify PRD docs/prds/warm-lane-pool-cow-seeding.md §9.5
             inv.13. A seed script that is missing or not executable is never
             invoked, so its lane is in K, not in N or C: README.md
             "Delta 13".)
            (S is the count of lanes skipped because nothing was written to
             their cache since their last seed on the current base
             generation; a skipped lane is in neither N nor K. Never under
             --disk-pressure. README.md "Delta 14".)
    stderr: all diagnostics.
EOF
}

# ── defaults ───────────────────────────────────────────────────────────────────
# MOUNT_ENV is the DESTRUCTIVE AMBIENT DEFAULT for --mount, held apart from the
# flag so an explicit --worktrees-dir / --base-target can switch it off (see
# the mount selection below; README "Delta 21").
MOUNT_ENV="$(warm_lane_worktrees_resolve "${REIFY_WARM_LANE_WORKTREES:-}" "${REIFY_WARM_LANE_MOUNT:-}")"
MOUNT_FLAG=""
MOUNT_FLAG_GIVEN=""
PAIR_FLAG_GIVEN=""
WORKTREES_DIR=""
BASE_TARGET="${REIFY_WARM_LANE_GC_BASE_TARGET:-}"
MAIN_REF="${REIFY_WARM_LANE_GC_MAIN_REF:-main}"
LANE_GLOB="${REIFY_WARM_LANE_GC_LANE_GLOB:-}"
PROTECT_GLOB="${REIFY_WARM_LANE_GC_PROTECT_GLOB:-}"
# Extra additive protect glob (task 5378): any non-empty value adds to (never
# replaces) the effective protect set; empty/unset = off. Off by default.
EXTRA_PROTECT_GLOB="${REIFY_WARM_LANE_GC_EXTRA_PROTECT_GLOB:-}"
SEED_SCRIPT="${REIFY_WARM_LANE_GC_SEED_SCRIPT:-}"
# Disk-pressure fast-path (task 5167): any non-empty value = on; off by default.
DISK_PRESSURE="${REIFY_WARM_LANE_GC_DISK_PRESSURE:-}"
# Staleness bound on the Pass-1 record gate (task 5504); defaulted below.
MAX_RECORD_AGE_DAYS="${REIFY_WARM_LANE_GC_MAX_RECORD_AGE_DAYS:-}"
# Resolve→lock→verify rounds _reseed_lane_pinned makes before giving up on a lane.
# A constant, not a knob: it only has to stop a dangling base from looping.
readonly _BASE_GEN_PIN_ATTEMPTS=3

# ── arg parsing ────────────────────────────────────────────────────────────────
SUBCOMMAND=""

while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help)
            _usage; exit 0 ;;
        --mount)
            [ $# -ge 2 ] || { err "--mount requires a value"; exit 2; }
            MOUNT_FLAG="$2"; MOUNT_FLAG_GIVEN=1; shift 2 ;;
        --worktrees-dir)
            [ $# -ge 2 ] || { err "--worktrees-dir requires a value"; exit 2; }
            WORKTREES_DIR="$2"; PAIR_FLAG_GIVEN=1; shift 2 ;;
        --base-target)
            [ $# -ge 2 ] || { err "--base-target requires a value"; exit 2; }
            BASE_TARGET="$2"; PAIR_FLAG_GIVEN=1; shift 2 ;;
        --main-ref)
            [ $# -ge 2 ] || { err "--main-ref requires a value"; exit 2; }
            MAIN_REF="$2"; shift 2 ;;
        --lane-glob)
            [ $# -ge 2 ] || { err "--lane-glob requires a value"; exit 2; }
            LANE_GLOB="$2"; shift 2 ;;
        --protect-glob)
            [ $# -ge 2 ] || { err "--protect-glob requires a value"; exit 2; }
            PROTECT_GLOB="$2"; shift 2 ;;
        --extra-protect-glob)
            [ $# -ge 2 ] || { err "--extra-protect-glob requires a value"; exit 2; }
            EXTRA_PROTECT_GLOB="$2"; shift 2 ;;
        --seed-script)
            [ $# -ge 2 ] || { err "--seed-script requires a value"; exit 2; }
            SEED_SCRIPT="$2"; shift 2 ;;
        --disk-pressure)
            DISK_PRESSURE="1"; shift ;;
        --max-record-age-days)
            [ $# -ge 2 ] || { err "--max-record-age-days requires a value"; exit 2; }
            MAX_RECORD_AGE_DAYS="$2"; shift 2 ;;
        reclaim)
            SUBCOMMAND="reclaim"; shift ;;
        -*)
            err "Unknown flag: $1"
            err "Run '$(basename "$0") --help' for usage."
            exit 2 ;;
        *)
            err "Unknown subcommand: $1"
            err "Run '$(basename "$0") --help' for usage."
            exit 2 ;;
    esac
done

# A retired alias name is refused before the subcommand is validated and before
# anything is reset or removed (--help has already exited 0 inside the loop).
warm_lane_worktrees_refuse_retired || exit 2

# ── validate subcommand ────────────────────────────────────────────────────────
if [ -z "$SUBCOMMAND" ]; then
    err "Missing subcommand. Expected: reclaim"
    err "Run '$(basename "$0") --help' for usage."
    exit 2
fi

# ── apply --mount derivation (before required-options validation) ──────────────
# --mount sets WORKTREES_DIR and BASE_TARGET when not already set by explicit flags.
# Explicit --worktrees-dir / --base-target always override the derived values.
#
# The parent of $MOUNT comes from PARAMETER EXPANSION, not a `dirname` fork —
# see README.md "Delta 7". This is the same trim-then-`%/*` shape as
# lib_lane_state.sh L141-146, and the guards are load-bearing, because the
# derived VALUE must stay exactly what the header comments above document:
#   - the `%/` trim: dirname "/a/b/wt/" is "/a/b", but a bare "${MOUNT%/*}"
#     would give "/a/b/wt" — a trailing slash on --mount is plausible operator
#     input, and this is the one edge where the naive form silently misderives.
#   - BOTH empty-result guards: "${MOUNT%/}" is empty for MOUNT=/ and
#     "${_mnt_trimmed%/*}" is empty for MOUNT=/worktrees; dirname answers "/"
#     in both cases, so each needs its own `|| ...='/'`.
#   - the `*/*` case: for a slashless relative MOUNT=worktrees, dirname gives
#     "." where "${MOUNT%/*}" leaves it unchanged.
# Verified equal to `dirname` over /worktrees, worktrees, /a/b/wt, /a/b/wt/, /,
# ., ./x and the real host value. Not equal for MULTIPLE trailing slashes
# (--mount /a/b//), which the single `%/` trim leaves at /a/b — stated rather
# than papered over; it matches lib_lane_state.sh's existing behaviour and
# --mount is documented above as a directory path.
#
# The ambient MOUNT_ENV applies only when neither --worktrees-dir nor
# --base-target was given as a flag: it never fills HALF of the explicit pair.
if [ -n "$MOUNT_FLAG_GIVEN" ]; then
    MOUNT="$MOUNT_FLAG"
elif [ -z "$PAIR_FLAG_GIVEN" ]; then
    MOUNT="$MOUNT_ENV"
else
    MOUNT=""
fi
if [ -n "$MOUNT" ]; then
    [ -n "$WORKTREES_DIR" ] || WORKTREES_DIR="$MOUNT"
    _mnt_trimmed="${MOUNT%/}"
    [ -n "$_mnt_trimmed" ] || _mnt_trimmed='/'
    _mnt_parent='.'
    case "$_mnt_trimmed" in
        */*) _mnt_parent="${_mnt_trimmed%/*}"
             [ -n "$_mnt_parent" ] || _mnt_parent='/' ;;
    esac
    [ -n "$BASE_TARGET" ] || BASE_TARGET="$_mnt_parent/base/target"
    unset _mnt_trimmed _mnt_parent
fi

# ── validate required options ──────────────────────────────────────────────────
# Valid: --mount (derives both) OR both --worktrees-dir AND --base-target explicit.
# Invalid: exactly one of --worktrees-dir / --base-target without --mount.
if [ -z "$WORKTREES_DIR" ]; then
    err "Missing required option: --mount WORKTREE_BASE (or REIFY_WARM_LANE_WORKTREES / REIFY_WARM_LANE_MOUNT) or --worktrees-dir DIR"
    err "Run '$(basename "$0") --help' for usage."
    exit 2
fi
if [ -z "$BASE_TARGET" ]; then
    err "Missing required option: --mount WORKTREE_BASE (or REIFY_WARM_LANE_WORKTREES / REIFY_WARM_LANE_MOUNT) or --base-target SYMLINK"
    err "Run '$(basename "$0") --help' for usage."
    exit 2
fi

# ── apply defaults for optional globs and seed-script ─────────────────────────
[ -n "$LANE_GLOB" ]    || LANE_GLOB="_lane-*,_spec-*"
# The default protect set is RENDERED from dark-factory's PROTECTED_PREFIXES
# registry (git_ops.py) through lib_lane_state.sh's lane_protect_glob — every
# orchestrator-managed non-pool worktree kind minted directly under the warm-lane
# mount, MINUS the pool bands this sweep owns. Having the full set means Pass 2
# (destructive orphan removal) can only ever target genuine pool lanes
# (_lane-*/_spec-*, handled by Pass 1's reset instead) and genuine cold
# non-underscore orphans (e.g. legacy task-*) — never a live managed worktree
# such as an ephemeral _mainsweep-*/_mainprobe-* verify sweep (task 5221).
#
# It is NOT restated here in prose. This used to be a hand-copied literal
# carrying a comment that asked for a cross-repo hand-sync; that request is now
# retired, because the duplication it was managing is gone. Re-stating the
# rendered contents in this comment would just re-create the same INV-5 mirror
# one layer up, with the same silent failure mode: a band added to
# PROTECTED_PREFIXES that nobody mirrors becomes a live managed worktree the
# reaper happily removes. To see the effective set, run
# `lane_protect_glob _lane- _spec-` (task 3292).
#
# `_lane- _spec-` are the bands THIS sweep owns, and must never come back as
# protected: protecting them would make gc skip every lane in both passes, so a
# python3 outage would FREEZE reclaim rather than degrade it — and a frozen
# reclaim is what accreted the pool to the 2026-07-10 ENOSPC outage. See
# PROTECT_GLOB_OWNED_POOL_BANDS in git_ops.py.
#
# The interactive band is honoured per-deployment via REIFY_WARM_LANE_IACT_PREFIX
# (dark-factory's `git.iact_prefix` is config, not a constant — a deployment that
# renamed it had the old literal protecting a band it never mints while omitting
# the band it does, the dangerous direction). Pinned by
# test_warm_lane_gc_native.sh Block X-band.
#
# The `||` is load-bearing, not stylistic: this script runs `set -euo pipefail`,
# and lane_protect_glob fails LOUD (one [warn] naming the failing stage, EMPTY
# stdout, non-zero) precisely so a failed render can never read as "nothing is
# protected". Without the fallback the non-zero return would abort a
# timer-driven reclaim sweep; with it, a failed render costs one visible [warn]
# line and degrades to the machine-checked static backstop
# (LANE_PROTECT_GLOB_FALLBACK, gated by
# orchestrator/tests/test_lane_state_lib.py::TestProtectGlobFallbackDrift) —
# never an empty glob. Pinned by test_warm_lane_gc_native.sh Block X-degrade.
#
# An explicit --protect-glob / REIFY_WARM_LANE_GC_PROTECT_GLOB still wins, and
# short-circuits the bridge before it runs: the render costs one interpreter
# start per INVOCATION (not per lane), so a caller that already knows its set
# never pays for one.
[ -n "$PROTECT_GLOB" ] || \
    PROTECT_GLOB="$(lane_protect_glob _lane- _spec-)" || \
    PROTECT_GLOB="$LANE_PROTECT_GLOB_FALLBACK"
# Extra additive protect glob (task 5378): --extra-protect-glob /
# REIFY_WARM_LANE_GC_EXTRA_PROTECT_GLOB ADDS to (never replaces) the effective
# protect set — comma-joined onto whatever PROTECT_GLOB resolved to above
# (its default OR an explicit --protect-glob). This lets a caller EXPLICITLY PIN
# entries it names itself, WITHOUT restating the default list (avoiding a G7
# lockstep-duplication hit). It is not the liveness guard: a live process
# reference is detected per entry by this script, in both passes (task 5572).
# It flows through the SAME lane_entry_matches_glob call in the enumeration loop,
# so a matched entry is skipped ENTIRELY in Pass 1 (reset) and Pass 2 (remove) and
# counted as preserved. PROTECT_GLOB is always non-empty here (defaulted just
# above), so the comma-join never yields a leading comma / empty pattern.
if [ -n "$EXTRA_PROTECT_GLOB" ]; then
    PROTECT_GLOB="${PROTECT_GLOB},${EXTRA_PROTECT_GLOB}"
fi
if [ -z "$SEED_SCRIPT" ]; then
    SEED_SCRIPT="$SCRIPT_DIR/seed-warm-lane.sh"
fi

# ── the Pass-1 record gate's staleness bound (task 5504) ──────────────────────
# WHY 14. It is twice dark-factory's stock `lane_stale_report_days` (7.0), so
# the daily digest's `## Stale lane assignments` census surfaces a lane for a
# FORTNIGHT before this sweep acts on it — FOR THE POPULATION THAT CENSUS
# COVERS, which is not every record this bound reaches. The census skips any
# record whose backing task is terminal or unknown, so report-before-act holds
# exactly where destruction is riskiest (a lane whose task is still
# pending/in-progress/blocked) and deliberately NOT for an ENOSPC-stranded
# record whose task has since gone terminal — nothing in the tree ever reports
# that one, and acting on it unreported is the INTENT rather than a gap.
# The ordering is machine-checked rather than merely documented:
# orchestrator/tests/test_harness_warm_lane_gc.py fails the build if the config
# field's DEFAULT ever rises past this one (defaults are all it can see; a
# deployment that raises lane_stale_report_days in YAML is outside its reach).
# 14d is also an enormous multiple of the longest expected task (hours), so a
# genuinely live long-running task can never trip it.
#
# The bound REUSES harness.py::_stale_lane_assignment_census's definition rather
# than re-deriving one: same field (`updated_at`), same "age greater than a days
# threshold" predicate, same handling of an empty/unparseable value. What is NOT
# reused is the ACTION. The census is report-only by explicit design and its
# "never auto-reclaimed" statement is about RELEASING the lane assignment; this
# deletes only `target/`, leaving the record `assigned` and
# refs/heads/task/NNNN intact for acquire_lane to re-seed (D10 §9.5,
# sizing-lifecycle T1).
[ -n "$MAX_RECORD_AGE_DAYS" ] || MAX_RECORD_AGE_DAYS=14

# A MISCONFIGURED BOUND IS FATAL, not fail-open, and this is the one place in
# this script where fail-open is the wrong answer: EVERY way of arriving at a
# bound other than the one typed — silently defaulted, silently zeroed,
# negative, a LEADING ZERO read as octal by `$(( … * 86400 ))`, or a magnitude
# that wraps that multiply negative — is INVISIBLE in the summary line.
# README.md "Delta 10" records each door and what it measurably did, and why
# the `^[0-9]+$` first cut — copied from warm-lane-gc-sweep.sh's
# --critical-free-gib guard, where the octal flaw is inert — rejected junk and
# negatives and nothing else. `00`, `010` and `9223372036854775807` all sailed
# through it.
#
# Three properties of `^(0|[1-9][0-9]{0,4})$` are load-bearing and must survive
# any edit here:
#   * `0|` is the DOCUMENTED disable hatch. Arriving at zero is forbidden;
#     TYPING it is not, and the difference is that one is silent.
#   * a leading `[1-9]` kills every leading-zero spelling in one class.
#   * THE 5-DIGIT CAP IS NOT COSMETIC — do not "simplify" `{0,4}` back to `+`.
#     It is what makes 64-bit overflow UNREACHABLE: the largest accepted
#     product is 99999 * 86400 = 8639913600, ~9 orders of magnitude under 2^63,
#     and 99999 days is ~273 years, so it constrains no real operator.
#
# REJECTION, NOT NORMALIZATION. `$((10#$MAX_RECORD_AGE_DAYS))` would make `010`
# mean 10 and is deliberately not used: the value is interpolated VERBATIM into
# the downgrade reason below, so normalizing needs a second variable kept in
# sync with the first, or the message names a different number than the one
# applied.
#
# The error names the ENV VAR as well as the flag — a real second door into
# this same guard, and an operator who used it would otherwise get an error
# naming only a flag they never passed. Exit 2, the usage/WIRING class.
if ! [[ "$MAX_RECORD_AGE_DAYS" =~ ^(0|[1-9][0-9]{0,4})$ ]]; then
    err "REIFY_WARM_LANE_GC_MAX_RECORD_AGE_DAYS (or --max-record-age-days) must be a non-negative integer of at most 5 digits, with no leading zero (days); got: '$MAX_RECORD_AGE_DAYS'"
    err "Run '$(basename "$0") --help' for usage."
    exit 2
fi
MAX_RECORD_AGE_SECS=$(( MAX_RECORD_AGE_DAYS * 86400 ))

# REDUNDANT BACKSTOP (heuristic 10). With the regex above this can only ever
# fire on a bug, which is the point: it converts any residual arithmetic
# failure into the correct exit class AT THE BOUNDARY, before a single lane is
# touched, instead of a `set -u` abort mid-Pass-1 with exit 1 and no summary
# line. NOTE there is deliberately no `MAX_RECORD_AGE_SECS=0` pre-assignment
# before the multiply: it looks like the same belt-and-braces and is the
# opposite, because 0 means "bound disabled" — a swallowed arithmetic failure
# would silently open the very hole this guard exists to close.
if ! [[ "${MAX_RECORD_AGE_SECS:-}" =~ ^[0-9]+$ ]]; then
    err "internal: --max-record-age-days $MAX_RECORD_AGE_DAYS did not yield a non-negative seconds bound; got: '${MAX_RECORD_AGE_SECS:-}'"
    exit 2
fi

# The clock is read ONCE per invocation, not once per lane.
#
# That is NOT the up-front-snapshot TOCTOU test_warm_lane_gc_native.sh
# Block S-toctou forbids. What that test forbids is hoisting the per-lane
# RECORD READ — one verdict computed once and then consumed across a 25-40
# minute traversal, which is how a lane assigned mid-pass got reset out from
# under a live agent. The record read stays per lane; a THRESHOLD
# is not a per-lane verdict.
#
# The resulting drift is the pass duration against a days-scale bound, so it
# cannot flip a verdict at any plausible margin, and it drifts CONSERVATIVE:
# lanes visited later in the pass are judged against an older cutoff, so they
# are preserved rather than reclaimed. The idiom is warm-lane-audit.sh::NOW_EPOCH's.
NOW_EPOCH="$(date +%s)"

# ── shared reclaimability predicate ───────────────────────────────────────────
# _is_reclaimable <dir>
# Returns 0 (reclaimable) or 1 (preserve) with diagnostic to stderr.
# Note: does NOT acquire the flock — that is the caller's responsibility.
_is_reclaimable() {
    local dir="$1"
    local name
    name="${dir##*/}"

    # (a) dirty tracked changes
    local dirty
    # --untracked-files=no excludes '??' lines (untracked artifacts like target/)
    # so only uncommitted changes to TRACKED files are flagged as dirty.
    dirty="$(git -C "$dir" status --porcelain --untracked-files=no 2>/dev/null)" || {
        warn "preserving $name: git status failed — treating as dirty"
        return 1
    }
    if [ -n "$dirty" ]; then
        warn "preserving $name: dirty WIP (uncommitted tracked changes)"
        return 1
    fi

    # (b) unlanded ahead-of-main commits
    if ! git -C "$dir" merge-base --is-ancestor HEAD "$MAIN_REF" 2>/dev/null; then
        warn "preserving $name: unlanded ahead-of-main commits"
        return 1
    fi

    return 0
}

# _record_gate_downgrade_reason <lane-name>
# Prints a human reason when the AUTHORITATIVE lane record must stop being
# decisive for the lane whose LANE_STATE_* globals are currently published, and
# prints NOTHING when the gate stands. The OBSERVATION comes from the globals,
# never from arguments, so it is necessarily the same one the gate is about to
# act on; <lane-name> is carried purely so a degraded read can name itself on
# stderr.
#
# The reasons are ORTHOGONAL dimensions of "the record is not decisive", OR'd
# here at one site rather than nested into the gate:
#   ACUTE   — an emergency is in progress. About the whole pass, not one record.
#   CHRONIC — this one record is too old to be believed. About one record, not
#             the pass. (Added in task 5504's staleness step.)
# Adding a third reason means adding a leg here, not another branch at the call
# site, and each leg's own wording keeps the reasons separately attributable in
# dark-factory's logs.
_record_gate_downgrade_reason() {
    local name="$1"
    # ACUTE, and deliberately FIRST. --disk-pressure means the disk is at or
    # below its critical floor and reclaim IS the response; an authoritative
    # record that says "assigned" is exactly what a stranded ENOSPC-at-release
    # record says, so believing it here is believing the failure's own alibi.
    # Ordering it first also makes the valve immune to the chronic leg's
    # fail-safe: no unreadable timestamp can hold the emergency shut.
    if [ -n "$DISK_PRESSURE" ]; then
        printf '%s' '--disk-pressure emergency override'
        return 0
    fi

    # CHRONIC. A record whose last write (a lane-state transition, or the
    # refresh a REUSE dispatch stamps — task 7863) is older than the bound is
    # not a claim about a live task any more; it is a claim nobody has
    # rewritten. Two producers, and the digest's `## Stale lane assignments`
    # census covers only ONE of them. A lane whose task is still
    # pending/in-progress/blocked is skipped BY DESIGN by harness.py's
    # terminal-status reclaim, censused for a fortnight, and then finally acted
    # on by this bound — report-before-act, exactly where destruction is
    # riskiest. A release whose durable write hit ENOSPC and was swallowed
    # (fail-open release, invariant I3) is NEVER censused: that census skips a
    # record whose backing task is terminal, and a finished task's is. Acting
    # unreported on that one is the intent — nothing else in the tree ever
    # will.
    [ "$MAX_RECORD_AGE_SECS" -gt 0 ] || return 0   # 0 = bound disabled

    # FAIL SAFE — preserve, loudly — when the age cannot be judged: an absent
    # `updated_at` (lane_state_read publishes ''), a value `date -d` refuses,
    # or a non-GNU `date` that cannot parse ISO-8601 at all. This is the
    # OPPOSITE direction to the state read's documented FAIL OPEN, and the
    # asymmetry is the point. The two reads answer different questions: a
    # readable `assigned` state is a trustworthy claim about STATE, so a bad
    # timestamp leaves only the AGE unknown. Reclaiming on that would let a
    # malformed field delete a genuinely live lane's build — strictly worse
    # than one extra sweep of preservation. It is also verbatim the policy
    # harness.py::_stale_lane_assignment_census documents for the same field
    # ("a record with an empty/unparseable `updated_at` is skipped").
    #
    # The acute valve is NOT subject to this: --disk-pressure is evaluated
    # FIRST and returns before this leg runs, so no unreadable timestamp can
    # hold the ENOSPC valve shut. That ordering is load-bearing, not incidental
    # line order — test_warm_lane_gc_native.sh Block S-age-degrade Arm B
    # asserts it directly.
    #
    # ONE warn per affected lane, and the channel stays anomaly-only: a real
    # producer (LaneLifecycle.transition or LaneLifecycle.refresh_assigned)
    # always stamps the field, so this fires only on a record something wrote
    # wrong. Degrading SILENTLY would be worse than the bound not existing —
    # `downgraded_assigned=0` would read as "nothing was stale" when it means
    # "nothing could be judged".
    # The parse, and its `date -d ''` gotcha, live in
    # lib_lane_state.sh::lane_state_epoch.
    local record_epoch
    if ! record_epoch="$(lane_state_epoch "$LANE_STATE_UPDATED_AT")"; then
        warn "$name: cannot judge lane-state record age (updated_at='$LANE_STATE_UPDATED_AT') — the staleness bound does not apply, so the record's preserve stands"
        return 0
    fi
    local age_secs=$(( NOW_EPOCH - record_epoch ))
    if [ "$age_secs" -gt "$MAX_RECORD_AGE_SECS" ]; then
        printf 'record updated_at=%s is %dd old, past the --max-record-age-days %s bound' \
            "$LANE_STATE_UPDATED_AT" "$(( age_secs / 86400 ))" "$MAX_RECORD_AGE_DAYS"
    fi
    return 0
}

# ── seed-presence guard (dark-factory only) ────────────────────────────────────
# True when SEED_SCRIPT can be invoked at all. The single home of the predicate
# that keeps an ABSENT seed from reaching the discard below: dark-factory ships no
# seed-warm-lane.sh, so the sibling default is routinely missing, and bash's
# 126/127 for it is a non-zero status no seed ever produced. Why, and why it is
# checked ahead of everything else in the α branch: README.md "Delta 13".
_seed_script_invocable() { [ -f "$SEED_SCRIPT" ] && [ -x "$SEED_SCRIPT" ]; }

# ── per-lane base-generation pin ───────────────────────────────────────────────
# Print the concrete target.gen.N BASE_TARGET points at right now. The single
# home of the D8 resolve rule: the seed needs the concrete path, because cp -a
# copies a symlink rather than its target.
_resolve_base_gen() { readlink -f "$BASE_TARGET" 2>/dev/null; }

# _reseed_lane_pinned <lane>: reseed <lane> from the gen BASE_TARGET resolves to
# now, under that gen's D8 reader lock (FD 9, scoped to this ( ) body), opened
# read-only so a missing lock is never created. The gen is re-checked once locked;
# why, and why per lane: test_warm_lane_gc.sh Block T.
_reseed_lane_pinned() (
    local lane="$1" gen="" attempt
    for (( attempt = 1; attempt <= _BASE_GEN_PIN_ATTEMPTS; attempt++ )); do
        gen="$(_resolve_base_gen)" || break
        [ -d "$gen" ] || continue
        if { exec 9<"${gen}.lock"; } 2>/dev/null && flock -s 9 && [ -d "$gen" ]; then
            info "pinned base gen $gen for ${lane##*/}"
            "$SEED_SCRIPT" "$gen" "$lane" --fresh-checkout --assume-lane-lock-held
            return
        fi
        exec 9>&-
    done
    err "cannot pin a base generation for ${lane##*/}: $BASE_TARGET resolves to ${gen:-<unresolvable>}, which is missing, has no reader lock (${gen:-<unresolvable>}.lock), or could not be locked"
    return 1
)

# ── per-entry gate ─────────────────────────────────────────────────────────────
# _with_entry_gate <entry> <precheck_fn> <act_fn> — the ONE sequence every entry
# goes through, a Pass-1 lane or a Pass-2 orphan alike:
#   1. lane_lock_acquire <entry> 0. 75 is contention (a live consumer). Any other
#      failure (the lock cannot be opened, flock is broken) proves nothing about
#      the entry's consumer, so it too preserves this entry, and only this one.
#      The lib's own stderr line says why.
#   2. <precheck_fn> <entry>: returns 0 to go on, else has printed the stop token.
#   3. live_ref_present <entry>: the live-reference gate, below.
#   4. <act_fn> <entry>.
# The lock is held across 2-4, so nothing can take the entry between a verdict and
# the act. Mirror: refresh-warm-base.sh §GC (flock held across the rm). A lane's
# lock FILE is never removed: it persists as the per-lane mutex.
#
# stdout is the entry's result and nothing else: exactly one _OUTCOME_TOKENS token,
# which a _DOWNGRADED_MARK line may precede. Every diagnostic goes to stderr. Run it
# only inside a per-entry `$(...)`, which scopes FD 8 and lane_lock_release's
# $BASHPID record to that entry. Bash clears errexit there, hence the `set -e`: an
# unexpected failure still stops gc with no summary. A precheck runs in an `if`
# condition, where errexit never applies, so it must fail by printing no token.
#
# The live-reference gate (task 5572) asks /proc whether any live process
# references the entry or anything under it. Its placement is load-bearing:
#   - AFTER the lock, so a flock-held entry keeps its own diagnostic and the two
#     preserve reasons stay distinguishable in dark-factory's logs.
#   - AFTER the precheck, the cheaper decisive check (header, COST REVERSAL).
#   - PER ENTRY, immediately before the act. Hoisted above the loops it would be an
#     up-front snapshot consumed across a 25-40 minute traversal, leaving an entry
#     that goes live mid-pass unprotected (test_warm_lane_gc.sh P-toctou).
#   - BEFORE EVERY act, Pass 1's two and Pass 2's `git worktree remove --force`, so
#     none can bypass it (test_warm_lane_gc.sh K5 and Block Q).
# It is biased toward OVER-preserving: a FREE entry has no referencing process, and
# a lingering reference costs one extra sweep. Under-preserving corrupts a live
# build.
_with_entry_gate() {
    set -e
    local entry="$1" precheck="$2" act="$3" name="${1##*/}" rc=0

    lane_lock_acquire "$entry" 0 || rc=$?
    if [ "$rc" -eq 75 ]; then
        warn "preserving $name: live consumer (flock held)"
        echo preserved
        return 0
    elif [ "$rc" -ne 0 ]; then
        warn "preserving $name: lane lock unavailable (lane_lock_acquire rc $rc)"
        echo preserved
        return 0
    fi

    if "$precheck" "$entry"; then
        if live_ref_present "$entry"; then
            warn "preserving $name: live consumer (process reference)"
            echo preserved_live_ref
        else
            "$act" "$entry"
        fi
    fi
    lane_lock_release
    return 0
}

# ── per-entry prechecks: return 0 to go on, else print the stop token ──────────
# _preserve_if_assigned <lane> — the RECORD GATE (task 3075, reify esc-5334-6). It
# reads dark-factory's own durable record at <worktrees-dir>/.lane-state/<lane>.json,
# the path lane_state_read derives from the lane itself. An assigned/in_use record
# stops the lane, unless _record_gate_downgrade_reason says it is not decisive: then
# the lane goes on under a _DOWNGRADED_MARK line. A downgrade is not a reclaim. The
# lane still meets the live-reference gate, so the emergency trades an AUTHORITATIVE
# preserve for a PROBED one, never for none.
#
# It runs under --disk-pressure too: there the READ is not bypassed, only its
# verdict is advisory. Conflating the two is what let a stranded record hold the
# ENOSPC valve shut (task 5504).
#
# Placement, load-bearing for the live-reference gate's reasons:
#   - PER LANE, under the lane lock, immediately before the act. Hoisting the read,
#     precomputing a state map, or accepting an `--assigned-lanes CSV` is the
#     up-front-snapshot TOCTOU again, and not a theoretical one: warm-lane-gc-sweep.sh
#     computed its protect CSV once and consumed it across a sweep that ran
#     06:32-06:59 BST while _lane-5 dropped OUT of the protect set at 06:32; and that
#     same sweep reset _lane-5 at 20:55Z while a task-5334 agent session started
#     20:36Z was live (PRD §2). Pinned by test_warm_lane_gc_native.sh S-toctou.
#   - AFTER the flock, so a flock-held lane keeps its own diagnostic.
#   - FIRST of the prechecks and BEFORE the /proc walk: it is both the cheaper and
#     the more decisive predicate, because dark-factory wrote the record.
#
# FAIL-OPEN is load-bearing (header): UNKNOWN and QUARANTINED go on to reclaim.
_preserve_if_assigned() {
    local lane="$1" name="${1##*/}" lane_class assigned_desc downgrade_reason
    lane_state_read "$lane" >/dev/null
    lane_class="$(lane_state_class "$LANE_STATE_RAW")" || return 1  # no token: the tally refuses it
    if [ "$lane_class" != "ASSIGNED" ]; then
        # Deliberately ASYMMETRIC. `no-readable-record` is the ORDINARY reading for
        # every recordless `_iact-*` and manual operator worktree, so a warn per
        # entry would train operators to ignore the channel. `unparseable-record`
        # means something wrote the record wrong and an assigned lane has silently
        # degraded to `FREE ≈ flock-free`: visible and attributable (INV-2), but
        # still not a preserve, or one bad write would freeze a lane out of reclaim
        # forever. An unrecognized state has no branch here because lib_lane_state.sh
        # sets no such cause.
        if [ "${LANE_STATE_CAUSE:-}" = "unparseable-record" ]; then
            warn "$name: lane-state record is present but unparseable-record — falling back to the /proc live-consumer scan for this lane"
        fi
        return 0
    fi

    # Resolved once for both wordings: `assigned to task ` with an empty id would be
    # a dangling fact.
    if [ -n "$LANE_STATE_TASK_ID" ]; then
        assigned_desc="assigned to task $LANE_STATE_TASK_ID"
    else
        assigned_desc="assigned, no task id in record"
    fi
    downgrade_reason="$(_record_gate_downgrade_reason "$name")"
    if [ -n "$downgrade_reason" ]; then
        warn "downgrading record gate for $name: $downgrade_reason (state=$LANE_STATE_RAW, $assigned_desc); falling through to the live-reference gate"
        echo "$_DOWNGRADED_MARK"
        return 0
    fi
    # The `(state=<raw>)` suffix keeps the PRD-pinned prefix `preserving _lane-5:
    # assigned to task 5334` matching as a substring while telling `in_use` from
    # `assigned`.
    warn "preserving $name: $assigned_desc (state=$LANE_STATE_RAW)"
    echo preserved_assigned
    return 1
}

# _skip_if_seed_unchanged <lane> — the skip-unchanged gate (task 7859): nothing
# written to this lane's cache since its last seed on the current gen means nothing
# to reclaim. A skip is non-destructive, so it needs no liveness proof. Never used
# under --disk-pressure, where the emergency rm must not wait on a heuristic.
# Rationale: README.md "Delta 14".
_skip_if_seed_unchanged() {
    local lane="$1" name="${1##*/}"
    if lane_seed_unchanged "$lane" "$(_resolve_base_gen)"; then
        info "  skipping unchanged lane: $name ($LANE_SEED_REASON)"
        echo skipped_unchanged
        return 1
    elif [ -n "$LANE_SEED_REASON" ]; then
        info "  $name: not skipped — $LANE_SEED_REASON"
    fi
    return 0
}

# The record gate runs first, so an assigned lane keeps its own attribution.
_preserve_if_assigned_or_unchanged() {
    _preserve_if_assigned "$1" && _skip_if_seed_unchanged "$1"
}

# _preserve_if_unreclaimable <orphan> — Pass 2's precheck, the clean+landed
# _is_reclaimable rule, which warns why it preserves. A dirty or ahead-of-main
# orphan is the COMMON Pass-2 preserve, and this git pair is two orders of
# magnitude cheaper than the /proc walk that would only confirm it.
_preserve_if_unreclaimable() {
    if _is_reclaimable "$1"; then
        return 0
    fi
    echo preserved
    return 1
}

# ── per-entry acts: print exactly one token ────────────────────────────────────
# _rm_lane_target <lane> — Pass 1's act under --disk-pressure (task 5167): delete
# target/ outright. Prints reset, or preserved when the rm fails.
#
# No α reflink-reseed clone, so no transient 2×-space requirement: the clone briefly
# needs old and new to coexist, and a straight rm never does. Valid because
# acquire_lane ALWAYS re-seeds from base (D10 §9.5), so an empty or missing target/
# is a legal lane state. No gen lock, because this path never reads the base tree.
#
# Reachable for a lane whose record says assigned/in_use, via the record gate's
# downgrade, which is task 5504's point. warm-lane-gc-sweep.sh appends
# --disk-pressure below its critical floor, so the systemd path has the valve; the ε
# path (git_ops.py::_run_warm_lane_gc_reclaim) never passes the flag. The CHRONIC
# bound (--max-record-age-days) is on by default and does reach ε, into _reseed_lane
# and never into this rm.
_rm_lane_target() {
    local lane="$1" name="${1##*/}" rm_err
    info "  resetting lane (disk-pressure): $name"
    if rm_err="$(rm -rf "$lane/target" 2>&1)"; then
        ok "  reset lane (disk-pressure): $name"
        echo reset
    else
        warn "  disk-pressure reset failed for $name: ${rm_err:-<rm produced no output>}; continuing"
        echo preserved
    fi
}

# _reseed_lane <lane> — Pass 1's act outside --disk-pressure: re-seed target/ from
# the base gen (α). Prints reset, reset_cold or preserved.
#
# α runs under the gate's lane lock (FD 8, inherited) and a shared gen lock (FD 9),
# both held by gc, and _reseed_lane_pinned passes --assume-lane-lock-held for the
# first: seed-warm-lane.sh acquires the lane lock BY DEFAULT under --fresh-checkout
# (esc-5214/task 5354 fail-safe), and its own acquire would re-open FD 8 and
# self-refuse against gc's hold. Seed VERIFIES that hold, so a missing one reaches gc
# as an ordinary non-zero seed exit.
_reseed_lane() {
    local lane="$1" name="${1##*/}" line
    info "  resetting lane: $name"
    if ! _seed_script_invocable; then
        # No seed can run, so none can certify or refuse, and a discard would destroy
        # target/ for a certification nobody was asked to make. The warn keeps the
        # pre-guard prefix, which git_ops.py::GitOps._run_warm_lane_gc_reclaim's
        # WARNING quotes for exactly this case. README.md "Delta 13".
        warn "  reset failed for $name (seed-script error); continuing — $SEED_SCRIPT is not an executable file, so it was not invoked and nothing was discarded"
        echo preserved
    elif _reseed_lane_pinned "$lane" 2>&1 | while IFS= read -r line; do warn "  [seed] $line"; done; then
        ok "  reset lane: $name"
        echo reset
    else
        # Also reached when no gen could be pinned, so no seed ran.
        #
        # Keyed on the EXIT STATUS, not on the seed's stdout, and that is the same
        # predicate: seed-warm-lane.sh runs under `set -euo pipefail` and writes
        # stdout exactly once, at its terminal echo, so `err …; return 1` yields
        # non-zero exit and empty stdout together. That stdout is not observable here
        # anyway: the [seed] loop above takes α's whole output, to keep this
        # function's stdout to its token.
        warn "  reset did not certify $name; discarding any target/ it left behind"
        _discard_uncertified_target "$lane"
    fi
}

# _discard_uncertified_target <lane> — what gc owes a lane whose seed did not certify
# it. Prints reset_cold, or preserved when the discard itself fails.
#
# The seed's three fail-closed post-conditions all fire AFTER target/ has been
# replaced with the CoW clone, so the abort lands ONTO the hazardous state it just
# refused to certify, and the seed deliberately leaves that clone in place (it
# refuses, it does not repair). reify's docs/prds/warm-lane-pool-cow-seeding.md §9.5
# inv.13, "Caller obligation on the fail-closed path", is the single normative home
# for the ruling.
_discard_uncertified_target() {
    local lane="$1" name="${1##*/}" had_target=0 rm_err
    # Probe BEFORE the rm, which exits 0 on a missing path and so cannot tell a
    # discard from nothing to discard. A seed can refuse with the lane already empty:
    # it moves the old target/ into its reseed trash BEFORE staging the clone. The
    # converse is NOT knowable: a target/ that IS present may be the clone or the
    # lane's own (a refusal before that move), hence "uncertified target/".
    [ -e "$lane/target" ] && had_target=1
    if rm_err="$(rm -rf "$lane/target" 2>&1)"; then
        if [ "$had_target" = "1" ]; then
            warn "  discarded uncertified target/: $lane/target (§9.5 inv.13 caller obligation; lane left cold-but-safe)"
        else
            warn "  nothing to discard at $lane/target — the seed refused leaving none (§9.5 inv.13 caller obligation; lane left cold-but-safe)"
        fi
        # reset_cold on both wordings: a REFUSING seed left the lane COLD either way.
        # A refusal that staged nothing is if anything MORE likely to be inv.12's
        # pool-wide degradation, the signal the sub-count exists for.
        echo reset_cold
    else
        # The clone survives, so calling the lane reset would be a lie.
        warn "  discard failed for $name: ${rm_err:-<rm produced no output>}; continuing"
        warn "  $lane/target RETAINS an uncertified clone — the next consumer must not build in it"
        echo preserved
    fi
}

# _remove_orphan <orphan> — Pass 2's act. Prints removed or preserved.
_remove_orphan() {
    local orphan="$1" name="${1##*/}" primary
    # awk, not grep|head|cut: head -n1 closes the pipe early, which can deliver
    # SIGPIPE (141) to git and propagate a spurious failure via pipefail.
    primary="$(git -C "$orphan" worktree list --porcelain 2>/dev/null \
        | awk '/^worktree /{print substr($0,10); exit}')" || {
        warn "  cannot determine primary worktree for $name; skipping"
        echo preserved
        return 0
    }

    info "  removing orphan worktree: $name (primary=$primary)"
    if git -C "$primary" worktree remove --force "$orphan" >&2; then
        ok "  removed orphan: $name"
        echo removed
        # Unlike a lane's, an orphan's lock file has no future coordination role once
        # its worktree slot no longer exists.
        rm -f "$(lane_lock_path "$orphan")" 2>/dev/null || true
    else
        warn "  remove failed for $name; continuing"
        echo preserved
    fi
}

# ── the one tally ──────────────────────────────────────────────────────────────
# The outcome vocabulary: every entry ends in exactly one of these. A new token is
# this edit plus its arm in _print_reclaim_summary.
readonly -a _OUTCOME_TOKENS=(reset reset_cold removed preserved preserved_live_ref preserved_assigned skipped skipped_unchanged)

# Not an outcome: the line that says a lane's assigned/in_use record was read,
# believed, and deliberately made non-decisive. Such a lane may still end in any
# outcome, so the mark precedes its token rather than replacing it.
readonly _DOWNGRADED_MARK=downgraded_assigned

# _print_reclaim_summary [result...] — turns every entry's result into the stdout
# summary line and the stderr `reclaim complete` echo. Each counter is DISJOINT and
# incremented at one site; reset= and preserved= are sums of them. A result that is
# not one token under at most one mark is a code defect: it is named on stderr and no
# summary is printed, so gc exits 1 as on any other unexpected abort.
_print_reclaim_summary() {
    local reset_count=0 removed_count=0 preserved_count=0 skipped_unchanged_count=0
    # The live-reference gate's share of preserved=, in BOTH passes. Apart because it
    # alone can shield an entry INDEFINITELY: one abandoned shell whose cwd sits in a
    # lane keeps it out of reclaim on every pass, --disk-pressure included, where
    # reclaim is the ENOSPC response. The per-entry warn names WHICH entry.
    local preserved_live_ref_count=0
    # The record gate's share of preserved= (task 3075). Apart from the live-reference
    # share because the two mean opposite things about pool health: a rising
    # preserved_assigned is usually a BUSY pool. "Usually", because the record
    # self-clears only when the release's DURABLE WRITE succeeds, and
    # WarmLanePool._note_released_durable swallows OSError by design (fail-open
    # release, invariant I3). README.md "Delta 10".
    local preserved_assigned_count=0
    # Marks, not outcomes. Disjoint from preserved_assigned_count: the two partition
    # the assigned lanes that REACHED the record gate, which excludes any the protect
    # glob or the flock held first. A rising count means the pool's authoritative
    # records are being overridden.
    local downgraded_assigned_count=0
    # The share of reset= left COLD: lanes whose seed REFUSED, or for which no base
    # generation could be pinned. Apart because a bare reset=N cannot tell a lane
    # reset WARM, the valuable outcome, from one reset to nothing, and a fail-closed
    # abort is rarely per-lane: inv.12 predicts that a bad base generation makes EVERY
    # acquire against it abort identically. The per-lane warns carry the seed's own
    # [error] lines.
    local reset_cold_count=0
    local result token
    for result in "$@"; do
        token="${result#"$_DOWNGRADED_MARK"$'\n'}"
        if [ "$token" != "$result" ]; then
            downgraded_assigned_count=$((downgraded_assigned_count + 1))
        fi
        case "$token" in
            reset)              reset_count=$((reset_count + 1)) ;;
            reset_cold)         reset_cold_count=$((reset_cold_count + 1)) ;;
            removed)            removed_count=$((removed_count + 1)) ;;
            preserved)          preserved_count=$((preserved_count + 1)) ;;
            preserved_live_ref) preserved_live_ref_count=$((preserved_live_ref_count + 1)) ;;
            preserved_assigned) preserved_assigned_count=$((preserved_assigned_count + 1)) ;;
            # In neither reset nor preserved: an unchanged lane has nothing to
            # reclaim (README.md "Delta 14").
            skipped_unchanged)  skipped_unchanged_count=$((skipped_unchanged_count + 1)) ;;
            skipped)            ;;  # not a git worktree: counted nowhere
            *)
                err "outcome-token invariant: got '$result'; each entry must yield exactly one of: ${_OUTCOME_TOKENS[*]} (after at most one $_DOWNGRADED_MARK line)"
                return 1 ;;
        esac
    done

    # preserved_live_ref and every field after it are APPENDED, never interposed:
    # consumers match the reset=/removed=/preserved= prefix (and the `preserved=N
    # preserved_live_ref=M preserved_assigned=A` adjacency). reify's copy puts
    # reset_cold straight after preserved_live_ref, because it has neither record-gate
    # field (README.md "Delta 13").
    local fields
    printf -v fields 'reset=%d removed=%d preserved=%d preserved_live_ref=%d preserved_assigned=%d downgraded_assigned=%d reset_cold=%d skipped_unchanged=%d' \
        "$((reset_count + reset_cold_count))" "$removed_count" \
        "$((preserved_count + preserved_live_ref_count + preserved_assigned_count))" \
        "$preserved_live_ref_count" "$preserved_assigned_count" \
        "$downgraded_assigned_count" "$reset_cold_count" "$skipped_unchanged_count"
    printf 'reclaim: %s\n' "$fields"
    ok "reclaim complete: $fields"
}

# ── reclaim subcommand ─────────────────────────────────────────────────────────
_do_reclaim() {
    info "warm-lane-gc.sh reclaim: worktrees_dir=$WORKTREES_DIR  base_target=$BASE_TARGET  main_ref=$MAIN_REF"

    # Argument check only. readlink -f fails when a directory on the path is
    # missing but accepts a missing final component, so a dangling base passes
    # here and is handled per lane by _reseed_lane_pinned.
    if ! _resolve_base_gen >/dev/null; then
        err "Cannot resolve base-target symlink: $BASE_TARGET"
        return 1  # runtime error; exit 2 is reserved for usage/wiring errors
    fi

    # Entries are collected first, for the safety-ranked two-pass order:
    #   pass 1: reset reclaimable lanes (cheap, source-tree-preserving)
    #   pass 2: remove reclaimable orphans (destructive)
    # Every entry adds exactly one result to `outcomes`.
    local -a lane_candidates=() orphan_candidates=() outcomes=()
    local entry name outcome
    for entry in "$WORKTREES_DIR"/*/; do
        entry="${entry%/}"
        [ -d "$entry" ] || continue
        # Leaf by parameter expansion (README.md "Delta 7"): an EMPTY $name here
        # matches NEITHER glob below, so a protected _merge-*/_iact-* entry would
        # fall through to orphan_candidates.
        name="${entry##*/}"

        # Not reclaimed, which is the user-visible meaning of "preserved".
        if lane_entry_matches_glob "$name" "$PROTECT_GLOB"; then
            info "  skipping protected: $name"
            outcomes+=(preserved)
            continue
        fi

        if ! lane_entry_is_git_worktree "$entry"; then
            info "  skipping non-git-worktree: $name"
            outcomes+=(skipped)
            continue
        fi

        if lane_entry_matches_glob "$name" "$LANE_GLOB"; then
            lane_candidates+=("$entry")
        else
            orphan_candidates+=("$entry")
        fi
    done

    # Here, in the parent, so every per-entry subshell inherits "already probed" and
    # a degraded /proc is warned about once per run.
    live_refs_env_probe

    # --disk-pressure is decided once, by the choice of (precheck, act).
    local lane_precheck=_preserve_if_assigned_or_unchanged lane_act=_reseed_lane
    if [ -n "$DISK_PRESSURE" ]; then
        lane_precheck=_preserve_if_assigned
        lane_act=_rm_lane_target
    fi

    # `outcome=` stays a separate statement from any `local`, so a gate that aborts
    # still fails the assignment and stops gc with no summary.
    for entry in "${lane_candidates[@]+"${lane_candidates[@]}"}"; do
        outcome="$(_with_entry_gate "$entry" "$lane_precheck" "$lane_act")"
        outcomes+=("$outcome")
    done
    for entry in "${orphan_candidates[@]+"${orphan_candidates[@]}"}"; do
        outcome="$(_with_entry_gate "$entry" _preserve_if_unreclaimable _remove_orphan)"
        outcomes+=("$outcome")
    done

    _print_reclaim_summary "${outcomes[@]+"${outcomes[@]}"}"
}

# ── dispatch ───────────────────────────────────────────────────────────────────
case "$SUBCOMMAND" in
    reclaim)
        _do_reclaim
        ;;
esac
