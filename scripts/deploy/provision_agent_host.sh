#!/usr/bin/env bash
set -euo pipefail

# provision_agent_host.sh
#
# Prepare a machine named in the private agent-host roster to run agents
# (plans/remote-agent-workers-prd.md §2; config/agent-hosts.example.yaml).
# Merging this file provisions nothing: an operator runs it by hand.
#
# The steps ARE the requirements `orchestrator agent-host check` reports on:
# their ids come from `agent_host_plan.py steps`, one step_<id> function per
# id, and the script refuses to run when the two sets differ. A step converges
# what it can; what no script can or should change is left to the closing check,
# whose exit code --apply returns.
#
# It never copies a login to the host, never deletes a credential or an
# unapproved file there, and never enables a grant.
#
# By hand first:
#   - write the roster entry: read the host key and machine id on the machine's
#     own console, and give the trust you mean to give. --apply contacts
#     nothing until one project gives the machine all the trust its roles need;
#   - fill the entry's approved_files directory. Turn the provider CLI's
#     auto-update off in its settings.json, or the version will drift;
#   - add the entry's ssh_host alias to ~/.ssh/config, logging in as its
#     principal, and for --admin a second alias of the SAME machine whose login
#     has passwordless sudo.
#
# The agent login is given no sudo, so creating it, installing packages and
# turning linger on go to the --admin alias. Without one, those steps print the
# commands to run by hand. Every ssh, to either alias, accepts only the host
# key pinned in the roster.
#
# Usage:
#   provision_agent_host.sh HOST (--dry-run | --apply)
#                           [--config FILE] [--admin SSH_ALIAS [--authorized-key FILE]]
#   provision_agent_host.sh --list-steps
#     --dry-run         print what each step would do; no ssh
#     --apply           every step in table order, then `agent-host check`;
#                       stops before any ssh when no project trusts the machine
#     --config          the orchestrator config choosing the project to check
#                       (default: ORCH_CONFIG_PATH)
#     --admin           alias of a login with passwordless sudo on the same machine
#     --authorized-key  public key to let in as the agent login, restricted
#     --list-steps      print the step ids
#
# Env overrides:
#   AGENT_HOST_PYTHON            interpreter for the plan (default: this checkout's .venv)
#   AGENT_HOST_SSH               ssh binary (default: ssh)
#   AGENT_HOST_ORCHESTRATOR      runs the closing check (default: this checkout's .venv)
#   AGENT_HOST_FACTORY_CHECKOUT  whose main is pushed to the host (default: this checkout)
#   ORCH_AGENT_HOSTS_FILE        the roster (default: $XDG_CONFIG_HOME/orchestrator/agent-hosts.yaml)

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHECKOUT="$(cd "$HERE/../.." && pwd)"
PY="${AGENT_HOST_PYTHON:-$CHECKOUT/.venv/bin/python}"
PLAN="$HERE/agent_host_plan.py"
SHIM="$HERE/agent-gate-shim.sh"
SSH_BIN="${AGENT_HOST_SSH:-ssh}"
ORCHESTRATOR="${AGENT_HOST_ORCHESTRATOR:-$CHECKOUT/.venv/bin/orchestrator}"
FACTORY_CHECKOUT="${AGENT_HOST_FACTORY_CHECKOUT:-$CHECKOUT}"
FACTORY_BRANCH=main
PACKAGES=(git curl ca-certificates xz-utils libatomic1)
CURRENT_STEP=setup
MODE=''
ADMIN=''
AUTHORIZED_KEY=''

source "$HERE/remote_steps.sh"

die() { echo "[provision_agent_host] ERROR: $*" >&2; exit 1; }

usage() {
    [ $# -eq 0 ] || echo "[provision_agent_host] $*" >&2
    echo "Usage: $(basename "$0") HOST (--dry-run | --apply) [--config FILE]" >&2
    echo "           [--admin SSH_ALIAS [--authorized-key FILE]]" >&2
    echo "       $(basename "$0") --list-steps" >&2
    exit 2
}

# planned WHAT: in a dry run, print what this step would do and succeed, so
# that `planned ... && return` is every converging step's first line.
planned() {
    [ "$MODE" = dry-run ] || return 1
    echo "$CURRENT_STEP: would $*"
}

only_checked() { echo "$CURRENT_STEP: only checked: $*"; }

# The first step, so nothing reaches a machine, or its admin login, that no project trusts.
step_trust() {
    if [ ${#TRUSTED_PROJECTS[@]} -gt 0 ]; then
        echo "$CURRENT_STEP: the roster trusts this machine with ${TRUSTED_PROJECTS[*]}, so --apply goes on"
        return
    fi
    local untrusted="no project trusts this machine with all its roles need, so it is sent nothing;"
    untrusted+=" if you mean to trust it, set to true in the roster every field of one project: ${WITHHELD_TRUST[*]}"
    [ "$MODE" = dry-run ] || die "$untrusted"
    echo "$CURRENT_STEP: --apply would stop here: $untrusted"
}

# Before the agent login exists only the admin login can answer, so that is the
# one whose key and machine are verified first.
first_contact() { echo "${ADMIN:-$SSH_HOST}"; }

step_host_key() {
    planned "connect to $(first_contact), accepting only the host key pinned in the roster" && return
    "$SSH_BIN" "${SSH_OPTS[@]}" "$(first_contact)" true || die "ssh $(first_contact) failed.
If the host key was refused, compare it on the machine's console and correct the roster.
If the login does not exist yet, re-run with --admin SSH_ALIAS, or run by hand on the machine:
  sudo useradd --create-home --shell /bin/bash $PRINCIPAL
and put 'restrict <your public key>' in that login's ~/.ssh/authorized_keys"
}

# Functions sent ahead of a script that must know which machine it is on.
read -r -d '' REQUIRE_MACHINE <<'REMOTE' || true
require_machine() {
    local found; found="$(cat /etc/machine-id)"
    [ "$found" = "$1" ] || fail "this is machine $found, but the roster names $1; nothing was changed"
}
REMOTE

step_machine() {
    planned "require machine id $MACHINE_ID, before anything is changed" && return
    { echo "$REQUIRE_MACHINE"; echo 'require_machine "$1"; say "machine $1"'; } \
        | remote "$(first_contact)" "$MACHINE_ID"
}

step_principal() {
    planned "require the login $PRINCIPAL, not root${ADMIN:+, creating it through $ADMIN if it is missing}" && return
    [ -z "$ADMIN" ] || create_principal
    { echo "$REQUIRE_MACHINE"; cat <<'REMOTE'
principal="$1"
require_machine "$2"
[ "$(id -un)" = "$principal" ] || fail "the alias logs in as $(id -un), but the roster names $principal"
[ "$(id -u)" != 0 ] || fail "agents never run as root"
say "logged in as $principal, uid $(id -u)"
REMOTE
    } | remote "$SSH_HOST" "$PRINCIPAL" "$MACHINE_ID"
}

create_principal() {
    remote "$ADMIN" "$PRINCIPAL" "$AUTHORIZED_KEY" <<'REMOTE'
principal="$1"; authorized_key="$2"
if ! id -u -- "$principal" >/dev/null 2>&1; then
    sudo_n useradd --create-home --shell /bin/bash "$principal"
    say "created the login $principal"
fi
[ -n "$authorized_key" ] || exit 0
home="$(getent passwd "$principal" | cut -d: -f6)"
[ -d "$home" ] || fail "the login $principal has no home directory"
keys="$home/.ssh/authorized_keys"
line="restrict $authorized_key"
sudo_n true
present="$(sudo -n cat -- "$keys" 2>/dev/null)" || present=''
if ! grep -qxF -- "$line" <<<"$present"; then
    group="$(id -gn -- "$principal")"
    sudo_n install -d -m 700 -o "$principal" -g "$group" "$home/.ssh"
    # A blank line first: the file's last line may lack its newline.
    printf '%s%s\n' "${present:+$'\n'}" "$line" | sudo_n tee -a "$keys" >/dev/null
    sudo_n chown "$principal:$group" "$keys"
    sudo_n chmod 600 "$keys"
    say "let the given key in as $principal, restricted"
fi
REMOTE
}

step_toolchain() {
    planned "install ${PACKAGES[*]}${ADMIN:+ through $ADMIN}, uv $REF_UV_VERSION and node $REF_NODE_VERSION," \
        "and name any project tool that is missing (${REQUIRED_TOOLS[*]})" && return
    [ -n "$REF_UV_VERSION" ] && [ -n "$REF_NODE_VERSION" ] \
        || die "this workstation's uv or node version is unreadable, so there is nothing to match"
    [ -z "$ADMIN" ] || remote "$ADMIN" "${PACKAGES[@]}" <<<'apt_install "$@"'
    remote "$SSH_HOST" "${PACKAGES[@]}" <<'REMOTE'
missing=()
for tool in git curl xz; do
    command -v "$tool" >/dev/null || missing+=("$tool")
done
[ ${#missing[@]} -eq 0 ] || fail "missing ${missing[*]}; run by hand on the machine: sudo apt-get install -y $*"
REMOTE
    converge_uv_and_node "$SSH_HOST" "$REF_UV_VERSION" "$REF_NODE_VERSION"
    remote "$SSH_HOST" "${REQUIRED_TOOLS[@]}" <<'REMOTE'
for tool in "$@"; do
    command -v "$tool" >/dev/null || say "the project tool $tool is missing; install it yourself, the closing check requires it"
done
REMOTE
}

step_worker_root() {
    planned "create $WORKER_ROOT and $GATE_ROOT, mode 700" && return
    remote "$SSH_HOST" "$WORKER_ROOT" "$GATE_ROOT" <<'REMOTE'
for dir in "$@"; do
    if [ ! -d "$dir" ]; then
        (umask 077 && mkdir -p -- "$dir") \
            || fail "run by hand on the machine: sudo install -d -m 700 -o $(id -un) -g $(id -gn) ${dir@Q}"
    fi
    [ -O "$dir" ] || fail "$dir belongs to $(stat -c %U -- "$dir"), not to $(id -un)"
    [ "$(stat -c %a -- "$dir")" = 700 ] || chmod 700 -- "$dir"
    say "$dir is private to $(id -un)"
done
REMOTE
}

step_disk() {
    only_checked "the closing check reports the free space"
}

step_deployment() {
    planned "install the gate shim as ~/.local/bin/orchestrator, create $GATE_SOURCE" \
        "and push $FACTORY_CHECKOUT's $FACTORY_BRANCH to it" && return
    remote "$SSH_HOST" "$(base64 -w0 <"$SHIM")" "$GATE_SOURCE" <<'REMOTE'
target="$HOME/.local/bin/orchestrator"; source="$2"
mkdir -p "$HOME/.local/bin"
staged="$(mktemp "$HOME/.local/bin/.orchestrator.XXXXXX")"
trap 'rm -f "$staged"' EXIT
printf '%s' "$1" | base64 -d >"$staged"
chmod 755 "$staged"
if cmp -s "$staged" "$target" && [ -x "$target" ] && [ ! -L "$target" ]; then
    say "$target unchanged"
else
    mv -fT -- "$staged" "$target"
    say "installed $target"
fi
git --git-dir "$source" rev-parse --git-dir >/dev/null 2>&1 || git init -q --bare -- "$source"
REMOTE
    # The gate's own publish has a deadline; this first, full push has none.
    local ssh_command
    printf -v ssh_command '%q ' "$SSH_BIN" "${SSH_OPTS[@]}"
    GIT_SSH_COMMAND="$ssh_command" GIT_SSH_VARIANT=ssh git -C "$FACTORY_CHECKOUT" push --quiet \
        "$SSH_HOST:$GATE_SOURCE" "+refs/heads/$FACTORY_BRANCH:refs/heads/$FACTORY_BRANCH" \
        || die "pushing $FACTORY_CHECKOUT's $FACTORY_BRANCH to $SSH_HOST:$GATE_SOURCE failed"
}

step_protocol() {
    only_checked "the closing check asks the deployed commit which protocol it speaks"
}

step_provider_cli() {
    planned "install the provider CLI at $REF_CLI_VERSION, this workstation's version" && return
    remote "$SSH_HOST" "$REF_CLI_VERSION" <<'REMOTE'
version="$1"
installed() { claude --version 2>/dev/null | cut -d' ' -f1; }
if [ "$(installed)" != "$version" ]; then
    installer="$(curl -fsSL https://claude.ai/install.sh)"
    bash -s -- "$version" <<<"$installer"
    hash -r
fi
found="$(installed)" || found=none
[ "$found" = "$version" ] || fail "the provider CLI is at $found, not $version"
say "provider CLI $version"
REMOTE
}

step_approved_files() {
    planned "install in ~/.claude: ${APPROVED_FILES[*]:-nothing}" && return
    local i
    {
        cat <<'REMOTE'
claude_home="$HOME/.claude"
mkdir -p "$claude_home"
staged="$(mktemp "$claude_home/.df-staged.XXXXXX")"
trap 'rm -f "$staged"' EXIT
install_approved() {
    local target="$claude_home/$1" mode="$2"
    printf '%s' "$3" | base64 -d >"$staged"
    if [ ! -L "$target" ] && cmp -s "$staged" "$target" && [ "$(stat -c %a -- "$target")" = "$mode" ]; then
        say "$target unchanged"
        return
    fi
    mkdir -p "$(dirname "$target")"
    chmod "$mode" "$staged"
    mv -fT -- "$staged" "$target"
    say "wrote $target"
}
REMOTE
        for i in "${!APPROVED_FILES[@]}"; do
            printf 'install_approved %q %q %q\n' "${APPROVED_FILES[$i]}" "${APPROVED_MODES[$i]}" \
                "$(base64 -w0 <"$WORK/approved/${APPROVED_FILES[$i]}")"
        done
    } | remote "$SSH_HOST"
}

step_stored_login() {
    only_checked "no login is copied or deleted; the closing check reports one that is there"
}

step_sandbox() {
    only_checked "Landlock is the kernel's; the closing check tries it"
}

step_containment() {
    planned "turn linger on for $PRINCIPAL${ADMIN:+ through $ADMIN}" && return
    converge_linger "${ADMIN:-$SSH_HOST}" "$PRINCIPAL"
}

step_project_repository() {
    planned "create the bare repositories ${GIT_TARGETS[*]}" && return
    remote "$SSH_HOST" "${GIT_TARGETS[@]}" <<'REMOTE'
for target in "$@"; do
    git --git-dir "$target" rev-parse --git-dir >/dev/null 2>&1 || git init -q --bare -- "$target"
    say "$target is a repository"
done
REMOTE
}

print_plan() {
    local i
    echo "host $HOST_NAME via ssh $SSH_HOST, as $PRINCIPAL"
    for i in "${!PROJECT_IDS[@]}"; do
        echo "project ${PROJECT_IDS[$i]} at ${GIT_TARGETS[$i]}"
    done
}

run_steps() {
    for CURRENT_STEP in "${STEPS[@]}"; do
        [ "$MODE" = dry-run ] || echo "== $CURRENT_STEP"
        "step_$CURRENT_STEP"
    done
}

read_authorized_key() {
    [ -r "$1" ] || die "cannot read the public key file $1"
    IFS= read -r AUTHORIZED_KEY <"$1" || [ -n "$AUTHORIZED_KEY" ] || die "$1 is empty"
    [[ $AUTHORIZED_KEY =~ ^(ssh-|ecdsa-|sk-)[^[:space:]]+\ [A-Za-z0-9+/=]+(\ .*)?$ ]] \
        || die "$1 does not hold a public key on its first line"
}

main() {
    local host='' key_file='' config_args=()
    while [ $# -gt 0 ]; do
        case "$1" in
            --list-steps|--dry-run|--apply)
                [ -z "$MODE" ] || usage "choose one of --list-steps, --dry-run and --apply"
                MODE="${1#--}" ;;
            --config|--admin|--authorized-key)
                [ $# -ge 2 ] || usage "$1 needs a value"
                case "$1" in
                    --config) config_args=(--config "$2") ;;
                    --admin) ADMIN="$2" ;;
                    --authorized-key) key_file="$2" ;;
                esac
                shift ;;
            -*) usage "unknown option: $1" ;;
            *)
                [ -z "$host" ] || usage "one host at a time"
                host="$1" ;;
        esac
        shift
    done

    local steps_text
    steps_text="$("$PY" "$PLAN" steps)" || die "could not read the plan's step ids"
    mapfile -t STEPS <<<"$steps_text"
    refuse_step_mismatch provision_agent_host
    if [ "$MODE" = list-steps ]; then
        printf '%s\n' "${STEPS[@]}"
        return 0
    fi
    [ -n "$host" ] || usage "name the host to provision"
    [ -n "$MODE" ] || usage "say --dry-run or --apply"
    [[ $ADMIN != -* ]] || usage "--admin needs an ssh alias"
    if [ -n "$key_file" ]; then
        [ -n "$ADMIN" ] || usage "--authorized-key needs --admin, which installs it"
        read_authorized_key "$key_file"
    fi

    WORK="$(mktemp -d)"
    trap 'rm -rf "$WORK"' EXIT
    "$PY" "$PLAN" render "$host" --out "$WORK" || exit 1
    source "$WORK/host.env"

    if [ "$MODE" = dry-run ]; then
        # No step may reach a host; one that tries fails instead.
        SSH_BIN=false
        print_plan
        run_steps
        return 0
    fi
    run_steps
    local status=0
    "$ORCHESTRATOR" agent-host check --host "$host" "${config_args[@]}" || status=$?
    return "$status"
}

main "$@"
