#!/usr/bin/env bash
# remote_steps.sh
#
# How a provisioning script runs its steps on a remote host, and the steps
# more than one provisioner has. Sourced only: provision_verify_host.sh and
# provision_agent_host.sh.
#
# The sourcing script sets:
#   SSH_BIN            the ssh binary
#   SSH_OPTS           array, the options every ssh carries
#   TOOL_PATH_PRELUDE  PATH=..., the tool PATH on the host, expanded there
#   CURRENT_STEP       the running step's id, named in every message
#   STEPS              array, the ids of the contract table, in order
#
# A remote script arrives on stdin, never on a command line, and its arguments
# are quoted by ${@@Q}: ssh joins its operands into one line, so an unquoted
# empty argument would vanish and shift every later one. Privilege goes
# through `sudo -n` only: a refusal stops the step and prints the command to
# run by hand.

# Functions every remote step's script can call; sent ahead of it on stdin.
read -r -d '' REMOTE_HELPERS <<'HELPERS' || true
say() { echo "[$STEP@$(hostname)] $*"; }
fail() { echo "[$STEP@$(hostname)] ERROR: $*" >&2; exit 1; }
sudo_n() {
    sudo -n "$@" && return 0
    local by_hand; printf -v by_hand '%q ' "$@"
    fail "sudo -n refused; run by hand on the host: sudo $by_hand"
}
apt_install() {
    local wanted=() package
    for package in "$@"; do
        [ "$(dpkg-query -W -f '${Status}' "$package" 2>/dev/null)" = 'install ok installed' ] || wanted+=("$package")
    done
    [ ${#wanted[@]} -eq 0 ] && return 0
    sudo_n env DEBIAN_FRONTEND=noninteractive apt-get update -q
    sudo_n env DEBIAN_FRONTEND=noninteractive apt-get install -y -q "${wanted[@]}"
}
HELPERS

# remote ALIAS ARG...: run the script on stdin on ALIAS, with ARGs as its positional parameters.
remote() {
    local alias="$1"; shift
    {
        printf 'set -euo pipefail\nexport %s\nSTEP=%q\n' "$TOOL_PATH_PRELUDE" "$CURRENT_STEP"
        printf '%s\n' "$REMOTE_HELPERS"
        cat
    } | "$SSH_BIN" "${SSH_OPTS[@]}" "$alias" bash -s -- "${@@Q}"
}

# refuse_step_mismatch SCRIPT: exit 2 unless the step_<id> functions are exactly STEPS.
refuse_step_mismatch() {
    local script="$1" defined expected orphans missing
    defined="$(declare -F | awk '$3 ~ /^step_/ { print substr($3, 6) }' | sort)"
    expected="$(printf '%s\n' "${STEPS[@]}" | sort)"
    orphans="$(comm -23 <(printf '%s\n' "$defined") <(printf '%s\n' "$expected") | xargs)"
    missing="$(comm -13 <(printf '%s\n' "$defined") <(printf '%s\n' "$expected") | xargs)"
    if [ -n "$orphans" ] || [ -n "$missing" ]; then
        echo "[$script] ERROR: the steps differ from the contract table:" \
            "step functions with no requirement: [${orphans}]; requirements with no step: [${missing}]" >&2
        exit 2
    fi
}

# converge_uv_and_node ALIAS UV_VERSION NODE_VERSION [APT_PACKAGE...]
converge_uv_and_node() {
    remote "$@" <<'REMOTE'
uv_version="$1"; node_version="$2"; shift 2
apt_install "$@"
mkdir -p "$HOME/.local/bin"
if [ "$(uv --version 2>/dev/null | cut -d' ' -f2)" != "$uv_version" ]; then
    curl -LsSf "https://astral.sh/uv/$uv_version/install.sh" | env UV_NO_MODIFY_PATH=1 sh
fi
uv python install 3.13
if [ "$("$HOME/.local/node/bin/node" --version 2>/dev/null)" != "$node_version" ]; then
    case "$(uname -m)" in
        x86_64) node_arch=x64 ;;
        aarch64) node_arch=arm64 ;;
        *) fail "nodejs.org ships no linux build this step installs for architecture $(uname -m) (x86_64 and aarch64 only)" ;;
    esac
    base="https://nodejs.org/dist/$node_version"
    tarball="node-$node_version-linux-$node_arch.tar.xz"
    scratch="$(mktemp -d)"
    trap 'rm -rf "$scratch"' EXIT
    curl -fsSL "$base/$tarball" -o "$scratch/$tarball"
    sums="$(curl -fsSL "$base/SHASUMS256.txt")"
    grep -- " $tarball\$" <<<"$sums" | (cd "$scratch" && sha256sum -c --quiet -)
    rm -rf "$HOME/.local/node"
    mkdir -p "$HOME/.local/node"
    tar -xJf "$scratch/$tarball" -C "$HOME/.local/node" --strip-components=1
fi
for tool in node npm npx; do
    ln -sfn "$HOME/.local/node/bin/$tool" "$HOME/.local/bin/$tool"
done
node --version >/dev/null || fail "node $node_version is installed but does not run"
say "uv $(uv --version | cut -d' ' -f2); node $(node --version); uv-managed CPython 3.13 at $(uv python find --managed-python 3.13)"
REMOTE
}

# converge_linger ALIAS [LOGIN]: keep LOGIN's processes (default: ALIAS's own) running after it logs out.
converge_linger() {
    remote "$1" "${2:-}" <<'REMOTE'
user="${1:-$(id -un)}"
if [ "$(loginctl show-user "$user" -p Linger --value 2>/dev/null)" != yes ]; then
    loginctl enable-linger "$user" 2>/dev/null || sudo_n loginctl enable-linger "$user"
fi
say "linger on for $user"
REMOTE
}
