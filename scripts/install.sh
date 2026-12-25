#!/usr/bin/env bash
# taskflow installer.
#
# Installs the `taskflow` CLI without requiring a system Python: when no
# Python >= 3.12 is available it bootstraps `uv`, lets uv fetch a managed
# Python 3.12 and installs taskflow as an isolated tool. Everything lands in
# the chosen prefix (default: ~/.local) and needs no sudo.
#
# Examples:
#   scripts/install.sh                          # the checkout this script is in
#   scripts/install.sh --version 0.3.0          # a pinned release
#   scripts/install.sh --from-source ../other    # another checkout (wheel build)
#   scripts/install.sh --prefix /opt/taskflow    # custom prefix
#   scripts/install.sh --system                 # opt in to sudo/system install
#   scripts/install.sh --dry-run                # print the plan, change nothing
#
# Environment:
#   NO_COLOR=1        disable colored output
#   TMPDIR=/path      where the downloaded uv installer is written
#
set -euo pipefail

PROG="install.sh"
PACKAGE="taskflow"
# The name "taskflow" on PyPI belongs to an unrelated OpenStack library, so
# releases are installed from this repository's tags instead.
REPO_URL="https://github.com/jymchng/taskflow"
MIN_PY_MAJOR=3
MIN_PY_MINOR=12
DEFAULT_PYTHON="3.12"
UV_INSTALL_URL="https://astral.sh/uv/install.sh"

# ---------------------------------------------------------------------------
# options
# ---------------------------------------------------------------------------
TASKFLOW_VERSION=""
FROM_SOURCE=""
PREFIX="${HOME}/.local"
PREFIX_SET=0
SYSTEM_INSTALL=0
DRY_RUN=0
NO_UV=0

# ---------------------------------------------------------------------------
# output helpers (colors only when stdout is a TTY)
# ---------------------------------------------------------------------------
if [ -t 1 ] && [ -z "${NO_COLOR:-}" ] && [ "${TERM:-dumb}" != "dumb" ]; then
    C_RESET=$'\033[0m'
    C_BOLD=$'\033[1m'
    C_BLUE=$'\033[34m'
    C_GREEN=$'\033[32m'
    C_YELLOW=$'\033[33m'
    C_RED=$'\033[31m'
else
    C_RESET=""
    C_BOLD=""
    C_BLUE=""
    C_GREEN=""
    C_YELLOW=""
    C_RED=""
fi

log() { printf '%s\n' "$*"; }
step() { printf '%s==>%s %s\n' "${C_BLUE}${C_BOLD}" "${C_RESET}" "$*"; }
ok() { printf '%s[ok]%s %s\n' "${C_GREEN}" "${C_RESET}" "$*"; }
warn() { printf '%swarning:%s %s\n' "${C_YELLOW}" "${C_RESET}" "$*" >&2; }
die() {
    printf '%serror:%s %s\n' "${C_RED}" "${C_RESET}" "$*" >&2
    exit 1
}

usage() {
    cat <<EOF
${PROG} - install the taskflow CLI

Usage:
  ${PROG} [options]

Options:
  --version <ver>     install this release from GitHub, e.g. 0.3.0
  --from-source <p>   install from this checkout (default: the one ${PROG} is in)
  --prefix <dir>      install prefix (default: ~/.local)
  --system            opt in to a system-wide install using sudo/root
  --dry-run           show what would happen without changing anything
  --no-uv             never bootstrap uv; fail if no Python >= ${MIN_PY_MAJOR}.${MIN_PY_MINOR}
  -h, --help          show this help and exit

The installer never needs root for the default install. If no Python
>= ${MIN_PY_MAJOR}.${MIN_PY_MINOR} is present it installs uv into
\$HOME/.local/bin, fetches a managed Python ${DEFAULT_PYTHON} and installs
taskflow as an isolated uv tool under <prefix>.

Examples:
  ${PROG}
  ${PROG} --version 0.3.0
  ${PROG} --from-source .
  ${PROG} --prefix "\$HOME/.taskflow"
  ${PROG} --system --prefix /usr/local
EOF
}

# ---------------------------------------------------------------------------
# argument parsing (manual, so GNU and BSD shells behave the same)
# ---------------------------------------------------------------------------
ORIGINAL_ARGS=("$@") # the loop consumes "$@"; --system passes these to sudo
while [ $# -gt 0 ]; do
    case "$1" in
        --version)
            [ $# -ge 2 ] || die "--version requires a value"
            TASKFLOW_VERSION="$2"
            shift 2
            ;;
        --version=*)
            TASKFLOW_VERSION="${1#*=}"
            shift
            ;;
        --from-source)
            [ $# -ge 2 ] || die "--from-source requires a path"
            FROM_SOURCE="$2"
            shift 2
            ;;
        --from-source=*)
            FROM_SOURCE="${1#*=}"
            shift
            ;;
        --prefix)
            [ $# -ge 2 ] || die "--prefix requires a directory"
            PREFIX="$2"
            PREFIX_SET=1
            shift 2
            ;;
        --prefix=*)
            PREFIX="${1#*=}"
            PREFIX_SET=1
            shift
            ;;
        --system)
            SYSTEM_INSTALL=1
            shift
            ;;
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --no-uv)
            NO_UV=1
            shift
            ;;
        -h | --help)
            usage
            exit 0
            ;;
        *)
            die "unknown option: $1 (try --help)"
            ;;
    esac
done

# Expand a leading ~ and drop a trailing slash.
TILDE='~'
if [ "$PREFIX" = "$TILDE" ]; then
    PREFIX="$HOME"
elif [ "${PREFIX:0:1}" = "$TILDE" ] && [ "${PREFIX:1:1}" = "/" ]; then
    PREFIX="$HOME/${PREFIX:2}"
fi
PREFIX="${PREFIX%/}"
[ -n "$PREFIX" ] || die "--prefix must not be empty"

if [ -n "$TASKFLOW_VERSION" ] && [ -n "$FROM_SOURCE" ]; then
    warn "--version is ignored when installing from source"
fi

if [ -z "$TASKFLOW_VERSION" ] && [ -z "$FROM_SOURCE" ]; then
    SCRIPT_PATH="${BASH_SOURCE[0]:-}" # empty when the script is piped into bash
    if [ -f "$SCRIPT_PATH" ] && [ -f "$(dirname "$SCRIPT_PATH")/../src/taskflow/__init__.py" ]; then
        FROM_SOURCE="$(dirname "$SCRIPT_PATH")/.."
    else
        die "nothing to install: ${PROG} is not in a taskflow checkout. Pass --version <ver> for a release or --from-source <path> for a checkout."
    fi
fi

if [ -n "$FROM_SOURCE" ]; then
    [ -e "$FROM_SOURCE" ] || die "--from-source path does not exist: $FROM_SOURCE"
    if [ -d "$FROM_SOURCE" ]; then
        FROM_SOURCE="$(cd "$FROM_SOURCE" && pwd)"
    else
        FROM_SOURCE="$(cd "$(dirname "$FROM_SOURCE")" && pwd)/$(basename "$FROM_SOURCE")"
    fi
fi

# ---------------------------------------------------------------------------
# --system: opt in to a root install (re-exec through sudo once)
# ---------------------------------------------------------------------------
if [ "$SYSTEM_INSTALL" -eq 1 ]; then
    if [ "$(id -u)" -ne 0 ]; then
        if [ "${TASKFLOW_INSTALLER_SYSTEM:-0}" = "1" ]; then
            die "--system could not obtain root privileges"
        fi
        if command -v sudo >/dev/null 2>&1; then
            step "Re-running with sudo for a system-wide install"
            exec sudo -E env "PATH=$PATH" TASKFLOW_INSTALLER_SYSTEM=1 "$0" "${ORIGINAL_ARGS[@]}"
        fi
        die "--system needs root or sudo; rerun as root or install sudo"
    fi
    if [ "$PREFIX_SET" -eq 0 ]; then
        PREFIX="/usr/local"
    fi
fi

# ---------------------------------------------------------------------------
# generic helpers
# ---------------------------------------------------------------------------
have() { command -v "$1" >/dev/null 2>&1; }

run() {
    if [ "$DRY_RUN" -eq 1 ]; then
        printf '    [dry-run] %s\n' "$*"
        return 0
    fi
    "$@"
}

sha256_of() {
    if have sha256sum; then
        sha256sum "$1" | awk '{print $1}'
    elif have shasum; then
        shasum -a 256 "$1" | awk '{print $1}'
    elif have openssl; then
        openssl dgst -sha256 "$1" | awk '{print $NF}'
    else
        printf '(no sha256 tool available)'
    fi
}

download() {
    # download <url> <output-file>
    local url="$1" out="$2"
    if have curl; then
        curl -fsSL --retry 3 --connect-timeout 15 "$url" -o "$out"
    elif have wget; then
        wget -q -O "$out" "$url"
    else
        die "need curl or wget to download $url"
    fi
}

# ---------------------------------------------------------------------------
# platform detection
# ---------------------------------------------------------------------------
OS_FAMILY=""
DISTRO_NAME=""
DISTRO_ID=""
DISTRO_LIKE=""
IS_WSL=0
ARCH=""

detect_platform() {
    local uname_s uname_m
    uname_s="$(uname -s)"
    uname_m="$(uname -m)"

    case "$uname_s" in
        Linux)
            OS_FAMILY="linux"
            if [ -n "${WSL_DISTRO_NAME:-}" ] || grep -qiE 'microsoft|wsl' /proc/version 2>/dev/null; then
                IS_WSL=1
            fi
            if [ -r /etc/os-release ]; then
                # shellcheck disable=SC1091
                . /etc/os-release
                DISTRO_ID="${ID:-}"
                DISTRO_LIKE="${ID_LIKE:-}"
                DISTRO_NAME="${PRETTY_NAME:-${NAME:-unknown Linux}}"
            else
                DISTRO_NAME="$(uname -s) (unknown distribution)"
            fi
            ;;
        Darwin)
            OS_FAMILY="macos"
            DISTRO_NAME="macOS $(sw_vers -productVersion 2>/dev/null || echo unknown)"
            ;;
        *)
            die "unsupported operating system: $uname_s. This installer supports Linux (including WSL) and macOS."
            ;;
    esac

    case "$uname_m" in
        x86_64 | amd64) ARCH="x86_64" ;;
        aarch64 | arm64) ARCH="arm64" ;;
        armv7l | armv6l) ARCH="armv7" ;;
        *) ARCH="$uname_m" ;;
    esac

    step "Detected platform"
    log "    OS:      $DISTRO_NAME"
    log "    Family:  $OS_FAMILY${DISTRO_ID:+ ($DISTRO_ID)}${DISTRO_LIKE:+ [like: $DISTRO_LIKE]}"
    log "    Arch:    $ARCH ($uname_m)"
    log "    WSL:     $([ "$IS_WSL" -eq 1 ] && echo yes || echo no)"
}

# ---------------------------------------------------------------------------
# Python detection
# ---------------------------------------------------------------------------
PYTHON=""

python_ok() {
    # python_ok <exe> -> 0 when it is Python >= 3.12
    local exe="$1"
    "$exe" -c "import sys; raise SystemExit(0 if sys.version_info >= (${MIN_PY_MAJOR}, ${MIN_PY_MINOR}) else 1)" >/dev/null 2>&1
}

find_python() {
    local candidate exe
    for candidate in python3 "python${MIN_PY_MAJOR}.${MIN_PY_MINOR}" python3.15 python3.14 python3.13; do
        if have "$candidate"; then
            exe="$(command -v "$candidate")"
            if python_ok "$exe"; then
                printf '%s\n' "$exe"
                return 0
            fi
        fi
    done
    return 1
}

# ---------------------------------------------------------------------------
# prefix checks
# ---------------------------------------------------------------------------
check_prefix() {
    if [ "$DRY_RUN" -eq 1 ]; then
        log "    (dry-run) would ensure $PREFIX/bin exists and is writable"
        return 0
    fi
    if ! mkdir -p "$PREFIX/bin" 2>/dev/null; then
        die "cannot create $PREFIX/bin (permission denied). Pick a writable --prefix such as \"$HOME/.local\", or rerun with --system for a system-wide install."
    fi
    if [ ! -w "$PREFIX/bin" ]; then
        die "$PREFIX/bin is not writable. Pick another --prefix or use --system."
    fi
}

# ---------------------------------------------------------------------------
# uv bootstrap
# ---------------------------------------------------------------------------
UV_BIN_DIR="${HOME}/.local/bin"

ensure_uv() {
    if have uv; then
        UV_BIN="$(command -v uv)"
        ok "uv already available: $("$UV_BIN" --version 2>/dev/null || echo uv)"
        return 0
    fi
    if [ "$NO_UV" -eq 1 ]; then
        die "--no-uv was given but uv is not installed"
    fi
    bootstrap_uv
}

bootstrap_uv() {
    local tmp installer first_line
    step "Bootstrapping uv into $UV_BIN_DIR (no sudo needed)"
    if ! have curl && ! have wget; then
        die "need curl or wget to download uv. Install one of them (for Debian/Ubuntu: apt-get install curl ca-certificates) and rerun."
    fi
    tmp="${TMPDIR:-/tmp}"
    installer="$(mktemp "$tmp/uv-install.XXXXXX.sh")"
    # shellcheck disable=SC2064
    trap "rm -f '$installer'" EXIT

    log "    Downloading $UV_INSTALL_URL"
    if ! download "$UV_INSTALL_URL" "$installer"; then
        die "could not download the uv installer from $UV_INSTALL_URL. Check your network connection or proxy settings and rerun."
    fi
    log "    Saved $(wc -c <"$installer" | tr -d ' ') bytes to $installer"
    log "    sha256: $(sha256_of "$installer")"
    log "    First lines:"
    sed -n '1,6p' "$installer" | sed 's/^/      /'

    # Refuse to execute something that does not look like the uv installer.
    first_line="$(head -n 1 "$installer")"
    if ! grep -qi 'uv' "$installer"; then
        die "the downloaded file does not mention uv; refusing to run it ($installer)"
    fi
    case "$first_line" in
        '#!'*sh*) : ;;
        *) die "the downloaded file is not a shell script; refusing to run it ($installer)" ;;
    esac
    if have sha256sum || have shasum; then
        log "    The uv installer verifies the checksum of the uv binary it downloads."
    else
        warn "no sha256 tool found; the uv installer cannot verify the uv binary checksum"
    fi

    if [ "$DRY_RUN" -eq 1 ]; then
        log "    [dry-run] UV_INSTALL_DIR=$UV_BIN_DIR sh $installer"
        UV_BIN="$UV_BIN_DIR/uv"
        return 0
    fi
    if ! UV_INSTALL_DIR="$UV_BIN_DIR" sh "$installer"; then
        die "the uv installer failed. Check your network connection or proxy settings and rerun."
    fi
    rm -f "$installer"
    trap - EXIT
    export PATH="$UV_BIN_DIR:$PATH"
    hash -r 2>/dev/null || true
    have uv || die "uv was installed but is not on PATH ($UV_BIN_DIR/uv missing)"
    UV_BIN="$(command -v uv)"
    ok "uv installed: $("$UV_BIN" --version)"
}

# ---------------------------------------------------------------------------
# what to install
# ---------------------------------------------------------------------------
requirement() {
    if [ -n "$FROM_SOURCE" ]; then
        printf '%s' "$FROM_SOURCE"
    else
        printf '%s' "$PACKAGE @ $REPO_URL/archive/refs/tags/v${TASKFLOW_VERSION#v}.tar.gz"
    fi
}

# ---------------------------------------------------------------------------
# interpreter selection
# ---------------------------------------------------------------------------
ensure_python() {
    local found
    if found="$(find_python)"; then
        PYTHON="$found"
        ok "Using system Python: $("$PYTHON" --version 2>&1) at $PYTHON"
        return 0
    fi

    if have python3; then
        warn "python3 is $("python3" --version 2>&1), but taskflow needs >= ${MIN_PY_MAJOR}.${MIN_PY_MINOR}"
    else
        log "    No python3 found."
    fi

    if [ "$NO_UV" -eq 1 ]; then
        die "no Python >= ${MIN_PY_MAJOR}.${MIN_PY_MINOR} found and --no-uv was given. Install Python ${DEFAULT_PYTHON}+ yourself, or rerun without --no-uv to let the installer fetch a managed interpreter."
    fi

    ensure_uv

    step "Installing a uv-managed Python ${DEFAULT_PYTHON} (no sudo needed)"
    if [ "$DRY_RUN" -eq 1 ]; then
        log "    [dry-run] uv python install ${DEFAULT_PYTHON}"
        PYTHON="python${DEFAULT_PYTHON}"
        return 0
    fi
    if ! "$UV_BIN" python install "$DEFAULT_PYTHON"; then
        die "uv could not install Python ${DEFAULT_PYTHON}. Check your network connection or proxy settings and rerun."
    fi
    PYTHON="$("$UV_BIN" python find --managed-python "$DEFAULT_PYTHON")" ||
        die "uv installed Python ${DEFAULT_PYTHON} but could not locate it"
    ok "Using uv-managed Python: $("$PYTHON" --version 2>&1) at $PYTHON"
}

# ---------------------------------------------------------------------------
# installation
# ---------------------------------------------------------------------------
INSTALL_METHOD=""

install_with_uv() {
    local -a args
    export UV_TOOL_BIN_DIR="$PREFIX/bin"
    export UV_TOOL_DIR="$PREFIX/share/uv/tools"

    args=(tool install --force --python "$PYTHON" "$(requirement)")

    step "Installing taskflow with uv into $PREFIX"
    log "    UV_TOOL_BIN_DIR=$UV_TOOL_BIN_DIR"
    log "    UV_TOOL_DIR=$UV_TOOL_DIR"
    log "    $UV_BIN ${args[*]}"
    if ! run "$UV_BIN" "${args[@]}"; then
        die "uv could not install taskflow. See the error above; common causes are no network access or a version that does not exist."
    fi
    INSTALL_METHOD="uv"
}

install_with_pip() {
    local venv="$PREFIX/share/taskflow/venv"
    local spec

    spec="$(requirement)"

    if ! "$PYTHON" -m pip --version >/dev/null 2>&1; then
        die "Python at $PYTHON has no pip. Install pip or rerun without --no-uv so uv can manage the environment."
    fi

    step "Installing taskflow into a dedicated venv at $venv"
    if [ -d "$venv" ] && [ ! -x "$venv/bin/python" ]; then
        die "$venv exists but is not a usable virtualenv; remove it and rerun"
    fi
    if [ ! -x "$venv/bin/python" ]; then
        run "$PYTHON" -m venv "$venv"
    fi
    if ! run "$venv/bin/python" -m pip install --upgrade "$spec"; then
        die "pip could not install taskflow. See the error above."
    fi
    run mkdir -p "$PREFIX/bin"
    run ln -sf "$venv/bin/taskflow" "$PREFIX/bin/taskflow"
    INSTALL_METHOD="pip"
}

install_taskflow() {
    check_prefix
    if [ "$NO_UV" -eq 1 ] && ! have uv; then
        install_with_pip
    else
        ensure_uv
        install_with_uv
    fi
}

# ---------------------------------------------------------------------------
# verification and closing hints
# ---------------------------------------------------------------------------
verify() {
    local exe="$PREFIX/bin/taskflow" out
    step "Verifying installation"
    if [ "$DRY_RUN" -eq 1 ]; then
        log "    [dry-run] $exe --version"
    else
        if [ ! -x "$exe" ]; then
            if have taskflow; then
                exe="$(command -v taskflow)"
            else
                die "installation finished but $PREFIX/bin/taskflow is missing"
            fi
        fi
        if ! out="$("$exe" --version 2>&1)"; then
            die "'$exe --version' failed: $out"
        fi
        ok "$out"
    fi

    log ""
    case ":${PATH}:" in
        *":$PREFIX/bin:"*)
            log "taskflow is already on your PATH."
            ;;
        *)
            log "Add taskflow to your PATH for this shell:"
            log "    export PATH=\"$PREFIX/bin:\$PATH\""
            log "Make it permanent by adding that line to ~/.bashrc or ~/.zshrc."
            ;;
    esac

    log ""
    log "Uninstall:"
    if [ "$INSTALL_METHOD" = "pip" ]; then
        log "    rm -rf \"$PREFIX/share/taskflow\" \"$PREFIX/bin/taskflow\""
    else
        log "    UV_TOOL_DIR=\"$PREFIX/share/uv/tools\" UV_TOOL_BIN_DIR=\"$PREFIX/bin\" uv tool uninstall $PACKAGE"
        log "    # or simply: rm -rf \"$PREFIX/share/uv/tools/$PACKAGE\" \"$PREFIX/bin/taskflow\""
    fi
}

# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
main() {
    detect_platform
    if [ "$DRY_RUN" -eq 1 ]; then
        step "Dry run: no changes will be made"
    fi
    ensure_python
    install_taskflow
    verify
    log ""
    if [ "$DRY_RUN" -eq 1 ]; then
        ok "Dry run complete; nothing was installed."
    else
        ok "taskflow is installed under $PREFIX"
    fi
}

main "$@"
