#!/usr/bin/env sh
# Install AXON Rust (`axon`) on Linux (x86_64) or macOS (arm64 / x86_64)
# from GitHub Releases or a local archive with strict SHA-256 verification.
# POSIX sh compatible.

set -eu

VERSION="latest"
REPO="DongLiKVK/AXON"
INSTALL_DIR="${HOME}/.axon-rs/bin"
LOCAL_ARCHIVE=""
CHECKSUMS_FILE=""
MODIFY_PATH=0
NO_PATH_UPDATE=0

info() {
    printf '[axon-install] %s\n' "$1"
}

fail() {
    printf '[axon-install] ERROR: %s\n' "$1" >&2
    exit 1
}

usage() {
    cat <<'EOF'
Usage: install.sh [OPTIONS]

Install AXON Rust (`axon`) on Linux (x86_64) or macOS (arm64 / x86_64)
with strict SHA-256 verification and post-install self-check.

Options:
  --version <ver>        Release version or tag (default: latest)
  --repo <owner/repo>    GitHub repository (default: DongLiKVK/AXON)
  --install-dir <dir>    Target bin directory (default: ~/.axon-rs/bin)
  --local-archive <path> Offline mode: install from a local .tar.gz or .zip archive
  --checksums <path>     Explicit SHA256SUMS.txt path (defaults to sibling of --local-archive)
  --modify-path          Append install dir to shell profile (~/.profile, ~/.bashrc, or ~/.zshrc)
  --no-path-update       Never modify shell profile
  -h, --help             Show this help message and exit
EOF
}

while [ "$#" -gt 0 ]; do
    case "$1" in
        --version)
            [ "$#" -ge 2 ] || fail "--version requires a value"
            VERSION="$2"
            shift 2
            ;;
        --repo)
            [ "$#" -ge 2 ] || fail "--repo requires a value"
            REPO="$2"
            shift 2
            ;;
        --install-dir)
            [ "$#" -ge 2 ] || fail "--install-dir requires a value"
            INSTALL_DIR="$2"
            shift 2
            ;;
        --local-archive)
            [ "$#" -ge 2 ] || fail "--local-archive requires a value"
            LOCAL_ARCHIVE="$2"
            shift 2
            ;;
        --checksums)
            [ "$#" -ge 2 ] || fail "--checksums requires a value"
            CHECKSUMS_FILE="$2"
            shift 2
            ;;
        --modify-path)
            MODIFY_PATH=1
            shift
            ;;
        --no-path-update)
            NO_PATH_UPDATE=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            fail "Unknown option: $1 (use --help for usage)"
            ;;
    esac
done

download_file() {
    url="$1"
    dest="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL --retry 2 -H "User-Agent: axon-rs-installer" -o "$dest" "$url"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO "$dest" --header="User-Agent: axon-rs-installer" "$url"
    else
        fail "Neither curl nor wget is available. Install one or use --local-archive."
    fi
}

fetch_text() {
    url="$1"
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL -H "User-Agent: axon-rs-installer" "$url"
    elif command -v wget >/dev/null 2>&1; then
        wget -qO- --header="User-Agent: axon-rs-installer" "$url"
    else
        fail "Neither curl nor wget is available. Install one or use --local-archive."
    fi
}

validate_sha256_hex() {
    digest="$1"
    label="$2"
    [ -n "$digest" ] || fail "Empty SHA-256 digest (${label})"
    case "$digest" in
        *[!0-9a-f]*) fail "Invalid SHA-256 digest '${digest}' (${label})" ;;
    esac
    if [ "${#digest}" -ne 64 ]; then
        fail "Invalid SHA-256 digest length (${#digest}) for '${digest}' (${label})"
    fi
}

compute_sha256() {
    target="$1"
    if command -v sha256sum >/dev/null 2>&1; then
        digest="$(sha256sum "$target" | awk '{print tolower($1)}')"
    elif command -v shasum >/dev/null 2>&1; then
        digest="$(shasum -a 256 "$target" | awk '{print tolower($1)}')"
    elif command -v openssl >/dev/null 2>&1; then
        digest="$(openssl dgst -sha256 "$target" | awk '{print tolower($NF)}')"
    else
        fail "No SHA-256 tool found (requires sha256sum, shasum, or openssl)."
    fi
    validate_sha256_hex "$digest" "computed from ${target}"
    printf '%s\n' "$digest"
}

lookup_expected_sha256() {
    sums_file="$1"
    archive_leaf="$2"
    [ -f "$sums_file" ] || fail "SHA256 checksum file not found: $sums_file"
    found=""
    while IFS= read -r raw_line || [ -n "$raw_line" ]; do
        line="$(printf '%s' "$raw_line" | tr -d '\r')"
        case "$line" in
            ""|\#*) continue ;;
        esac
        # Strictly require 64 hex chars followed by whitespace and optional '*' before filename.
        entry="$(printf '%s\n' "$line" | sed -nE 's/^[0-9a-fA-F]{64}[[:space:]]+\*?(.+)$/\1/p')"
        [ -n "$entry" ] || continue
        hash="$(printf '%s\n' "$line" | awk '{print tolower($1)}')"
        case "$entry" in
            ./*) entry="${entry#./}" ;;
        esac
        entry_leaf="$(basename "$entry")"
        if [ "$entry_leaf" = "$archive_leaf" ]; then
            found="$hash"
            break
        fi
    done < "$sums_file"
    if [ -z "$found" ]; then
        fail "No SHA-256 entry matching '$archive_leaf' found in $sums_file"
    fi
    validate_sha256_hex "$found" "expected in ${sums_file}"
    printf '%s\n' "$found"
}

TMP_BASE="${TMPDIR:-/tmp}"
TMP_BASE="${TMP_BASE%/}"
[ -n "$TMP_BASE" ] || TMP_BASE="/"
TMP_DIR="$(mktemp -d "${TMP_BASE}/axon-install.XXXXXX")"
cleanup() {
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT INT TERM

ARCHIVE_PATH=""
SUMS_PATH=""
ARCHIVE_NAME=""

if [ -n "$LOCAL_ARCHIVE" ]; then
    [ -f "$LOCAL_ARCHIVE" ] || fail "Local archive not found: $LOCAL_ARCHIVE"
    ARCHIVE_PATH="$LOCAL_ARCHIVE"
    ARCHIVE_NAME="$(basename "$ARCHIVE_PATH")"
    if [ -n "$CHECKSUMS_FILE" ]; then
        SUMS_PATH="$CHECKSUMS_FILE"
    else
        SUMS_PATH="$(dirname "$ARCHIVE_PATH")/SHA256SUMS.txt"
    fi
    info "Offline mode: using archive $ARCHIVE_PATH"
else
    OS="${AXON_INSTALL_OS:-$(uname -s)}"
    ARCH="${AXON_INSTALL_ARCH:-$(uname -m)}"
    case "${OS}:${ARCH}" in
        Linux:x86_64|Linux:amd64)
            PLATFORM="linux-x86_64"
            ARCHIVE_EXT="tar.gz"
            ;;
        Darwin:arm64|Darwin:aarch64)
            PLATFORM="macos-aarch64"
            ARCHIVE_EXT="tar.gz"
            ;;
        Darwin:x86_64|Darwin:amd64)
            PLATFORM="macos-x86_64"
            ARCHIVE_EXT="tar.gz"
            ;;
        *)
            fail "Prebuilt release archives currently target Linux x86_64, macOS arm64/x86_64, and Windows x86_64 (detected ${OS}/${ARCH}). Build from source with 'cargo build --release --locked -p axon-cli' or pass --local-archive."
            ;;
    esac

    TAG="$VERSION"
    if [ "$TAG" = "latest" ]; then
        API_URL="https://api.github.com/repos/${REPO}/releases/latest"
        info "Resolving latest release from ${API_URL} ..."
        TAG="$(fetch_text "$API_URL" | grep '"tag_name"' | head -n 1 | sed -E 's/.*"tag_name"[[:space:]]*:[[:space:]]*"([^"]+)".*/\1/' || true)"
        [ -n "$TAG" ] || fail "Failed to resolve latest release tag_name from ${API_URL}"
    else
        case "$TAG" in
            v*) ;;
            *) TAG="v${TAG}" ;;
        esac
    fi

    ARCHIVE_NAME="axon-${TAG}-${PLATFORM}.${ARCHIVE_EXT}"
    BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"
    ARCHIVE_PATH="${TMP_DIR}/${ARCHIVE_NAME}"
    SUMS_PATH="${TMP_DIR}/SHA256SUMS.txt"

    info "Downloading ${BASE_URL}/${ARCHIVE_NAME} ..."
    download_file "${BASE_URL}/${ARCHIVE_NAME}" "$ARCHIVE_PATH"
    info "Downloading ${BASE_URL}/SHA256SUMS.txt ..."
    download_file "${BASE_URL}/SHA256SUMS.txt" "$SUMS_PATH"
fi

# Strict SHA-256 verification BEFORE extraction.
EXPECTED_HASH="$(lookup_expected_sha256 "$SUMS_PATH" "$ARCHIVE_NAME")"
ACTUAL_HASH="$(compute_sha256 "$ARCHIVE_PATH")"
if [ -z "$EXPECTED_HASH" ] || [ -z "$ACTUAL_HASH" ] || [ "$EXPECTED_HASH" != "$ACTUAL_HASH" ]; then
    fail "SHA-256 verification FAILED for ${ARCHIVE_NAME}! Expected ${EXPECTED_HASH}, got ${ACTUAL_HASH}. Aborting without modifying ${INSTALL_DIR}."
fi
info "SHA-256 verified OK: ${ACTUAL_HASH}"

EXTRACT_DIR="${TMP_DIR}/extract"
mkdir -p "$EXTRACT_DIR"
case "$ARCHIVE_NAME" in
    *.tar.gz|*.tgz)
        tar -xzf "$ARCHIVE_PATH" -C "$EXTRACT_DIR"
        ;;
    *.zip)
        command -v unzip >/dev/null 2>&1 || fail "unzip is required to extract .zip archives"
        unzip -q "$ARCHIVE_PATH" -d "$EXTRACT_DIR"
        ;;
    *)
        fail "Unsupported archive format: $ARCHIVE_NAME (expected .tar.gz or .zip)"
        ;;
esac

BIN_SRC="$(find "$EXTRACT_DIR" -type f \( -name "axon" -o -name "axon.exe" \) | head -n 1 || true)"
[ -n "$BIN_SRC" ] || fail "Archive did not contain an axon binary"
BIN_NAME="$(basename "$BIN_SRC")"
BIN_DIR="$(dirname "$BIN_SRC")"

mkdir -p "$INSTALL_DIR"
INSTALLED_BIN="${INSTALL_DIR}/${BIN_NAME}"
cp "$BIN_SRC" "$INSTALLED_BIN"
chmod 0755 "$INSTALLED_BIN"

for meta in LICENSE TRADEMARK.md CHANGELOG.md build-identity.json; do
    if [ -f "${BIN_DIR}/${meta}" ]; then
        cp "${BIN_DIR}/${meta}" "${INSTALL_DIR}/${meta}"
    fi
done
info "Installed ${BIN_NAME} to ${INSTALLED_BIN}"

# PATH guidance (modify shell profile only on explicit --modify-path).
case ":${PATH}:" in
    *":${INSTALL_DIR}:"*)
        info "${INSTALL_DIR} is already on PATH."
        ;;
    *)
        if [ "$MODIFY_PATH" -eq 1 ] && [ "$NO_PATH_UPDATE" -eq 0 ] && [ -z "$LOCAL_ARCHIVE" ]; then
            PROFILE="${HOME}/.profile"
            if [ -n "${SHELL:-}" ]; then
                case "$SHELL" in
                    */zsh) PROFILE="${HOME}/.zshrc" ;;
                    */bash) PROFILE="${HOME}/.bashrc" ;;
                esac
            fi
            LINE="export PATH=\"${INSTALL_DIR}:\$PATH\""
            if [ ! -f "$PROFILE" ] || ! grep -Fq "$INSTALL_DIR" "$PROFILE"; then
                printf '\n# Added by AXON Rust installer\n%s\n' "$LINE" >> "$PROFILE"
                info "Appended PATH entry to ${PROFILE}"
            fi
        else
            info "To add ${INSTALL_DIR} to PATH for this session, run:"
            info "  export PATH=\"${INSTALL_DIR}:\$PATH\""
        fi
        ;;
esac

info "Running self-check: ${INSTALLED_BIN} version --json"
VERSION_JSON="$("$INSTALLED_BIN" version --json)" || fail "Self-check 'axon version --json' failed"
info "$VERSION_JSON"

info "Running self-check: ${INSTALLED_BIN} doctor --json"
"$INSTALLED_BIN" doctor --json >/dev/null || fail "Self-check 'axon doctor --json' failed"
info "axon doctor --json exited 0"

info "AXON installation completed and verified."
