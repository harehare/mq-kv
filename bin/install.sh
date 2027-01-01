#!/usr/bin/env bash
# Installs mq-kv from a release on GitHub, into ~/.local/bin.
#
#   curl -fsSL https://raw.githubusercontent.com/harehare/mq-kv/main/bin/install.sh | bash
#
# MQKV_VERSION takes a tag such as v0.1.0 in place of the latest release,
# and MQKV_BIN_DIR another directory.

set -euo pipefail

fail() {
    echo "mq-kv: $*" >&2
    exit 1
}

# All of it is in a function, so that a download cut short runs none of it.
main() {
    local repo="harehare/mq-kv"
    local bin_dir="${MQKV_BIN_DIR:-$HOME/.local/bin}"
    local os arch name base tmp expected actual
    local ext=""

    case "$(uname -s)" in
        Linux) os="unknown-linux-gnu" ;;
        Darwin) os="apple-darwin" ;;
        CYGWIN* | MINGW* | MSYS*)
            os="pc-windows-msvc"
            ext=".exe"
            ;;
        *) fail "no binary for $(uname -s): build it with cargo" ;;
    esac

    case "$(uname -m)" in
        x86_64 | amd64) arch="x86_64" ;;
        aarch64 | arm64) arch="aarch64" ;;
        *) fail "no binary for $(uname -m): build it with cargo" ;;
    esac

    # Not built against the C library where there is none of GNU's.
    if [[ "$os" == "unknown-linux-gnu" ]] && ! ldd --version 2>&1 | grep -qiE 'gnu|glibc'; then
        os="unknown-linux-musl"
    fi

    case "$os $arch" in
        "apple-darwin x86_64" | "pc-windows-msvc aarch64")
            fail "no binary for $arch-$os: build it with cargo"
            ;;
    esac

    name="mq-kv-$arch-$os$ext"

    if [[ -n "${MQKV_BASE_URL:-}" ]]; then
        base="$MQKV_BASE_URL"
    elif [[ -n "${MQKV_VERSION:-}" ]]; then
        base="https://github.com/$repo/releases/download/$MQKV_VERSION"
    else
        base="https://github.com/$repo/releases/latest/download"
    fi

    tmp="$(mktemp -d)"
    trap "rm -rf '$tmp'" EXIT

    echo "Downloading $name from $base" >&2
    curl -fsSL "$base/$name" -o "$tmp/$name" || fail "could not download $name"
    curl -fsSL "$base/checksums.txt" -o "$tmp/checksums.txt" || fail "could not download the checksums"

    expected="$(awk -v name="$name" '$2 == name || $2 == "*" name { print $1 }' "$tmp/checksums.txt")"
    [[ -n "$expected" ]] || fail "no checksum of $name"

    if command -v sha256sum >/dev/null; then
        actual="$(sha256sum "$tmp/$name" | cut -d ' ' -f 1)"
    else
        actual="$(shasum -a 256 "$tmp/$name" | cut -d ' ' -f 1)"
    fi

    [[ "$actual" == "$expected" ]] || fail "the checksum of $name does not match"

    mkdir -p "$bin_dir"
    chmod 755 "$tmp/$name"
    mv "$tmp/$name" "$bin_dir/mq-kv$ext"
    echo "Installed $bin_dir/mq-kv$ext" >&2

    case ":$PATH:" in
        *":$bin_dir:"*) ;;
        *) echo "Add $bin_dir to PATH to run it as mq-kv." >&2 ;;
    esac
}

main "$@"
