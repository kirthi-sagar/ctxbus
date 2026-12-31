#!/bin/sh
set -eu

fail() { printf 'ctxbus: %s\n' "$*" >&2; exit 1; }
download() { curl -qfsSL --proto '=https' --proto-redir '=https' -o "$2" "$1"; }

# Decode lowercase hex without relying on xxd or a scripting runtime.
unhex() {
    LC_ALL=C awk 'BEGIN { digits="0123456789abcdef" }
        { for(i=1;i<=length;i+=2)
            printf "%c", 16*(index(digits,substr($0,i,1))-1)+index(digits,substr($0,i+1,1))-1 }'
}

# Authenticate this script independently at a trusted commit before running.
bootstrap_policy() {
    capability=$(openssl version 2>/dev/null || :)
    case "$capability" in
        OpenSSL\ [3-9].*|OpenSSL\ [1-9][0-9]*.*) verify_signed=yes ;;
        *)
            [ "${CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP:-}" = 1 ] ||
                fail "OpenSSL 3+ required for Ed25519 verification. CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP=1 accepts unauthenticated checksums only."
            echo "WARNING: UNVERIFIED BOOTSTRAP. SHA256SUMS only, release signature unverified." >&2
            verify_signed=no ;;
    esac
}

verify_release() {
    [ "$verify_signed" = yes ] || return 0
    key=6f788a95f9e44558c7f98ac12b6c36a3982e8d75717393b2d2a90e1cab4ef63a
    printf '%s\n' "302a300506032b6570032100$key" | unhex > "$tmp/key.der"
    download "$base/download/$version/RELEASE_MANIFEST.json" "$tmp/json"
    download "$base/download/$version/RELEASE_MANIFEST.sig" "$tmp/sig"
    [ "$(wc -c < "$tmp/sig")" -eq 128 ] && LC_ALL=C grep -Eq '^[0-9a-f]{128}$' "$tmp/sig" || fail "Invalid signature encoding"
    unhex < "$tmp/sig" > "$tmp/signature"
    # The offline builder emits canonical JSON without a trailing newline.
    { printf 'ctxbus-release-manifest-v1\n'; cat "$tmp/json"; } > "$tmp/message"
    openssl pkeyutl -verify -rawin -pubin -keyform DER -inkey "$tmp/key.der" \
        -in "$tmp/message" -sigfile "$tmp/signature" >/dev/null || fail "Invalid release signature"
    size=$(wc -c < "$tmp/archive" | tr -d '[:space:]')
    grep -Fq "\"format_version\":1,\"key_id\":\"cc251d9424529763\",\"tag\":\"$version\"}" "$tmp/json" &&
    grep -Fq "{\"name\":\"$file\",\"sha256\":\"$expected\",\"size_bytes\":$size}" "$tmp/json" ||
        fail "Signed manifest does not match release or archive"
}

check_version() {
    output=$("$1" --version) || return 1
    [ "${output%"$cr"}" = "ctxbus ${version#v}" ]
}

main() {
    bootstrap_policy
    os=$(uname -s)
    arch=$(uname -m)
    case "$os/$arch" in
        Linux/x86_64) target=x86_64-unknown-linux-gnu ;;
        Darwin/arm64) target=aarch64-apple-darwin ;;
        *) fail "Unsupported target $os/$arch. Releases support Linux x86_64 and macOS arm64." ;;
    esac

    base=https://github.com/kirthi-sagar/ctxbus/releases
    tag=${CTXBUS_VERSION:-}
    case "$tag" in
        '') manifest=$base/latest/download/SHA256SUMS ;;
        *[!0-9A-Za-z._-]*) fail "Invalid CTXBUS_VERSION" ;;
        v[0-9]*) manifest=$base/download/$tag/SHA256SUMS ;;
        *) fail "Expected a release tag such as v0.11.0" ;;
    esac

    tmp=$(mktemp -d)
    stage=''
    trap 'rm -rf "$tmp"; if [ -n "$stage" ]; then rm -f "$stage"; fi' 0
    trap 'exit 1' HUP INT TERM
    download "$manifest" "$tmp/sums"
    # Pin the archive URL to the tag in this manifest even if latest changes.
    suffix="-$target.tar.gz"
    file=$(awk -v suffix="$suffix" 'NF == 2 && substr($2, length($2)-length(suffix)+1) == suffix {print $2}' "$tmp/sums")
    version=${file#ctxbus-}
    version=${version%"$suffix"}
    case "$version" in
        *[!0-9A-Za-z._-]*) fail "Invalid or duplicate archive for $target" ;;
        v[0-9]*) ;;
        *) fail "No release archive for $target" ;;
    esac
    [ "$file" = "ctxbus-${tag:-$version}$suffix" ] || fail "Unexpected archive name"
    expected=$(awk -v name="$file" '$2 == name {print $1}' "$tmp/sums")
    download "$base/download/$version/$file" "$tmp/archive"
    if command -v sha256sum >/dev/null 2>&1; then
        digest=$(sha256sum < "$tmp/archive")
    else
        digest=$(shasum -a 256 < "$tmp/archive")
    fi
    [ "${digest%% *}" = "$expected" ] || fail "SHA-256 mismatch for $file"

    verify_release

    bin=${HOME:?}/.local/bin
    mkdir -p "$bin"
    [ ! -d "$bin/ctxbus" ] || fail "$bin/ctxbus is a directory"
    stage=$(mktemp "$bin/.ctxbus.XXXXXXXX")
    tar -xOzf "$tmp/archive" "${file%.tar.gz}/ctxbus" > "$stage"
    [ -s "$stage" ] || fail "Missing executable"
    chmod 755 "$stage"
    cr=$(printf '\r')
    check_version "$stage" || fail "Cannot run ctxbus or version mismatch (expected ctxbus ${version#v}). Check architecture and Linux glibc (ldd --version), or build from source."
    # Keep a same-filesystem rollback link until the final path also passes.
    backup=$(mktemp -d "$bin/.ctxbus-backup.XXXXXXXX")
    if [ -e "$bin/ctxbus" ] || [ -L "$bin/ctxbus" ]; then
        ln "$bin/ctxbus" "$backup/old" || { rmdir "$backup"; fail "Cannot preserve existing executable"; }
    fi
    if ! mv -f "$stage" "$bin/ctxbus"; then
        rm -rf "$backup"
        fail "Cannot install ctxbus"
    fi
    stage=''
    if ! check_version "$bin/ctxbus"; then
        if [ -e "$backup/old" ] || [ -L "$backup/old" ]; then
            mv -f "$backup/old" "$bin/ctxbus" || fail "Restore the previous executable from $backup/old"
        else
            rm -f "$bin/ctxbus"
        fi
        rmdir "$backup"
        fail "Installed binary failed --version (expected ctxbus ${version#v})"
    fi
    rm -rf "$backup"
    printf 'Installed ctxbus %s at %s/ctxbus\n' "$version" "$bin"
    case ":${PATH}:" in
        *:"$bin":*) ;;
        *) printf '%s\n' 'Add this line to your shell profile and run it now: export PATH="$HOME/.local/bin:$PATH"' ;;
    esac
}
main
