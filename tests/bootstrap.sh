#!/bin/sh
# Offline installer regression. All download requests resolve to local fixtures.
set -eu
umask 077
verifier=
for candidate in "$(command -v openssl || :)" /opt/homebrew/opt/openssl@3/bin/openssl /usr/local/opt/openssl@3/bin/openssl; do
    if [ -x "$candidate" ] && "$candidate" version | grep -Eq '^OpenSSL ([3-9]|[1-9][0-9]+)\.'; then
        verifier=$candidate
        break
    fi
done
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
export fixture HOME="$fixture/home" PATH="$fixture:$PATH" CTXBUS_VERSION=v1.2.3
target=x86_64-unknown-linux-gnu
if [ "$#" -gt 0 ]; then
    built=$("$1" --version)
    CTXBUS_VERSION="v${built#ctxbus }"
    case "$(uname -s)/$(uname -m)" in
        Darwin/arm64) target=aarch64-apple-darwin ;;
        Linux/x86_64) ;;
        *) exit 1 ;;
    esac
fi
name=ctxbus-$CTXBUS_VERSION-$target
mkdir "$fixture/$name"
if [ "$#" -gt 0 ]; then
    cp "$1" "$fixture/$name/ctxbus"
else
    printf '#!/bin/sh\necho ctxbus 1.2.3\n' >"$fixture/$name/ctxbus"
    printf '#!/bin/sh\ncase "$1" in -s) echo Linux ;; -m) echo x86_64 ;; esac\n' >"$fixture/uname"
    chmod +x "$fixture/uname"
fi
cat >"$fixture/curl" <<'STUB'
#!/bin/sh
cp "$fixture/${8##*/}" "$7"
STUB
printf '#!/bin/sh\necho LibreSSL\n' >"$fixture/openssl"
chmod +x "$fixture/curl" "$fixture/openssl"
(
    cd "$fixture"
    tar -czf "$name.tar.gz" "$name"
    shasum -a 256 "$name.tar.gz" > SHA256SUMS
)
unset CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP
if sh install.sh 2>"$fixture/log"; then exit 1; fi
grep -F 'OpenSSL 3+ required' "$fixture/log"
export CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP=1
sh install.sh 2>"$fixture/log"
grep -F 'UNVERIFIED BOOTSTRAP' "$fixture/log"
cmp "$fixture/$name/ctxbus" "$HOME/.local/bin/ctxbus"
if [ -z "$verifier" ]; then
    echo "Signed bootstrap tests require OpenSSL 3+ with Ed25519" >&2
    [ "${CTXBUS_REQUIRE_SIGNED_TEST:-0}" != 1 ] || exit 1
    exit 0
fi
# Keep the offline downloader on PATH and replace only the verifier shim.
mv "$fixture/openssl" "$fixture/openssl.stub"
ln -s "$verifier" "$fixture/openssl"
openssl version
hex() { od -An -v -tx1 | tr -d '[:space:]'; }
openssl genpkey -algorithm ED25519 -out "$fixture/test.pem"
openssl pkey -in "$fixture/test.pem" -pubout -outform DER -out "$fixture/pub.der"
tail -c 32 "$fixture/pub.der" > "$fixture/pub.raw"
pub=$(hex < "$fixture/pub.raw")
id=$(shasum -a 256 "$fixture/pub.raw" | cut -c1-16)
# Replace both halves of the pin without depending on any specific enrolled key.
sed -E -e "s/^    key=[0-9a-f]{64}$/    key=$pub/" \
    -e "/key_id/s/[0-9a-f]{16}/$id/" install.sh > "$fixture/install.sh"
# A supported verifier must still require the manifest despite the override.
if sh "$fixture/install.sh" 2>"$fixture/log"; then exit 1; fi
grep -F 'RELEASE_MANIFEST.json' "$fixture/log"
(
    cd "$fixture"
    file="$name.tar.gz"
    digest=$(cut -d ' ' -f1 SHA256SUMS)
    size=$(wc -c < "$file" | tr -d '[:space:]')
    printf '{"assets":[{"name":"%s","sha256":"%s","size_bytes":%s}],"commit_sha":"0000000000000000000000000000000000000000","created_at_utc":"2026-01-01T00:00:00Z","format_version":1,"key_id":"%s","tag":"%s"}' \
        "$file" "$digest" "$size" "$id" "$CTXBUS_VERSION" > RELEASE_MANIFEST.json
    { printf 'ctxbus-release-manifest-v1\n'; cat RELEASE_MANIFEST.json; } > message
    openssl pkeyutl -sign -rawin -inkey test.pem -in message -out signature
    hex < signature > RELEASE_MANIFEST.sig
)
unset CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP
export HOME="$fixture/signed"
installed="$HOME/.local/bin/ctxbus"
sh "$fixture/install.sh"
test "$("$installed" --version)" = "ctxbus ${CTXBUS_VERSION#v}"
cmp "$installed" "$fixture/$name/ctxbus"
export CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP=1
refuse() {
    if sh "$fixture/install.sh" >"$fixture/log" 2>&1; then
        echo "Unexpected signed installation success, expected $1" >&2
        exit 1
    fi
    grep -F "$1" "$fixture/log"
    cmp "$installed" "$fixture/$name/ctxbus"
}
sig="$fixture/RELEASE_MANIFEST.sig"
cp "$sig" "$sig.good"
printf '%0128d' 0 > "$sig"
refuse 'Invalid release signature'
mv "$sig.good" "$sig"
printf 'tamper' >> "$fixture/$name.tar.gz"
refuse 'SHA-256 mismatch'
# Even a matching replacement checksum cannot override the signed asset.
(cd "$fixture" && shasum -a 256 "$name.tar.gz" > SHA256SUMS)
refuse 'Signed manifest does not match release or archive'
