#!/bin/sh
# Offline installer regression. All download requests resolve to local fixtures.
set -eu
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
export fixture HOME="$fixture/home" PATH="$fixture:$PATH" CTXBUS_VERSION=v1.2.3
name=ctxbus-v1.2.3-x86_64-unknown-linux-gnu
mkdir "$fixture/$name"
printf '#!/bin/sh\necho ctxbus 1.2.3\n' >"$fixture/$name/ctxbus"
cat >"$fixture/curl" <<'STUB'
#!/bin/sh
cp "$fixture/${8##*/}" "$7"
STUB
cat >"$fixture/uname" <<'STUB'
#!/bin/sh
case "$1" in -s) echo Linux ;; -m) echo x86_64 ;; esac
STUB
printf '#!/bin/sh\necho LibreSSL\n' >"$fixture/openssl"
chmod +x "$fixture/curl" "$fixture/uname" "$fixture/openssl"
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
# A supported verifier must still require the manifest despite the override.
printf '#!/bin/sh\necho OpenSSL 3.0.0\n' >"$fixture/openssl"
if sh install.sh 2>"$fixture/log"; then exit 1; fi
grep -F 'RELEASE_MANIFEST.json' "$fixture/log"
