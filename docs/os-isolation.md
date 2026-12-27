# Separate the operator, peers and runner on Unix

A coding assistant that can run shell commands under the account holding T0 keys shares the operator's host-account trust. It can read keys, change configuration and invoke operator commands. Peer IDs, `--as-peer`, a cleared child environment and detached Git worktrees cannot prevent that. **Use separate OS accounts for strict isolation**, with one account per mutually untrusted assistant. Root, host administrators and the kernel remain trusted. See [Trust boundaries](security.md).

These examples use the default workspace `local` on one machine. Use the same development build on all accounts. The operator owns the hub. A lead assistant and a runner join it as network peers over loopback. Local IPC checks the Unix user ID, so do not share the hub socket or directory. For separate machines, substitute the hub's private LAN IP throughout and allow TCP and UDP on the chosen port only from intended hosts.

## 1. Create two standard accounts

Keep your existing trusted operator account separate. Install a reviewed `ctxbus` binary accessible to all three accounts in an administrator-controlled directory. Use a separate login shell for each account. Do not copy the operator's environment, SSH agent, CLI profiles, home directory or tmux session.

- **Linux** — On a system with `useradd`, run the following as a host administrator. Use fresh accounts with no sudo rights.

  ```sh
  sudo useradd --create-home --shell /bin/bash buslead
  sudo useradd --create-home --shell /bin/bash busworker
  sudo -iu buslead
  ```

  Run step 2 there, exit, then repeat with `sudo -iu busworker`. Check `id` and the host's sudo policy. Remove any administrative or privileged service access before proceeding.

- **macOS** — In System Settings → Users & Groups → Add User, authenticate as the administrator. Select **Standard**, create `buslead` with a unique password and repeat for `busworker`. Log in to each account separately and open Terminal. Check `id -Gn` and confirm neither belongs to `admin`. Do not grant Full Disk Access to the worker or assistant. Install Git for the worker before attempting Class B.

On either OS, check for inherited filesystem ACLs and writable shared tools. Do not grant access to container control sockets, operator-owned writable scripts or shared credential stores.

## 2. Establish private storage

Run this in each login, including the operator's, before starting ctxbus. Use fresh directories owned by the logged-in user. Stop if a path is a symlink, an unexpected mount or owned by another user.

```sh
umask 077
unset CTXBUS_PEER CTXBUS_JOIN_TOKEN CTXBUS_LEASE_TOKEN
export CTXBUS_HOME="$HOME/.ctxbus"
mkdir -p "$CTXBUS_HOME/local"
chmod 0700 "$CTXBUS_HOME" "$CTXBUS_HOME/local"
ls -ld "$CTXBUS_HOME" "$CTXBUS_HOME/local"
```

Repeat the environment settings in new sessions. Use 0700 for private directories and 0600 for private data files. Keep executable programs executable. On macOS, inspect extended ACLs with `ls -le`. On Linux, use `getfacl` if installed.

**Operator login only**, for a fresh workspace:

```sh
ctxbus init
chmod 0600 "$CTXBUS_HOME/local/T0.key"
mkdir -p "$HOME/ctxbus-private-backups"
chmod 0700 "$HOME/ctxbus-private-backups"
ctxbus start --no-console --lan 127.0.0.1:8788
```

Keep the entire operator workspace, including `T0.key`, `ca/`, `bus.db`, sidecars, archives and backups, inaccessible to both peers. Keep independent backup copies owner-only. Neither peer may hold T0 credentials or write anywhere in the operator workspace.

From each peer login, substitute the actual absolute operator paths and check that all access checks succeed. A missing file alone proves nothing. Confirm the paths exist from the operator login first.

```sh
# Replace this with the verified home path, e.g. /Users/operator on macOS.
OPERATOR_HOME=/home/operator
OPERATOR_WORKSPACE="$OPERATOR_HOME/.ctxbus/local"
OPERATOR_BACKUPS="$OPERATOR_HOME/ctxbus-private-backups"
test ! -x "$OPERATOR_WORKSPACE" && test ! -w "$OPERATOR_WORKSPACE" &&
  test ! -r "$OPERATOR_WORKSPACE/T0.key" &&
  test ! -x "$OPERATOR_BACKUPS" && test ! -w "$OPERATOR_BACKUPS" &&
  echo "Operator paths inaccessible"
```

## 3. Enroll each peer independently

In the operator login, run this once per peer. Deliver each token privately to its intended human through an authenticated channel. Do not put tokens in assistant chat, arguments or session logs.

```sh
ctxbus --operator token create --role peer --ttl 10m --room shared:general
```

In each peer login, use that account's own token at the hidden prompt. Join directly without initializing another hub. Record the assigned peer ID from the result. Set `PEER` in each shell to its own ID.

```sh
ctxbus join 127.0.0.1:8788 --room shared:general --token-stdin
PEER=$(cat "$CTXBUS_HOME/local/current")
chmod 0600 "$CTXBUS_HOME/local/$PEER.key" "$CTXBUS_HOME/local/$PEER.remote"
ctxbus --as-peer "$PEER" channels
```

Verify different IDs, the intended room and no local T0 key in either peer home. Exchange the verified IDs as `LEAD` and `WORKER`. A peer can run `ctxbus --as-peer "$PEER" mcp` under its own login. The worker's child can still access that worker's files and network. Restrict its account accordingly.

## 4. Exercise the runner

From the lead login, target the worker. Anyone authorized to read this shared topic can read the message. Use disposable content.

```sh
ctxbus --as-peer "$LEAD" submit --to general --peer "$WORKER" --mode runner --effect read-only "Echo this test"
```

From the worker login, preview and then process one item. The trust list names the sender. Review the reply from the lead login.

```sh
ctxbus --as-peer "$WORKER" runner --exec /bin/cat --trust-peer "$LEAD" --dry-run
ctxbus --as-peer "$WORKER" runner --exec /bin/cat --trust-peer "$LEAD" --once
```

For Class B, prepare a clean, independent clone owned by the worker outside `CTXBUS_HOME`. Use a trusted disposable repository with a tracked `review.txt`. Do not share the operator's checkout or its Git metadata. In the worker login create a small test program:

```sh
mkdir -p "$HOME/bin"
cat > "$HOME/bin/ctxbus-test-edit" <<'SCRIPT'
#!/bin/sh
set -eu
/bin/cat >/dev/null
test -f review.txt
printf '%s\n' 'Proposed review' >> review.txt
SCRIPT
chmod 0700 "$HOME/bin/ctxbus-test-edit"
git -C "$HOME/review-clone" status --porcelain
```

Expect empty status. Submit from the lead login:

```sh
ctxbus --as-peer "$LEAD" submit --to general --peer "$WORKER" --mode runner --effect staged-patch "Propose a review edit"
```

Run from the worker login:

```sh
ctxbus --as-peer "$WORKER" runner --exec "$HOME/bin/ctxbus-test-edit" --effect staged-patch --repo "$HOME/review-clone" --trust-peer "$LEAD" --once
```

The runner uses a detached worktree under its own `local/worktrees/`. It captures a binary-capable Git diff against the base commit, refuses patches over 1 MiB or changed by secret scrubbing, and reports excluded untracked names. The child receives the prompt on stdin. Add `--pass-env PATH` or `--pass-env HOME` only if a trusted tool requires it. A worktree shares Git metadata, and even a read-only job can modify files accessible to its OS account.

## 5. Keep decisions with the operator

**Class B has a local artifact boundary.** The hub records metadata. The runner retains `local/patches/SEQ-GENERATION.patch` and its sibling `.binding` file. The operator can inspect `ctxbus --operator patch list` and reject with `ctxbus --operator patch reject SEQ --reason "declined"`. Built-in `patch show` and `patch apply` require the recorded patch path to match the hub's local path. Apply also checks the local binding, completed generation, clean repository, base commit and exact digest. Two private homes on the same machine do **not** satisfy that path requirement.

For isolated accounts, transfer only the proposal through an authorized private channel into an operator-owned review directory. Treat it as untrusted. Compare its SHA-256 with the hub record using `sha256sum` on Linux or `shasum -a 256` on macOS. The operator alone should inspect the complete diff, verify the clean base in a separate trusted clone, run `git apply --check` and decide whether to apply manually. A manual application leaves ctxbus without an applied decision. Record it separately. If a built-in applied record is mandatory, stop here. Never bridge the homes with symlinks, edit bindings, share T0 or relax directory access.

**Class C stays on the hub.** A submission with `--effect external-approval` does not wake Direct or run through the runner. Only the operator should review the original request, compare its canonical payload digest with `ctxbus --operator approvals list`, then choose `ctxbus --operator approvals approve SEQ --digest DIGEST` or `ctxbus --operator approvals deny SEQ --reason "declined"`. Approval permits a manual claim. It does not execute an action or constrain what an independent shell can do.

To disconnect, run `ctxbus --as-peer "$PEER" thread leave` in that peer login. For a lost account, use `ctxbus --operator peer revoke PEER_ID` on the hub. Inspect and stop any remaining OS processes separately.
