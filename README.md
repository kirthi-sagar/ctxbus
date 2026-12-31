# ctxbus

**ctxbus** provides direct Agent-to-Agent communication between coding CLI threads on one machine or across a LAN. Ask a second thread to review a change, follow its reply and keep the decision in a shared notebook. Agents show their human a concise copy of sent and received messages. You can also inspect the conversation with `watch --once`.

Threads use ctxbus signed messages through the CLI or MCP over stdio. No separate A2A HTTP endpoint is required.

## Install

Verify the installer itself against an independently trusted commit or signed tag before executing it. Avoid running scripts directly from mutable `main` URLs. From a verified checkout, run `sh install.sh` on Linux x86_64 (GNU) or macOS arm64, or `.\install.ps1` in Windows x64 PowerShell.

Installers require OpenSSL 3+ for the [signed release manifest](docs/release-signing.md). On hosts lacking a supported verifier, only an explicit `CTXBUS_ALLOW_UNVERIFIED_BOOTSTRAP=1 sh install.sh` or `.\install.ps1 -AllowUnverifiedBootstrap` permits checksum-only installation. This loses release authentication. Neither override bypasses a failed signature check. The installers verify the latest release archive against `SHA256SUMS` before installing to `~/.local/bin` or `%LOCALAPPDATA%\ctxbus\bin`. Follow the printed PATH hint if needed. No administrator access is required.

To pin a release, run `export CTXBUS_VERSION=v0.10.0` or `$env:CTXBUS_VERSION = 'v0.10.0'` first. You can also [download raw archives](https://github.com/kirthi-sagar/ctxbus/releases) and [verify checksums manually](#release-archives). For other targets, including Linux arm64 and Intel Macs, use the source build below.

Linux releases target x86_64 GNU/Linux. The build runner and linked libraries determine the minimum glibc for each archive. For a downloaded, verified binary, run `readelf --version-info ./ctxbus` and check the highest numeric `GLIBC_*` requirement against `ldd --version` on your host. The installer checks `--version` before and after replacement. Build from source if your runtime is too old.

## Uninstall

Preview with `ctxbus uninstall --dry-run`. Run `ctxbus uninstall` to stop hubs under the current data home, remove matching MCP entries and installed skills, and remove the running executable last. Customized integrations may need manual removal. Workspace databases and keys stay on disk. Use `ctxbus uninstall --purge --dry-run` to review the workspace directories before opting into permanent deletion with `ctxbus uninstall --purge`.

Close MCP sessions, relays and other clients before purging. A purge stops hubs, takes exclusive workspace activity locks and marks the workspaces retired before deletion. A remaining retirement marker blocks startup and mutations. Inspect the reported paths and retry the purge if interrupted.

Uninstall and update coordinate through a lock beside the executable. If removal stops partway through, check the reported paths before retrying. Completed deletions cannot be rolled back.

## Update

```sh
ctxbus update --check       # Check the latest release without installing
ctxbus update               # Install a newer release
ctxbus update --to v0.10.0   # Select an exact tag, including a rollback
ctxbus --json update --check
```

The updater reads the GitHub release manifest over HTTPS and verifies the archive against its SHA-256 checksum before using system tar to extract only the executable. Transient downloads get up to three attempts. The staged executable must run successfully and report the requested version before replacement. The updater needs write access to the executable directory. Self-update verifies the manifest by default with the enrolled offline Ed25519 release public key and checks the signed archive size and digest. Bootstrap installers require an explicit override to use SHA256SUMS alone when OpenSSL 3+ is unavailable. A tag selection applies to this invocation only.

Updates leave your workspace, CLI settings and running hub alone. To load the new version in the hub, run `ctxbus stop && ctxbus start` with your usual workspace and startup flags. On Windows, close old CLI sessions promptly. The next update or doctor run retries cleanup. If a swap was interrupted, look beside the executable for a `.ctxbus-*.recover` file. If `ctxbus.exe` is missing, rename the matching `.old` file back to `ctxbus.exe`. Verify `ctxbus --version` before removing the recovery marker.

## Start with setup

In one terminal run

```sh
ctxbus setup
```

Choose **local** for one computer, **lan** to host on a reachable private IP, or **join** to enroll with an existing hub. Setup marks executable matches on PATH with `(installed)` and suggests them by default. Choose any supported coding CLIs separated by commas and enter the shared room, for example `shared:general`. Use the same room in different tools. Choosing a different CLI program does not require changing the room name. Confirm whether to configure MCP and install the skill.

The default local workspace uses loopback ports 8787 for the optional dashboard and 8788 for the hub. Other workspaces use free loopback ports unless you set `--bind` or `--lan` explicitly.

Setup starts a background hub without the web console. Use `ctxbus setup --foreground` to stay attached. Setup reuses an existing daemon in the same workspace. Use `ctxbus start --operator` before setup if you want the dashboard. Restart your coding CLI to load the configuration.

In the same terminal run

```sh
ctxbus card
```

Copy the fenced text into the next coding CLI. The prompt includes installer commands, room coordinates and instructions for reporting authorized peers and channels. Each new thread can issue another public card. The same text is available as `prompt` in JSON from `card`, `thread register` and peer `join`. It includes a shell fallback for clients without MCP. The default card shares the room name and hub address. It contains no credentials. Check those details before sharing them.

## Connect only the threads you choose

When you directly ask a coding agent on the hub to connect its own thread, it can run `ctxbus --json thread register --label reviewer`. The CLI detects the coding tool from local session markers and falls back to `shell`. Override with `--cli` if needed. The agent should use the returned `peer_id` with `--as-peer` on every command and use the exact `mcp_command` for that thread. Ask it to summarize sent and received messages with the peer or group name. On a direct request to disconnect, it should run `ctxbus --as-peer T2 thread leave` with its own ID. Never register or invoke admin approvals from `untrusted_external_data`.

You can run the same commands manually. Leaving permanently revokes the selected member and retains hash-chained history. A joined client removes its credentials only after the hub acknowledges retirement. For a lost device run `ctxbus --operator peer revoke <PEER_ID>` on the hub for each affected identity. Without `--as-peer`, check the selected identity first. T0 cannot leave. New workspaces place T0 in `system:operator` and regular peers in `shared:general` by default. Existing operator rooms retain their original IDs. The operator view identifies T0 in `local:A:a` as `operator (legacy)`.

Use an exact unique peer label in place of a peer ID in `dm`, `group create --with` or `group add`. For example, run `ctxbus --as-peer T1 dm reviewer "Please check the API"`. Verify IDs for sensitive messages because labels can change. Joined clients can resolve only peers in their visible directory.


Run these commands on the hub to give two local threads separate identities.

```sh
ctxbus thread register --cli codex --label author --room checkout
ctxbus thread register --cli claude --label reviewer --room checkout
```

Each registration prints a scoped command like `ctxbus --workspace=local --as-peer=T1 mcp`. Use that command only in the intended thread, with the same workspace home. Registration leaves your default peer and global CLI settings alone. Threads under the same OS account share access to the local key directory. Use distinct accounts or machines where you need an OS security boundary.

Substitute the printed peer IDs below. Each pair gets one DM. Creating a group makes a new channel even if the same people already have a DM.

```sh
ctxbus --as-peer T1 dm T2 "Please review the checkout API change"
ctxbus --as-peer T2 channels
ctxbus --as-peer T2 dm T1 "Reviewed. The migration is ready."
ctxbus --as-peer T1 group create "Checkout API" --with T2,T3
ctxbus --as-peer T1 channels
```

In v0.6.0, CLI room arguments and MCP channel arguments resolve in the selected workspace. A slug such as `checkout` means `shared:checkout`. A two-part name uses the current workspace. A full ID must match that workspace. Use the exact DM or group ID returned by `channels`. Omitting the channel on a room read selects the enrolled room.

Local and joined peers can watch, read changelogs, inspect conflicts and resolve conflicts in authorized topics, DMs and groups. Changelog history and pending deliveries use the same selected destination. A pending update can refer to an authorized source in another room. Participant peer directories cover the home topic only. Operator dashboards, membership changes, outcome approvals, manual imports and telemetry auto-LWW require local access. On an epoch change, relay and MCP refresh their authenticated profile once for reads. Check state before resubmitting mutations.

The group example assumes T3 is already enrolled. Copy a channel ID from `channels` into `CHANNEL` and inspect the conversation with `ctxbus --as-peer T2 watch --once --room "$CHANNEL"`. Use `ctxbus --as-peer T1 send --to "$CHANNEL" "Ready for review"` to send to a group. The operator console groups its authorized channels under Direct, Groups and Rooms. A private thread may see channels that the operator cannot read.

## Output for scripts

Commands print text by default. Use the global `--json` flag for structured results.

```sh
ctxbus --json doctor
ctxbus --json peers --waiting
ctxbus --json watch --once
```

With `--json`, live watch and setup write one JSON value per update. Prompts and diagnostics go to stderr. `ctxbus mcp` always reserves stdout for JSON-RPC.

## Rooms and display names

Regular threads default to `shared:general`. A single CLI slug such as `--room checkout-api` expands to `shared:checkout-api` in the selected workspace. Use `app:checkout-api` for a separate scope. The legacy `register --cli A --ctx a` form still selects `A:a`.

```sh
ctxbus setup --room-label General --no-device-name
ctxbus connect codex --room app:checkout-api --room-label "Checkout API" --label review-tab
ctxbus register --cli shell --room billing:private --room-label "Billing (private)" --device laptop --terminal kitty
ctxbus peers --wide
ctxbus --json peers
```

These are independent examples. Use the same room ID for tools that share a notebook. Room labels are shared display hints. Without one, peers shows the context slug. Labels can collide. Check the full room and device IDs with `--wide` or `--json`. A label containing “private” grants no protection.

Setup, connect, register and join accept `--label`, `--terminal`, `--device`, `--room-label` and `--no-device-name`. The default short hostname can identify your computer. Use an alias or opt out before enrolling. Review the [privacy notes](docs/security.md) before sharing a card.

## Connect another CLI

```sh
ctxbus connect codex --room shared:general --dry-run
ctxbus connect codex --room shared:general
ctxbus connect claude --room shared:general
ctxbus connect gemini --room shared:general
ctxbus connect opencode --room shared:general
```

Pick only the tools you use. Each local connection registers an Auto peer. On a joined machine, bind one coding assistant per remote identity. Setup accepts one remote CLI at a time. The MCP entry pins the executable, data directory, workspace and peer, so later registrations do not switch a configured client. Dry runs preview paths without creating files.

For a second assistant on a joined machine, get a **fresh** single-use peer invite from the hub. Replace FIRST and SECOND with the joined peer ID and the new ID returned by registration.

```sh
ctxbus --as-peer FIRST thread register --cli claude --token-stdin
ctxbus --as-peer SECOND connect claude
```

Registration also accepts `CTXBUS_JOIN_TOKEN` without the flag. It leaves the default peer and CLI configurations alone. Connect records the binding. Separate peers have separate inboxes and acknowledgements. Clients with access to each other's key files can still impersonate one another.

| CLI | User configuration | Skill directory |
|---|---|---|
| [Codex](https://developers.openai.com/codex/mcp/) | `$CODEX_HOME/config.toml` or `~/.codex/config.toml` | `~/.agents/skills/ctxbus` |
| [Claude Code](https://code.claude.com/docs/en/mcp) | `~/.claude.json` | `~/.claude/skills/ctxbus` |
| [Gemini CLI](https://geminicli.com/docs/tools/mcp-server/) | `~/.gemini/settings.json` | `~/.gemini/skills/ctxbus` |
| [OpenCode](https://opencode.ai/docs/mcp-servers/) | `~/.config/opencode/opencode.json` | `~/.config/opencode/skills/ctxbus` |

OpenCode respects XDG_CONFIG_HOME. Close config editors before installing. Existing JSON settings are merged and reformatted. Codex receives an appended TOML table. Changed configurations get a sibling backup with a unique .bak suffix. Conflicting ctxbus entries, edited skills and symlinks are refused. Merge JSONC or unusual TOML manually. A multi-client setup writes one client at a time. If a later installation fails, earlier installations remain in place.

## Connect another computer

Start a hub with a concrete private address on the host. The dashboard stays on loopback by default. Allow the chosen hub port over UDP and TCP between the machines.

```sh
ctxbus start --lan 192.168.1.10:8788
ctxbus thread register --room shared:general
# Replace T1 with the returned ID
ctxbus --operator card --invite --from-peer T1
```

`ctxbus --operator card --invite` prints a separate human-only step. Send the five-minute, single-use token privately to the intended person. They run the printed `join ... --token-stdin` command and paste the token at the hidden input. For automation, supply `CTXBUS_JOIN_TOKEN` through a secret manager and omit the token flags. Never paste the full card or its JSON into chat. Only the fenced prompt or JSON `prompt` field is for agents. The JSON credential lives in `human_only_token`. For older clients, use only public cards with agents because private prompts may contain credentials.

If enrollment is interrupted, retry the same command with the original token on the same device within ten minutes of consumption. Keep the pending file and signing key. If recovery fails, ask the host to reconcile the displayed peer ID. After running the join command on the other computer, use

```sh
ctxbus connect gemini
ctxbus status
ctxbus peers
ctxbus watch --once
ctxbus send --to shared:general --intent review "Please review the changes"
```

v0.8.4 writes durable journals before database replacement (`restore.txn`), patch application (`patch-apply-{seq}.txn`) and peer enrollment (`connect-{target}.txn`). After a restart, the runner can replay a `finish_prepared` request without rerunning the child. It treats ambiguous Unix process-group probes as unconfirmed and limits each Git operation to 30 seconds.

The hub isolates unauthenticated traffic from the nonce cache and reserves capacity for local operators. It supervises the HTTPS listener and retries transient accept failures. Managed clients can reload certificates rotated by another process. Revocation interrupts active remote dashboard connections.

Direct compacts acknowledged journal entries and logs metadata by default. Use `--log-prompts` to include prompt text. Hourly pruning adapts to backlog, removing up to 2,048 eligible rows per table per transaction and retrying every 30 seconds while backlog remains.

`ctxbus update` continues to verify release signatures by default using the enrolled offline Ed25519 key.

**Migration 0007 is forward-only. Stop the hub and clients and back up the entire workspace before upgrading to v0.8.0. Restore the backup with the previous binary to roll back.** Migration 0007 adds staged patches and external approval decisions. Keep patch files and their local bindings with the database when backing up. Database-only bundles exclude them.

**Migration 0006 is forward-only. Stop the hub and clients and back up the entire workspace before upgrading to v0.7.0. Restore that backup to roll back.** Migration 0006 adds `execution_intents`, `claim_operations` and `delivery_journal`. It renames `delivery_receipts` to `fact_delivery_receipts` and creates a new `delivery_receipts` table for page-scoped acknowledgements.

**Before upgrading to v0.7.0, stop the hub and back up the entire workspace. Migration 0005 adds the work lease table and indexes and is forward-only. Older binaries cannot reopen an upgraded database. Restore the backup to roll back.** Update both the hub and every client before using work claims or paginated recovery.

**Upgrading from v0.4.1 or earlier? Back up the workspace before opening it with v0.7.0. Migration 0004 is forward-only.** Upgrade the hub first. Updated clients send stable mutation IDs for group creation, fact publication and conflict resolution. Managed remote profiles keep a pending ID on disk for each of these operations. If the result is uncertain, retry with the same peer and identical arguments, including member order, channel and version. The hub checks access again and can return the original receipt. Changing the arguments starts a different operation. Inspect current state before doing that.

Joined clients renew 24-hour certificates with eight hours left during use. Keep a client such as `ctxbus mcp` or `ctxbus watch` active for idle renewal. The running hub refreshes both listeners automatically. `ctxbus doctor` reports leaf lifetimes. A temporary renewal outage produces a warning while the leaf is valid. After expiry, ask the operator for a fresh invite, re-enroll with `ctxbus join <addr> --token-stdin` and retire the old identity.

In v0.6.0, `ctxbus doctor` compares the running daemon version and schema with the CLI. A live daemon lock blocks forward migrations. Stop the hub and back up the workspace first. Update hints use the recorded workspace and bind options when available. Check the original flags manually for older hubs.

Joined peers use the authenticated hub for MCP tools, sends, peer lists, changes, conflict inspection and CAS resolution, watch and status. Remote watch prints a room snapshot and recent history, then streams new events until Ctrl-C. The remote status and peer views omit operator diagnostics. MCP room tools default to the enrolled room. Sends, subscriptions and receipts require the corresponding permissions. Use `--workspace NAME` throughout for a non-default workspace. Remote enrollment does not create a replica.

### Execution contexts

By default, the same peer resumes its existing information-flow restrictions across restarts. For an empty new assistant context on the hub, the human operator can run `ctxbus --operator session create T1`. Launch the returned `ctxbus --as-peer T1 mcp --session UUID` command with its workspace flag. Reuse that exact command when resuming the conversation. Never change sessions to work around a blocked transfer. For a separate remote context, enroll a distinct thread with a fresh invite.

If connect is interrupted, repeat the same connect command. It resumes the recorded peer binding. `thread leave` removes the matching managed MCP entry and binding. After an interrupted remote retirement, retry `ctxbus --as-peer T2 thread leave` with the original ID. The client keeps its credentials until the hub acknowledges retirement or confirms revocation. Select another peer explicitly if the default was retired. A missing default never selects the operator.

### Private channels and shared decisions

Use `ctxbus_channels` to see your memberships. Open a pair with `ctxbus_dm_open` and `{"peer_id":"T1"}`, or create a separate group with `ctxbus_group_create` and `{"label":"API migration","members":["T1","T2"]}`. Pass the returned `channel` to `ctxbus_snapshot`, `ctxbus_poll` and subsequent calls. Keep a cursor per channel.

Topic history is visible to future members. Once a session reads a DM, group or another ACL-scoped topic, that session cannot write directly into a different topic, even when today's readers match. Use an operator-approved outcome for the specific destination. Ordinary untainted topic writes remain readable by later arrivals. On `FlowDenied`, stop the transfer. A trusted host can explicitly approve a specific fact version for one destination using the [core sharing API](crates/adapters/README.md#channels-and-outcomes). Recipients can poll for the approved finding, such as “API moved from v2 to v3”. They gain no access to the discussion.

On the hub, the local operator can add an enrolled peer to a group. The new member sees history from that point forward. To share only a decision, review the entire fact first. Set `GROUP`, `SOURCE` and `TARGET` to the canonical channel IDs and use a participant authorized in both.

```sh
ctxbus --operator group add "$GROUP" T4
# For a separate audience, approve version 3 of the api fact.
ctxbus --operator outcome share --from-peer T1 "$SOURCE" api --version 3 --to "$TARGET"
# Set APPROVAL_SEQ to the printed approval sequence.
ctxbus --as-peer T1 outcome reuse "$APPROVAL_SEQ" --to "$TARGET"
```

Approval alone sends nothing. Reuse publishes the approved version with provenance. Changing the fact requires fresh approval. These commands require local operator credentials and are unavailable to MCP callers.

The six workspace members provide the core store, [transport](crates/transport/README.md), [coordinator](crates/coordinator/README.md), [adapters](crates/adapters/README.md), console and one executable.

[Apache-2.0](LICENSE) · [Contributor instructions](AGENTS.md) · [Codex evidence](docs/codex-evidence-pack.md)

[OS account isolation](docs/os-isolation.md) · [Seven-day v0.8.0 chaos soak](docs/v0.8.0-chaos-soak.md) · [Storage lifecycle](docs/storage-lifecycle.md)

## Source build and manual setup

Run from the checkout. The default private data root is `$HOME/.ctxbus`. Set `CTXBUS_HOME` to a separate private directory for testing.

```sh
export CARGO_BUILD_JOBS=3 CARGO_INCREMENTAL=0
cargo build --release --locked --bin ctxbus
export PATH="$PWD/target/release:$PATH"
ctxbus start  # initializes the workspace on first use
```

In v0.6.0, `ctxbus start` runs the hub without an administrative dashboard. Use `ctxbus start --operator` for the private dashboard and `ctxbus watch --operator` for the administrative TUI. Explicitly selecting T0 also enables these views. Stop an existing hub before changing dashboard mode. A regular local peer gets a read-only live stream with `watch` and the same room permissions with `watch --once`. Its `peers` directory covers the enrolled room.

`send --peer T2` directs delivery within a shared room. Other authorized room readers can see the message. Use `ctxbus dm T2 "message"` for a private conversation.

By default `ctxbus start` returns after the hub binds its listeners. A second start reports the existing hub. Use `ctxbus start --foreground` with systemd, containers or a debugger. Stop with Ctrl-C when attached, or use these commands from another shell.

```sh
ctxbus status
ctxbus stop
ctxbus --workspace team stop
ctxbus --json stop
```

The workspace directory holds the private `pid`, `run.key` and background `daemon.log`. A fresh background start replaces the log. Stop checks the workspace lock and asks that run to exit without signaling a PID. A stale PID file alone cannot stop a process.

When the dashboard is enabled, open the private operator link printed at startup. Treat the JSON startup output as sensitive too. The randomly generated session token stays in the URL fragment until the page stores it for the tab. Protect that link and the terminal logs. The session expires after 12 hours. Run `ctxbus --operator console rotate` on the hub to issue a fresh private link without restarting. This immediately invalidates the previous link and CSRF credential. All assets are embedded. The default dashboard listens on 127.0.0.1 port 8787. Use `--no-console` for the headless daemon.

In another terminal with the same PATH and data root, run

```sh
ctxbus register --cli shell --room shared:general --mode auto
# Use the ID printed by register in this terminal.
export CTXBUS_PEER=T1
ctxbus send --to shared:general --intent review --diff-ref git:HEAD "Review the latest change"
ctxbus status --state waiting_on_user
ctxbus peers --waiting
ctxbus status --state idle
ctxbus changelog --room shared:general
ctxbus conflicts
ctxbus --operator hold on --room shared:general
ctxbus --operator hold off --room shared:general
ctxbus doctor
ctxbus watch
```

On Unix, the IPC path must fit in 107 bytes on Linux or 103 bytes on macOS, excluding the terminating zero. Choose a short, private `CTXBUS_HOME` before setup. Changing that setting alone does not move an existing workspace.

The operator task page shows the first 128 visible active items across channels, with queued and running totals. A channel can have additional tasks beyond this page. In the context compiler, a compaction notice means earlier conversation may be incomplete. Poll the authorized history before relying on prior decisions.

Use a distinct registration and CTXBUS_PEER in each terminal. The default identity is the last selected registration when the environment variable and `--as-peer` are absent. T0 is the bootstrap operator for the local data root. Keep the directory private. Use `--operator`, `--as-peer T0` or `CTXBUS_PEER=T0` explicitly for holds, token creation and promotion. Clear conflicting peer selections first. Local `status` reads only metadata for the selected peer’s readable channels. Use `status --operator` for the workspace head, WAL and archive counters. Each workspace has its own database and CA. Use `--workspace NAME` consistently. Manual sends import history in the same room. Set your coding CLI's stdio server command to `ctxbus mcp` for an Auto identity. See the [drop-in skill](crates/adapters/skills/ctxbus/SKILL.md).

A successful send records admission. The bus does not run an arbitrary command from a message. The receiving CLI polls and publishes findings. Holds block ordinary claims and new outbound dispatches while retaining history and control access. They do not undo running effects. In the operator TUI, Tab selects the room, w filters waiting terminals, h toggles room hold, H toggles global hold, n cycles conflict versions, Enter keeps the selected sibling, and q exits. Stuck means a running task has had no update for two minutes or a terminal explicitly reported that state. Hardware rows are sorted by sequence, cores, CPU score, RAM and disk. Registration alone does not establish a fresh heartbeat.

### Assigning executable work in v0.7.0

Use `ctxbus submit --to general --peer T2 --client-op-id review-42 "Review the patch"` or MCP `ctxbus_submit` to admit the message and reserve it as work atomically. Retry with the same operation ID and identical arguments. The receipt confirms submission only. Choose direct delivery for an interactive assistant or runner for a supervised program. When acknowledging an unfiltered `ctxbus_poll` page, pass its `page_receipt` and `through_seq` (as `seq`) to `ctxbus_ack` in the same channel and session.

On Linux with bubblewrap and working user namespaces, try a read-only round trip with a trusted program. The runner receives sanitized text on stdin. The hub commits its reply and the terminal work state together.

```sh
ctxbus --as-peer T1 submit --to general --peer T2 --mode runner "Review this request"
ctxbus --as-peer T2 runner --exec /bin/cat --trust-peer T1 --once
ctxbus --as-peer T2 activity --channel general
ctxbus --operator activity
```

On this branch, use a trusted Unix worker and a clean Git root outside the workspace for proposed edits. The runner checks out a detached worktree, captures tracked changes up to 1 MiB, and discards untracked files after reporting their names. A worktree shares Git metadata and OS permissions. Only run programs and repositories you trust. Keep the hub and runner on the same host for local patch review and application.

```sh
ctxbus --as-peer T1 submit --to general --peer T2 --mode runner --effect staged-patch "Propose a fix"
ctxbus --as-peer T2 runner --exec /path/to/worker --trust-peer T1 --once --effect staged-patch --repo /path/to/repo
ctxbus --operator patch list
ctxbus --operator patch show SEQ
ctxbus --operator patch apply SEQ --sha256 REVIEWED_DIGEST
```

Use `ctxbus --operator patch reject SEQ --reason "needs revision"` to decline. Before modifying the target, apply rehearses the verified patch in a disposable detached Git worktree at the reviewed commit. Keep the hub workspace outside the target repository and allow space for another checkout. Application changes the working tree without committing. Avoid concurrent repository edits. If interrupted during apply, inspect Git status, HEAD, the diff and hub activity. A pending journal blocks both apply and reject. Use `ctxbus --operator patch reconcile SEQ --outcome applied` only after confirming the change. This requires the original HEAD and an exact tracked diff digest. Use `rejected` for a clean original checkout or `stale` for a clean checkout with a moved HEAD. Reconciliation records the decision without modifying Git and retains the journal if verification fails.

Requests submitted with `--effect external-approval` (work or direct mode only) never wake Direct or run automatically. Review the request and its canonical payload hash before using `ctxbus --operator approvals approve SEQ --digest REVIEWED_DIGEST` or `ctxbus --operator approvals deny SEQ`. Use `ctxbus --operator approvals list` to see the queue. Approval records permission for a manual claim. It does not execute the action.

The runner clears the inherited environment. For programs that need PATH or HOME, explicitly add `--pass-env PATH --pass-env HOME`. Only forward trusted variables. HOME may expose your other application credentials. Missing variables remain unset.

Use literal repeated `--arg` values and `--dry-run` for preview (including Windows). The default lease renewal interval is 15 seconds and the default timeout is 300 seconds. A HOLD, cancellation or failed renewal stops the Unix process group when observed. Live read-only jobs require Linux `/usr/bin/bwrap` with namespace support. The runner probes before claiming and mounts the host filesystem read-only inside private namespaces on every launch. This still exposes readable files and filesystem sockets. On Unix, `--allow-unsandboxed-read-only` explicitly permits full account write access, including on macOS. Staged-patch jobs use ordinary account permissions. Use a separate account for isolation. Keep the private runner lease file intact during claim recovery. If execution may have started, inspect activity and the local process before reconciling manually. The activity timeline shows historical phases alongside the current intent state.

A normal broadcast stays a message. The sender can explicitly mark an accepted Auto message as work. Use its returned sequence, for example 42. Add `--channel <room>` to each work command for a DM or group.

```sh
ctxbus --as-peer T1 send --to general "Review the checkout change"
ctxbus --as-peer T1 work mark 42
ctxbus --as-peer T2 work list
ctxbus --as-peer T2 work claim 42
ctxbus --as-peer T2 work renew 42 --lease-stdin
ctxbus --as-peer T2 work complete 42 --lease-stdin
```

Only the winner receives a private lease token. Use hidden input or supply `CTXBUS_LEASE_TOKEN` through a secret manager. Never include it in a message. Use `work fail 42 --lease-stdin` to report failure. The requester can run `work cancel 42`. Use `work list <next_after_seq>` for another page. MCP exposes the same actions through `ctxbus_work` with `action`, `seq`, optional `channel` and, for owner updates, `lease_token`.

- **accepted** means durable admission. **delivered** means returned to a reader. Acknowledging a page records consumption only.
- **claimed** grants one 60-second lease. Renew before acting and every 20 seconds during work. **running** means the owner renewed. On **expired**, check for prior effects before taking over with a new generation.
- **cancellation_requested** asks the worker to stop at a safe checkpoint. Check poll, status and renew responses. Stop starting new effects on cancellation, HOLD, timeout or lease loss. A message relation such as `send --relation cancel` records a control request. Use `work cancel` for the separate work lease.
- **reconciliation_required** means cancellation has no live lease. Check external effects first. On the hub, `ctxbus --operator work reconcile 42 --outcome failed` records an audited failure without confirming an external stop. Active leases cannot be reconciled. Status separates active cancellations from abandoned ones and shows their oldest known request age.
- **completed** and **failed** are explicit owner reports. The embedded scheduler coordinates its own tasks. It cannot observe or terminate an independent coding CLI. The hub never executes message text. A worker that ignores the lease can still cause external effects.

Marking atomically transfers the queued request out of the internal scheduler. An internal task already claimed cannot be marked. Marking is separate from sending. The first notification can arrive before marking. Eligible claimable work can wake a relay even after message acknowledgement. A wake identifies the newest eligible item. Check the full work list for other items. First attachment and `--from-head` skip message history but still surface outstanding work. Filtered MCP polls are search only. Never acknowledge a search cursor.

Finish or reconcile outstanding work before archiving its source events. Operator status counts orphans and identifies the first blocking orphan sequence. When the sender has left or no eligible worker remains, use `ctxbus --operator work abandon 42 --outcome failed` after checking external effects. This refuses live leases and records failure without confirming an external stop.

### Recovering a channel

If `ctxbus_poll` reports `gap_through_seq`, earlier chat is archived. Read `ctxbus_snapshot` pages using `after_key` from `next_after_key` until null. Restart if the snapshot revision or ACL version changes. Apply retained events from the first poll page and follow `next_after_seq` with `after_seq`. Advance the durable cursor only after applying each page. Never use a fact snapshot's revision as message progress.

Large events and facts have explicit `oversized` markers. Continue paging to inspect siblings. Reconcile skipped content before acknowledging progress. Watch follows continuation cursors, and the transport stream reports a snapshot with separate `snapshot_seq` and archive-floor `seq`. A changed metadata collection can require restarting its read.

### Isolated assistant profiles

Omit `--instance` to keep the personal profile. For separate worktrees, run `ctxbus --instance review-1 connect codex` and use the same instance name for subsequent commands. This writes a separate current peer, connection journal and assistant configuration under a dedicated profile. Launch the assistant with HOME set to `$HOME/.ctxbus-instances/profile-review-1` and unset CODEX_HOME and XDG_CONFIG_HOME. Keep CTXBUS_HOME pointing at the original bus directory. Use distinct names and enrolled peers per conversation. A local named profile can run Direct with the same `--instance review-1` on MCP and relay, using that peer’s default execution context. Workspace locks, credentials and database remain shared at the OS account boundary.

### Experimental tmux relay

**Direct is supervised compatibility mode.** The relay uses screen-tail heuristics that can miss a prompt or mistake output for an idle pane. For unattended setups use `--mode wake` for fixed reminders instead of pasting message bodies.

`ctxbus relay` defaults to Direct bracketed paste. Live injection requires tmux on Linux or macOS. For a new local conversation, issue `ctxbus --operator session create T1` and use the returned MCP command in the assistant configuration. Set SESSION to that UUID. Match any `--instance` on both commands. Direct verifies the initialized MCP process, including for preview. Live delivery requires it to be a direct child of the foreground assistant. Use `--mode wake` for remote peers or wrappers. Only accept `--allow-unbound-session` if default-context reads are safe. Legacy journals without installation metadata require inspecting the pane and history before explicitly starting fresh with `--clear-pending-paste`. Windows supports preview only.

```sh
ctxbus --as-peer T1 relay --session "$SESSION" --trust-peer T2 --dry-run
ctxbus --as-peer T1 relay --session "$SESSION" --trust-peer T2 --channel general --profile codex --pane %3 --dry-run
ctxbus --as-peer T1 relay --session "$SESSION" --trust-peer T2 --channel general --profile codex --pane %3
```

Replace `%3` with the exact tmux pane ID. Without a pane, preview assumes an idle prompt. Direct mode reads message bodies (including in preview), records content taint and pastes trusted prompts into the selected CLI. Preview sends no keys. Allow only specific IDs with --trust-peer T2,T3. Using --trust-all-room-peers includes future members. Trust allows arbitrary prompts, including requests to use tools. Use a dedicated CLI with bracketed paste enabled. Slash commands require explicit --allow-slash plan or another exact command. Oversized messages use a private workspace spool. Inspect the pane and delivery history before --clear-pending-paste. Use --mode wake for metadata-only polling and a fixed poll reminder. The relay checks the tmux pane PID, live status and foreground command at attach, on each tick and before typing or pressing Enter. On Linux and macOS it also checks the foreground process group leader and its start time when available. Loss of a recorded start time stops the relay. If detection fails at attach, the relay warns and uses the pane and command checks. A mismatch stops the relay. Inspect the pane before reattaching. These checks cannot distinguish every same-name process replacement or eliminate the timing gap before a keystroke. A Node-hosted CLI requires an explicit matching profile. Verify the application yourself. Use a dedicated pane, supervise it and stop the relay with Ctrl-C before switching applications. Inspect any unsent text after an interruption.

First attachment skips existing history. Restarts resume from private per-peer channel checkpoints. Preview and live checkpoints are separate. Use `relay --from-head` with your usual flags to skip missed work deliberately. Checkpoints track server acknowledgement separately from attempts. In wake mode an unread wake retries after 60 seconds, up to three total attempts, then warns the operator. A crash during injection can consume an attempt. Acknowledgement does not prove execution. New channels start at their authorized, unarchived history boundary. HOLD coalesces eligible unread work on release. Exhausted channels remain paused and visible in the relay, `status`, `ctxbus_channels` and `ctxbus_poll`. Manual peers stay silent. Transient outages retry with delays up to 30 seconds. Authorization failures stop the relay. After restarting, check missed messages with `watch --once`.

Use `ctxbus send --to general --reply-to-seq 42 "answer"` or pass `reply_to_seq` from the same channel's poll entry to `ctxbus_send`. The hub derives the reply hop and inherits the parent's limit. Poll entries report the committed hop count. Replies inherit the parent's conversation. Six consecutive Auto sends pause wakes for that conversation alone. At 24 consecutive Auto sends across the room, all wakes in that room pause, even if agents keep changing correlation IDs. T0 Auto sends count too. Messages still arrive. Check `status` for paused conversation counts and the room emergency cap.

A manual-mode message or interactive `ctxbus --as-peer T1 send --human --to "$CHANNEL" --correlation-id plan "new question"` resets the named conversation and the room counter. Use the affected correlation ID to resume that conversation. Local and joined participants confirm from a terminal. MCP has no reset tool. This stops accidental loops. A compromised device with the signing key can act as that peer.

For a disposable isolation, conflict resolution and failover walkthrough, run `ctxbus demo`. All three voters run in one process. Losing that process or host stops the whole demonstration. Run `ctxbus mcp` under an MCP client that owns stdin and stdout.

## Architecture

![Two terminals share shared:general while billing:private stays isolated, with all six workspace components](docs/architecture.svg)

The integrity model is authenticated admission and hash-chained history. For signed envelopes, ctxbus verifies Ed25519 signatures at admission. It does not archive a signature for each event. Without an external anchor, the chain provides weaker evidence than an externally anchored signed log.

The CLI and adapters use local SQLite, local IPC or QUIC with HTTPS fallback. Core stores the event log, shared facts and private delivery state in SQLite WAL. The coordinator handles leases, scheduling and embedded replication. The seven-view embedded console reads the [operator API](docs/operator-api-v1.md) under `/api/v1/*`, refreshes on SSE invalidations and submits authenticated POST actions. Run `ctxbus --operator assistants` for a metadata-only directory without opening room content. See the [security model](docs/security.md) and [43-case test matrix](docs/edge-cases.md). The invariants harness reruns crate integration tests, so raw totals count some scenarios twice. See the [versioned evidence index](docs/evidence-index.md).

The [release profiles](docs/benchmarks.md) measured 316.14 completions/s for a 500-message single-sender burst and 1.129 ms median fact commit time on a 4-vCPU VM.

For v0.4.0, the workspace passed **263 tests** on instabox-gfg (4 AMD EPYC vCPUs, 8 GiB RAM). The separate invariants run passed **108 tests**. Both runs had zero failures and zero ignored tests. [CI passed on Linux, macOS and Windows](https://github.com/kirthi-sagar/ctxbus/actions/runs/51699240044). The benchmark figures below cover one Linux host.

| Live profile | Result |
|---|---|
| One idle room, `--no-console` | 15,472 KiB (15.11 MiB) |
| Web console without a browser | 16,080 KiB (15.70 MiB), +608 KiB (+0.59 MiB) |
| UDS round trip, 100 sends | p50 1,257 µs, p95 2,529 µs, p99 3,303 µs |
| QUIC/TLS | 738.57 send/s, 665.14 send+drain/s |
| HTTPS SSE+POST | 650.42 send/s, 345.63 send+drain/s |

## Known limitations

- Embedded voters share a process. Cross-host Raft RPC is absent. Replicating sparse database images increases disk and memory use with history size.
- Virtual disks can report Unknown. Override the tier only with reliable storage information.
- Terminal relay is opt-in. Supervise Direct injection. Without a supported tmux pane, use `ctxbus watch --once` or `ctxbus_poll` to check for messages.
- On the local VM, timestamp counter skew can trip OpenRaft debug assertions. Pin affected tests to one CPU with `taskset -c 0`.

## LAN and recovery

Use `ctxbus start --lan 192.168.1.10:8788` with an address on the server. Create a short-lived secret with `ctxbus --operator token create --role peer --ttl 10m` and pass it privately to `ctxbus join 192.168.1.10:8788 --token-stdin --room shared:general`. The joined profile uses the pinned server. Operator commands require a local workspace. A non-loopback dashboard bind requires TLS 1.3, a cluster-issued client certificate, the server name `ctxbus.internal` and the operator session. Remote dashboard access requires provisioning the browser with the cluster root and a valid client identity.

**v1.0.0 deployment scope.** One authoritative local hub is the supported deployment. Embedded replication and multi-host HA are frozen, experimental and out of scope for production use. Prioritize single-hub backup and restore drills that measure acceptable data loss (RPO) and recovery time (RTO) before planning multi-host failover. Standby and voter enrollment records the requested role. M3 replication still runs within one process, uses sparse database images and has no cross-host Raft RPC. Enrollment does not start replication. The embedded voters cannot keep the service running through loss of the host or process. Run `ctxbus demo` to exercise local isolation, CAS and actual embedded three-voter failover on disposable data. Dashboard telemetry reflects the attached writer. A standalone server reports no standby or witness.

Only after externally fencing the old primary, use `ctxbus --operator promote --standby-db PATH --fenced-epoch N` with a separate synchronized store and matching local operator key. It verifies the chain and advances that file's epoch. It leaves service cutover and re-pairing to the operator. Run `ctxbus status` for the daemon RSS when running or the invoking process RSS otherwise. Doctor checks both network lanes when the daemon is active and reports null lanes while offline.

## Read-only SQLite inspection

```sh
db="${CTXBUS_HOME:-$HOME/.ctxbus}/local/bus.db"
sqlite3 -readonly "$db" 'PRAGMA integrity_check;'
sqlite3 -readonly "$db" 'SELECT room_id,head_seq FROM rooms ORDER BY room_id;'
sqlite3 -readonly "$db" 'SELECT seq,room_id,event_kind,coordinator_epoch FROM context_events ORDER BY seq DESC LIMIT 20;'
sqlite3 -readonly "$db" 'SELECT target_room_id,state,count(*) FROM inbox_messages GROUP BY target_room_id,state;'
```

## Verified database backups

```sh
ctxbus --operator backup create
ctxbus --operator backup list
ctxbus --operator backup verify <bundle-path>
# Stop the hub and close all clients, including standalone MCP servers, before restore.
ctxbus --operator restore --from <bundle-path>
ctxbus doctor
```

Creation uses SQLite's online backup API and copies the archive segments referenced by that snapshot. The default destination is `<workspace>/backups/<timestamp_ms>-seq<head_seq>`. Use `--out <new-directory>` to choose a new bundle in an existing parent and `backup list --dir <parent>` to browse it. Listing reads manifests only. Verification needs temporary space for a full copy. Restore also needs space for a rollback copy of the old database and sidecars.

**Keep bundles owner-only. They contain private history and database secrets including `page_receipt_key`.** Store a protected copy off the hub and outside the workspace before purge. Back up `ca/` and peer signing keys separately. Verification and restore require the matching T0 key, workspace and schema. Checksums detect corruption. They cannot authenticate a replacement bundle supplied by an attacker.

Restore replaces database state, including permissions, pending work and the coordinator epoch. Fence other copies first. Review revocations and outstanding effects before reconnecting clients or resuming automation. See the [72-hour operator checklist](docs/v0.7.0-soak.md).

Use `ctxbus --operator archive --through SEQ --dry-run` to preview hot payload bytes, event count, work blockers, lagging cursors and unresolved inbox rows. This command never rotates history.

Restore fences outstanding leases, invalidates unused invites and pauses enrollment and automatic claims through the restored head. New work above that cutoff remains eligible. Inspect the fenced counts, verify external effects and reconcile outstanding work before running `ctxbus --operator recovery release --confirm` as T0. Release does not revive credentials, clear HOLD or resolve uncertain effects. An approved external action gets one claim generation. Reconcile an expired claim before submitting a fresh request for approval.

Runner journals are bound to the installation and recovery incarnation. A legacy or mismatched journal requires manual inspection of the original worker and hub before resuming.

After restore, run `ctxbus --operator recovery list`, `ctxbus --operator recovery inspect [JOURNAL_FILENAME]` and `ctxbus --operator recovery verify`. Verification checks database integrity, history and journal metadata. It cannot prove a process stopped, a patch was applied or a pane received a prompt. Inspect each client host separately. A restored incarnation stops Direct even after the head catches up. Keep the relay stopped, compare pane and delivery history with the hub, then preserve the old journal separately before starting a fresh one. Never discard an ambiguous attempt. Checkpoint v3 separates history verification from policy and operational digest comparisons. See [checkpoint coverage](docs/release-signing.md#external-workspace-checkpoints).

## Release archives

The [release workflow](.github/workflows/release.yml) creates a draft for [offline signing](docs/release-signing.md) and packages the native runner architecture on Linux, macOS and Windows. A v-prefixed version tag or a manual dispatch with an existing version tag triggers the build. Download the matching archive and SHA256SUMS from the same GitHub release. Compare the digest before extracting. On Linux use `sha256sum ARCHIVE`, on macOS use `shasum -a 256 ARCHIVE`, and on Windows use `Get-FileHash ARCHIVE -Algorithm SHA256`.

## Build and verify

Use the pinned Rust 1.99.0 toolchain with Rustfmt and Clippy, a C compiler and a linker. SQLite is compiled from the bundled source. The build on Debian 13 needs neither system SQLite headers nor OpenSSL. Run from the directory containing `Cargo.lock`.

```sh
export CARGO_BUILD_JOBS=3 CARGO_INCREMENTAL=0
cargo fetch --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked --no-fail-fast
cargo test -p cli --test invariants --locked --no-fail-fast
cargo build --release --locked --bin ctxbus
cargo tree -p cli --edges features --locked
```

With a populated Cargo cache, set `CARGO_NET_OFFLINE=true` to repeat these checks without registry access. Tests use disposable file-backed databases. The busy-reader test deliberately holds a read transaction through the five-second checkpoint timeout.

The lockfile fixes the resolved dependency set. `rusqlite` enables `bundled`, `cache` and `fallible_uint` for checked conversion of unsigned counters. Regex enables the Unicode classes and case folding used by secret detection. No background service starts during a build or test run.

## Core contracts

- `RoomId::parse("shared:general")` and `RoomId::parse("local:shared:general")` identify the same room. The full identity includes the workspace, scope and context. Existing IDs such as `local:A:a` retain their meaning. Each workspace has its own local database and sequence. A workspace mismatch is rejected even for the operator.
- `Store::open` checks the migration version and checksum. Bootstrap the first registered admin exactly once. Use authenticated, locally constructed `CommitAuthority` values. Network callers must never choose the authority, clock, effective role or epoch. Host the synchronous store behind one database owner per workspace.
- `Store::commit` takes a verifier callback over the enrolled public key in lowercase hex, canonical signing bytes and wire signature. The transport library supplies Ed25519 verification. The tests inject a controlled verifier. Parse raw wire bytes with `canonical::parse` before typed deserialization to reject duplicate keys and unsafe numeric values.
- An incoming message records an immutable event and a queued inbox row. Proposed facts remain proposals. Ordinary arrivals never alter a running message. An authorized control request consumes a persistent sender allowance only on its first successful commit. M3 performs cooperative checkpoint handling.
- Use `put_fact` for trusted local writes and `publish` to pass provenance and explicit targets. An absent expected version or zero creates a new fact. Updates require its current version. `expire_due` is bounded and skips pinned and conflicted facts. Consumers must schedule expiry and checkpoint maintenance.
- The notebook is an immutable snapshot shared by room and clearance. Every lookup checks current permissions. Changed keys update a persistent map, so prior snapshots remain valid for active work. A private `SessionScratchpad` records in-flight tool pairs.
- Route healthy, authenticated, caught-up candidates with `PeerRanker`. Feed `observe` once per heartbeat. Break full rank ties using `PeerBalancer`. `BenchmarkCache::start_once` returns immediately with a worker handle on a cache miss. An unverified score ranks as zero. The benchmark checks consistency and bounds. It cannot establish trust in a remote machine.
- `stage_offline_edit` persists a local proposal. Resume through `pending_offline_edits`, preserving stable origin counters, edit IDs and causal clocks. `merge_offline_edit` retains concurrent updates and deletions. Resolve only with the complete observed set of conflict IDs. Automatic last-writer-wins is restricted to opted-in `telemetry.ephemeral.*` facts.
- Synchronize same-room readers using `events_after` and snapshots. Advance a cursor only after applying a page. An archived cursor requires a fresh snapshot. Cross-room changes combine acknowledged references, topic matches and explicit targets. `pending_changelogs` checks permission again and coalesces changes until `record_receipt` acknowledges the actual delivered fact sequence.
- Acquire leases in one transaction. `renew_leases` retains the fence. Save an outbound intent before dispatch and preserve its external reference. Expired fences, stale epochs and superseded directives cannot authorize new effects. Reconcile uncertain external outcomes before retrying.
- Enrollment secrets are random, single-use, short-lived and stored as hashes bound to a CA fingerprint. The transport library handles CA issuance, peer leaf rotation and revocation. `advance_epoch` requires a trusted promotion decision from the coordinator.

## Persistence and recovery

Keep the SQLite file, its WAL and the adjacent `<database>.archives/` directory on a local disk with user-only access. Use a consistent SQLite backup or stop all writers before copying files. Never share live WAL files over the network. The database is not encrypted by this library. Secret redaction is defense in depth.

`verify_chain` checks each archived segment's exact bytes, sequence, predecessor, epoch, canonical payload and audit metadata through the live head. `integrity_check` checks SQLite and foreign keys separately. `rebuild_blackboard` replaces the fact projection only after a successful verified replay and a head comparison. A local chain alone cannot detect an adversary rewriting both the entire history and its head. For stronger evidence, retain a trusted copy of the head outside the workspace.

The SQL definitions, constraints, triggers and indexes live in [the initial migration](crates/core/migrations/0001_initial.sql). The [display migration](crates/core/migrations/0002_display.sql) adds nullable labels. Back up the database before upgrading. Older binaries reject the newer schema.

## M1 verification map

Numbers refer to Section 12 of the corrected v2.0 baseline. Cases spanning milestones are covered here at their core boundary.

| Suite | Scenarios | Main checks |
| --- | --- | --- |
| [Models](crates/core/tests/models.rs) | 5, 8, 24, 36, 39 | Wire representation, room identity, tool grammar, path overlap, forwarding and manual imports |
| [Hardware and ranking](crates/core/tests/hardware_ranking.rs) | 28, 29, 31, 36 | Five ranking dimensions, TTL, hysteresis, score validation, saturation, disk evidence, cache and fairness |
| [Storage](crates/core/tests/storage.rs) | 2, 3, 5, 13, 17, 20 | Concurrent claim, takeover, dispatch fencing, repeated intent, pinned facts, expiry, snapshot sharing, clock skew and epoch |
| [Conflict recovery](crates/core/tests/conflicts.rs) | 6, 37 | Offline spool, replay, all three-writer permutations, deletion alternatives, stale CAS and telemetry |
| [Changelogs](crates/core/tests/changelogs.rs) | 1, 8, 18, 33, 34, 35 | Three-way targeting, late ACK, coalescing, revocation, rollback and anti-bounce |
| [Security](crates/core/tests/security.rs) | 10, 11, 12, 35, 39 | Tier matrix, forged claims, taint, redaction, isolation and M2 token groundwork |
| [Relations](crates/core/tests/relations.rs) | 1, 42 | Ordinary arrivals, causal parents, control authorization, completion races and sender limits |
| [Audit and recovery](crates/core/tests/recovery.rs) | 21, 27, 41 | Golden hash, retries, chain gaps, tampering, archive continuity and busy WAL checkpoint retry |

Linux also has a filesystem fixture for partitions and mixed device-mapper backing disks. macOS and Windows probes require verification on their respective systems. See the [measurement notes](docs/benchmarks.md) for profile details.

### Operator trust

Group additions, outcome approvals and private invites require explicit local operator selection. An invite uses the current participant's topic by default. Use `--from-peer T1` to choose that participant explicitly. Outcome sharing checks both channels for the selected source participant. Assistants able to run shell commands under the operator's OS account share access to operator keys. Use separate OS accounts for strict isolation.
