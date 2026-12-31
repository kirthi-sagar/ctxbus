use clap::{Args, Parser, Subcommand};
use std::net::SocketAddr;

#[derive(Parser)]
#[command(
    name = "ctxbus",
    version,
    about = "Concurrent shared-context bus for terminals, rooms and devices"
)]
pub struct Options {
    /// Emit compact JSON (one object per update for streams).
    #[arg(long, global = true)]
    pub json: bool,
    #[arg(long, global = true, default_value = "local")]
    pub workspace: String,
    /// Isolate current peer, relay state and assistant HOME by name. Omit for personal defaults.
    /// Use a different enrolled peer per conversation. Named local MCP and Direct must match.
    #[arg(long, global=true,value_parser=instance_name)]
    pub instance: Option<String>,
    /// Signing terminal (defaults to CTXBUS_PEER or last registration).
    #[arg(long, global = true)]
    pub as_peer: Option<String>,
    /// Explicit T0 authority for administrative commands, approvals and private invites.
    #[arg(long, global = true, conflicts_with = "as_peer")]
    pub operator: bool,
    #[command(subcommand)]
    pub command: Command,
}
#[derive(Subcommand)]
pub enum Command {
    /// Preview archive impact only. Does not rotate history.
    Archive {
        #[arg(long)]
        through: u64,
        #[arg(long, required = true)]
        dry_run: bool,
    },
    /// Inspect recovery or explicitly release restored work. Never clears journals.
    #[command(subcommand)]
    Recovery(Recovery),
    /// Offline release key generation and signing.
    #[command(subcommand)]
    Release(Release),
    /// Export or verify an external T0-signed history checkpoint.
    #[command(subcommand)]
    Checkpoint(Checkpoint),
    /// Operator only. Private database bundles exclude CA and signing keys.
    #[command(subcommand)]
    Backup(Backup),
    /// Operator only. Stop the hub and clients before replacing the workspace database.
    Restore {
        #[arg(long)]
        from: std::path::PathBuf,
    },
    /// Deliver trusted prompts to an idle coding CLI or use --mode wake for metadata only.
    Relay(Relay),
    /// Operator only. Review and apply a locally staged Git diff.
    #[command(subcommand)]
    Patch(Patch),
    /// Operator only. Decide a digest-bound external request without executing it.
    #[command(subcommand)]
    Approvals(Approvals),
    /// Supervise a trusted executable. Unix process groups are not a sandbox.
    Runner(Runner),
    /// Prune expired operational records and spool files (operator only).
    Prune {
        #[arg(long)]
        dry_run: bool,
    },
    /// Explain an authorized event and its execution blockers without reading its body.
    Explain { seq: u64 },
    /// Browse activity backwards from the oldest returned id.
    Activity {
        #[arg(long)]
        before_id: Option<u64>,
        #[arg(long)]
        channel: Option<String>,
        #[arg(long)]
        seq: Option<u64>,
    },
    /// List this peer's channels and unread counts.
    Channels,
    /// Atomically submit work. Reuse --client-op-id for identical retries.
    Submit {
        #[arg(long)]
        to: Option<String>,
        #[arg(long)]
        peer: Option<String>,
        #[arg(long,default_value="work",value_parser=["work","direct","runner"])]
        mode: String,
        #[arg(long,default_value="read-only",value_parser=["read-only","staged-patch","external-approval"])]
        effect: String,
        #[arg(long)]
        allow_slash: Option<String>,
        #[arg(long)]
        client_op_id: Option<String>,
        #[arg(long)]
        reply_to_seq: Option<u64>,
        #[arg(long)]
        correlation_id: Option<String>,
        msg: String,
    },
    /// Mark your own admitted message as work or manage an exclusive 60s lease.
    Work {
        #[arg(value_parser=["mark","list","claim","renew","complete","fail","cancel","reconcile","abandon"])]
        action: String,
        /// Required for local operator reconciliation or orphan abandonment.
        #[arg(long,value_parser=["failed"])]
        outcome: Option<String>,
        /// Message sequence. For list, resume after this sequence.
        seq: Option<u64>,
        #[arg(long)]
        channel: Option<String>,
        /// Read the private claim token from stdin instead of CTXBUS_LEASE_TOKEN.
        #[arg(long)]
        lease_stdin: bool,
    },
    /// Send a signed direct message to one peer.
    Dm { peer: String, msg: String },
    /// Manage group membership.
    #[command(subcommand)]
    Group(Group),
    /// Approve or reuse an individual finding on this host.
    #[command(subcommand)]
    Outcome(Outcome),
    /// Revoke a peer on this hub (requires explicit T0).
    #[command(subcommand)]
    Peer(Peer),
    /// Register or retire a local or joined coding CLI thread.
    #[command(subcommand)]
    Thread(Thread),
    /// Check for or install a verified GitHub release.
    Update {
        /// Require a signed manifest even before a trusted key is built in.
        #[arg(long)]
        require_signed: bool,
        /// Pin this Ed25519 public key (64 lowercase hex characters) for this update.
        #[arg(long)]
        release_pubkey: Option<String>,
        /// Report availability without installing. Signed checks download the archive.
        #[arg(long)]
        check: bool,
        /// Select an exact release tag, including older versions.
        #[arg(long, value_name="TAG", value_parser=crate::update::tag)]
        to: Option<String>,
    },
    /// Walk through a local hub, LAN hub or remote connection.
    Setup {
        #[command(flatten)]
        display: crate::display::DisplayArgs,
        /// Keep the hub attached to this terminal.
        #[arg(long)]
        foreground: bool,
    },
    /// Gracefully stop the selected workspace hub.
    Stop,
    /// Remove integrations and this executable. Retain workspace data unless purged.
    Uninstall {
        #[arg(long)]
        dry_run: bool,
        /// Permanently delete recognized workspace directories, including keys.
        #[arg(long)]
        purge: bool,
    },
    /// Register this CLI and install its MCP configuration and skill.
    Connect {
        #[command(flatten)]
        display: crate::display::DisplayArgs,
        #[arg(value_parser=["codex","claude","gemini","opencode"])]
        target: String,
        #[arg(long)]
        room: Option<String>,
        #[arg(long)]
        dry_run: bool,
    },
    /// Print connection instructions without credentials unless requested.
    Card {
        /// Select the local participant whose topic the operator invites into.
        #[arg(long, requires = "invite")]
        from_peer: Option<String>,
        /// Mint a private token (requires explicit local operator approval).
        #[arg(long)]
        invite: bool,
    },
    /// Initialize this workspace and private CA.
    Init,
    /// Run the hub. Add --operator to enable the administrative dashboard.
    Start {
        /// Stay attached for service managers and debugging.
        #[arg(long)]
        foreground: bool,
        #[arg(long, hide = true)]
        daemon_child: bool,
        #[arg(long)]
        no_console: bool,
        /// Console address (local 127.0.0.1:8787, other workspaces use a free loopback port).
        #[arg(long)]
        bind: Option<SocketAddr>,
        /// Hub address (local 127.0.0.1:8788, other workspaces use a free loopback port).
        #[arg(long)]
        lan: Option<SocketAddr>,
        /// Print a public connection card. Use --operator card --invite for a private credential.
        #[arg(long)]
        invite: bool,
        #[arg(long, default_value = "shared:general")]
        room: String,
    },
    /// Mint an enrollment credential (requires --operator or explicit T0).
    Token {
        #[command(subcommand)]
        command: TokenAction,
    },
    /// Join a pinned cluster with --token-stdin or CTXBUS_JOIN_TOKEN. Retry with the same invite after interruption.
    Join {
        #[command(flatten)]
        display: crate::display::DisplayArgs,
        addr: SocketAddr,
        /// Legacy argument. Prefer --token-stdin to keep tokens out of process listings.
        #[arg(long, conflicts_with = "token_stdin")]
        token: Option<String>,
        /// Read one token from stdin, hiding typed input on a terminal.
        #[arg(long)]
        token_stdin: bool,
        #[arg(long, default_value = "shared:general")]
        room: String,
        #[arg(long,value_parser=["nvme","ssd","hdd"])]
        disk_tier: Option<String>,
    },
    /// Promote a synchronized standby only after external fencing (requires --operator or explicit T0).
    Promote {
        #[arg(long)]
        fenced_epoch: u64,
        #[arg(long)]
        standby_db: std::path::PathBuf,
    },
    /// Enroll a local terminal and select it for future commands.
    Register {
        #[command(flatten)]
        display: crate::display::DisplayArgs,
        /// CLI name, or legacy scope when paired with --ctx.
        #[arg(long)]
        cli: Option<String>,
        #[arg(long, requires = "cli", conflicts_with = "room")]
        ctx: Option<String>,
        #[arg(long)]
        room: Option<String>,
        #[arg(long,default_value="auto",value_parser=["auto","manual"])]
        mode: String,
        #[arg(long,value_parser=["nvme","ssd","hdd"])]
        disk_tier: Option<String>,
    },
    /// Queue a signed handoff, or publish ephemeral telemetry with --auto-lww.
    Send(Send),
    /// Summarize assistant health and delivery metadata (local operator only).
    Assistants,
    /// Inspect the enrolled topic directory. Other topic directories require local operator access.
    Peers {
        #[arg(long)]
        wide: bool,
        #[arg(long)]
        room: Option<String>,
        #[arg(long)]
        waiting: bool,
    },
    /// Authorized changes for a topic, DM or group. Use a slug, scope:context or workspace:scope:context.
    Changelog {
        #[arg(long)]
        room: Option<String>,
    },
    /// Inspect or resolve topic, DM or group conflicts against all observed sibling IDs.
    Conflicts {
        #[arg(long)]
        room: Option<String>,
        #[arg(long,requires_all=["keep","expect"])]
        resolve: Option<String>,
        #[arg(long, requires = "resolve")]
        keep: Option<String>,
        #[arg(long,num_args=1..,value_delimiter=',',requires="resolve")]
        expect: Vec<String>,
    },
    /// Inspect or change a workspace or room hold (requires --operator or explicit T0).
    Hold {
        #[arg(value_parser=["on","off"])]
        switch: Option<String>,
        #[arg(long)]
        room: Option<String>,
    },
    /// Watch a topic, DM or group. Administrative swimlanes require local --operator access.
    Watch {
        /// Print one sample and exit.
        #[arg(long)]
        once: bool,
        #[arg(long)]
        room: Option<String>,
    },
    /// Serve the ctxbus MCP tools over stdio.
    Mcp {
        /// Resume an operator-provisioned execution on the local hub.
        #[arg(long)]
        session: Option<String>,
    },
    /// Rotate the running dashboard credential (local operator only).
    Console {
        #[arg(value_parser=["rotate"])]
        action: String,
    },
    /// Provision a genuinely new local MCP execution (operator only).
    Session {
        #[arg(value_parser=["create"])]
        action: String,
        peer_id: String,
    },
    /// Workspace health, resource usage and control state.
    Status {
        #[arg(long,value_parser=["idle","running","waiting_on_user","stuck"])]
        state: Option<String>,
    },
    /// Verify the local database, event chain, transport and hardware.
    Doctor,
    /// Exercise isolation, conflict resolution and embedded failover on disposable data.
    Demo,
}
#[derive(Subcommand)]
pub enum TokenAction {
    Create {
        #[arg(long,default_value="peer",value_parser=["peer","standby","voter"])]
        role: String,
        #[arg(long, default_value = "10m")]
        ttl: String,
        #[arg(long)]
        address: Option<SocketAddr>,
        #[arg(long, default_value = "shared:general")]
        room: String,
    },
}
#[derive(Args)]
pub struct Send {
    /// Interactively confirm a human turn. Use --correlation-id to reset a particular conversation.
    #[arg(long,conflicts_with_all=["auto_lww","reply_to_seq","relation","message_id"])]
    pub human: bool,
    /// Sequence of the same-channel message being answered.
    #[arg(long, conflicts_with = "auto_lww")]
    pub reply_to_seq: Option<u64>,
    #[arg(long)]
    pub to: String,
    #[arg(long)]
    /// Target a recipient inside the shared room. This is not private. Use ctxbus dm for confidentiality.
    pub peer: Option<String>,
    #[arg(long,value_parser=["independent","follow_up","amend","cancel"])]
    pub relation: Option<String>,
    #[arg(long, requires = "relation")]
    pub target: Option<String>,
    #[arg(long)]
    pub intent: Option<String>,
    #[arg(long)]
    pub diff_ref: Option<String>,
    #[arg(long)]
    pub auto_lww: bool,
    #[arg(long)]
    pub correlation_id: Option<String>,
    #[arg(long)]
    pub message_id: Option<String>,
    pub msg: String,
}

#[derive(Subcommand)]
pub enum Group {
    Create {
        label: String,
        #[arg(long, value_delimiter = ',', required = true)]
        with: Vec<String>,
    },
    /// Local operator only. History starts at the current head.
    Add { channel: String, peer: String },
}
#[derive(Subcommand)]
pub enum Outcome {
    /// Requires explicit local operator approval.
    Share {
        /// Participant authorized in both channels. Requires operator approval.
        #[arg(long)]
        from_peer: Option<String>,
        source: String,
        key: String,
        #[arg(long)]
        version: u64,
        #[arg(long)]
        to: String,
    },
    Reuse {
        approval_seq: u64,
        #[arg(long)]
        to: String,
    },
}
#[derive(Subcommand)]
pub enum Peer {
    /// Revoke the peer, its memberships and all of its leaf certificates.
    Revoke { peer_id: String },
}
#[derive(Subcommand)]
pub enum Thread {
    /// Retire the selected identity permanently.
    Leave,
    /// Create a separate identity without changing defaults or CLI settings.
    Register {
        #[arg(long)]
        cli: Option<String>,
        #[command(flatten)]
        display: crate::display::DisplayArgs,
        /// Defaults to the joined room remotely, shared:general locally.
        #[arg(long)]
        room: Option<String>,
        /// Read a fresh single-use enrollment credential for a remote thread.
        #[arg(long)]
        token_stdin: bool,
    },
}

#[derive(Args, Debug)]
pub struct Relay {
    /// Match a local MCP child using the same operator-issued execution UUID.
    #[arg(long, conflicts_with = "allow_unbound_session")]
    pub session: Option<String>,
    /// Accept default-context Direct reads without a verified MCP endpoint. Prefer --mode wake.
    #[arg(long)]
    pub allow_unbound_session: bool,
    /// Direct pastes authorized prompts. Wake types only a fixed poll reminder.
    #[arg(long,default_value="direct",value_parser=["direct","wake"])]
    pub mode: String,
    #[arg(long, value_delimiter = ',')]
    pub trust_peer: Vec<String>,
    #[arg(long)]
    pub trust_all_room_peers: bool,
    #[arg(long, value_delimiter = ',')]
    pub allow_slash: Vec<String>,
    #[arg(long, default_value_t = 16384)]
    pub max_inline_bytes: usize,
    /// Inspect and clear any unsent text in the pane before authorizing a retry.
    #[arg(long)]
    pub clear_pending_paste: bool,
    /// Echo full Direct prompts to stderr. Logs may contain private content.
    #[arg(long)]
    pub log_prompts: bool,
    /// Direct only: require visible echo in the 10-line screen tail. Reject longer or collapsed pastes.
    #[arg(long)]
    pub strict_echo: bool,
    /// Exact tmux pane ID, e.g. %3. Omit only for a policy preview.
    #[arg(long, required_unless_present = "dry_run")]
    pub pane: Option<String>,
    #[arg(long, default_value="generic", value_parser=["generic","codex","claude","gemini","opencode","muse","grok"])]
    pub profile: String,
    #[arg(long)]
    pub channel: Option<String>,
    /// Entire empty prompt line, excluding surrounding whitespace.
    #[arg(long)]
    pub idle_prefix: Option<String>,
    #[arg(long)]
    pub busy_marker: Option<String>,
    #[arg(long, default_value_t = 6)]
    pub max_hops: u8,
    #[arg(long, default_value_t = 5000)]
    pub cooldown_ms: u64,
    #[arg(long, default_value_t = 2500)]
    pub debounce_ms: u64,
    /// Skip missed work and reset the selected relay checkpoint to the current head.
    #[arg(long)]
    pub from_head: bool,
    /// Preview without sending keys. Direct mode reads content. Without a pane, preview assuming an idle prompt.
    #[arg(long)]
    pub dry_run: bool,
}

#[derive(Args)]
pub struct Runner {
    /// Allow read-only jobs to run with the account's full write permissions.
    #[arg(long)]
    pub allow_unsandboxed_read_only: bool,
    #[arg(long)]
    pub exec: String,
    /// Forward one named variable to the child. Repeat for additional names.
    #[arg(long,value_parser=env_name)]
    pub pass_env: Vec<String>,
    #[arg(long, allow_hyphen_values = true)]
    pub arg: Vec<String>,
    #[arg(long)]
    pub channel: Option<String>,
    #[arg(long,default_value="read-only",value_parser=["read-only","staged-patch"])]
    pub effect: String,
    /// Clean Git root. Required only for staged-patch.
    #[arg(long)]
    pub repo: Option<std::path::PathBuf>,
    #[arg(long,default_value_t=300,value_parser=clap::value_parser!(u64).range(1..))]
    pub timeout_secs: u64,
    #[arg(long,default_value_t=15,value_parser=clap::value_parser!(u64).range(1..=20))]
    pub renew_secs: u64,
    #[arg(long)]
    pub once: bool,
    #[arg(long)]
    pub dry_run: bool,
    #[arg(long, value_delimiter = ',')]
    pub trust_peer: Vec<String>,
    #[arg(long)]
    pub trust_all_room_peers: bool,
}

#[derive(Subcommand)]
pub enum Backup {
    /// Create a new bundle directory. Never overwrite an existing path.
    Create {
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    Verify {
        path: std::path::PathBuf,
    },
    List {
        #[arg(long)]
        dir: Option<std::path::PathBuf>,
    },
}
fn env_name(name: &str) -> Result<String, String> {
    let upper = name.to_ascii_uppercase();
    if name.is_empty()
        || name.as_bytes()[0].is_ascii_digit()
        || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        || upper.starts_with("CTXBUS_")
        || upper.starts_with("DYLD_")
        || matches!(upper.as_str(), "LD_PRELOAD" | "LD_LIBRARY_PATH")
    {
        return Err("invalid or reserved environment variable name".into());
    }
    Ok(name.into())
}

#[derive(Subcommand)]
pub enum Release {
    /// Build a canonical inventory of offline release archives.
    Manifest {
        #[arg(long)]
        tag: String,
        #[arg(long)]
        commit: String,
        #[arg(long)]
        key_id: String,
        /// Emit manifest v2 with inclusive schema bounds. Omit both for v1.
        #[arg(long, requires = "max_schema_version")]
        min_schema_version: Option<u32>,
        #[arg(long, requires = "min_schema_version")]
        max_schema_version: Option<u32>,
        #[arg(long)]
        dir: std::path::PathBuf,
        #[arg(long)]
        out: std::path::PathBuf,
    },
    Keygen {
        #[arg(long)]
        out: std::path::PathBuf,
    },
    Sign {
        #[arg(long)]
        key: std::path::PathBuf,
        #[arg(long)]
        manifest: std::path::PathBuf,
        #[arg(long)]
        out: std::path::PathBuf,
    },
}
#[derive(Subcommand)]
pub enum Checkpoint {
    /// Operator only. Copy the file and public key to independent custody.
    Export {
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    Verify {
        path: std::path::PathBuf,
        #[arg(long)]
        pubkey: String,
        #[arg(long)]
        against_live: bool,
    },
}

#[derive(Args)]
pub struct ReviewPage {
    /// Return records older than this sequence (exclusive).
    #[arg(long)]
    pub before_seq: Option<u64>,
    /// Return a page with items and next_before_seq (1 to 128).
    #[arg(long)]
    pub limit: Option<usize>,
}
#[derive(Subcommand)]
pub enum Patch {
    /// After inspecting the journal's repository, record its verified outcome without changing Git.
    Reconcile {
        seq: u64,
        #[arg(long,value_parser=["applied","rejected","stale"])]
        outcome: String,
    },
    List(ReviewPage),
    /// Inspect verified bytes. With --json, diff is the exact UTF-8 string.
    Show {
        seq: u64,
        /// Review an imported patch against the hub digest.
        #[arg(long)]
        file: Option<std::path::PathBuf>,
    },
    Apply {
        seq: u64,
        /// Review an imported patch against the hub digest.
        #[arg(long)]
        file: Option<std::path::PathBuf>,
        #[arg(long)]
        sha256: String,
        /// Trusted clean checkout, required only with --file.
        #[arg(long)]
        repo: Option<std::path::PathBuf>,
    },
    Reject {
        seq: u64,
        #[arg(long)]
        reason: Option<String>,
    },
}
#[derive(Subcommand)]
pub enum Approvals {
    List(ReviewPage),
    /// Inspect the bound payload, decision history and current work restrictions.
    Show {
        seq: u64,
    },
    Approve {
        seq: u64,
        #[arg(long)]
        digest: String,
        #[arg(long)]
        reason: Option<String>,
    },
    Deny {
        seq: u64,
        #[arg(long)]
        reason: Option<String>,
    },
}

fn instance_name(name: &str) -> Result<String, String> {
    if !(1..=48).contains(&name.len())
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
        || !name.as_bytes()[0].is_ascii_alphanumeric()
    {
        return Err("instance must start with a letter or digit and use 1-48 lowercase ASCII letters, digits, _ or -".into());
    }
    Ok(name.into())
}

#[derive(Subcommand)]
pub enum Recovery {
    /// Confirm reset of all retained assistant contexts for this peer.
    ReconcileContext {
        peer: String,
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Confirm a global upper bound on all outstanding and observed resource tokens.
    ReconcileFences {
        watermark: u64,
        #[arg(long, required = true)]
        confirm: bool,
    },
    List,
    /// Inspect all recovery metadata or a single workspace journal filename.
    Inspect {
        journal: Option<String>,
    },
    /// Release the restored work fence only after reconciling external effects.
    Release {
        #[arg(long, required = true)]
        confirm: bool,
    },
    /// Check database integrity, history and journal metadata without executing recovery.
    Verify,
}
