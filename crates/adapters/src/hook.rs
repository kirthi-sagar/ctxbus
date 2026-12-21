use super::*;
use ctxbus_coordinator::scheduler::Inbox;
use tokio::process::Command;

pub struct Hook {
    terminal: Terminal,
    pending: Inbox,
}
impl Hook {
    pub fn new(terminal: Terminal) -> Result<Self> {
        terminal.automatic()?;
        Ok(Self {
            terminal,
            pending: Inbox::default(),
        })
    }
    /// Only explicit routing arguments can change where untrusted process output goes.
    pub fn normalize(&self, raw: &str, mut route: Handoff) -> Result<Envelope> {
        if raw.len() > 1024 * 1024 {
            return Err(Error::Invalid("output size").into());
        }
        route.text = raw.to_owned();
        if let Ok(v) = serde_json::from_str::<Value>(raw) {
            for pointer in [
                "/text",
                "/result",
                "/message/content",
                "/item/text",
                "/response",
                "/choices/0/message/content",
            ] {
                if let Some(text) = v.pointer(pointer).and_then(Value::as_str) {
                    route.text = text.into();
                    break;
                }
            }
            if let Some(parts) = v.pointer("/message/content").and_then(Value::as_array) {
                let texts: Vec<_> = parts.iter().filter_map(|p| p["text"].as_str()).collect();
                if !texts.is_empty() {
                    route.text = texts.join("\n")
                }
            }
            if route.message_id.is_none() && v.get("message_id").is_some() {
                route.message_id = serde_json::from_value(v["message_id"].clone())?
            }
            if route.correlation_id.is_none() && v.get("correlation_id").is_some() {
                route.correlation_id = serde_json::from_value(v["correlation_id"].clone())?
            }
            route.intent = route
                .intent
                .or_else(|| v["intent"].as_str().map(String::from));
            route.diff_ref = route
                .diff_ref
                .or_else(|| v["diff_ref"].as_str().map(String::from));
            if route.reply_to.is_none() && v.get("reply_to").is_some() {
                route.reply_to = serde_json::from_value(v["reply_to"].clone())?
            }
        }
        self.terminal.envelope(route, EventKind::Reply)
    }
    pub async fn completed(&self, raw: &str, route: Handoff) -> Result<CommitOutcome> {
        self.terminal.commit(self.normalize(raw, route)?).await
    }
    pub fn enqueue(&mut self, seq: Seq, id: MessageId) {
        self.pending.enqueue(seq, id)
    }
    pub fn drain(&mut self, raw_tty: bool) -> Vec<MessageId> {
        self.pending.drain(raw_tty)
    }
    /// Run a batch CLI with captured output. The child has no access to the parent TTY streams.
    pub async fn run(&self, mut command: Command, mut route: Handoff) -> Result<CommitOutcome> {
        use std::process::Stdio;
        use tokio::io::AsyncReadExt;
        let mut child = command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .ok_or(Error::Missing)?
            .take(1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .await?;
        if bytes.len() > 1024 * 1024 {
            child.kill().await?;
            return Err(Error::Invalid("output size").into());
        }
        if !child.wait().await?.success() {
            return Err(Error::Invalid("CLI exit").into());
        }
        route.taint = Some(TaintLevel::UntrustedExternal);
        self.completed(&String::from_utf8_lossy(&bytes), route)
            .await
    }
}

/// Holds the terminal owner's restoration routine across errors, cancellation
/// and unwinding. Only the owner knows the platform-specific previous mode.
pub struct RawTurn<'a, F: FnOnce()> {
    hook: &'a mut Hook,
    restore: Option<F>,
}
impl Hook {
    pub fn raw_turn<F: FnOnce()>(&mut self, restore: F) -> RawTurn<'_, F> {
        RawTurn {
            hook: self,
            restore: Some(restore),
        }
    }
}
impl<F: FnOnce()> RawTurn<'_, F> {
    pub fn enqueue(&mut self, seq: Seq, id: MessageId) {
        self.hook.enqueue(seq, id)
    }
}
impl<F: FnOnce()> Drop for RawTurn<'_, F> {
    fn drop(&mut self) {
        if let Some(restore) = self.restore.take() {
            restore()
        }
    }
}
