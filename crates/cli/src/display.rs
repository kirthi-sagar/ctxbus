use crate::{
    Home, Result, auth,
    corebus::store::{PeerDisplay, RoomRequest, short_hostname},
    private_write, remote,
};
use ctxbus_core::PeerId;
use serde_json::{Value, json};
use std::io::IsTerminal;

#[derive(clap::Args, Default)]
pub struct DisplayArgs {
    /// Public device alias instead of the short hostname.
    #[arg(long, conflicts_with = "no_device_name")]
    pub device: Option<String>,
    #[arg(long)]
    pub no_device_name: bool,
    #[arg(long)]
    pub terminal: Option<String>,
    /// Session label, for example review-tab.
    #[arg(long)]
    pub label: Option<String>,
    #[arg(long)]
    pub room_label: Option<String>,
}

fn terminal() -> &'static str {
    // Never echo arbitrary environment values, terminal paths or session tokens.
    let program = std::env::var("TERM_PROGRAM")
        .unwrap_or_default()
        .to_ascii_lowercase();
    match program.as_str() {
        "apple_terminal" => "Terminal",
        "iterm.app" | "iterm2" => "iTerm2",
        "vscode" => "VS Code",
        "wezterm" => "WezTerm",
        "kitty" => "kitty",
        "tmux" => "tmux",
        "ghostty" => "Ghostty",
        "alacritty" => "Alacritty",
        "warpterminal" => "Warp",
        "windows_terminal" | "windowsterminal" => "Windows Terminal",
        _ => {
            for (key, name) in [
                ("WT_SESSION", "Windows Terminal"),
                ("WEZTERM_EXECUTABLE", "WezTerm"),
                ("KITTY_WINDOW_ID", "kitty"),
                ("TMUX", "tmux"),
                ("SSH_TTY", "SSH"),
            ] {
                if std::env::var_os(key).is_some() {
                    return name;
                }
            }
            if std::io::stdin().is_terminal() {
                "tty"
            } else {
                "headless"
            }
        }
    }
}

impl DisplayArgs {
    pub fn fields(&self, cli: &str, prior: Option<&Value>) -> PeerDisplay {
        let saved = |key: &str| prior.and_then(|v| v[key].as_str()).map(str::to_owned);
        PeerDisplay {
            device_name: if self.no_device_name {
                None
            } else {
                self.device.clone().or_else(|| {
                    if prior.is_some() {
                        saved("device_name")
                    } else {
                        short_hostname()
                    }
                })
            },
            terminal_app: self
                .terminal
                .clone()
                .or_else(|| saved("terminal_app"))
                .or_else(|| Some(terminal().into())),
            cli_name: Some(cli.into()),
            label: self.label.clone().or_else(|| saved("label")),
            room_label: self.room_label.clone(),
        }
        .sanitized()
    }
}

impl Home {
    pub fn sender(&self, peer: &PeerId) -> Result<Value> {
        let path = self.dir.join(format!("{peer}.remote"));
        if path.try_exists()? {
            let profile: Value = ctxbus_core::canonical::parse(&std::fs::read(path)?)?;
            return Ok(public_fields(&profile["display"]));
        }
        Ok(self.db()?.own_display(peer)?)
    }

    pub async fn update_display(&self, peer: &PeerId, fields: PeerDisplay) -> Result<Value> {
        let id = self.key(peer.clone(), false)?;
        if let Some((mut session, _)) = remote::open(self, &id)? {
            let (epoch, _) = session.profile().await?;
            let saved = session
                .room_request(epoch, RoomRequest::SetDisplay(fields))
                .await?;
            let path = self.dir.join(format!("{peer}.remote"));
            let mut profile = ctxbus_core::canonical::parse(&std::fs::read(&path)?)?;
            let saved = public_fields(&saved);
            profile["display"] = saved.clone();
            private_write(&path, &serde_json::to_vec(&profile)?)?;
            return Ok(saved);
        }
        let mut db = self.db()?;
        db.registered_peer(peer, &id.public())?;
        let mut a = auth(&db)?;
        a.peer_id = peer.clone();
        db.set_display(&a, fields)?;
        Ok(db.own_display(peer)?)
    }
}

// Cache only the expected advisory fields from the authenticated remote.
fn public_fields(value: &Value) -> Value {
    let mut fields = json!({});
    for key in [
        "device_name",
        "terminal_app",
        "cli_name",
        "label",
        "room_label",
    ] {
        fields[key] = json!(
            value[key]
                .as_str()
                .and_then(ctxbus_core::store::display_label)
        );
    }
    if let Ok(id) = serde_json::from_value::<ctxbus_core::DeviceId>(value["device_id"].clone()) {
        fields["device_id"] = json!(id);
    }
    fields
}
