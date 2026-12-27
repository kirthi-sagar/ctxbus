use super::*;

pub fn display_label(raw: &str) -> Option<String> {
    let clean: String = raw
        .chars()
        .filter(|c| {
            !c.is_control() && !matches!(*c,'\u{202a}'..='\u{202e}'|'\u{2066}'..='\u{2069}')
        })
        .collect();
    let scrubbed = SecretScrubber.scrub_text(clean.trim());
    let label: String = scrubbed.chars().take(64).collect();
    let label = label.trim();
    (!label.is_empty()).then(|| label.to_owned())
}

pub fn short_hostname() -> Option<String> {
    let host = sysinfo::System::host_name()?;
    let short = host.split('.').next()?;
    if short.contains(['/', '\\', '@']) {
        return None;
    }
    display_label(short)
}

/// Advisory display fields. No peer, room or authority can be selected here.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PeerDisplay {
    pub device_name: Option<String>,
    pub terminal_app: Option<String>,
    pub cli_name: Option<String>,
    pub label: Option<String>,
    pub room_label: Option<String>,
}
impl PeerDisplay {
    pub fn sanitized(mut self) -> Self {
        for field in [
            &mut self.device_name,
            &mut self.terminal_app,
            &mut self.cli_name,
            &mut self.label,
            &mut self.room_label,
        ] {
            *field = field.as_deref().and_then(display_label);
        }
        self
    }
    pub(super) fn save(
        self,
        tx: &Transaction<'_>,
        peer: &PeerId,
        room: &RoomId,
        operator: bool,
    ) -> Result<()> {
        let d = self.sanitized();
        let name = room.canonical();
        tx.execute("UPDATE peers SET device_name=?1,terminal_app=?2,cli_name=?3,label=?4 WHERE peer_id=?5 AND room_id=?6 AND workspace_id=?7",
            params![d.device_name,d.terminal_app,d.cli_name,d.label,peer.as_str(),name,room.workspace().as_str()])?;
        if let Some(label) = d.room_label {
            tx.execute("UPDATE rooms SET room_label=?1 WHERE room_id=?2 AND workspace_id=?3 AND (room_label IS NULL OR ?4)",params![label,name,room.workspace().as_str(),operator])?;
        }
        Ok(())
    }
}
pub(super) fn operator_label(id: &str, room: &str) -> Option<&'static str> {
    if id != "T0" {
        return None;
    }
    if room == "local:A:a" {
        Some("operator (legacy)")
    } else if room.ends_with(":system:operator") {
        Some("operator")
    } else {
        None
    }
}
impl Store {
    pub fn register_with_display(
        &mut self,
        a: &CommitAuthority,
        reg: &PeerRegistration,
        display: PeerDisplay,
    ) -> Result<()> {
        self.write(a, |tx, p| {
            admin(p)?;
            operations::register(tx, reg, a.coordinator_epoch)?;
            display.save(tx, &reg.id, &reg.room, true)
        })
    }
    pub fn set_display(&mut self, a: &CommitAuthority, display: PeerDisplay) -> Result<()> {
        let session = self.session;
        self.write(a, |tx, p| {
            if !policy(tx, p, &p.room)?.capabilities.read {
                return Err(Error::Denied);
            }
            // A reconnect may repeat its exact existing metadata. This path
            // performs no update. Every actual change still passes the flow guard.
            let unchanged: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM peers JOIN rooms USING(workspace_id,room_id)
                 WHERE peer_id=?1 AND room_id=?2 AND workspace_id=?3
                 AND device_name IS ?4 AND terminal_app IS ?5 AND cli_name IS ?6
                 AND label IS ?7 AND (?8 IS NULL OR room_label IS ?8))",
                params![
                    p.peer_id.as_str(),
                    p.room.canonical(),
                    p.room.workspace().as_str(),
                    display.device_name,
                    display.terminal_app,
                    display.cli_name,
                    display.label,
                    display.room_label
                ],
                |r| r.get(0),
            )?;
            if unchanged {
                return Ok(());
            }
            session.guard(tx, a, &p.room, None)?;
            session.check_visibility(tx, &p.peer_id, &p.room, AccessTier::Restricted)?;
            // A session label also appears in each counterparty's DM list.
            if display.label.is_some() {
                let mut stmt = tx.prepare(
                    "SELECT room_id FROM room_acl JOIN rooms USING(workspace_id,room_id)
                     WHERE workspace_id=?1 AND peer_id=?2 AND channel_kind='dm'",
                )?;
                for name in stmt.query_map(
                    params![p.room.workspace().as_str(), p.peer_id.as_str()],
                    |r| r.get::<_, String>(0),
                )? {
                    let dm = name?.parse()?;
                    session.guard(tx, a, &dm, None)?;
                    session.check_visibility(tx, &p.peer_id, &dm, AccessTier::Restricted)?;
                }
            }
            display.save(tx, &p.peer_id, &p.room, false)
        })
    }
    pub(super) fn display_fields(&self, id: &str, room: &str, wide: bool) -> Result<Value> {
        Ok(self.db.query_row("SELECT device_name,terminal_app,cli_name,label,room_label,device_id,delivery_mode,vcpus,cpu_score,ram_total_mb,disk_tier,last_seq FROM peers JOIN rooms USING(workspace_id,room_id) WHERE peer_id=?1 AND room_id=?2 AND workspace_id=?3 AND revoked_at_ms IS NULL",
            params![id,room,self.workspace.as_str()],|r|{
                let mut v=object!({});
                for key in ["device_name","terminal_app","cli_name","label","room_label"]{
                    if let Some(s)=r.get::<_,Option<String>>(key)?.as_deref().and_then(display_label){v[key]=object!(s);}
                }
                if wide {
                    v["device_id"]=object!(r.get::<_,String>(5)?);
                    v["mode"]=object!(r.get::<_,String>(6)?);
                    for (key,col) in [("vcpus",7),("cpu_score",8),("ram_total_mb",9),("seq",11)]{v[key]=object!(r.get::<_,u64>(col)?);}
                    v["disk_tier"]=object!(["Unknown","HDD","SSD","NVMe"][r.get::<_,usize>(10)?]);
                }
                Ok(v)
            })?)
    }
    pub fn own_display(&self, id: &PeerId) -> Result<Value> {
        let p = principal(&self.db, id)?;
        if !policy(&self.db, &p, &p.room)?.capabilities.read {
            return Err(Error::Denied);
        }
        self.display_fields(id.as_str(), &p.room.canonical(), true)
    }
}
