use super::events::{Draft, append};
use super::*;
use crate::hardware::{BENCH_VERSION, HardwareProfile};
use subtle::ConstantTimeEq;

pub struct PeerRegistration {
    pub id: PeerId,
    pub device_id: DeviceId,
    pub room: RoomId,
    pub mode: DeliveryMode,
    pub tier: AccessTier,
    pub public_key: [u8; 32],
    pub hardware: HardwareProfile,
}
/// Never derive Debug or Serialize for enrollment secrets.
pub struct EnrollmentSecret(pub [u8; 32]);
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FenceOutcome {
    Applied,
    Duplicate,
    Superseded,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OutboundIntent {
    pub id: DeliveryId,
    pub message_id: MessageId,
    pub target: RoomId,
    pub target_peer: Option<PeerId>,
    pub idempotency_key: String,
    pub external_ref: Option<String>,
    pub payload: Value,
    pub lease: Option<(String, FencingToken)>,
}
#[derive(Clone, Debug)]
pub struct PendingDelivery {
    pub intent: OutboundIntent,
    pub state: DeliveryState,
    pub epoch: CoordinatorEpoch,
    pub seq: Seq,
}

pub(super) fn register(tx: &Transaction<'_>, reg: &PeerRegistration, epoch: u64) -> Result<()> {
    let room = &reg.room;
    if meta(tx, "workspace_id")? != room.workspace().as_str() {
        return Err(Error::Denied);
    }
    for s in [
        reg.id.as_str(),
        &room.canonical(),
        &reg.hardware.cpu_model,
        &reg.hardware.cpu_arch,
    ] {
        SecretScrubber.safe_identifier(s)?;
    }
    tx.execute(
        "INSERT INTO rooms(workspace_id, room_id, cli, context)
        VALUES(?1,?2,?3,?4)
        ON CONFLICT DO NOTHING",
        params![
            room.workspace().as_str(),
            room.canonical(),
            room.cli(),
            room.context()
        ],
    )?;
    if channels::kind(tx, room)? != ChannelKind::Topic {
        return Err(Error::Denied);
    }
    let h = &reg.hardware;
    let key = canonical::hex(&reg.public_key);
    tx.execute(
        "INSERT INTO peers(peer_id, workspace_id, room_id, delivery_mode,
            public_key_ed25519, access_tier, vcpus, cpu_model, cpu_score,
            cpu_bench_verified, ram_total_mb, ram_avail_mb, disk_tier, healthy,
            last_heartbeat_ms, device_id, cpu_arch, bench_version, last_epoch)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,0,?12,0,0,?13,?14,?15,?16)",
        params![
            reg.id.as_str(),
            room.workspace().as_str(),
            room.canonical(),
            reg.mode.as_str(),
            key,
            reg.tier as u8,
            h.vcpus,
            h.cpu_model,
            h.effective_score(),
            h.cpu_bench_verified && h.effective_score() > 0,
            h.ram_total_mb,
            h.disk_tier as u8,
            reg.device_id.to_string(),
            h.cpu_arch,
            BENCH_VERSION,
            epoch
        ],
    )?;
    channels::grant(tx, &reg.id, room, reg.tier, channels::caps(reg.tier))?;
    Ok(())
}
pub(super) fn rate_limit(tx: &Transaction<'_>, p: &Principal, now: i64) -> Result<()> {
    let changed = tx.execute(
        "INSERT INTO sender_rate_limits
        VALUES(?1,?2,?3,1)
        ON CONFLICT DO UPDATE
        SET window_start_ms=CASE WHEN ?3-window_start_ms>=30000 THEN ?3 ELSE
            window_start_ms END, amend_cancel_cnt=CASE WHEN ?3-window_start_ms>=30000 THEN
            1 ELSE amend_cancel_cnt+1 END
        WHERE ?3-window_start_ms>=30000 OR amend_cancel_cnt<3",
        params![p.room.workspace().as_str(), p.peer_id.as_str(), now],
    )?;
    if changed == 0 {
        return Err(Error::RateLimited);
    }
    Ok(())
}

fn recipient_tier(
    tx: &Transaction<'_>,
    id: &PeerId,
    room: &RoomId,
    limit: AccessTier,
) -> Result<AccessTier> {
    let recipient = principal(tx, id)?;
    let access = policy(tx, &recipient, room)?;
    if recipient.room != *room || !access.readable(room, limit) {
        return Err(Error::Denied);
    }
    Ok(access.tier)
}

impl Store {
    pub fn bootstrap_admin(&mut self, reg: &PeerRegistration) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if reg.tier != AccessTier::Admin
            || counter(&tx, "coordinator_epoch")? != 1
            || tx.query_row("SELECT EXISTS(SELECT 1 FROM peers)", [], |r| {
                r.get::<_, bool>(0)
            })?
        {
            return Err(Error::Denied);
        }
        register(&tx, reg, 1)?;
        tx.commit()?;
        Ok(())
    }
    pub fn register_peer(&mut self, auth: &CommitAuthority, reg: &PeerRegistration) -> Result<()> {
        self.write(auth, |tx, p| {
            admin(p)?;
            register(tx, reg, auth.coordinator_epoch)
        })
    }
    pub fn issue_enrollment_token(
        &mut self,
        auth: &CommitAuthority,
        role: EnrollmentRole,
        ca: &Hash256,
        ttl_ms: i64,
    ) -> Result<EnrollmentSecret> {
        self.issue_scoped_token(auth, role, ca, ttl_ms, None)
    }
    pub fn issue_scoped_token(
        &mut self,
        auth: &CommitAuthority,
        role: EnrollmentRole,
        ca: &Hash256,
        ttl_ms: i64,
        room: Option<&RoomId>,
    ) -> Result<EnrollmentSecret> {
        if room.is_some_and(|r| r.workspace() != self.workspace()) {
            return Err(Error::Denied);
        }
        if !(1..=600_000).contains(&ttl_ms) {
            return Err(Error::Invalid("token lifetime"));
        }
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|_| Error::Invalid("OS randomness"))?;
        let fp = canonical::hex(ca);
        self.write(auth, |tx, p| {
            admin(p)?;
            if maintenance::interlocked(tx)? {
                return Err(Error::Held);
            }
            let previous = meta(tx, "cluster_ca_fp")?;
            if !previous.is_empty() && previous != fp {
                return Err(Error::Denied);
            }
            set_meta(tx, "cluster_ca_fp", &fp, auth.now_ms)?;
            tx.execute(
                "INSERT INTO enrollment_tokens VALUES(?1,?2,?3,?4,NULL,?5,?6,?7,NULL)",
                params![
                    canonical::digest(secret),
                    p.room.workspace().as_str(),
                    role.as_str(),
                    auth.now_ms.checked_add(ttl_ms).ok_or(Error::Overflow)?,
                    p.peer_id.as_str(),
                    auth.now_ms,
                    fp
                ],
            )?;
            if let Some(room) = room {
                set_meta(
                    tx,
                    &format!("invite:{}", canonical::digest(secret)),
                    room.canonical(),
                    auth.now_ms,
                )?;
            }
            Ok(EnrollmentSecret(secret))
        })
    }
    pub fn consume_enrollment_token(
        &mut self,
        auth: &CommitAuthority,
        secret: &EnrollmentSecret,
        ca: &Hash256,
        reg: &PeerRegistration,
    ) -> Result<EnrollmentRole> {
        self.enroll_with_display(auth, secret, ca, reg, None)
    }
    pub fn enroll_with_display(
        &mut self,
        auth: &CommitAuthority,
        secret: &EnrollmentSecret,
        ca: &Hash256,
        reg: &PeerRegistration,
        display: Option<PeerDisplay>,
    ) -> Result<EnrollmentRole> {
        self.enroll_with_receipt(auth, secret, ca, reg, display, || Ok(None))
    }

    /// Issue only after the one-time token and registration have passed validation.
    /// The callback must be local and synchronous, with no network I/O.
    pub fn enroll_with_receipt(
        &mut self,
        auth: &CommitAuthority,
        secret: &EnrollmentSecret,
        ca: &Hash256,
        reg: &PeerRegistration,
        display: Option<PeerDisplay>,
        issue: impl FnOnce() -> Result<Option<Vec<u8>>>,
    ) -> Result<EnrollmentRole> {
        self.write(auth, |tx, p| {
            admin(p)?;
            if maintenance::interlocked(tx)? {
                return Err(Error::Held);
            }
            if reg.tier < AccessTier::Member || reg.hardware.cpu_bench_verified {
                return Err(Error::Denied);
            }
            let fp = canonical::hex(ca);
            if !bool::from(meta(tx, "cluster_ca_fp")?.as_bytes().ct_eq(fp.as_bytes())) {
                return Err(Error::Denied);
            }
            let hash = canonical::digest(secret.0);
            let scope = format!("invite:{hash}");
            let bound: Option<String> = tx
                .query_row(
                    "SELECT meta_value FROM cluster_meta WHERE meta_key=?1",
                    [&scope],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(name) = bound {
                if name != reg.room.canonical() {
                    return Err(Error::Denied);
                }
                tx.execute("DELETE FROM cluster_meta WHERE meta_key=?1", [scope])?;
            }
            let role: String = tx
                .query_row(
                    "SELECT role
                FROM enrollment_tokens
                WHERE token_hash=?1
                AND workspace_id=?2
                AND ca_fingerprint=?3
                AND used_at_ms IS NULL
                AND expires_at_ms>?4
                AND issued_at_ms<=?4",
                    params![hash, reg.room.workspace().as_str(), fp, auth.now_ms],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or(Error::Denied)?;
            register(tx, reg, auth.coordinator_epoch)?;
            if let Some(display) = display {
                display.save(tx, &reg.id, &reg.room, false)?;
            }
            if tx.execute(
                "UPDATE enrollment_tokens
                SET used_at_ms=?1, consumed_by_peer=?2
                WHERE token_hash=?3
                AND used_at_ms IS NULL",
                params![auth.now_ms, reg.id.as_str(), hash],
            )? != 1
            {
                return Err(Error::Denied);
            }
            if let Some(cert) = issue()? {
                tx.execute(
                    "INSERT INTO enrollment_receipts VALUES(?1,?2)",
                    params![hash, cert],
                )?;
            }
            role.parse()
        })
    }

    pub fn enrollment_receipt(
        &self,
        a: &CommitAuthority,
        hash: &str,
        room: &RoomId,
        device: DeviceId,
    ) -> Result<Vec<u8>> {
        let tx = self.db.unchecked_transaction()?;
        let p = principal(&tx, &a.peer_id)?;
        if p.room != *room
            || !policy(&tx, &p, room)?.capabilities.read
            || counter(&tx, "coordinator_epoch")? != a.coordinator_epoch
        {
            return Err(Error::Denied);
        }
        let cert=tx.query_row("SELECT r.certificate FROM enrollment_receipts r JOIN enrollment_tokens t USING(token_hash)
            JOIN peers p ON p.peer_id=t.consumed_by_peer AND p.workspace_id=t.workspace_id
            WHERE t.token_hash=?1 AND p.peer_id=?2 AND p.device_id=?3 AND t.used_at_ms BETWEEN ?4 AND ?5",
            params![hash,a.peer_id.as_str(),device.to_string(),a.now_ms.saturating_sub(600_000),a.now_ms],|r|r.get(0)).optional()?.ok_or(Error::Denied)?;
        self.finish_read(tx)?;
        Ok(cert)
    }
    pub fn acquire_leases(
        &mut self,
        auth: &CommitAuthority,
        msg: MessageId,
        keys: &[String],
        ttl_ms: i64,
    ) -> Result<BTreeMap<String, FencingToken>> {
        if keys.is_empty() || !(1..=300_000).contains(&ttl_ms) {
            return Err(Error::Invalid("lease request"));
        }
        let sorted: std::collections::BTreeSet<_> = keys.iter().collect();
        for key in &sorted {
            if key.is_empty() {
                return Err(Error::Invalid("lease key"));
            }
            SecretScrubber.safe_identifier(key)?;
        }
        let expires = auth.now_ms.checked_add(ttl_ms).ok_or(Error::Overflow)?;
        self.write(auth, |tx, p| {
            if !policy(tx, p, &p.room)?.capabilities.write {
                return Err(Error::Denied);
            }
            let floor = resource_floor(tx)?;
            let mut tokens = BTreeMap::new();
            let seq = counter(tx, "head_seq")? + 1;
            let mut claim = tx.prepare_cached(
                "INSERT INTO resource_leases VALUES(?1,?2,?3,?4,?9+1,?5,?6,?7)
                 ON CONFLICT DO UPDATE SET holder_peer_id=excluded.holder_peer_id,
                     holder_msg_id=excluded.holder_msg_id, fencing_token=max(fencing_token,?9)+1,
                     acquired_seq=excluded.acquired_seq, expires_at_ms=excluded.expires_at_ms,
                     coordinator_epoch=excluded.coordinator_epoch
                 WHERE expires_at_ms<=?8 OR coordinator_epoch<?7 RETURNING fencing_token",
            )?;
            for k in sorted {
                let args = params![
                    p.room.workspace().as_str(),
                    k,
                    p.peer_id.as_str(),
                    msg.to_string(),
                    seq,
                    expires,
                    auth.coordinator_epoch,
                    auth.now_ms,
                    floor
                ];
                let t: u64 = claim
                    .query_row(args, |r| r.get(0))
                    .optional()?
                    .ok_or(Error::Busy)?;
                tokens.insert(k.clone(), t);
            }
            let data = object!({"acquire":tokens,"expires":expires,"message":msg});
            append(
                tx,
                auth,
                p,
                Draft::local(&p.room, EventKind::Ack, AccessTier::Admin, data),
            )?;
            Ok(tokens)
        })
    }

    /// Renew without changing the fence. An expired holder must reacquire.
    pub fn renew_leases(
        &mut self,
        auth: &CommitAuthority,
        msg: MessageId,
        tokens: &BTreeMap<String, FencingToken>,
        ttl_ms: i64,
    ) -> Result<()> {
        if tokens.is_empty() || !(1..=300_000).contains(&ttl_ms) {
            return Err(Error::Invalid("lease renewal"));
        }
        let expires = auth.now_ms.checked_add(ttl_ms).ok_or(Error::Overflow)?;
        self.write(auth, |tx, p| {
            if !policy(tx, p, &p.room)?.capabilities.write {
                return Err(Error::Denied);
            }
            let floor = resource_floor(tx)?;
            for (key, t) in tokens {
                if *t <= floor {
                    return Err(Error::Conflict);
                }
                let changed = tx.execute(
                    "UPDATE resource_leases SET expires_at_ms=max(expires_at_ms,?1)
                     WHERE workspace_id=?2 AND resource_key=?3 AND holder_peer_id=?4
                     AND holder_msg_id=?5 AND fencing_token=?6 AND coordinator_epoch=?7
                     AND expires_at_ms>?8",
                    params![
                        expires,
                        p.room.workspace().as_str(),
                        key,
                        p.peer_id.as_str(),
                        msg.to_string(),
                        t,
                        auth.coordinator_epoch,
                        auth.now_ms
                    ],
                )?;
                if changed != 1 {
                    return Err(Error::Busy);
                }
            }
            let data = object!({"renew":tokens,"expires":expires,"message":msg});
            append(
                tx,
                auth,
                p,
                Draft::local(&p.room, EventKind::Ack, AccessTier::Admin, data),
            )?;
            Ok(())
        })
    }
    pub fn release_leases(
        &mut self,
        auth: &CommitAuthority,
        msg: MessageId,
        tokens: &BTreeMap<String, FencingToken>,
    ) -> Result<()> {
        self.write(auth, |tx, p| {
            for (key, t) in tokens {
                if tx.execute(
                    "UPDATE resource_leases
                    SET expires_at_ms=?1
                    WHERE workspace_id=?2
                    AND resource_key=?3
                    AND holder_peer_id=?4
                    AND holder_msg_id=?5
                    AND fencing_token=?6
                    AND coordinator_epoch=?7",
                    params![
                        auth.now_ms,
                        p.room.workspace().as_str(),
                        key,
                        p.peer_id.as_str(),
                        msg.to_string(),
                        t,
                        auth.coordinator_epoch
                    ],
                )? != 1
                {
                    return Err(Error::Busy);
                }
            }
            append(
                tx,
                auth,
                p,
                Draft::local(
                    &p.room,
                    EventKind::Ack,
                    AccessTier::Admin,
                    object!({"release":tokens,"message":msg}),
                ),
            )?;
            Ok(())
        })
    }
    pub fn check_resource_fence(&self, token: FencingToken) -> Result<()> {
        if token <= resource_floor(&self.db)? {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub fn accept_receiver_fence(
        &mut self,
        auth: &CommitAuthority,
        key: &str,
        token: FencingToken,
        id: DeliveryId,
    ) -> Result<FenceOutcome> {
        SecretScrubber.safe_identifier(key)?;
        self.write(auth, |tx, p| {
            if token <= resource_floor(tx)? {
                return Ok(FenceOutcome::Superseded);
            }
            let previous: Option<(u64, u64, String)> = tx
                .query_row(
                    "SELECT highest_epoch, highest_token, last_delivery_id
                FROM receiver_fences
                WHERE workspace_id=?1
                AND receiver_peer_id=?2
                AND resource_key=?3",
                    params![p.room.workspace().as_str(), p.peer_id.as_str(), key],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            if let Some((e, t, last)) = previous {
                if last == id.to_string() {
                    return Ok(FenceOutcome::Duplicate);
                }
                if (auth.coordinator_epoch, token) <= (e, t) {
                    return Ok(FenceOutcome::Superseded);
                }
            }
            tx.execute(
                "INSERT INTO receiver_fences
                VALUES(?1,?2,?3,?4,?5,?6)
                ON CONFLICT DO UPDATE
                SET highest_epoch=excluded.highest_epoch, highest_token=excluded.highest_token,
                    last_delivery_id=excluded.last_delivery_id",
                params![
                    p.room.workspace().as_str(),
                    p.peer_id.as_str(),
                    key,
                    auth.coordinator_epoch,
                    token,
                    id.to_string()
                ],
            )?;
            Ok(FenceOutcome::Applied)
        })
    }
    pub fn record_outbound_intent(
        &mut self,
        auth: &CommitAuthority,
        mut intent: OutboundIntent,
    ) -> Result<DeliveryId> {
        if intent.idempotency_key.is_empty() || intent.external_ref.as_deref() == Some("") {
            return Err(Error::Invalid("outbound identifier"));
        }
        SecretScrubber.safe_identifier(&intent.idempotency_key)?;
        if let Some(r) = &intent.external_ref {
            SecretScrubber.safe_identifier(r)?
        }
        intent.payload = SecretScrubber.scrub_json(&intent.payload)?;
        let session = self.session;
        self.write(auth, |tx, p| {
            if !policy(tx, p, &intent.target)?.capabilities.send {
                return Err(Error::Denied);
            }
            session.guard(tx, auth, &intent.target, None)?;
            if let Some((k, t)) = &intent.lease {
                if *t <= resource_floor(tx)? {
                    return Err(Error::Conflict);
                }
                let valid: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1
                    FROM resource_leases
                    WHERE workspace_id=?1
                    AND resource_key=?2
                    AND holder_peer_id=?3
                    AND holder_msg_id=?4
                    AND fencing_token=?5
                    AND expires_at_ms>?6
                    AND coordinator_epoch=?7)",
                    params![
                        p.room.workspace().as_str(),
                        k,
                        p.peer_id.as_str(),
                        intent.message_id.to_string(),
                        t,
                        auth.now_ms,
                        auth.coordinator_epoch
                    ],
                    |r| r.get(0),
                )?;
                if !valid {
                    return Err(Error::Busy);
                }
            }
            let body = json(&intent)?;
            let prev: Option<String> = tx
                .query_row(
                    "SELECT payload_json
                FROM outbound_deliveries
                WHERE workspace_id=?1
                AND (idempotency_key=?2 OR delivery_id=?3 OR external_ref=?4)",
                    params![
                        p.room.workspace().as_str(),
                        intent.idempotency_key,
                        intent.id.to_string(),
                        intent.external_ref
                    ],
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(prev) = prev {
                if prev == body {
                    return Ok(intent.id);
                }
                return Err(Error::DuplicateMismatch);
            }
            let mut visibility = session.visibility(tx, &p.peer_id, &intent.target)?;
            let source: Option<u8> = tx.query_row(
                "SELECT visibility_tier FROM context_events WHERE workspace_id=?1 AND message_id=?2",
                params![intent.target.workspace().as_str(), intent.message_id.to_string()],
                |r| r.get(0),
            ).optional()?;
            if let Some(t) = source {
                visibility = visibility.min(AccessTier::try_from(t)?);
            }
            if let Some(id) = &intent.target_peer {
                // Pin the original recipient's clearance even for free-form payloads.
                let tier = recipient_tier(tx, id, &intent.target, visibility)?;
                set_meta(tx, &format!("delivery_visibility:{}", intent.id), tier as u8, auth.now_ms)?;
            } else if visibility != AccessTier::Restricted {
                return Err(Error::Denied);
            }
            let out = append(
                tx,
                auth,
                p,
                Draft::local(
                    &p.room,
                    EventKind::Ack,
                    AccessTier::Admin,
                    object!({"intent":intent}),
                ),
            )?;
            tx.execute(
                "INSERT INTO outbound_deliveries(delivery_id, workspace_id, target_room_id,
                    target_peer_id, idempotency_key, external_ref, coordinator_epoch,
                    fencing_token, intent_seq, delivery_state, payload_json, source_message_id,
                    source_room_id, resource_key, origin_peer_id,origin_session_id)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'intent_logged',?10,?11,?12,?13,?14,?15)",
                params![
                    intent.id.to_string(),
                    p.room.workspace().as_str(),
                    intent.target.canonical(),
                    intent.target_peer.as_ref().map(PeerId::as_str),
                    intent.idempotency_key,
                    intent.external_ref,
                    auth.coordinator_epoch,
                    intent.lease.as_ref().map(|(_, t)| *t),
                    out.seq,
                    body,
                    intent.message_id.to_string(),
                    p.room.canonical(),
                    intent.lease.as_ref().map(|(k, _)| k.as_str()),
                    p.peer_id.as_str(),
                    session.0.to_string()
                ],
            )?;
            Ok(intent.id)
        })
    }
    pub fn pending_deliveries(
        &self,
        auth: &CommitAuthority,
        limit: usize,
    ) -> Result<Vec<PendingDelivery>> {
        admin(&principal(&self.db, &auth.peer_id)?)?;
        if self.epoch()? != auth.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let mut stmt = self.db.prepare(
            "SELECT payload_json, delivery_state, coordinator_epoch, intent_seq
            FROM outbound_deliveries
            WHERE workspace_id=?1
            AND delivery_state IN ('intent_logged','dispatched','uncertain','failed')
            ORDER BY intent_seq
            LIMIT ?2",
        )?;
        let mut rows = stmt.query(params![self.workspace.as_str(), limit])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            result.push(PendingDelivery {
                intent: serde_json::from_str(&row.get::<_, String>(0)?)?,
                state: row.get::<_, String>(1)?.parse()?,
                epoch: row.get(2)?,
                seq: row.get(3)?,
            })
        }
        Ok(result)
    }
    pub fn transition_delivery(
        &mut self,
        auth: &CommitAuthority,
        id: DeliveryId,
        next: DeliveryState,
    ) -> Result<()> {
        self.transition_checked(auth, id, next, false)
    }
    fn transition_checked(
        &mut self,
        auth: &CommitAuthority,
        id: DeliveryId,
        next: DeliveryState,
        first_dispatch: bool,
    ) -> Result<()> {
        self.write(auth, |tx, p| {
            admin(p)?;
            let (state, room, epoch): (String, String, u64) = tx.query_row(
                "SELECT delivery_state, source_room_id, coordinator_epoch
                FROM outbound_deliveries
                WHERE workspace_id=?1
                AND delivery_id=?2",
                params![p.room.workspace().as_str(), id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            // A promoted coordinator may quarantine ambiguous work, never replay it.
            if epoch != auth.coordinator_epoch && !(epoch < auth.coordinator_epoch && matches!(next,DeliveryState::Uncertain|DeliveryState::Superseded)) {
                return Err(Error::StaleEpoch);
            }
            use DeliveryState::*;
            let state = state.parse::<DeliveryState>()?;
            // The one-shot gate must share the same write transaction as dispatch.
            if first_dispatch && state != IntentLogged {
                return Err(Error::Busy);
            }
            if state == next {
                return Ok(());
            }
            if next==Dispatched {
                let (target, intent): (String,Seq)=tx.query_row("SELECT target_room_id,intent_seq FROM outbound_deliveries WHERE delivery_id=?1",[id.to_string()],|r|Ok((r.get(0)?,r.get(1)?)))?;
                if intent<=maintenance::recovery_floor(tx)? {return Err(Error::Held)}
                if operator::held(tx,&room)?||operator::held(tx,&target)? {return Err(Error::Held)}
                // A lease can expire or be taken over after intent logging.
                let current:bool=tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM outbound_deliveries d
                     JOIN peers sender ON sender.peer_id=d.origin_peer_id
                     WHERE d.delivery_id=?1 AND sender.revoked_at_ms IS NULL AND
                       (d.resource_key IS NULL OR EXISTS(
                        SELECT 1 FROM resource_leases l
                        WHERE l.workspace_id=d.workspace_id AND l.resource_key=d.resource_key
                        AND l.holder_peer_id=d.origin_peer_id AND l.holder_msg_id=d.source_message_id
                        AND l.fencing_token=d.fencing_token AND l.coordinator_epoch=d.coordinator_epoch
                        AND l.expires_at_ms>?2)))",
                    params![id.to_string(),auth.now_ms],|r|r.get(0)
                )?;
                if !current{return Err(Error::Busy)}
                let (sender,target,session):(String,String,String)=tx.query_row(
                    "SELECT origin_peer_id,target_room_id,origin_session_id FROM outbound_deliveries WHERE delivery_id=?1",
                    [id.to_string()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))
                )?;
                let sender=principal(tx,&PeerId::new(&sender)?)?;
                let target=target.parse()?;
                if !policy(tx,&sender,&target)?.capabilities.send{return Err(Error::Denied)}
                let origin=CommitAuthority{peer_id:sender.peer_id,..auth.clone()};
                let session=ChannelSession(Uuid::parse_str(&session).map_err(|_|Error::Schema)?);
                session.guard(tx,&origin,&target,None)?;
                let recipient:Option<String>=tx.query_row("SELECT target_peer_id FROM outbound_deliveries WHERE delivery_id=?1",[id.to_string()],|r|r.get(0))?;
                let limit=session.visibility(tx,&origin.peer_id,&target)?;
                if let Some(peer)=recipient {
                    let stored = match counter(tx,&format!("delivery_visibility:{id}")) {
                        Ok(n) => n,
                        Err(_) => return Err(Error::Denied),
                    };
                    let tier=AccessTier::try_from(u8::try_from(stored).map_err(|_|Error::Schema)?)?;
                    recipient_tier(tx,&PeerId::new(&peer)?,&target,tier.min(limit))?;
                } else if limit!=AccessTier::Restricted {return Err(Error::Denied);}
            }
            if !matches!(
                (state, next),
                (
                    IntentLogged | Failed,
                    Dispatched | Superseded | Failed | Uncertain
                ) | (Dispatched, Acked | Failed | Uncertain | Superseded)
                    | (Uncertain, Failed | Superseded)
            ) {
                return Err(Error::Invalid("delivery transition"));
            }
            let out = append(
                tx,
                auth,
                p,
                Draft::local(
                    &room.parse()?,
                    EventKind::Ack,
                    AccessTier::Admin,
                    object!({"delivery":id,"state":next}),
                ),
            )?;
            tx.execute(
                "UPDATE outbound_deliveries
                SET delivery_state=?1, dispatched_seq=CASE WHEN ?1='dispatched' THEN ?2 ELSE
                    dispatched_seq END, acked_seq=CASE WHEN ?1='acked' THEN ?2 ELSE acked_seq END,
                    retry_count=retry_count+CASE WHEN ?1='failed' THEN 1 ELSE 0 END
                WHERE delivery_id=?3",
                params![next.as_str(), out.seq, id.to_string()],
            )?;
            Ok(())
        })
    }
}

impl Store {
    pub fn inbox_state(
        &self,
        auth: &CommitAuthority,
        id: MessageId,
    ) -> Result<(InboxState, Option<Seq>)> {
        admin(&principal(&self.db, &auth.peer_id)?)?;
        if self.epoch()? != auth.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let (s, seq): (String, Option<Seq>) = self
            .db
            .query_row(
                "SELECT state,completed_seq FROM inbox_messages WHERE message_id=?1",
                [id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or(Error::Missing)?;
        Ok((s.parse()?, seq))
    }
    pub fn claim_message(&mut self, auth: &CommitAuthority, id: MessageId) -> Result<Seq> {
        self.claim_scheduled(auth, id).map(|(seq, _)| seq)
    }
    /// Read committed provenance in the transaction that admits the callback.
    pub fn claim_scheduled(
        &mut self,
        auth: &CommitAuthority,
        id: MessageId,
    ) -> Result<(Seq, bool)> {
        self.write(auth, |tx, p| {
            admin(p)?;
            let (room, priority, seq, allowed): (String, u8, Seq, bool) = tx.query_row(
                "SELECT target_room_id,priority,created_seq,auto_reply_allowed FROM inbox_messages WHERE message_id=?1",
                [id.to_string()],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )?;
            if seq <= maintenance::recovery_floor(tx)? || (priority > 0 && operator::held(tx, &room)?) {
                return Err(Error::Held);
            }
            if tx.execute(
                "UPDATE inbox_messages SET state='running',updated_at_ms=?2,coordinator_epoch=?3
             WHERE message_id=?1 AND state='queued'",
                params![id.to_string(), auth.now_ms, auth.coordinator_epoch],
            )? != 1
            {
                return Err(Error::Busy);
            }
            Ok((counter(tx, "head_seq")?, allowed))
        })
    }
    /// Internal worker failure. No successful completion sequence is invented.
    /// A queued dependency failure must never displace another running owner.
    pub fn fail_execution(
        &mut self,
        auth: &CommitAuthority,
        id: MessageId,
        claimed: bool,
    ) -> Result<()> {
        self.write(auth,|tx,p|{
            admin(p)?;
            let state=if claimed{"running"}else{"queued"};
            if tx.execute("UPDATE inbox_messages SET state='cancelled',updated_at_ms=?2
                WHERE message_id=?1 AND state=?3 AND coordinator_epoch=?4",
                params![id.to_string(),auth.now_ms,state,auth.coordinator_epoch])?!=1{return Err(Error::Busy)}
            set_meta(tx,&format!("execution_failure:{id}"),state,auth.now_ms)?;
            tx.execute("UPDATE resource_leases SET expires_at_ms=?1 WHERE holder_msg_id=?2 AND expires_at_ms>?1",
                  params![auth.now_ms,id.to_string()])?;
            Ok(())
        })
    }
    pub fn expire_message_leases(
        &mut self,
        auth: &CommitAuthority,
        id: MessageId,
    ) -> Result<usize> {
        self.write(auth,|tx,p|{admin(p)?;
            Ok(tx.execute("UPDATE resource_leases SET expires_at_ms=?1 WHERE holder_msg_id=?2 AND expires_at_ms>?1",params![auth.now_ms,id.to_string()])?)
        })
    }
    /// Completion, lease release and the retrospective effect record are indivisible.
    pub fn finish_message(
        &mut self,
        auth: &CommitAuthority,
        id: MessageId,
        cancelled: bool,
        retroactive: Option<MessageId>,
        output: &Value,
    ) -> Result<Seq> {
        let session = self.session;
        self.write(auth,|tx,p|{
            admin(p)?;
            let target:String=tx.query_row("SELECT target_room_id FROM inbox_messages
              WHERE message_id=?1 AND state='running' AND coordinator_epoch=?2",params![id.to_string(),auth.coordinator_epoch],|r|r.get(0)).optional()?.ok_or(Error::Busy)?;
            let target:RoomId=target.parse()?;
            session.guard(tx,auth,&target,None)?;
            let mut query=tx.prepare("SELECT external_ref,delivery_id FROM outbound_deliveries
              WHERE source_message_id=?1 AND delivery_state='acked' ORDER BY intent_seq")?;
            let effects=query.query_map([retroactive.unwrap_or(id).to_string()],|r|Ok((r.get::<_,Option<String>>(0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let kind=if cancelled||retroactive.is_some(){EventKind::Changelog}else{EventKind::Reply};
            let state=if cancelled{InboxState::Cancelled}else{InboxState::Completed};
            let body=object!({"message":id,"state":state,"related":retroactive,"completed_effects":effects,"output":SecretScrubber.scrub_json(output)?});
            let out=append(tx,auth,p,Draft::local(&target,kind,AccessTier::Admin,body))?;
            tx.execute("UPDATE inbox_messages SET state=?1,completed_seq=?2,updated_at_ms=?3 WHERE message_id=?4",params![state.as_str(),out.seq,auth.now_ms,id.to_string()])?;
            tx.execute("UPDATE resource_leases SET expires_at_ms=?1 WHERE holder_msg_id=?2 AND expires_at_ms>?1",params![auth.now_ms,id.to_string()])?;
            Ok(out.seq)
        })
    }
}

impl Store {
    /// Called only on the owning writer thread. Never re-send dispatched intents.
    pub fn begin_dispatch(&mut self, auth: &CommitAuthority, id: DeliveryId) -> Result<()> {
        let result = self.transition_checked(auth, id, DeliveryState::Dispatched, true);
        if matches!(
            result,
            Err(Error::Denied | Error::Held | Error::FlowDenied { .. })
        ) {
            self.write(auth, |tx, p| {
                admin(p)?;
                set_meta(
                    tx,
                    &format!("dispatch_refused:{id}"),
                    if matches!(result, Err(Error::Held)) {
                        "held"
                    } else {
                        "denied"
                    },
                    auth.now_ms,
                )
            })?;
        }
        result
    }
}

impl Store {
    pub fn room_peers(&self, id: &PeerId) -> Result<Vec<PeerId>> {
        let actor = principal(&self.db, id)?;
        if !policy(&self.db, &actor, &actor.room)?.capabilities.read {
            return Err(Error::Denied);
        }
        let mut stmt=self.db.prepare("SELECT peer_id FROM peers WHERE room_id=?1 AND workspace_id=?2 AND revoked_at_ms IS NULL ORDER BY peer_id")?;
        stmt.query_map(
            params![actor.room.canonical(), actor.room.workspace().as_str()],
            |r| r.get::<_, String>(0),
        )?
        .map(|s| PeerId::new(&s?))
        .collect()
    }
    pub fn auto_reply_allowed(&self, auth: &CommitAuthority, id: MessageId) -> Result<bool> {
        self.inbox_state(auth, id)?;
        Ok(self.db.query_row(
            "SELECT auto_reply_allowed FROM inbox_messages WHERE message_id=?1",
            [id.to_string()],
            |r| r.get(0),
        )?)
    }
}

fn resource_floor(db: &Connection) -> Result<u64> {
    if maintenance::receiver_pending(db)? {
        return Err(Error::Held);
    }
    events::count(db, "receiver_floor")
}
