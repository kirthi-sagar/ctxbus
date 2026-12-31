use super::*;
use crate::replication::Quorum;
use ctxbus_core::store::{CheckpointMode, OutboundIntent, PendingDelivery, WalStats};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, Ordering::SeqCst},
};
use tokio::sync::{mpsc, oneshot};
// Reserve room for small control writes while staging large operations.
// A checkpointed WAL is only a candidate until TRUNCATE actually frees space.
const CONTROL_RESERVE: u64 = 8 << 20;
#[derive(Debug, PartialEq, Eq)]
enum Space {
    Ready,
    Reclaim,
    Refuse,
}
fn space_for(free: u64, temp: u64, reclaimable: u64) -> Space {
    let Some(required) = temp.checked_add(CONTROL_RESERVE) else {
        return Space::Refuse;
    };
    if free >= required {
        Space::Ready
    } else if free.saturating_add(reclaimable) >= required {
        Space::Reclaim
    } else {
        Space::Refuse
    }
}
fn preflight(db: &mut Store, auth: &CommitAuthority, temp: u64, stats: &WalStats) -> Result<()> {
    let free = db.free_space()?;
    let reclaimable = if !stats.busy && stats.pending_frames == 0 {
        stats.wal_bytes
    } else {
        0
    };
    match space_for(free, temp, reclaimable) {
        Space::Ready => return Ok(()),
        Space::Reclaim => {
            let after = db.wal_checkpoint(auth, CheckpointMode::Truncate)?;
            if !after.busy && space_for(db.free_space()?, temp, 0) == Space::Ready {
                return Ok(());
            }
        }
        Space::Refuse => {}
    }
    tracing::warn!(free, temp, reclaimable, "insufficient staging space");
    Err(Fault::Pressure)
}

type Job = Box<dyn FnOnce(&mut Store, &mut Backend) + Send>;
// Keep the writer single-threaded. Give a waiting bulk job a turn after
// at most eight consecutive controls, preserving FIFO within each lane.
async fn next_job<T>(
    control: &mut mpsc::Receiver<T>,
    bulk: &mut mpsc::Receiver<T>,
    streak: &mut u8,
) -> Option<T> {
    if *streak >= 8
        && let Ok(job) = bulk.try_recv()
    {
        *streak = 0;
        return Some(job);
    }
    tokio::select! {
        biased;
        Some(job) = control.recv() => {
            *streak = streak.saturating_add(1);
            Some(job)
        },
        Some(job) = bulk.recv() => {
            *streak = 0;
            Some(job)
        },
        else => None,
    }
}

enum Backend {
    Single,
    Pair {
        standby: Box<Store>,
        connected: Arc<AtomicBool>,
    },
    Voters {
        group: Arc<Quorum>,
        node: u64,
        runtime: tokio::runtime::Handle,
        cursor: u64,
    },
}
#[derive(Clone)]
pub struct Writer {
    tx: mpsc::Sender<Job>,
    control: mpsc::Sender<Job>,
    admin: PeerId,
    epoch: u64,
    fence: Arc<std::sync::RwLock<u64>>,
    pressure: Arc<AtomicU8>,
}
pub struct Pair {
    pub active: Writer,
    connected: Arc<AtomicBool>,
}
impl Pair {
    pub fn start(primary: Store, mut standby: Store, admin: PeerId) -> Result<Self> {
        standby.install_image(&primary.image()?)?;
        let connected = Arc::new(AtomicBool::new(true));
        let active = Writer::spawn(
            primary,
            admin,
            Backend::Pair {
                standby: Box::new(standby),
                connected: connected.clone(),
            },
        )?;
        Ok(Self { active, connected })
    }
    /// Recovery when only the standby disk is available. The caller must fence the
    /// previous host externally before supplying its exact epoch.
    pub async fn promote_standby(
        mut db: Store,
        admin: PeerId,
        fenced_epoch: Option<u64>,
    ) -> Result<Writer> {
        tokio::task::spawn_blocking(move || {
            let epoch = db.epoch()?;
            if fenced_epoch != Some(epoch) {
                return Err(Fault::Fenced);
            }
            db.verify_chain()?;
            let auth = CommitAuthority {
                peer_id: admin.clone(),
                coordinator_epoch: epoch,
                now_ms: now(),
            };
            db.advance_epoch(&auth, epoch.checked_add(1).ok_or(Fault::Fenced)?)?;
            Writer::start(db, admin)
        })
        .await
        .map_err(|_| Fault::Closed)?
    }
    pub fn set_connected(&self, connected: bool) {
        self.connected.store(connected, SeqCst)
    }
    /// Only the operator can confirm that the previous host is externally fenced.
    pub async fn promote(&self, fenced_epoch: Option<u64>) -> Result<Writer> {
        let old = &self.active;
        if fenced_epoch != Some(old.epoch) {
            return Err(Fault::Fenced);
        }
        let (tx, rx) = oneshot::channel();
        let writer = old.clone();
        old.control
            .send(Box::new(move |_, backend| {
                let result = (|| {
                    writer.check(Priority::P0)?;
                    let Backend::Pair { standby, .. } = std::mem::replace(backend, Backend::Single)
                    else {
                        return Err(Fault::Fenced);
                    };
                    let mut db = *standby;
                    let auth = writer.auth();
                    let next = auth.coordinator_epoch.checked_add(1).ok_or(Fault::Fenced)?;
                    writer.observe_authenticated_epoch(next);
                    db.verify_chain()?;
                    db.advance_epoch(&auth, next)?;
                    Writer::start(db, auth.peer_id)
                })();
                let _ = tx.send(result);
            }))
            .await
            .map_err(|_| Fault::Closed)?;
        rx.await.map_err(|_| Fault::Closed)?
    }
}
impl Writer {
    fn auth(&self) -> CommitAuthority {
        CommitAuthority {
            peer_id: self.admin.clone(),
            coordinator_epoch: self.epoch,
            now_ms: now(),
        }
    }
    pub fn start(store: Store, admin: PeerId) -> Result<Self> {
        Self::spawn(store, admin, Backend::Single)
    }
    /// Reopen a data projection only after the voter has caught up. The factory
    /// runs on the blocking pool and must open the node's private database.
    pub fn supervise(
        group: Arc<Quorum>,
        admin: PeerId,
        open: impl Fn(u64) -> core::Result<Store> + Send + Sync + 'static,
        stop: tokio_util::sync::CancellationToken,
    ) -> tokio::sync::watch::Receiver<Option<(u64, Writer)>> {
        let open = Arc::new(open);
        let mut owners = group.monitor(stop.clone());
        let (tx, rx) = tokio::sync::watch::channel::<Option<(u64, Writer)>>(None);
        tokio::spawn(async move {
            let mut retained: Option<(u64, Writer)> = None;
            loop {
                tokio::select! {
                    _=stop.cancelled()=>break,
                    _=tx.closed()=>break,
                    changed=owners.changed()=>if changed.is_err(){break}
                }
                let current = *owners.borrow_and_update();
                let Some((id, epoch)) = current else {
                    // Unknown authority withdraws readiness, but is not evidence
                    // of a newer epoch. Cached handles still require fresh quorum
                    // for every execute, heartbeat and dispatch.
                    tx.send_replace(None);
                    continue;
                };
                if let Some((owner, w)) = &retained {
                    let health = w.check(Priority::P0);
                    if (*owner, w.epoch()) == (id, epoch) && !matches!(health, Err(Fault::Fenced)) {
                        // Pressure is local to this writer. Reopening its database
                        // must not clear backpressure.
                        if health.is_err() {
                            tx.send_replace(None);
                            continue;
                        }
                        if tx.borrow().is_none()
                            && w.heartbeat().await.is_ok()
                            && !stop.is_cancelled()
                            && *owners.borrow() == current
                        {
                            tx.send_replace(retained.clone());
                        }
                        continue;
                    }
                    w.observe_authenticated_epoch(u64::MAX);
                    retained = None;
                    tx.send_replace(None);
                }
                let factory = open.clone();
                let Ok(Ok(db)) = tokio::task::spawn_blocking(move || factory(id)).await else {
                    tracing::warn!(id, "data store unavailable");
                    continue;
                };
                match Self::replicated(group.clone(), id, db, admin.clone()).await {
                    Ok(w)
                        if w.epoch() == epoch
                            && w.heartbeat().await.is_ok()
                            && !stop.is_cancelled()
                            && *owners.borrow() == current =>
                    {
                        retained = Some((id, w));
                        tx.send_replace(retained.clone());
                    }
                    _ => tracing::warn!(id, epoch, "waiting for recovery"),
                }
            }
            if let Some((_, w)) = retained {
                w.observe_authenticated_epoch(u64::MAX)
            }
            tx.send_replace(None);
        });
        rx
    }
    pub async fn replicated(
        group: Arc<Quorum>,
        node: u64,
        mut db: Store,
        admin: PeerId,
    ) -> Result<Self> {
        let (owner, epoch) = group.active().await?;
        if owner != node {
            return Err(Fault::Fenced);
        }
        let records = group.records_after(node, 0).await?;
        let cursor = records.len() as u64;
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            if let Some(last) = records.last() {
                db.install_image(last)?;
            }
            let old = db.epoch()?;
            if old > epoch {
                return Err(Fault::Fenced);
            }
            if old < epoch {
                db.advance_epoch(
                    &CommitAuthority {
                        peer_id: admin.clone(),
                        coordinator_epoch: old,
                        now_ms: now(),
                    },
                    epoch,
                )?
            }
            // Establish the initial database and each new epoch durably before serving.
            let mut cursor = cursor;
            if cursor == 0 || old < epoch {
                let image = db.image()?;
                cursor = runtime
                    .block_on(group.append_expected(node, epoch, cursor, image))?
                    .seq;
            }
            Self::spawn(
                db,
                admin,
                Backend::Voters {
                    group,
                    node,
                    runtime,
                    cursor,
                },
            )
        })
        .await
        .map_err(|_| Fault::Closed)?
    }
    fn spawn(mut store: Store, admin: PeerId, mut backend: Backend) -> Result<Self> {
        let epoch = store.epoch()?;
        let fence = Arc::new(std::sync::RwLock::new(epoch));
        store.bind_fence(fence.clone());
        let (tx, mut rx) = mpsc::channel::<Job>(512);
        let (control, mut urgent) = mpsc::channel::<Job>(32);
        let runtime = tokio::runtime::Builder::new_current_thread().build()?;
        std::thread::Builder::new()
            .name("ctxbus-sqlite".into())
            .spawn(move || {
                let mut streak = 0;
                while let Some(job) = runtime.block_on(next_job(&mut urgent, &mut rx, &mut streak))
                {
                    job(&mut store, &mut backend)
                }
            })?;
        Ok(Self {
            tx,
            control,
            admin,
            epoch,
            fence,
            pressure: Arc::new(AtomicU8::new(0)),
        })
    }
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn observe_authenticated_epoch(&self, higher: u64) {
        if let Ok(mut current) = self.fence.write() {
            *current = (*current).max(higher);
        }
    }
    pub fn check(&self, p: Priority) -> Result<()> {
        if *self.fence.read().map_err(|_| Fault::Fenced)? != self.epoch {
            return Err(Fault::Fenced);
        }
        let pressure = self.pressure.load(SeqCst);
        if pressure == 3 || pressure >= 2 && p == Priority::P3 {
            return Err(Fault::Pressure);
        }
        Ok(())
    }
    fn single_preflight(&self, db: &mut Store, auth: &CommitAuthority) -> Result<()> {
        if self.pressure.load(SeqCst) >= 2 {
            return Err(Fault::Pressure);
        }
        // Standalone commits do not stage database images. Reserve space for
        // an inline batch and its WAL, independently of the control reserve.
        let stats = db.wal_stats()?;
        let temp = (core::store::PAGE_BYTES as u64).saturating_mul(2);
        preflight(db, auth, temp, &stats)
    }
    pub fn disk_sample(&self, available: u64) {
        let state = match available {
            0 => 3,
            1..=67108864 => 2,
            67108865..=134217728 => 1,
            _ => 0,
        };
        if state > 0 {
            tracing::warn!(available, "database free space low")
        }
        self.pressure.store(state, SeqCst)
    }
    fn lane(&self, priority: Priority) -> &mpsc::Sender<Job> {
        if priority == Priority::P0 {
            &self.control
        } else {
            &self.tx
        }
    }
    pub async fn execute<T: Send + 'static>(
        &self,
        p: Priority,
        f: impl FnOnce(&mut Store, &CommitAuthority) -> core::Result<T> + Send + 'static,
    ) -> Result<T> {
        self.execute_inner(p, move |db, a| Ok(f(db, a)?)).await
    }
    async fn execute_inner<T: Send + 'static>(
        &self,
        p: Priority,
        f: impl FnOnce(&mut Store, &CommitAuthority) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.check(p)?;
        let (tx, rx) = oneshot::channel();
        let writer = self.clone();
        self.lane(p)
            .send(Box::new(move |db, backend| {
                let result = writer.check(p).and_then(|_| {
                    let auth = writer.auth();
                    if db.epoch()? != writer.epoch {
                        return Err(Fault::Fenced);
                    }
                    match backend {
                        Backend::Single => {
                            if p == Priority::P2 {
                                writer.single_preflight(db, &auth)?;
                            }
                            return f(db, &auth);
                        }
                        Backend::Pair { connected, .. } if !connected.load(SeqCst) => {
                            return Err(Fault::Fenced);
                        }
                        Backend::Voters {
                            group,
                            node,
                            runtime,
                            ..
                        } => {
                            let (active, epoch) = runtime
                                .block_on(group.active())
                                .map_err(|_| Fault::Fenced)?;
                            writer.observe_authenticated_epoch(epoch);
                            if active != *node || epoch != writer.epoch {
                                return Err(Fault::Fenced);
                            }
                        }
                        _ => {}
                    }
                    // Stage privately. No transaction or SQLite lock crosses a quorum wait.
                    // The private database and serialized image can coexist.
                    let stats = db.wal_stats()?;
                    let temp = stats
                        .db_bytes
                        .saturating_add(stats.pending_frames.saturating_mul(stats.page_size))
                        .saturating_mul(2);
                    preflight(db, &auth, temp, &stats)?;
                    let mut staged = db.staged_copy()?;
                    let value = f(&mut staged.db, &auth)?;
                    let image = staged.db.image()?;
                    writer.check(p)?;
                    match backend {
                        Backend::Pair { standby, connected } => {
                            if !connected.load(SeqCst) {
                                return Err(Fault::Fenced);
                            }
                            standby.install_image(&image)?;
                        }
                        Backend::Voters {
                            group,
                            node,
                            runtime,
                            cursor,
                        } => {
                            let receipt = runtime
                                .block_on(group.append_expected(
                                    *node,
                                    writer.epoch,
                                    *cursor,
                                    image.clone(),
                                ))
                                .map_err(|_| Fault::Fenced)?;
                            *cursor = receipt.seq;
                        }
                        Backend::Single => unreachable!(),
                    }
                    if let Err(e) = db.commit_staged(staged) {
                        writer.observe_authenticated_epoch(u64::MAX);
                        return Err(e.into());
                    }
                    writer.check(p)?;
                    Ok(value)
                });
                let _ = tx.send(result);
            }))
            .await
            .map_err(|_| Fault::Closed)?;
        rx.await.map_err(|_| Fault::Closed)?
    }
    /// A heartbeat or external send requires a fresh authority check at the writer.
    pub async fn heartbeat(&self) -> Result<(u64, Seq)> {
        let (tx, rx) = oneshot::channel();
        let w = self.clone();
        self.control
            .send(Box::new(move |db, backend| {
                let result = (|| {
                    w.check(Priority::P0)?;
                    match backend {
                        Backend::Pair { connected, .. } if !connected.load(SeqCst) => {
                            return Err(Fault::Fenced);
                        }
                        Backend::Voters {
                            group,
                            node,
                            runtime,
                            ..
                        } => {
                            let (owner, epoch) = runtime
                                .block_on(group.active())
                                .map_err(|_| Fault::Fenced)?;
                            w.observe_authenticated_epoch(epoch);
                            if owner != *node || epoch != w.epoch {
                                return Err(Fault::Fenced);
                            }
                        }
                        _ => {}
                    }
                    if db.epoch()? != w.epoch {
                        return Err(Fault::Fenced);
                    }
                    w.check(Priority::P0)?;
                    Ok((w.epoch, db.head()?))
                })();
                let _ = tx.send(result);
            }))
            .await
            .map_err(|_| Fault::Closed)?;
        rx.await.map_err(|_| Fault::Closed)?
    }
    pub async fn maintain(&self, through: Option<Seq>) -> Result<WalStats> {
        if let Some(seq) = through {
            self.execute_inner(Priority::P0, move |db, a| {
                let plan = db.archive_plan(seq)?;
                let payload = plan["hot_bytes_estimate"]
                    .as_u64()
                    .ok_or(core::Error::Schema)?;
                let rows = plan["event_count"].as_u64().ok_or(core::Error::Schema)?;
                // JSONL envelope overhead plus space for the deletion WAL.
                let temp = payload
                    .saturating_add(rows.saturating_mul(2048))
                    .saturating_mul(2);
                let stats = db.wal_stats()?;
                preflight(db, a, temp, &stats)?;
                Ok(db.archive(a, seq)?)
            })
            .await?;
        }
        let (tx, rx) = oneshot::channel();
        let w = self.clone();
        self.tx
            .send(Box::new(move |db, _| {
                let result = (|| {
                    w.check(Priority::P0)?;
                    let a = w.auth();
                    let stats = db.wal_checkpoint(&a, CheckpointMode::Passive)?;
                    if !stats.busy && stats.pending_frames == 0 {
                        Ok(db.wal_checkpoint(&a, CheckpointMode::Truncate)?)
                    } else {
                        Ok(stats)
                    }
                })();
                let _ = tx.send(result);
            }))
            .await
            .map_err(|_| Fault::Closed)?;
        rx.await.map_err(|_| Fault::Closed)?
    }
    pub async fn maintenance_loop(&self, stop: tokio_util::sync::CancellationToken) -> Result<()> {
        let mut timer = tokio::time::interval(std::time::Duration::from_secs(30));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut ticks = 0;
        let mut draining = false;
        loop {
            tokio::select! {_=stop.cancelled()=>return Ok(()),_=timer.tick()=>{}}
            ticks += 1;
            if ticks == 121 || draining {
                ticks = 1;
                draining = false;
                match self.execute(Priority::P2, |db, a| db.prune_batch(a)).await {
                    Ok(report) if report["backlog"] == true => {
                        draining = true;
                        tracing::warn!(removed=%report["counts"],remaining_at_least=%report["remaining_at_least"],"retention backlog remains; retrying in 30 seconds");
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(%e,"retention pruning failed; retrying next hour"),
                }
            }
            let (tx, rx) = oneshot::channel();
            self.tx
                .send(Box::new(move |db, _| {
                    let _ = tx.send(db.free_space());
                }))
                .await
                .map_err(|_| Fault::Closed)?;
            match rx.await.map_err(|_| Fault::Closed)? {
                Ok(n) => self.disk_sample(n),
                Err(e) => tracing::warn!(%e,"free space unavailable"),
            }
            match self.maintain(None).await {
                Err(Fault::Fenced) => return Err(Fault::Fenced),
                Err(e) => tracing::warn!(%e,"retrying WAL maintenance next interval"),
                Ok(stats) if stats.busy => tracing::debug!("WAL readers still active"),
                Ok(stats) if stats.wal_bytes == 0 && self.pressure.load(SeqCst) > 0 => {
                    // Re-sample after successful reclamation, never add WAL bytes to free space.
                    if let Ok(free) = self.execute(Priority::P0, |db, _| db.free_space()).await {
                        self.disk_sample(free);
                    }
                }
                _ => {}
            }
        }
    }
    pub async fn dispatch<F, Fut>(&self, intent: OutboundIntent, send: F) -> Result<DeliveryState>
    where
        F: FnOnce(u64, OutboundIntent) -> Fut,
        Fut: Future<Output = DeliveryState>,
    {
        let mut intent = intent;
        intent.payload = ctxbus_core::scrub::SecretScrubber.scrub_json(&intent.payload)?;
        let id = intent.id;
        let saved = intent.clone();
        self.execute(Priority::P0, move |db, a| {
            if let Some((_, token)) = &saved.lease {
                db.check_resource_fence(*token)?;
            }
            db.record_outbound_intent(a, saved)
        })
        .await?;
        self.execute(Priority::P0, move |db, a| db.begin_dispatch(a, id))
            .await?;
        let (epoch, _) = self.heartbeat().await?;
        let state = send(epoch, intent).await;
        self.execute(Priority::P0, move |db, a| {
            db.transition_delivery(a, id, state)
        })
        .await?;
        Ok(state)
    }
    pub async fn recover_outbox(&self) -> Result<Vec<PendingDelivery>> {
        self.execute(Priority::P0, |db, a| {
            let mut items = db.pending_deliveries(a, usize::MAX >> 1)?;
            for item in &mut items {
                if item.state == DeliveryState::Dispatched {
                    db.transition_delivery(a, item.intent.id, DeliveryState::Uncertain)?;
                    item.state = DeliveryState::Uncertain;
                }
            }
            Ok(items)
        })
        .await
    }
}

impl Writer {
    /// Observing a dashboard must never append a replication record.
    pub async fn operator_view(&self, after: u64) -> Result<serde_json::Value> {
        self.operator_view_checked(after, || true).await
    }
    pub async fn operator_view_checked(
        &self,
        after: u64,
        authorized: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<serde_json::Value> {
        let (tx, rx) = oneshot::channel();
        let writer = self.clone();
        self.tx.send(Box::new(move|db,backend|{
            let result=(||{
                writer.check(Priority::P0)?;
                if !authorized(){return Err(core::Error::Denied.into())}
                let mut view=db.operator_view(&writer.auth(),after)?;
                let health=match backend{
                    Backend::Single=>serde_json::json!({}),
                    Backend::Pair{standby,connected}=>serde_json::json!({
                        "mode":"paired","active":"local","standby":if connected.load(SeqCst){"connected"}else{"disconnected"},
                        "standby_seq":standby.head()?,"standby_epoch":standby.epoch()?
                    }),
                    Backend::Voters{group,node,runtime,cursor}=>runtime.block_on(group.diagnostics(*node,*cursor))?,
                };
                if let (Some(map),Some(info))=(view.as_object_mut(),health.as_object()){map.extend(info.clone())}
                Ok(view)
            })();
            let _=tx.send(result);
        })).await.map_err(|_|Fault::Closed)?;
        rx.await.map_err(|_| Fault::Closed)?
    }
}

// The running CLI hub uses standalone mode. Never bypass replication by
// executing an opaque transport operation directly on a replicated store.
impl ctxbus_transport::StoreBackend for Writer {
    fn execute_store(&self, job: ctxbus_transport::StoreJob) -> ctxbus_transport::Result<()> {
        self.enqueue_store(Priority::P2, job)
    }
    fn dashboard_authorized(
        &self,
        operator: PeerId,
        key: [u8; 32],
    ) -> ctxbus_transport::Result<()> {
        use ctxbus_transport::Failure;
        let (tx, rx) = std::sync::mpsc::channel();
        self.enqueue_store(
            Priority::P1,
            Box::new(move |db| {
                let _ = tx.send(
                    db.registered_peer(&operator, &key)
                        .is_ok_and(|p| p.tier == core::AccessTier::Admin),
                );
            }),
        )?;
        if rx.recv().map_err(|_| Failure::Offline)? {
            Ok(())
        } else {
            Err(Failure::Auth)
        }
    }
    fn execute_control(&self, job: ctxbus_transport::StoreJob) -> ctxbus_transport::Result<()> {
        self.enqueue_store(Priority::P0, job)
    }
}
impl Writer {
    fn enqueue_store(
        &self,
        priority: Priority,
        job: ctxbus_transport::StoreJob,
    ) -> ctxbus_transport::Result<()> {
        use ctxbus_transport::Failure;
        let writer = self.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        self.lane(priority)
            .try_send(Box::new(move |db, backend| {
                let result = (|| {
                    if !matches!(backend, Backend::Single) || db.epoch()? != writer.epoch {
                        return Err(Failure::StaleEpoch);
                    }
                    writer.check(priority).map_err(|e| match e {
                        Fault::Pressure => Failure::Busy,
                        _ => Failure::StaleEpoch,
                    })?;
                    if priority == Priority::P2 {
                        writer
                            .single_preflight(db, &writer.auth())
                            .map_err(|_| Failure::Busy)?;
                    }
                    job(db);
                    Ok(())
                })();
                let _ = tx.send(result);
            }))
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => Failure::Busy,
                _ => Failure::Offline,
            })?;
        rx.recv().map_err(|_| Failure::Offline)?
    }
}

#[tokio::test]
async fn control_overtakes_bulk_but_cannot_starve_it() {
    let (a, mut controls) = mpsc::channel(10);
    let (b, mut bulk) = mpsc::channel(2);
    b.try_send(100).unwrap();
    b.try_send(101).unwrap();
    for i in 0..10 {
        a.try_send(i).unwrap();
    }
    drop((a, b));
    let mut streak = 0;
    for expected in [0, 1, 2, 3, 4, 5, 6, 7, 100, 8, 9, 101] {
        assert_eq!(
            next_job(&mut controls, &mut bulk, &mut streak).await,
            Some(expected)
        );
    }
    assert!(
        next_job(&mut controls, &mut bulk, &mut streak)
            .await
            .is_none()
    );
}

#[test]
fn disk_preflight_reserves_controls_and_requires_real_reclamation() {
    let free = CONTROL_RESERVE + 1024;
    assert_eq!(space_for(free, 1024, 0), Space::Ready);
    assert_eq!(space_for(free, 4096, 0), Space::Refuse);
    assert_eq!(space_for(free, 4096, 3072), Space::Reclaim);
    assert_eq!(space_for(free + 3072, 4096, 0), Space::Ready);
    assert_eq!(space_for(u64::MAX, u64::MAX, 0), Space::Refuse);
}
