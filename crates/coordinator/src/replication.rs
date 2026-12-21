//! OpenRaft ordering. Every voter has an independent WAL and durable checkpoint.
use ctxbus_core::{ReplicaFile, canonical};
use ctxbus_transport::{Stream, StreamExt};
use openraft::{EntryPayload, OptionalSend, storage::*, type_config::alias::*};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fmt::Debug,
    io,
    ops::RangeBounds,
    path::Path,
    sync::{Arc, Mutex},
};
// Embedded voters flush independent WALs. Allow multiple missed heartbeats
// during durable writes, while keeping authority checks bounded.
const HEARTBEAT_MS: u64 = 250;
const READ_TIMEOUT: Duration = Duration::from_secs(3);
const WRITE_TIMEOUT: Duration = Duration::from_secs(6);

type Res<T> = io::Result<T>;
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Command {
    Promote {
        node: u64,
        previous: u64,
    },
    Write {
        node: u64,
        epoch: u64,
        seq: u64,
        body: Vec<u8>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Receipt {
    pub epoch: u64,
    pub seq: u64,
    pub index: u64,
    pub accepted: bool,
}
openraft::declare_raft_types!(pub C: D=Command,R=Receipt);
type Id = LogIdOf<C>;
type Entry = EntryOf<C>;
type Meta = SnapshotMetaOf<C>;
#[derive(Default, Serialize, Deserialize)]
struct Logs {
    vote: Option<VoteOf<C>>,
    committed: Option<Id>,
    purged: Option<Id>,
    entries: BTreeMap<u64, Entry>,
}
#[derive(Default, Serialize, Deserialize, Clone)]
struct State {
    meta: Meta,
    epoch: u64,
    active: Option<u64>,
    records: Vec<Vec<u8>>,
}
struct Disk {
    db: ReplicaFile,
    log: Logs,
    state: State,
}
#[derive(Clone)]
pub struct Journal(Arc<Mutex<Disk>>);
fn err(e: impl ToString) -> io::Error {
    io::Error::other(e.to_string())
}
impl Journal {
    pub async fn open(path: &Path) -> Res<Self> {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let db = ReplicaFile::open(&path).map_err(err)?;
            let load = |k| db.load(k).map_err(err);
            let log = load("log")?
                .map(|b| serde_json::from_slice(&b))
                .transpose()?
                .unwrap_or_default();
            let state = load("checkpoint")?
                .map(|b| serde_json::from_slice(&b))
                .transpose()?
                .unwrap_or_default();
            Ok(Self(Arc::new(Mutex::new(Disk { db, log, state }))))
        })
        .await
        .map_err(err)?
    }
    async fn access<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Disk) -> Res<T> + Send + 'static,
    ) -> Res<T> {
        let disk = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut d = disk.lock().map_err(err)?;
            f(&mut d)
        })
        .await
        .map_err(err)?
    }
    async fn edit(&self, f: impl FnOnce(&mut Logs) + Send + 'static) -> Res<()> {
        self.access(move |d| {
            f(&mut d.log);
            d.db.save("log", &serde_json::to_vec(&d.log)?).map_err(err)
        })
        .await
    }
}
impl RaftLogReader<C> for Journal {
    async fn try_get_log_entries<R: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: R,
    ) -> Res<Vec<Entry>> {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        self.access(move |d| {
            Ok(d.log
                .entries
                .range(bounds)
                .map(|(_, e)| e.clone())
                .collect())
        })
        .await
    }
    async fn read_vote(&mut self) -> Res<Option<VoteOf<C>>> {
        self.access(|d| Ok(d.log.vote)).await
    }
}
impl RaftLogStorage<C> for Journal {
    type LogReader = Self;
    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }
    async fn get_log_state(&mut self) -> Res<LogState<C>> {
        self.access(|d| {
            Ok(LogState {
                last_purged_log_id: d.log.purged,
                last_log_id: d
                    .log
                    .entries
                    .last_key_value()
                    .map(|(_, e)| e.log_id)
                    .or(d.log.purged),
            })
        })
        .await
    }
    async fn save_vote(&mut self, v: &VoteOf<C>) -> Res<()> {
        let v = *v;
        self.edit(move |l| l.vote = Some(v)).await
    }
    async fn save_committed(&mut self, c: Option<Id>) -> Res<()> {
        self.edit(move |l| l.committed = c).await
    }
    async fn read_committed(&mut self) -> Res<Option<Id>> {
        self.access(|d| Ok(d.log.committed)).await
    }
    async fn append<I>(&mut self, entries: I, cb: IOFlushed<C>) -> Res<()>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let batch: Vec<_> = entries.into_iter().collect();
        self.edit(move |l| {
            for e in batch {
                l.entries.insert(e.log_id.index, e);
            }
        })
        .await?;
        cb.io_completed(Ok(()));
        Ok(())
    }
    async fn truncate_after(&mut self, id: Option<Id>) -> Res<()> {
        self.edit(move |l| l.entries.retain(|i, _| id.is_some_and(|x| *i <= x.index)))
            .await
    }
    async fn purge(&mut self, id: Id) -> Res<()> {
        self.edit(move |l| {
            l.purged = Some(id);
            l.entries.retain(|i, _| *i > id.index)
        })
        .await
    }
}
type Snap = SnapshotOf<C, Vec<u8>>;
impl RaftSnapshotBuilder<C> for Journal {
    type SnapshotData = Vec<u8>;
    async fn build_snapshot(&mut self) -> Res<Snap> {
        self.access(|d| {
            let bytes = serde_json::to_vec(&d.state)?;
            Ok(Snapshot {
                meta: d.state.meta.clone(),
                snapshot: serde_json::to_vec(&(canonical::digest(&bytes), bytes))?,
            })
        })
        .await
    }
}
impl RaftStateMachine<C> for Journal {
    type SnapshotBuilder = Self;
    type SnapshotData = Vec<u8>;
    async fn applied_state(&mut self) -> Res<(Option<Id>, StoredMembershipOf<C>)> {
        self.access(|d| {
            Ok((
                d.state.meta.last_log_id,
                d.state.meta.last_membership.clone(),
            ))
        })
        .await
    }
    async fn apply<S>(&mut self, mut entries: S) -> Res<()>
    where
        S: Stream<Item = Res<EntryResponder<C>>> + Unpin + OptionalSend,
    {
        while let Some(item) = entries.next().await {
            let (e, r) = item?;
            let receipt = self
                .access(move |d| {
                    let state = &mut d.state;
                    state.meta.last_log_id = Some(e.log_id);
                    let accepted = match e.payload {
                        EntryPayload::Membership(m) => {
                            state.meta.last_membership =
                                openraft::StoredMembership::new(Some(e.log_id), m);
                            true
                        }
                        EntryPayload::Blank => true,
                        EntryPayload::Normal(Command::Promote { node, previous })
                            if previous == state.epoch =>
                        {
                            state.epoch += 1;
                            state.active = Some(node);
                            true
                        }
                        EntryPayload::Normal(Command::Write {
                            node,
                            epoch,
                            seq,
                            body,
                        }) if state.active == Some(node)
                            && epoch == state.epoch
                            && seq == state.records.len() as u64 + 1 =>
                        {
                            state.records.push(body);
                            true
                        }
                        _ => false,
                    };
                    d.db.save("checkpoint", &serde_json::to_vec(state)?)
                        .map_err(err)?;
                    Ok(Receipt {
                        accepted,
                        index: e.log_id.index,
                        epoch: state.epoch,
                        seq: state.records.len() as u64,
                    })
                })
                .await?;
            if let Some(r) = r {
                r.send(receipt)
            }
        }
        Ok(())
    }
    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }
    async fn get_current_snapshot(&mut self) -> Res<Option<Snap>> {
        if self.applied_state().await?.0.is_none() {
            return Ok(None);
        }
        self.build_snapshot().await.map(Some)
    }
    async fn install_snapshot(&mut self, meta: &Meta, bytes: Vec<u8>) -> Res<()> {
        let (hash, data): (String, Vec<u8>) = serde_json::from_slice(&bytes)?;
        let state: State = serde_json::from_slice(&data)?;
        if hash != canonical::digest(&data) || state.meta != *meta {
            return Err(err("checkpoint mismatch"));
        }
        self.access(move |d| {
            d.db.save("checkpoint", &data).map_err(err)?;
            d.state = state;
            Ok(())
        })
        .await
    }
}
impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            Self::Promote { .. } => "promote",
            Self::Write { .. } => "write",
        })
    }
}
use openraft::{
    BasicNode, Raft,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, RaftNetworkV2},
    raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse},
};
use std::{
    collections::BTreeSet,
    sync::{RwLock, Weak},
    time::Duration,
};
type Engine = Raft<C, Journal>;
#[derive(Default)]
struct Links {
    nodes: BTreeMap<u64, Engine>,
    isolated: BTreeSet<u64>,
}
#[derive(Clone)]
struct Link {
    source: u64,
    target: u64,
    links: Weak<RwLock<Links>>,
}
impl Link {
    fn peer(&self) -> Result<Engine, Unreachable<C>> {
        let unavailable = || Unreachable::from_string("disconnected voter");
        let net = self.links.upgrade().ok_or_else(unavailable)?;
        let net = net.read().map_err(|_| unavailable())?;
        if net.isolated.contains(&self.source)
            || net.isolated.contains(&self.target)
            || !net.nodes.contains_key(&self.source)
        {
            return Err(unavailable());
        }
        net.nodes.get(&self.target).cloned().ok_or_else(unavailable)
    }
}
impl RaftNetworkFactory<C> for Link {
    type Network = Self;
    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Self {
        Self {
            target,
            ..self.clone()
        }
    }
}
impl RaftNetworkV2<C> for Link {
    type SnapshotData = Vec<u8>;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        _: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        self.peer()?
            .append_entries(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        _: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.peer()?
            .vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<C>,
        _: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.peer()?
            .pre_vote(rpc)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
    async fn full_snapshot(
        &mut self,
        v: VoteOf<C>,
        s: Snap,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let peer = self.peer()?;
        tokio::select! {r=peer.install_full_snapshot(v,s)=>r.map_err(|e|StreamingError::Unreachable(Unreachable::new(&e))),_=cancel=>Err(StreamingError::Unreachable(Unreachable::from_string("cancelled")))}
    }
}
/// Embedded voter network with independently stoppable engines.
pub struct Quorum {
    links: Arc<RwLock<Links>>,
    journals: BTreeMap<u64, Journal>,
    witness: Option<u64>,
    serial: tokio::sync::Mutex<()>,
}
impl Quorum {
    pub async fn open(dir: &Path, count: u64, witness: Option<u64>) -> Res<Self> {
        if count < 3 || witness.is_some_and(|w| w == 0 || w > count) {
            return Err(err("invalid voter topology"));
        }
        let links = Arc::new(RwLock::new(Links::default()));
        let mut journals = BTreeMap::new();
        for id in 1..=count {
            let j = Journal::open(&dir.join(format!("replica-{id}.db"))).await?;
            journals.insert(id, j);
        }
        let mut bootstrap = true;
        for (&id, journal) in &journals {
            bootstrap &= journal
                .access(move |d| {
                    let identity = serde_json::to_vec(&(id, count, witness))?;
                    match d.db.load("topology").map_err(err)? {
                        Some(b) if b != identity => return Err(err("replica topology mismatch")),
                        None => d.db.save("topology", &identity).map_err(err)?,
                        _ => {}
                    }
                    Ok(d.log.entries.is_empty()
                        && d.log.purged.is_none()
                        && d.log.vote.is_none()
                        && d.state.meta.last_log_id.is_none())
                })
                .await?;
        }
        let q = Self {
            links,
            journals,
            witness,
            serial: tokio::sync::Mutex::new(()),
        };
        for id in 1..=count {
            q.start(id).await?
        }
        if bootstrap {
            let nodes = (1..=count)
                .map(|id| (id, BasicNode::new(id.to_string())))
                .collect::<BTreeMap<_, _>>();
            q.engine(1)?.initialize(nodes).await.map_err(err)?;
        }
        Ok(q)
    }
    fn engine(&self, id: u64) -> Res<Engine> {
        self.links
            .read()
            .map_err(err)?
            .nodes
            .get(&id)
            .cloned()
            .ok_or_else(|| err("stopped voter"))
    }
    pub async fn start(&self, id: u64) -> Res<()> {
        if self.engine(id).is_ok() {
            return Err(err("voter running"));
        }
        let cfg = openraft::Config {
            heartbeat_interval: HEARTBEAT_MS,
            election_timeout_min: 5 * HEARTBEAT_MS,
            election_timeout_max: 9 * HEARTBEAT_MS,
            ..Default::default()
        }
        .validate()
        .map_err(err)?;
        let factory = Link {
            links: Arc::downgrade(&self.links),
            source: id,
            target: 0,
        };
        let j = self.journals.get(&id).ok_or_else(|| err("unknown voter"))?;
        let raft = Raft::new(id, Arc::new(cfg), factory, j.clone(), j.clone())
            .await
            .map_err(err)?;
        self.links.write().map_err(err)?.nodes.insert(id, raft);
        Ok(())
    }
    pub async fn stop(&self, id: u64) -> Res<()> {
        let engine = self
            .links
            .write()
            .map_err(err)?
            .nodes
            .remove(&id)
            .ok_or_else(|| err("unknown voter"))?;
        engine.shutdown().await.map_err(err)
    }
    pub fn isolate(&self, id: u64, isolated: bool) -> Res<()> {
        let mut l = self.links.write().map_err(err)?;
        if isolated {
            l.isolated.insert(id);
        } else {
            l.isolated.remove(&id);
        }
        Ok(())
    }
    fn online(&self) -> Res<Vec<u64>> {
        let l = self.links.read().map_err(err)?;
        let ids: Vec<_> = l
            .nodes
            .keys()
            .filter(|id| !l.isolated.contains(id))
            .copied()
            .collect();
        if ids.len() <= self.journals.len() / 2 {
            return Err(err("minority"));
        }
        Ok(ids)
    }
    async fn leader(&self) -> Res<(u64, Engine)> {
        let ids = self.online()?;
        for id in ids {
            let r = self.engine(id)?;
            if r.current_leader().await == Some(id) {
                tokio::time::timeout(
                    READ_TIMEOUT,
                    r.ensure_linearizable(openraft::ReadPolicy::ReadIndex),
                )
                .await
                .map_err(err)?
                .map_err(err)?;
                return Ok((id, r));
            }
        }
        Err(err("no confirmed leader"))
    }
    async fn status(&self, id: u64) -> Res<(Option<u64>, u64, u64)> {
        self.journals
            .get(&id)
            .ok_or_else(|| err("unknown node"))?
            .access(|d| Ok((d.state.active, d.state.epoch, d.state.records.len() as u64)))
            .await
    }
    /// Publish only a quorum-confirmed data owner. Losing quorum clears readiness.
    pub fn monitor(
        self: &Arc<Self>,
        stop: tokio_util::sync::CancellationToken,
    ) -> tokio::sync::watch::Receiver<Option<(u64, u64)>> {
        let q = self.clone();
        let (tx, rx) = tokio::sync::watch::channel(None);
        tokio::spawn(async move {
            loop {
                // Leave a full interval after each probe. A slow ReadIndex should
                // not queue another immediately ahead of application writes.
                let owner = tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    _ = tx.closed() => break,
                    result = q.active() => result.ok(),
                };
                tx.send_replace(owner);
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tx.closed() => break,
                    _ = tokio::time::sleep(Duration::from_millis(HEARTBEAT_MS)) => {}
                }
            }
            tx.send_replace(None);
        });
        rx
    }
    /// Run on each authority check. A witness may lead consensus, but never serves.
    pub async fn active(&self) -> Res<(u64, u64)> {
        let _guard = self.serial.lock().await;
        let (leader, r) = self.leader().await?;
        let (owner, epoch, seq) = self.status(leader).await?;
        let data: Vec<_> = self
            .online()?
            .into_iter()
            .filter(|id| Some(*id) != self.witness)
            .collect();
        let target = owner.filter(|o| data.contains(o)).unwrap_or(data[0]);
        if self.status(target).await? != (owner, epoch, seq) {
            return Err(err("catching up"));
        }
        if owner == Some(target) {
            return Ok((target, epoch));
        }
        let res = tokio::time::timeout(
            WRITE_TIMEOUT,
            r.client_write(Command::Promote {
                node: target,
                previous: epoch,
            }),
        )
        .await
        .map_err(err)?
        .map_err(err)?;
        if !res.data.accepted {
            return Err(err("lost promotion"));
        }
        self.wait_for(target, res.data.epoch, seq).await?;
        Ok((target, res.data.epoch))
    }
    async fn wait_for(&self, id: u64, epoch: u64, seq: u64) -> Res<()> {
        for _ in 0..200 {
            if self.status(id).await? == (Some(id), epoch, seq) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await
        }
        Err(err("replica catch-up timeout"))
    }
    pub async fn append(&self, node: u64, epoch: u64, body: Vec<u8>) -> Res<Receipt> {
        let head = self.status(node).await?.2;
        self.append_expected(node, epoch, head, body).await
    }
    pub(crate) async fn append_expected(
        &self,
        node: u64,
        epoch: u64,
        expected: u64,
        body: Vec<u8>,
    ) -> Res<Receipt> {
        let _guard = self.serial.lock().await;
        let (leader, r) = self.leader().await?;
        let (active, current, head) = self.status(leader).await?;
        if head != expected
            || !self.online()?.contains(&node)
            || active != Some(node)
            || epoch != current
            || self.status(node).await? != (active, current, head)
        {
            return Err(err("fenced"));
        }
        let result = tokio::time::timeout(
            WRITE_TIMEOUT,
            r.client_write(Command::Write {
                node,
                epoch,
                seq: head + 1,
                body,
            }),
        )
        .await
        .map_err(err)?
        .map_err(err)?
        .data;
        if !result.accepted {
            return Err(err("stale epoch"));
        }
        self.wait_for(node, epoch, result.seq).await?;
        Ok(result)
    }
    pub async fn records_after(&self, node: u64, seq: u64) -> Res<Vec<Vec<u8>>> {
        if Some(node) == self.witness || !self.online()?.contains(&node) {
            return Err(err("non-serving replica"));
        }
        let (leader, _) = self.leader().await?;
        if self.status(node).await? != self.status(leader).await? {
            return Err(err("catching up"));
        }
        self.journals[&node]
            .access(move |d| Ok(d.state.records.iter().skip(seq as usize).cloned().collect()))
            .await
    }
}

impl Quorum {
    /// Read-only operator telemetry. Never triggers an election or transfers a checkpoint.
    pub(crate) async fn diagnostics(&self, owner: u64, cursor: u64) -> Res<serde_json::Value> {
        let online: BTreeSet<_> = {
            let links = self.links.read().map_err(err)?;
            links
                .nodes
                .keys()
                .filter(|id| !links.isolated.contains(id))
                .copied()
                .collect()
        };
        let mut voters = Vec::new();
        for &id in self.journals.keys() {
            let (_, epoch, applied) = self.status(id).await?;
            let role = if self.witness == Some(id) {
                "witness"
            } else if owner == id {
                "active"
            } else {
                "standby"
            };
            voters.push(serde_json::json!({"id":id,"role":role,"online":online.contains(&id),"epoch":epoch,"applied":applied,"lag":cursor.saturating_sub(applied)}));
        }
        Ok(
            serde_json::json!({"mode":"embedded_raft","active":owner,"witness":self.witness,"standby":voters.iter().filter(|v|v["role"]=="standby").count(),"majority":online.len()>self.journals.len()/2,"voters":voters}),
        )
    }
}
