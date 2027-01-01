//! Ordering waits happen before a worker permit is held.
use super::*;
use ctxbus_core::ranker::{HealthPolicy, PeerBalancer, PeerCandidate, PeerRanker};
use serde_json::Value;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{Mutex, Semaphore, watch};
use tokio_util::sync::CancellationToken;
#[derive(Clone)]
pub struct Step {
    pub peer: PeerId,
    pub message: MessageId,
    pub observed_seq: Seq,
    control: CancellationToken,
    disconnected: CancellationToken,
    writer: Writer,
}
impl Step {
    /// Call between tools, never in the middle of a commit or external effect.
    pub fn checkpoint(&self) -> Result<()> {
        self.writer.check(Priority::P0)?;
        if self.control.is_cancelled() || self.disconnected.is_cancelled() {
            Err(Fault::Cancelled)
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug)]
pub struct Completion {
    pub seq: Seq,
    pub cancelled: bool,
    pub peer: PeerId,
}
pub struct Ticket(watch::Receiver<Option<Completion>>);
impl Ticket {
    pub async fn wait(mut self) -> Result<Completion> {
        let value = self
            .0
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Fault::Closed)?;
        value.clone().ok_or(Fault::Closed)
    }
}
#[derive(Clone)]
struct Running {
    sender: PeerId,
    peer: PeerId,
    control: CancellationToken,
    disconnect: CancellationToken,
    done: watch::Receiver<Option<Completion>>,
    running: bool,
}
#[derive(Default)]
struct Queue {
    jobs: HashMap<MessageId, Running>,
    last: HashMap<(PeerId, RoomId), Vec<MessageId>>,
    paths: HashMap<String, Vec<MessageId>>,
    workers: HashMap<PeerId, Vec<MessageId>>,
    balance: PeerBalancer,
    windows: HashMap<PeerId, watch::Receiver<bool>>,
}
#[derive(Clone)]
pub struct Scheduler {
    writer: Writer,
    queue: Arc<Mutex<Queue>>,
    normal: Arc<Semaphore>,
    control: Arc<Semaphore>,
}
impl Scheduler {
    pub fn new(writer: Writer) -> Self {
        Self {
            writer,
            queue: Default::default(),
            normal: Arc::new(Semaphore::new(15)),
            control: Arc::new(Semaphore::new(1)),
        }
    }
    pub async fn disconnect(&self, sender: &PeerId) -> Result<()> {
        let ids: Vec<_> = self
            .queue
            .lock()
            .await
            .jobs
            .iter()
            .filter(|(_, j)| &j.sender == sender)
            .map(|(id, j)| {
                j.disconnect.cancel();
                *id
            })
            .collect();
        self.writer
            .execute(Priority::P0, move |db, a| {
                for id in ids {
                    db.expire_message_leases(a, id)?;
                }
                Ok(())
            })
            .await
    }
    pub async fn submit<F, Fut>(
        &self,
        e: Envelope,
        depth: u8,
        peers: &[PeerCandidate],
        work: F,
    ) -> Result<Ticket>
    where
        F: FnOnce(Step) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        if depth > 3 || e.hop_count > e.max_hops || e.max_hops > 6 {
            return Err(Fault::Limit);
        }
        let id = e.message_id;
        let target = e.relation.and_then(MessageRelation::target);
        if target == Some(id) {
            return Err(Fault::Cycle);
        }
        let control = e.relation.is_some_and(MessageRelation::control);
        let priority = if control { Priority::P0 } else { Priority::P2 };
        let mut q = self.queue.lock().await;
        let independent = e.relation == Some(MessageRelation::Independent);
        let mut pool = peers.to_vec();
        for c in &mut pool {
            if q.workers.contains_key(&c.peer_id) {
                c.in_flight = c.in_flight.saturating_add(1)
            }
        }
        if independent && e.target_peer_id.is_none() {
            let idle: Vec<_> = pool.iter().filter(|p| p.in_flight == 0).cloned().collect();
            if !PeerRanker::default()
                .rank_top(&idle, &e.to_room, None, &HealthPolicy::default())
                .is_empty()
            {
                pool = idle
            }
        }
        let tied = PeerRanker::default().rank_top(
            &pool,
            &e.to_room,
            e.target_peer_id.as_ref(),
            &HealthPolicy::default(),
        );
        let peer = q.balance.select(&e.to_room, &tied).ok_or(Fault::NoPeer)?;
        let sender = e.origin_peer_id.clone();
        let route = (sender.clone(), e.to_room.clone());
        let mut paths = e
            .affected_paths
            .iter()
            .map(|p| normalized_path(p))
            .collect::<ctxbus_core::Result<Vec<_>>>()?;
        paths.sort_unstable();
        paths.dedup();
        let cancel_only = matches!(e.relation, Some(MessageRelation::Cancel { .. }));
        let manual = matches!(e.event_kind, EventKind::Ack | EventKind::Reply)
            || e.delivery_mode == DeliveryMode::Manual
            || tied
                .iter()
                .any(|c| c.peer_id == peer && c.delivery_mode == DeliveryMode::Manual);
        let waiting_for = target.filter(|id| !q.jobs.contains_key(id));
        let (duplicate, finished, parent_state, trusted_amend) = self
            .writer
            .execute(priority, move |db, a| {
                let origin = CommitAuthority {
                    peer_id: e.origin_peer_id.clone(),
                    ..a.clone()
                };
                let ack = db.commit_scheduled(&origin, &e, |hex, data, sig| {
                    if hex.len() != 64 || !hex.is_ascii() {
                        return false;
                    }
                    let mut key = [0; 32];
                    for (i, v) in key.iter_mut().enumerate() {
                        let Ok(byte) = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16) else {
                            return false;
                        };
                        *v = byte
                    }
                    ctxbus_transport::verify(&key, data, sig)
                })?;
                // Core reserves auto_reply_allowed for UserInput. Amend is a
                // separate control kind: consult its immutable, inherited
                // provenance as the sender, never just the submitted envelope.
                let trusted_amend = if e.event_kind == EventKind::AmendRequest
                    && e.delivery_mode == DeliveryMode::Auto
                {
                    let event = db.room_request(
                        &origin,
                        core::store::RoomRequest::Explain { seq: ack.seq },
                    )?;
                    event["kind"] == EventKind::AmendRequest.as_str()
                        && matches!(
                            event["taint_level"].as_str(),
                            Some("trusted" | "internal_agent")
                        )
                } else {
                    false
                };
                Ok((
                    ack.duplicate,
                    db.inbox_state(a, id)?,
                    waiting_for
                        .map(|parent| db.inbox_state(a, parent))
                        .transpose()?,
                    trusted_amend,
                ))
            })
            .await
            .map_err(|e| {
                if matches!(e, Fault::Storage(ctxbus_core::Error::Missing)) {
                    Fault::UnknownTarget
                } else {
                    e
                }
            })?;
        if duplicate {
            if let Some(job) = q.jobs.get(&id) {
                return Ok(Ticket(job.done.clone()));
            }
            if let Some(seq) = finished.1 {
                return Ok(Ticket(
                    watch::channel(Some(Completion {
                        seq,
                        cancelled: finished.0 == InboxState::Cancelled,
                        peer,
                    }))
                    .1,
                ));
            }
            if finished.0 != InboxState::Queued {
                return Err(Fault::Closed);
            }
        }
        // An accepted but unfinished parent from a previous process must be
        // reconciled before a retry can run its dependent.
        if parent_state.is_some_and(|(_, seq)| seq.is_none()) {
            return Err(Fault::PendingParent);
        }
        let mut deps = Vec::new();
        let mut interrupted = false;
        if let Some(parent) = target.and_then(|t| q.jobs.get(&t)) {
            if control && parent.running {
                parent.control.cancel();
                interrupted = true
            }
            deps.push(Ticket(parent.done.clone()));
        }
        // A failed dependent must release only its own reservations.
        let ordered = !independent && !control;
        if ordered {
            q.last.entry(route.clone()).or_default().push(id);
        }
        q.workers.entry(peer.clone()).or_default().push(id);
        for path in &paths {
            q.paths.entry(path.clone()).or_default().push(id);
        }
        let (tx, rx) = watch::channel(None);
        let job = Running {
            sender: sender.clone(),
            peer: peer.clone(),
            control: CancellationToken::new(),
            disconnect: CancellationToken::new(),
            done: rx.clone(),
            running: false,
        };
        q.jobs.insert(id, job.clone());
        // A single timer releases each noisy origin's waiting batch. No payloads
        // are discarded and control requests bypass the window entirely.
        q.windows.retain(|_, ready| !*ready.borrow());
        let batch = if control {
            None
        } else if let Some(window) = q.windows.get(&sender) {
            Some(window.clone())
        } else {
            let (release, window) = watch::channel(false);
            q.windows.insert(sender, window);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                release.send_replace(true);
            });
            None
        };
        drop(q);
        let scheduler = self.clone();
        let owner = job.peer.clone();
        let worker_route = route.clone();
        let worker_paths = paths.clone();
        let worker = tokio::spawn(async move {
            for dep in deps {
                dep.wait().await?;
            }
            // Resource predecessors impose ordering, not success dependencies.
            loop {
                let barrier = {
                    let q = scheduler.queue.lock().await;
                    // Wait on the nearest predecessor to avoid waking the whole queue.
                    let predecessor = |v: &Vec<MessageId>| {
                        let pos = v.iter().rposition(|n| *n == id)?;
                        pos.checked_sub(1).map(|i| {
                            debug_assert_ne!(v[i], id);
                            v[i]
                        })
                    };
                    q.workers
                        .get(&peer)
                        .and_then(predecessor)
                        .or_else(|| {
                            if ordered {
                                q.last.get(&worker_route).and_then(predecessor)
                            } else {
                                None
                            }
                        })
                        .or_else(|| {
                            worker_paths
                                .iter()
                                .find_map(|path| q.paths.get(path).and_then(predecessor))
                        })
                        .and_then(|n| q.jobs.get(&n))
                        .map(|j| Ticket(j.done.clone()))
                };
                let Some(ticket) = barrier else { break };
                let _ = ticket.wait().await;
            }
            if let Some(mut window) = batch {
                window
                    .wait_for(|ready| *ready)
                    .await
                    .map_err(|_| Fault::Closed)?;
            }
            let semaphore = if control {
                &scheduler.control
            } else {
                &scheduler.normal
            };
            let (_permit, (observed_seq, allowed)) = loop {
                let permit = semaphore.acquire().await.map_err(|_| Fault::Closed)?;
                match scheduler
                    .writer
                    .execute(priority, move |db, a| db.claim_scheduled(a, id))
                    .await
                {
                    Ok(seq) => break (permit, seq),
                    Err(Fault::Storage(ctxbus_core::Error::Held)) => {
                        drop(permit);
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                    Err(e) => return Err(e),
                }
            };
            scheduler
                .queue
                .lock()
                .await
                .jobs
                .get_mut(&id)
                .ok_or(Fault::Closed)?
                .running = true;
            let step = Step {
                peer: peer.clone(),
                message: id,
                observed_seq,
                control: job.control.clone(),
                disconnected: job.disconnect.clone(),
                writer: scheduler.writer.clone(),
            };
            let allowed = allowed || trusted_amend;
            let output = if manual
                || (!cancel_only && !allowed)
                || cancel_only && interrupted
                || step.checkpoint().is_err()
            {
                Ok(Value::Null)
            } else {
                tokio::spawn(async move { work(step).await })
                    .await
                    .unwrap_or(Err(Fault::Closed))
            };
            let mut q = scheduler.queue.lock().await;
            let output = match output {
                Err(e) if !job.control.is_cancelled() && !job.disconnect.is_cancelled() => {
                    return Err(e);
                }
                value => value,
            };
            let cancelled =
                job.control.is_cancelled() || job.disconnect.is_cancelled() || output.is_err();
            let retro = if control { target } else { None };
            let value = output.unwrap_or(Value::Null);
            let seq = scheduler
                .writer
                .execute(Priority::P0, move |db, a| {
                    db.finish_message(a, id, cancelled, retro, &value)
                })
                .await?;
            q.jobs.get_mut(&id).ok_or(Fault::Closed)?.running = false;
            Ok::<_, Fault>(Completion {
                seq,
                cancelled,
                peer,
            })
        });
        // The supervisor owns the sender, so a failed execution closes every
        // dependent ticket only after the durable failure attempt and cleanup.
        let supervisor = self.clone();
        tokio::spawn(async move {
            let result = worker.await.unwrap_or(Err(Fault::Closed));
            let mut q = supervisor.queue.lock().await;
            if let Err(error) = &result {
                let claimed = q.jobs.get(&id).is_some_and(|job| job.running);
                tracing::error!(%id,%error,"scheduler execution failed");
                if let Err(error) = supervisor
                    .writer
                    .execute(Priority::P0, move |db, a| db.fail_execution(a, id, claimed))
                    .await
                {
                    tracing::error!(%id,%error,"failure record unavailable. Reconcile inbox before retry");
                }
            }
            q.jobs.remove(&id);
            fn release<K: Eq + std::hash::Hash>(
                map: &mut HashMap<K, Vec<MessageId>>,
                key: &K,
                id: MessageId,
            ) {
                if let Some(v) = map.get_mut(key) {
                    v.retain(|n| *n != id);
                    if v.is_empty() {
                        map.remove(key);
                    }
                }
            }
            if ordered {
                release(&mut q.last, &route, id);
            }
            release(&mut q.workers, &owner, id);
            for path in paths {
                release(&mut q.paths, &path, id);
            }
            if let Ok(done) = result {
                tx.send_replace(Some(done));
            }
        });
        Ok(Ticket(rx))
    }
}
/// Raw-mode terminals receive a single ordered batch at the next turn boundary.
#[derive(Default)]
pub struct Inbox(std::collections::BTreeMap<Seq, MessageId>);
impl Inbox {
    pub fn enqueue(&mut self, seq: Seq, id: MessageId) {
        self.0.entry(seq).or_insert(id);
    }
    pub fn drain(&mut self, raw: bool) -> Vec<MessageId> {
        if raw {
            vec![]
        } else {
            std::mem::take(&mut self.0).into_values().collect()
        }
    }
}
