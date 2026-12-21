use crate::{
    DeliveryMode, PeerId, RoomId, Seq,
    hardware::{DiskTier, HardwareProfile},
};
use std::{collections::BTreeMap, time::Duration};

#[derive(Debug, Clone)]
pub struct PeerCandidate {
    pub peer_id: PeerId,
    pub room_id: RoomId,
    pub delivery_mode: DeliveryMode,
    pub last_seq: Seq,
    pub hardware: HardwareProfile,
    pub ram_avail_mb: u64,
    pub load_pct: f32,
    pub healthy: bool,
    pub authenticated: bool,
    pub caught_up: bool,
    pub heartbeat_age: Duration,
    pub in_flight: u32,
}
#[derive(Debug, Clone)]
pub struct HealthPolicy {
    pub heartbeat_ttl: Duration,
    pub max_load_pct: f32,
    pub recovery_load_pct: f32,
    pub min_ram_mb: u64,
    pub saturation_samples: u8,
    pub recovery_samples: u8,
}
impl Default for HealthPolicy {
    fn default() -> Self {
        Self {
            heartbeat_ttl: Duration::from_secs(6),
            max_load_pct: 90.,
            recovery_load_pct: 75.,
            min_ram_mb: 256,
            saturation_samples: 3,
            recovery_samples: 5,
        }
    }
}
impl PeerCandidate {
    fn saturated(&self, p: &HealthPolicy) -> bool {
        self.load_pct >= p.max_load_pct
            || self.ram_avail_mb < p.min_ram_mb.max(self.hardware.ram_total_mb.div_ceil(20))
    }
    fn rank(&self) -> (Seq, u32, u64, u64, DiskTier) {
        let h = &self.hardware;
        (
            self.last_seq,
            h.vcpus,
            h.effective_score(),
            h.ram_total_mb,
            h.disk_tier,
        )
    }
}
#[derive(Default, Debug)]
struct Health {
    saturated: bool,
    consecutive: u8,
}
/// Feed once per heartbeat. Routing requests must never count as samples.
#[derive(Default, Debug)]
pub struct PeerRanker {
    health: BTreeMap<PeerId, Health>,
}
impl PeerRanker {
    pub fn observe(&mut self, c: &PeerCandidate, p: &HealthPolicy) {
        let state = self.health.entry(c.peer_id.clone()).or_default();
        let change = if state.saturated {
            c.load_pct < p.recovery_load_pct
                && c.ram_avail_mb
                    >= 384
                        .max(p.min_ram_mb)
                        .max(c.hardware.ram_total_mb.saturating_mul(8).div_ceil(100))
        } else {
            c.saturated(p)
        };
        if !change {
            state.consecutive = 0;
            return;
        }
        state.consecutive = state.consecutive.saturating_add(1);
        let threshold = if state.saturated {
            p.recovery_samples
        } else {
            p.saturation_samples
        };
        if state.consecutive >= threshold {
            state.saturated = !state.saturated;
            state.consecutive = 0
        }
    }
    pub fn forget(&mut self, id: &PeerId) {
        self.health.remove(id);
    }
    pub fn rank_top<'a>(
        &self,
        candidates: &'a [PeerCandidate],
        room: &RoomId,
        target: Option<&PeerId>,
        policy: &HealthPolicy,
    ) -> Vec<&'a PeerCandidate> {
        let mut pool: Vec<_> = candidates
            .iter()
            .filter(|c| {
                &c.room_id == room
                    && c.healthy
                    && c.authenticated
                    && c.caught_up
                    && c.heartbeat_age <= policy.heartbeat_ttl
                    && c.hardware.vcpus > 0
                    && c.hardware.ram_total_mb > 0
                    && c.ram_avail_mb <= c.hardware.ram_total_mb
                    && (0.0..=100.0).contains(&c.load_pct)
                    && target.map_or(c.delivery_mode == DeliveryMode::Auto, |id| id == &c.peer_id)
            })
            .collect();
        if target.is_some() {
            return pool;
        }
        let saturated = |c: &PeerCandidate| {
            self.health
                .get(&c.peer_id)
                .map_or_else(|| c.saturated(policy), |h| h.saturated)
        };
        if pool.iter().any(|c| !saturated(c)) {
            pool.retain(|c| !saturated(c))
        } else if let Some(&best) = pool.iter().min_by(|a, b| {
            a.load_pct
                .total_cmp(&b.load_pct)
                .then(b.ram_avail_mb.cmp(&a.ram_avail_mb))
        }) {
            pool.retain(|c| c.load_pct == best.load_pct && c.ram_avail_mb == best.ram_avail_mb)
        }
        if let Some(top) = pool.iter().map(|c| c.rank()).max() {
            pool.retain(|c| c.rank() == top)
        }
        pool.sort_by_key(|c| &c.peer_id);
        pool
    }
}
#[derive(Default)]
pub struct PeerBalancer {
    last: BTreeMap<RoomId, PeerId>,
}
impl PeerBalancer {
    pub fn select(&mut self, room: &RoomId, tied: &[&PeerCandidate]) -> Option<PeerId> {
        let min = tied
            .iter()
            .filter(|c| &c.room_id == room)
            .map(|c| c.in_flight)
            .min()?;
        let ids = tied
            .iter()
            .filter(|c| &c.room_id == room && c.in_flight == min)
            .map(|c| &c.peer_id);
        let last = self.last.get(room);
        let id = ids
            .clone()
            .filter(|id| last.is_none_or(|v| *id > v))
            .min()
            .or_else(|| ids.min())?
            .clone();
        self.last.insert(room.clone(), id.clone());
        Some(id)
    }
}
