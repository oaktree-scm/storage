use crate::segment_cas::SegmentCas;
use oaktree_crypto::ObjectId;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Round {
    next_shard: usize,
    waiting: Vec<ObjectId>,
}

#[derive(Default)]
pub struct Health {
    round: Mutex<Round>,
    damaged: Mutex<HashSet<ObjectId>>,
    checked: AtomicU64,
    healed: AtomicU64,
    rounds: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealthReport {
    pub checked: u64,
    pub healed: u64,
    pub damaged: usize,
    pub rounds: u64,
}

impl Health {
    fn damaged(&self) -> MutexGuard<'_, HashSet<ObjectId>> {
        self.damaged.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn is_damaged(&self, id: &ObjectId) -> bool {
        self.damaged().contains(id)
    }

    pub(crate) fn mark_whole(&self, id: &ObjectId) -> bool {
        self.damaged().remove(id)
    }

    pub(crate) fn note_healed(&self) {
        self.healed.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn suspect(&self, id: &ObjectId) -> bool {
        self.damaged().insert(*id)
    }
}

impl SegmentCas {
    pub fn health(&self) -> HealthReport {
        let health = self.own_health();
        HealthReport {
            checked: health.checked.load(Ordering::Relaxed),
            healed: health.healed.load(Ordering::Relaxed),
            damaged: health.damaged().len(),
            rounds: health.rounds.load(Ordering::Relaxed),
        }
    }

    pub fn check_for(&self, time: Duration) -> usize {
        let health = self.own_health();
        let (started, mut checked) = (Instant::now(), 0);
        let mut round = health.round.lock().unwrap_or_else(|e| e.into_inner());
        while started.elapsed() < time {
            let Some(id) = round.waiting.pop() else {
                match self.ids_of_shard(round.next_shard) {
                    Some(ids) => {
                        round.waiting = ids;
                        round.next_shard += 1;
                        continue;
                    }
                    None => {
                        round.next_shard = 0;
                        health.rounds.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                }
            };
            if !self.contains(&id) {
                continue;
            }
            if self.get(&id).is_ok() {
                health.mark_whole(&id);
            }
            checked += 1;
        }
        health.checked.fetch_add(checked as u64, Ordering::Relaxed);
        checked
    }
}
