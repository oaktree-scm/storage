use crate::StorageError;
use crate::segment_cas::RawCasWireFrame;
use oaktree_crypto::ObjectId;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::{Arc, Condvar, Mutex, OnceLock};

pub trait ObjectSource: Send + Sync {
    fn fetch(
        &self,
        wanted: &[ObjectId],
        keep: &mut dyn FnMut(&[RawCasWireFrame]) -> Result<(), StorageError>,
    ) -> Result<(), StorageError>;

    fn past(&self, change: &ObjectId, limit: usize) -> Result<Option<Past>, StorageError>;

    fn is_peer(&self) -> bool {
        false
    }
}

pub trait Copies: Send + Sync {
    fn keep(&self, frames: &[RawCasWireFrame]) -> Result<(), StorageError>;
    fn kept_lately(&self, id: &ObjectId) -> bool;

    fn spares(&self, _held: &[ObjectId]) -> Result<Vec<ObjectId>, StorageError> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Position {
    pub id: ObjectId,
    pub parents: Vec<ObjectId>,
    pub depth: u64,
}

#[derive(Debug, Clone)]
pub struct Past {
    pub tree: ObjectId,
    pub changes: Vec<Position>,
}

#[derive(Default)]
pub struct Upstream {
    source: OnceLock<Arc<dyn ObjectSource>>,
    on_the_way: Mutex<HashSet<ObjectId>>,
    arrived: Condvar,
}

struct Claimed<'a> {
    upstream: &'a Upstream,
    ids: Vec<ObjectId>,
}

impl Drop for Claimed<'_> {
    fn drop(&mut self) {
        let mut on_the_way = self.upstream.lock();
        for id in &self.ids {
            on_the_way.remove(id);
        }
        self.upstream.arrived.notify_all();
    }
}

impl Upstream {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashSet<ObjectId>> {
        self.on_the_way.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn install(&self, source: Arc<dyn ObjectSource>) -> bool {
        self.source.set(source).is_ok()
    }

    pub fn source(&self) -> Option<&Arc<dyn ObjectSource>> {
        self.source.get()
    }

    pub fn server(&self) -> Option<&Arc<dyn ObjectSource>> {
        self.source.get().filter(|source| !source.is_peer())
    }

    pub fn has_peers(&self) -> bool {
        self.source.get().is_some_and(|source| source.is_peer())
    }

    pub fn bring(
        &self,
        wanted: &[ObjectId],
        held: impl Fn(&ObjectId) -> bool,
        keep: impl Fn(&[RawCasWireFrame]) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let Some(source) = self.source() else {
            return Ok(());
        };
        let mut seen = HashSet::new();
        let mut missing: Vec<ObjectId> = wanted
            .iter()
            .filter(|id| !held(id) && seen.insert(**id))
            .copied()
            .collect();
        while !missing.is_empty() {
            let mut on_the_way = self.lock();
            let ids: Vec<ObjectId> = missing
                .iter()
                .filter(|id| !on_the_way.contains(id))
                .copied()
                .collect();
            if ids.is_empty() {
                drop(
                    self.arrived
                        .wait(on_the_way)
                        .unwrap_or_else(|e| e.into_inner()),
                );
            } else {
                on_the_way.extend(&ids);
                drop(on_the_way);
                let claimed = Claimed {
                    upstream: self,
                    ids,
                };
                let still: Vec<ObjectId> =
                    claimed.ids.iter().filter(|id| !held(id)).copied().collect();
                if !still.is_empty() {
                    source.fetch(&still, &mut |frames| keep(frames))?;
                }
                let asked: HashSet<ObjectId> = claimed.ids.iter().copied().collect();
                missing.retain(|id| !asked.contains(id));
            }
            missing.retain(|id| !held(id));
        }
        Ok(())
    }
}
