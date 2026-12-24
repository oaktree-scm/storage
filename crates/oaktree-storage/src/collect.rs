use crate::StorageError;
use crate::segment_cas::{RawCasWireFrame, SegmentCas};
use oaktree_crypto::ObjectId;
use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

const WASTE_WORTH_MOVING: u64 = 4;
const MOVE_AT_ONCE: u64 = 16 << 20;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Collected {
    pub condemned: usize,
    pub removed: usize,
    pub freed_bytes: u64,
}

impl SegmentCas {
    pub fn collect(
        &self,
        unwanted: &HashSet<ObjectId>,
        grace: Duration,
    ) -> Result<Collected, StorageError> {
        let _only = self.begin_collecting();
        let (condemned, dead) = self.condemn(unwanted, grace);
        let mut collected = Collected {
            condemned,
            ..Collected::default()
        };
        for id in dead {
            collected.removed += usize::from(self.drop_condemned(&id));
        }
        let mut living: BTreeMap<u32, (u64, Vec<ObjectId>)> = BTreeMap::new();
        for (id, segment, size) in self.places() {
            let (bytes, ids) = living.entry(segment).or_default();
            *bytes += size;
            ids.push(id);
        }
        for (segment, size) in self.sealed_segments()? {
            let (bytes, ids) = living.remove(&segment).unwrap_or_default();
            let waste = size.saturating_sub(bytes);
            if size > 0 && waste >= size / WASTE_WORTH_MOVING && self.empty_segment(segment, &ids)? {
                self.drop_segment(segment, size)?;
                collected.freed_bytes += waste;
            }
        }
        Ok(collected)
    }

    fn empty_segment(&self, segment: u32, ids: &[ObjectId]) -> Result<bool, StorageError> {
        let mut waiting: Vec<RawCasWireFrame> = Vec::new();
        let mut size = 0;
        for id in ids {
            match self.frame_here(id) {
                Ok(frame) => {
                    size += frame.payload.len() as u64;
                    waiting.push(frame);
                }
                Err(StorageError::NotFound(_)) => {}
                Err(error) => {
                    tracing::warn!(segment, %id, %error, "a damaged object keeps its segment");
                    return Ok(false);
                }
            }
            if size >= MOVE_AT_ONCE {
                self.rewrite(std::mem::take(&mut waiting), segment)?;
                size = 0;
            }
        }
        self.rewrite(waiting, segment)?;
        Ok(true)
    }
}
