pub mod collect;
pub mod freshness;
pub mod meta_store;
pub mod mvcc_catalog;
mod pack_format;
pub mod placement;
pub mod room;
pub mod scrub;
pub mod segment_cas;
pub mod source;
pub mod transaction;
mod trouble;

pub use meta_store::{
    Append, Commit, Committed, Guard, LARGEST_COMMIT, MetaStore, RecordPage, RedbStore, Snapshot, Versioned,
    apply_group, open_database, counter_key, range_fingerprint, snapshot_of,
};
pub use mvcc_catalog::{
    DerivedSlot, EVENTS, Event, MvccCatalog, NewEvent, OPLOG, REFS, RefCasRequest, RefOpLogEntry,
};
pub use transaction::{
    AppendIndex, DERIVED, LARGEST_PAGE, Transaction, derived_subject, event_stream, parse_object_id,
};
pub use segment_cas::{
    DamagedRange, IntegrityReport, LOCK_FILE, SYNC_EACH_BELOW, ObjectKind, RawCasWireFrame, RecoveryReport, SegmentCas,
    SegmentCasConfig, StoredObject, encode_blob, exclusive_lock, free_space, make_dir, make_private_dir, sync_all_within, sync_dir, sync_dirs, write_file_atomic, write_private_file,
};
pub use collect::Collected;
pub use scrub::HealthReport;
pub use source::{Copies, ObjectSource, Past, Position, Upstream};
pub use trouble::{Trouble, see_what_is_on_disk};

fn or_nothing(id: &Option<oaktree_crypto::ObjectId>) -> String {
    id.map_or_else(|| "nothing".to_string(), |id| id.to_string())
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("io failure: {0}")]
    Io(#[from] std::io::Error),
    #[error("object not found: {0}")]
    NotFound(oaktree_crypto::ObjectId),
    #[error("content integrity mismatch: expected {expected}, actual {actual}")]
    IntegrityMismatch {
        expected: oaktree_crypto::ObjectId,
        actual: oaktree_crypto::ObjectId,
    },
    #[error("corrupt storage frame: {0}")]
    CorruptFrame(String),
    #[error("object exceeds size ceiling ({size} > {max})")]
    SizeLimitExceeded { size: usize, max: usize },
    #[error("ephemeral staging quota exceeded for {sponsor}: {used} > {max} bytes")]
    StagingQuotaExceeded {
        sponsor: String,
        used: u64,
        max: u64,
    },
    #[error("not enough free disk space: {available} bytes available, {needed} needed")]
    InsufficientStorage { available: u64, needed: u64 },
    #[error("store is in use by another process: {0}")]
    StoreBusy(String),
    #[error("store stopped accepting writes: {0}")]
    StoreUnavailable(String),
    #[error("unsupported store format: {0}")]
    UnsupportedFormat(String),
    #[error("'{0}' can't be changed any more")]
    WormImmutableRef(String),
    #[error("'{ref_name}' points to {}, not to {}", or_nothing(actual), or_nothing(expected))]
    CasMismatch {
        ref_name: String,
        expected: Option<oaktree_crypto::ObjectId>,
        actual: Option<oaktree_crypto::ObjectId>,
    },
    #[error("not available right now: {0}")]
    Unavailable(String),
    #[error("this would change {size} bytes of records at once, and at most {max} can be")]
    CommitTooLarge { size: usize, max: usize },
    #[error("another change got there first: {0}")]
    Conflict(String),
    #[error("mvcc database error: {0}")]
    Database(String),
    #[error("core model error: {0}")]
    Core(#[from] oaktree_core::CoreError),
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

impl StorageError {
    pub fn is_damage(&self) -> bool {
        matches!(self, Self::Io(_) | Self::CorruptFrame(_) | Self::IntegrityMismatch { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use oaktree_crypto::{HashDomain, ObjectId, hash_domain};

    fn unique_temp_dir(label: &str) -> std::path::PathBuf {
        let mut rnd = [0u8; 8];
        let _ = oaktree_crypto::fill_random(&mut rnd);
        let dir = std::env::temp_dir().join(format!(
            "oaktree_test_{label}_{:016x}",
            u64::from_le_bytes(rnd)
        ));
        let _ = std::fs::create_dir_all(&dir);
        dir
    }

    #[test]
    fn segment_cas_wire_passthrough_and_hash_poisoning() -> Result<(), StorageError> {
        let dir = unique_temp_dir("segcas");
        let cas = SegmentCas::open(&dir, SegmentCasConfig::default())?;

        let mut payload = Vec::with_capacity(256 * 1024);
        for i in 0..(256 * 1024 / 4) {
            payload.extend_from_slice(&(i as u32).to_le_bytes());
        }
        let blob_id = cas.put_blob_bytes(&payload)?;
        assert_eq!(cas.get_blob_bytes(&blob_id)?, payload);

        let chunk_id = cas.put(ObjectKind::Chunk, &b"repeat-code-line\n".repeat(400))?;
        let wire_frame = cas.get_raw_wire_frame(&chunk_id)?;
        assert!(wire_frame.compressed);

        let dir2 = unique_temp_dir("segcas_dst");
        let dst_cas = SegmentCas::open(&dir2, SegmentCasConfig::default())?;
        let receive = |frame: &RawCasWireFrame| {
            dst_cas.put_raw_wire_batch_verified(std::slice::from_ref(frame))
        };
        receive(&wire_frame)?;
        assert_eq!(dst_cas.get(&chunk_id)?.data, cas.get(&chunk_id)?.data);

        let mut zip_lie = wire_frame.clone();
        zip_lie.raw_len = 8;
        assert!(receive(&zip_lie).is_err());

        let mut zip_lie_fresh = wire_frame.clone();
        zip_lie_fresh.id = hash_domain(HashDomain::Chunk, b"zip-lie-fresh-object");
        zip_lie_fresh.raw_len = 8;
        assert!(receive(&zip_lie_fresh).is_err());

        let mut poisoned = wire_frame.clone();
        poisoned.id = hash_domain(HashDomain::Chunk, b"legit");
        assert!(matches!(receive(&poisoned), Err(StorageError::IntegrityMismatch { .. })));

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir2);
        Ok(())
    }

    struct Counting {
        fetches: AtomicUsize,
        backing: SegmentCas,
    }

    impl ObjectSource for Counting {
        fn fetch(
            &self,
            wanted: &[ObjectId],
            keep: &mut dyn FnMut(&[RawCasWireFrame]) -> Result<(), StorageError>,
        ) -> Result<(), StorageError> {
            self.fetches.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(10));
            for id in wanted.iter().filter(|id| self.backing.contains(id)) {
                keep(&[self.backing.get_raw_wire_frame(id)?])?;
            }
            Ok(())
        }

        fn past(&self, _: &ObjectId, _: usize) -> Result<Option<Past>, StorageError> {
            Ok(None)
        }
    }

    #[test]
    fn many_readers_of_a_missing_object_fetch_it_once() -> Result<(), StorageError> {
        let (far, near) = (unique_temp_dir("far"), unique_temp_dir("near"));
        let backing = SegmentCas::open(&far, SegmentCasConfig::default())?;
        let wanted = backing.put(ObjectKind::Chunk, b"fetched when first read")?;
        let source = Arc::new(Counting {
            fetches: AtomicUsize::new(0),
            backing,
        });
        let cas = SegmentCas::open(&near, SegmentCasConfig::default())?;
        assert!(matches!(cas.get(&wanted), Err(StorageError::NotFound(_))));
        assert!(cas.upstream().install(source.clone()));
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..32).map(|_| scope.spawn(|| cas.get(&wanted))).collect();
            for reader in readers {
                let read = reader
                    .join()
                    .map_err(|_| StorageError::Database("a reader panicked".to_string()))??;
                assert_eq!(read.data, b"fetched when first read");
            }
            Ok::<(), StorageError>(())
        })?;
        assert_eq!(source.fetches.load(Ordering::SeqCst), 1);
        let unknown = hash_domain(HashDomain::Chunk, b"nobody has this");
        assert!(matches!(cas.get(&unknown), Err(StorageError::NotFound(_))));
        std::fs::remove_dir_all(&far)?;
        std::fs::remove_dir_all(&near)?;
        Ok(())
    }
}
