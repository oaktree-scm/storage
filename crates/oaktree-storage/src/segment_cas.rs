use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, DirBuilder, File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock};
use std::time::{Duration, Instant};
use oaktree_core::{BlobDescriptor, Changeset, ChunkerParams, FastCdcChunker};
use oaktree_crypto::{HashDomain, ObjectId, hash_domain};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use crate::StorageError;
use crate::room::{Room, is_blank};
use crate::scrub::Health;
use crate::source::{Copies, Upstream};
use crate::trouble::{Trouble, see_what_is_on_disk};
use crate::pack_format::{
    FRAME_HEADER_BYTES, FrameHeader, INDEX_RECORD_BYTES, IndexRecord, IndexSlot,
    decode_index_prefix, encode_frame_header, encode_index_record, parse_frame_header, scan_pack,
};

const PACKED_LEVEL: i32 = 3;
const FORMAT_FILE: &str = "FORMAT";
const FORMAT_TAG: &str = "oak-pack-2\n";
pub const LOCK_FILE: &str = "LOCK";
const QUARANTINE_DIR: &str = "quarantine";
const FIRST_SEGMENT: u32 = 1;
pub const SYNC_EACH_BELOW: usize = 64;
const LOCK_POLL: Duration = Duration::from_millis(20);
const STREAMED_AT_ONCE: usize = 32 << 20;

type EncodedObject = (ObjectId, ObjectKind, u32, Vec<u8>, bool);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ObjectKind {
    Chunk,
    BlobDescriptor,
    Changeset,
    TreeNode,
    Derived,
}

impl ObjectKind {
    pub const fn to_tag(self) -> u8 {
        match self {
            Self::Chunk => 1,
            Self::BlobDescriptor => 2,
            Self::Changeset => 3,
            Self::TreeNode => 4,
            Self::Derived => 5,
        }
    }

    pub fn from_tag(tag: u8) -> Result<Self, StorageError> {
        match tag {
            1 => Ok(Self::Chunk),
            2 => Ok(Self::BlobDescriptor),
            3 => Ok(Self::Changeset),
            4 => Ok(Self::TreeNode),
            5 => Ok(Self::Derived),
            _ => Err(StorageError::CorruptFrame(format!("invalid object kind tag: {tag}"))),
        }
    }

    pub const fn hash_domain(self) -> HashDomain {
        match self {
            Self::Chunk => HashDomain::Chunk,
            Self::BlobDescriptor => HashDomain::Blob,
            Self::Changeset => HashDomain::Changeset,
            Self::TreeNode => HashDomain::Tree,
            Self::Derived => HashDomain::Derived,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SegmentCasConfig {
    pub zstd_level: i32,
    pub shard_count: usize,
    pub max_object_bytes: usize,
    pub max_segment_bytes: u64,
    pub room_bytes: u64,
    pub sync_writes: bool,
    pub min_free_bytes: u64,
    pub lock_wait_ms: u64,
    pub chunker: ChunkerParams,
}

impl Default for SegmentCasConfig {
    fn default() -> Self {
        Self {
            zstd_level: 1,
            shard_count: 64,
            max_object_bytes: 64 * 1024 * 1024,
            max_segment_bytes: 1024 * 1024 * 1024,
            room_bytes: 0,
            sync_writes: true,
            min_free_bytes: 64 * 1024 * 1024,
            lock_wait_ms: 10_000,
            chunker: ChunkerParams::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawCasWireFrame {
    pub id: ObjectId,
    pub kind: ObjectKind,
    pub raw_len: u32,
    pub compressed: bool,
    pub payload: Vec<u8>,
}

impl RawCasWireFrame {
    pub fn plain(kind: ObjectKind, payload: Vec<u8>) -> Self {
        Self {
            id: hash_domain(kind.hash_domain(), &payload),
            kind,
            raw_len: u32::try_from(payload.len()).unwrap_or(u32::MAX),
            compressed: false,
            payload,
        }
    }
}

impl RawCasWireFrame {
    pub fn packed(kind: ObjectKind, raw: &[u8]) -> Result<Self, StorageError> {
        let (payload, compressed) = encode_payload(raw, PACKED_LEVEL)?;
        Ok(Self {
            id: hash_domain(kind.hash_domain(), raw),
            kind,
            raw_len: u32::try_from(raw.len()).unwrap_or(u32::MAX),
            compressed,
            payload,
        })
    }

    pub fn unpacked(&self) -> Result<Vec<u8>, StorageError> {
        let raw = match self.compressed {
            true => decode_zstd_bounded(&self.payload, self.raw_len as usize)?,
            false => self.payload.clone(),
        };
        let actual = hash_domain(self.kind.hash_domain(), &raw);
        if actual == self.id {
            Ok(raw)
        } else {
            Err(StorageError::IntegrityMismatch {
                expected: self.id,
                actual,
            })
        }
    }
}

#[derive(Debug, Clone)]
pub struct StoredObject {
    pub id: ObjectId,
    pub kind: ObjectKind,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DamagedRange {
    pub segment: u32,
    pub offset: u64,
    pub len: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub objects_reindexed: usize,
    pub damaged_ranges: Vec<DamagedRange>,
    pub quarantined_files: Vec<PathBuf>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntegrityReport {
    pub verified_objects: usize,
    pub damaged_objects: Vec<ObjectId>,
    pub damaged_ranges: Vec<DamagedRange>,
}

impl IntegrityReport {
    pub fn is_intact(&self) -> bool {
        self.damaged_objects.is_empty() && self.damaged_ranges.is_empty()
    }
}

#[derive(Clone, Copy)]
struct IndexEntry {
    offset: u64,
    segment: u32,
    raw_len: u32,
    stored_len: u32,
    payload_crc: u32,
    kind: ObjectKind,
    compressed: bool,
}

impl IndexEntry {
    fn new(segment: u32, offset: u64, header: &FrameHeader) -> Self {
        Self {
            offset,
            segment,
            raw_len: header.raw_len,
            stored_len: header.stored_len,
            payload_crc: header.payload_crc,
            kind: header.kind,
            compressed: header.compressed,
        }
    }

    fn header(&self, id: &ObjectId) -> FrameHeader {
        FrameHeader {
            id: *id,
            kind: self.kind,
            compressed: self.compressed,
            raw_len: self.raw_len,
            stored_len: self.stored_len,
            payload_crc: self.payload_crc,
        }
    }
}

#[repr(align(64))]
struct AlignedIndexShard {
    entries: RwLock<HashMap<ObjectId, IndexEntry>>,
}

impl AlignedIndexShard {
    fn new() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
        }
    }
}

struct Segment {
    pack: Arc<File>,
    index: File,
    pack_len: u64,
    index_len: u64,
    room: Room,
}

struct WriteState {
    active: u32,
    segment: Segment,
    sealed_bytes: u64,
    appended: u64,
    unpublished: Vec<(ObjectId, IndexEntry)>,
    publishing: Vec<(ObjectId, IndexEntry)>,
}

#[derive(Default)]
struct Durable {
    up_to: u64,
    is_syncing: bool,
}

struct SyncTurn<'a> {
    cas: &'a SegmentCas,
    covered: u64,
}

impl Drop for SyncTurn<'_> {
    fn drop(&mut self) {
        let mut durable = self.cas.durable.lock().unwrap_or_else(|e| e.into_inner());
        durable.up_to = durable.up_to.max(self.covered);
        durable.is_syncing = false;
        self.cas.synced.notify_all();
    }
}

pub struct SegmentCas {
    root: PathBuf,
    config: SegmentCasConfig,
    shard_mask: usize,
    shards: Vec<AlignedIndexShard>,
    packs: RwLock<HashMap<u32, Arc<File>>>,
    writer: Mutex<WriteState>,
    trouble: Trouble,
    syncing: Mutex<()>,
    durable: Mutex<Durable>,
    synced: Condvar,
    recovery: RecoveryReport,
    upstream: Upstream,
    copies: OnceLock<Arc<dyn Copies>>,
    condemned: Mutex<HashMap<ObjectId, Instant>>,
    health: Health,
    collecting: Mutex<()>,
    _lock: File,
}

impl SegmentCas {
    pub fn open(root: impl AsRef<Path>, mut config: SegmentCasConfig) -> Result<Self, StorageError> {
        let root_path = root.as_ref().to_path_buf();
        make_dir(&root_path)?;
        config.shard_count = config.shard_count.next_power_of_two().clamp(4, 1024);
        let shard_mask = config.shard_count - 1;
        let lock = exclusive_lock(&root_path, Duration::from_millis(config.lock_wait_ms))?;
        ensure_format(&root_path)?;

        let shards: Vec<AlignedIndexShard> = (0..config.shard_count)
            .map(|_| AlignedIndexShard::new())
            .collect();
        let mut recovery = RecoveryReport::default();
        let mut packs = HashMap::new();
        let mut numbers = list_segments(&root_path)?;
        if numbers.is_empty() {
            numbers.push(FIRST_SEGMENT);
        }
        let mut sealed_bytes = 0u64;
        let mut active: Option<(u32, Segment)> = None;
        for number in numbers {
            if let Some((_, previous)) = active.take() {
                sealed_bytes = sealed_bytes.saturating_add(previous.pack_len);
            }
            let segment = open_segment(&root_path, number, &config, &mut recovery, |id, entry| {
                let shard = &shards[shard_index(id, shard_mask)];
                shard
                    .entries
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(*id, entry);
            })?;
            packs.insert(number, Arc::clone(&segment.pack));
            active = Some((number, segment));
        }
        sync_dir(&root_path)?;
        let (active, segment) = active.ok_or_else(|| {
            StorageError::CorruptFrame("segment store has no active segment".to_string())
        })?;

        Ok(Self {
            root: root_path,
            config,
            shard_mask,
            shards,
            packs: RwLock::new(packs),
            writer: Mutex::new(WriteState {
                active,
                segment,
                sealed_bytes,
                appended: 0,
                unpublished: Vec::new(),
                publishing: Vec::new(),
            }),
            trouble: Trouble::default(),
            syncing: Mutex::default(),
            durable: Mutex::default(),
            synced: Condvar::new(),
            recovery,
            upstream: Upstream::default(),
            copies: OnceLock::new(),
            condemned: Mutex::default(),
            health: Health::default(),
            collecting: Mutex::default(),
            _lock: lock,
        })
    }

    pub fn trouble(&self) -> Option<String> {
        self.trouble.seen()
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn config(&self) -> &SegmentCasConfig {
        &self.config
    }

    pub fn recovery_report(&self) -> &RecoveryReport {
        &self.recovery
    }

    pub fn contains(&self, id: &ObjectId) -> bool {
        self.entry_for(id).is_some()
    }

    pub fn copy_to(&self, copies: Arc<dyn Copies>) -> bool {
        self.copies.set(copies).is_ok()
    }

    pub fn spares(&self, held: &[ObjectId]) -> Result<Vec<ObjectId>, StorageError> {
        self.copies.get().map_or(Ok(Vec::new()), |copies| copies.spares(held))
    }

    pub fn is_safe(&self, id: &ObjectId) -> bool {
        match self.copies.get() {
            Some(copies) => self.contains(id) && copies.kept_lately(id),
            None => self.is_wanted_here(id),
        }
    }

    pub fn is_wanted_here(&self, id: &ObjectId) -> bool {
        self.contains(id) && !self.condemned().contains_key(id) && !self.health.is_damaged(id)
    }

    pub fn can_reach(&self, id: &ObjectId) -> bool {
        self.contains(id) || self.upstream.has_peers()
    }

    pub fn holds(&self, id: &ObjectId) -> Result<bool, StorageError> {
        match self.bring(std::slice::from_ref(id)) {
            Ok(()) => Ok(self.contains(id)),
            Err(StorageError::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn condemned(&self) -> MutexGuard<'_, HashMap<ObjectId, Instant>> {
        self.condemned.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn own_health(&self) -> &Health {
        &self.health
    }

    pub(crate) fn ids_of_shard(&self, number: usize) -> Option<Vec<ObjectId>> {
        let shard = self.shards.get(number)?;
        let entries = shard.entries.read().unwrap_or_else(|e| e.into_inner());
        Some(entries.keys().copied().collect())
    }

    pub fn ids(&self) -> Vec<ObjectId> {
        (0..self.shards.len()).filter_map(|number| self.ids_of_shard(number)).flatten().collect()
    }

    pub fn ids_of(&self, kind: ObjectKind) -> Vec<ObjectId> {
        let mut found = Vec::new();
        for shard in &self.shards {
            let entries = shard.entries.read().unwrap_or_else(|e| e.into_inner());
            let own = entries.iter().filter(|(_, entry)| entry.kind == kind);
            found.extend(own.map(|(id, _)| *id));
        }
        found
    }

    fn entry_for(&self, id: &ObjectId) -> Option<IndexEntry> {
        self.shard_for(id)
            .entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .copied()
    }

    pub fn object_count(&self) -> usize {
        self.shards
            .iter()
            .map(|s| s.entries.read().unwrap_or_else(|e| e.into_inner()).len())
            .sum()
    }

    pub fn total_stored_bytes(&self) -> u64 {
        let guard = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        guard.sealed_bytes.saturating_add(guard.segment.pack_len)
    }

    pub fn put(&self, kind: ObjectKind, raw: &[u8]) -> Result<ObjectId, StorageError> {
        if raw.len() > self.config.max_object_bytes {
            return Err(StorageError::SizeLimitExceeded {
                size: raw.len(),
                max: self.config.max_object_bytes,
            });
        }
        let id = hash_domain(kind.hash_domain(), raw);
        if self.is_safe(&id) {
            return Ok(id);
        }
        let (payload, compressed) = encode_payload(raw, self.config.zstd_level)?;
        self.commit_encoded_batch(&[(id, kind, raw.len() as u32, payload, compressed)])?;
        Ok(id)
    }

    pub fn put_batch(&self, items: &[(ObjectKind, Vec<u8>)]) -> Result<Vec<ObjectId>, StorageError> {
        for (_, data) in items {
            if data.len() > self.config.max_object_bytes {
                return Err(StorageError::SizeLimitExceeded {
                    size: data.len(),
                    max: self.config.max_object_bytes,
                });
            }
        }

        let level = self.config.zstd_level;
        let size = items.iter().map(|(_, data)| data.len()).sum();
        let prepared = spread(items, size, |(kind, data)| {
            let id = hash_domain(kind.hash_domain(), data);
            let encoded = if self.is_safe(&id) { None } else { Some(encode_payload(data, level)?) };
            Ok((id, *kind, data.len() as u32, encoded))
        })?;
        let mut ids = Vec::with_capacity(prepared.len());
        let mut to_commit = Vec::new();
        for (id, kind, raw_len, maybe_enc) in prepared {
            ids.push(id);
            if let Some((payload, compressed)) = maybe_enc {
                to_commit.push((id, kind, raw_len, payload, compressed));
            }
        }
        if !to_commit.is_empty() {
            self.commit_encoded_batch(&to_commit)?;
        }
        Ok(ids)
    }

    fn find(&self, id: &ObjectId) -> Result<(IndexEntry, Arc<File>), StorageError> {
        let mut missing = 0;
        for _ in 0..3 {
            let entry = self.entry_for(id).ok_or(StorageError::NotFound(*id))?;
            let packs = self.packs.read().unwrap_or_else(|e| e.into_inner());
            if let Some(pack) = packs.get(&entry.segment) {
                return Ok((entry, Arc::clone(pack)));
            }
            missing = entry.segment;
        }
        Err(StorageError::CorruptFrame(format!("segment {missing} is missing")))
    }

    fn read_payload(&self, id: &ObjectId) -> Result<(FrameHeader, Vec<u8>), StorageError> {
        let (entry, pack) = self.find(id)?;
        let expected = entry.header(id);
        if expected.raw_len as usize > self.config.max_object_bytes
            || expected.stored_len as usize > self.config.max_object_bytes + 4096
        {
            return Err(StorageError::SizeLimitExceeded {
                size: expected.raw_len as usize,
                max: self.config.max_object_bytes,
            });
        }
        let mut frame = vec![0u8; expected.frame_len() as usize];
        pack.read_exact_at(&mut frame, entry.offset)?;
        let header = parse_frame_header(&frame)
            .ok_or_else(|| StorageError::CorruptFrame("frame header is damaged".to_string()))?;
        if header != expected {
            return Err(StorageError::CorruptFrame(
                "frame header does not match its index record".to_string(),
            ));
        }
        let payload = frame.split_off(FRAME_HEADER_BYTES);
        if crc32fast::hash(&payload) != header.payload_crc {
            return Err(StorageError::CorruptFrame("frame payload is damaged".to_string()));
        }
        Ok((header, payload))
    }

    pub fn upstream(&self) -> &Upstream {
        &self.upstream
    }

    pub fn bring(&self, ids: &[ObjectId]) -> Result<(), StorageError> {
        self.upstream.bring(
            ids,
            |id| self.contains(id),
            |frames| self.receive(frames),
        )
    }

    fn bring_again(&self, id: &ObjectId) -> Result<(), StorageError> {
        self.upstream.bring(
            std::slice::from_ref(id),
            |id| self.is_wanted_here(id),
            |frames| self.receive(frames),
        )
    }

    pub fn bring_blobs(&self, blobs: &[ObjectId]) -> Result<(), StorageError> {
        if self.upstream.source().is_none() {
            return Ok(());
        }
        self.bring(blobs)?;
        let mut parts = Vec::new();
        for blob in blobs {
            parts.extend(self.blob_descriptor(blob)?.chunk_ids());
        }
        self.bring(&parts)
    }

    fn healing<T>(
        &self,
        id: &ObjectId,
        read: impl Fn() -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        self.bring(std::slice::from_ref(id))?;
        let error = match read() {
            Err(error) if error.is_damage() => error,
            outcome => return outcome,
        };
        let is_news = self.health.suspect(id);
        let has_copies = self.upstream.source().is_some();
        if has_copies && self.bring_again(id).is_ok() && let Ok(healed) = read() {
            self.health.note_healed();
            return Ok(healed);
        }
        if is_news {
            tracing::error!(%id, %error, has_copies, "an object is damaged and could not be replaced");
        }
        Err(error)
    }

    pub fn forget(&self, id: &ObjectId) -> bool {
        let mut entries = self.shard_for(id).entries.write().unwrap_or_else(|e| e.into_inner());
        entries.remove(id).is_some()
    }

    pub fn get(&self, id: &ObjectId) -> Result<StoredObject, StorageError> {
        self.healing(id, || self.get_here(id))
    }

    fn get_here(&self, id: &ObjectId) -> Result<StoredObject, StorageError> {
        let (header, payload) = self.read_payload(id)?;
        let raw = if header.compressed {
            decode_zstd_bounded(&payload, header.raw_len as usize)?
        } else {
            payload
        };
        if raw.len() != header.raw_len as usize {
            return Err(StorageError::CorruptFrame("decoded length mismatch".to_string()));
        }
        let verified_id = hash_domain(header.kind.hash_domain(), &raw);
        if !verified_id.ct_eq(id) {
            return Err(StorageError::IntegrityMismatch {
                expected: *id,
                actual: verified_id,
            });
        }
        Ok(StoredObject {
            id: *id,
            kind: header.kind,
            data: raw,
        })
    }

    pub fn encode_blob(&self, data: &[u8]) -> (ObjectId, Vec<(ObjectKind, Vec<u8>)>) {
        encode_blob(self.config.chunker, data)
    }

    pub fn put_blob_bytes(&self, data: &[u8]) -> Result<ObjectId, StorageError> {
        let (blob_id, objects) = self.encode_blob(data);
        self.put_batch(&objects)?;
        Ok(blob_id)
    }

    pub fn put_blob_from(&self, source: &mut impl Read) -> Result<(ObjectId, u64), StorageError> {
        let mut parts: Vec<(ObjectKind, Vec<u8>)> = Vec::new();
        let mut held = 0;
        let (blob_id, descriptor) =
            FastCdcChunker::new(self.config.chunker).scan(source, |part| {
                held += part.len();
                parts.push((ObjectKind::Chunk, part.to_vec()));
                if held >= STREAMED_AT_ONCE {
                    held = 0;
                    self.put_batch(&std::mem::take(&mut parts))?;
                }
                Ok::<_, StorageError>(())
            })?;
        parts.push((ObjectKind::BlobDescriptor, descriptor.encode_canonical()));
        self.put_batch(&parts)?;
        Ok((blob_id, descriptor.total_size()))
    }

    pub fn copy_blob(&self, blob_id: &ObjectId, to: &mut impl Write) -> Result<u64, StorageError> {
        let mut outcome = Ok(());
        let size = self.read_blob(blob_id, &mut |part| {
            if outcome.is_ok() {
                outcome = to.write_all(part);
            }
        })?;
        outcome?;
        Ok(size)
    }

    pub fn blob_descriptor(&self, blob_id: &ObjectId) -> Result<BlobDescriptor, StorageError> {
        let object = self.get(blob_id)?;
        if object.kind != ObjectKind::BlobDescriptor {
            return Err(StorageError::CorruptFrame("expected blob descriptor kind".to_string()));
        }
        Ok(BlobDescriptor::decode_canonical(&object.data)?)
    }

    pub fn has_whole_blob(&self, blob_id: &ObjectId) -> Result<bool, StorageError> {
        Ok(self.contains(blob_id)
            && self.blob_descriptor(blob_id)?.chunk_ids().iter().all(|part| self.contains(part)))
    }

    pub fn blob_size(&self, blob_id: &ObjectId) -> Result<u64, StorageError> {
        Ok(self.blob_descriptor(blob_id)?.total_size())
    }

    pub fn get_blob_bytes(&self, blob_id: &ObjectId) -> Result<Vec<u8>, StorageError> {
        let desc = self.blob_descriptor(blob_id)?;
        if desc.total_size() > (self.config.max_object_bytes as u64).saturating_mul(16) {
            return Err(StorageError::SizeLimitExceeded {
                size: desc.total_size() as usize,
                max: self.config.max_object_bytes * 16,
            });
        }
        let mut assembled = Vec::with_capacity(desc.total_size() as usize);
        self.read_blob(blob_id, &mut |part| assembled.extend_from_slice(part))?;
        Ok(assembled)
    }

    pub fn read_blob(
        &self,
        blob_id: &ObjectId,
        each: &mut dyn FnMut(&[u8]),
    ) -> Result<u64, StorageError> {
        let slices = match self.blob_descriptor(blob_id)? {
            BlobDescriptor::Inline { chunk_id, size } => vec![(chunk_id, size)],
            BlobDescriptor::Chunked { chunks, .. } => {
                chunks.iter().map(|c| (c.chunk_id, u64::from(c.len))).collect()
            }
        };
        self.bring(&slices.iter().map(|(id, _)| *id).collect::<Vec<_>>())?;
        let mut total = 0;
        for (id, expected) in slices {
            let chunk = self.get(&id)?;
            if chunk.data.len() as u64 != expected {
                return Err(StorageError::CorruptFrame("blob part has the wrong size".to_string()));
            }
            total += expected;
            each(&chunk.data);
        }
        Ok(total)
    }

    pub fn put_changeset(&self, cs: &Changeset) -> Result<ObjectId, StorageError> {
        cs.validate_hygiene()?;
        self.put(ObjectKind::Changeset, &cs.encode_canonical())
    }

    pub fn get_changeset(&self, id: &ObjectId) -> Result<Changeset, StorageError> {
        let obj = self.get(id)?;
        if obj.kind != ObjectKind::Changeset {
            return Err(StorageError::CorruptFrame("expected changeset object kind".to_string()));
        }
        Ok(Changeset::decode_canonical(&obj.data)?)
    }

    pub fn find_by_prefix(&self, hex_prefix: &str, limit: usize) -> Vec<ObjectId> {
        let mut found = Vec::new();
        for shard in &self.shards {
            let guard = shard.entries.read().unwrap_or_else(|e| e.into_inner());
            found.extend(
                guard
                    .keys()
                    .filter(|id| id.to_hex().starts_with(hex_prefix))
                    .copied(),
            );
            if found.len() >= limit {
                break;
            }
        }
        found.truncate(limit);
        found
    }

    pub fn check_integrity(&self) -> IntegrityReport {
        let ids = self.ids();
        let mut damaged_objects: Vec<ObjectId> = ids
            .par_iter()
            .filter(|id| self.get_here(id).is_err())
            .copied()
            .collect();
        damaged_objects.sort_unstable();
        IntegrityReport {
            verified_objects: ids.len() - damaged_objects.len(),
            damaged_objects,
            damaged_ranges: self.recovery.damaged_ranges.clone(),
        }
    }

    pub fn get_raw_wire_frame(&self, id: &ObjectId) -> Result<RawCasWireFrame, StorageError> {
        self.healing(id, || self.frame_here(id))
    }

    pub fn frame_here(&self, id: &ObjectId) -> Result<RawCasWireFrame, StorageError> {
        let (header, payload) = self.read_payload(id)?;
        Ok(RawCasWireFrame {
            id: *id,
            kind: header.kind,
            raw_len: header.raw_len,
            compressed: header.compressed,
            payload,
        })
    }

    pub fn put_raw_wire_batch_verified(
        &self,
        frames: &[RawCasWireFrame],
    ) -> Result<(), StorageError> {
        let fresh = self.verify(frames, |id| self.is_safe(id))?;
        if fresh.is_empty() { Ok(()) } else { self.commit_encoded_batch(&fresh) }
    }

    pub fn receive(&self, frames: &[RawCasWireFrame]) -> Result<(), StorageError> {
        let fresh = self.verify(frames, |id| self.is_wanted_here(id))?;
        if fresh.is_empty() { Ok(()) } else { self.store(&fresh) }
    }

    fn verify(
        &self,
        frames: &[RawCasWireFrame],
        is_known: impl Fn(&ObjectId) -> bool + Sync,
    ) -> Result<Vec<EncodedObject>, StorageError> {
        let max_bytes = self.config.max_object_bytes;
        let size = frames.iter().map(|f| f.raw_len as usize).sum();
        let verified = spread(frames, size, |f| {
            if f.raw_len as usize > max_bytes || f.payload.len() > max_bytes + 4096 {
                return Err(StorageError::SizeLimitExceeded {
                    size: (f.raw_len as usize).max(f.payload.len()),
                    max: max_bytes,
                });
            }
            let decoded = if f.compressed {
                decode_zstd_bounded(&f.payload, f.raw_len as usize)?
            } else {
                if f.payload.len() != f.raw_len as usize {
                    return Err(StorageError::CorruptFrame(
                        "uncompressed wire frame length mismatch".to_string(),
                    ));
                }
                f.payload.clone()
            };
            if decoded.len() != f.raw_len as usize {
                return Err(StorageError::CorruptFrame(
                    "wire frame length does not match its contents".to_string(),
                ));
            }
            let actual = hash_domain(f.kind.hash_domain(), &decoded);
            if !actual.ct_eq(&f.id) {
                return Err(StorageError::IntegrityMismatch {
                    expected: f.id,
                    actual,
                });
            }
            if is_known(&f.id) {
                return Ok(None);
            }
            Ok(Some((
                f.id,
                f.kind,
                f.raw_len,
                f.payload.clone(),
                f.compressed,
            )))
        })?;
        Ok(verified.into_iter().flatten().collect())
    }

    fn shard_for(&self, id: &ObjectId) -> &AlignedIndexShard {
        &self.shards[shard_index(id, self.shard_mask)]
    }

    fn commit_encoded_batch(&self, batch: &[EncodedObject]) -> Result<(), StorageError> {
        if let Some(copies) = self.copies.get() {
            let frames: Vec<RawCasWireFrame> = batch
                .iter()
                .map(|(id, kind, raw_len, payload, compressed)| RawCasWireFrame {
                    id: *id,
                    kind: *kind,
                    raw_len: *raw_len,
                    compressed: *compressed,
                    payload: payload.clone(),
                })
                .collect();
            return std::thread::scope(|scope| {
                let own = scope.spawn(|| self.store(batch));
                let kept = copies.keep(&frames);
                let stored = own.join().map_err(|_| {
                    StorageError::StoreUnavailable("storing an object crashed".to_string())
                })?;
                kept.and(stored)
            });
        }
        self.store(batch)
    }

    fn store(&self, batch: &[EncodedObject]) -> Result<(), StorageError> {
        let incoming: u64 = batch
            .iter()
            .map(|(_, _, _, payload, _)| payload.len() as u64 + FRAME_HEADER_BYTES as u64)
            .sum();
        ensure_free_space(&self.root, incoming, self.config.min_free_bytes)?;
        let is_new = |id: &ObjectId| {
            let mut condemned = self.condemned();
            let is_new = self.health.mark_whole(id) || !self.contains(id);
            condemned.remove(id);
            is_new
        };
        let ticket = self.append_frames(batch, is_new)?;
        match ticket {
            Some(ticket) => self.make_durable(ticket),
            None => Ok(()),
        }
    }

    fn still_works(&self) -> Result<(), StorageError> {
        self.trouble.seen().map_or(Ok(()), |reason| Err(StorageError::StoreUnavailable(reason)))
    }

    pub(crate) fn append_frames(
        &self,
        batch: &[EncodedObject],
        is_wanted: impl Fn(&ObjectId) -> bool,
    ) -> Result<Option<u64>, StorageError> {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.still_works()?;
        if writer.segment.pack_len >= self.config.max_segment_bytes {
            self.rotate_segment(&mut writer)?;
        }
        let segment = writer.active;
        let start = writer.segment.pack_len;
        let mut offset = start;
        let mut buf = Vec::new();
        let mut added = Vec::with_capacity(batch.len());
        for (id, kind, raw_len, payload, compressed) in batch {
            if !is_wanted(id) {
                continue;
            }
            let header = FrameHeader {
                id: *id,
                kind: *kind,
                compressed: *compressed,
                raw_len: *raw_len,
                stored_len: payload.len() as u32,
                payload_crc: crc32fast::hash(payload),
            };
            buf.extend_from_slice(&encode_frame_header(&header));
            buf.extend_from_slice(payload);
            added.push((*id, IndexEntry::new(segment, offset, &header)));
            offset += header.frame_len();
        }
        if added.is_empty() {
            return Ok(None);
        }
        let Segment { pack, room, .. } = &mut writer.segment;
        room.write(pack, &buf, start)?;
        writer.segment.pack_len = offset;
        writer.unpublished.append(&mut added);
        writer.appended += 1;
        Ok(Some(writer.appended))
    }

    fn make_durable(&self, ticket: u64) -> Result<(), StorageError> {
        let turn = {
            let durable = self.durable.lock().unwrap_or_else(|e| e.into_inner());
            let mut durable = self
                .synced
                .wait_while(durable, |durable| durable.up_to < ticket && durable.is_syncing)
                .unwrap_or_else(|e| e.into_inner());
            if durable.up_to >= ticket {
                return Ok(());
            }
            durable.is_syncing = true;
            SyncTurn {
                cas: self,
                covered: 0,
            }
        };
        self.sync_appended(turn)
    }

    fn sync_appended(&self, mut turn: SyncTurn<'_>) -> Result<(), StorageError> {
        let (covered, pack) = self.start_publishing()?;
        let synced = self.sync_pack(&pack);
        self.finish_publishing(synced)?;
        turn.covered = covered;
        Ok(())
    }

    pub(crate) fn start_publishing(&self) -> Result<(u64, Arc<File>), StorageError> {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.still_works()?;
        writer.publishing = std::mem::take(&mut writer.unpublished);
        Ok((writer.appended, Arc::clone(&writer.segment.pack)))
    }

    pub(crate) fn finish_publishing(&self, synced: Result<(), String>) -> Result<(), StorageError> {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        synced.map_err(StorageError::StoreUnavailable)?;
        let ready = std::mem::take(&mut writer.publishing);
        self.publish(&mut writer, &ready);
        Ok(())
    }

    fn sync_pack(&self, pack: &File) -> Result<(), String> {
        if !self.config.sync_writes {
            return Ok(());
        }
        let _one_at_a_time = self.syncing.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(reason) = self.trouble.seen() {
            return Err(reason);
        }
        pack.sync_data().map_err(|error| {
            let reason = format!("syncing {}: {error}", self.root.display());
            self.trouble.note(&reason);
            reason
        })
    }

    fn publish(&self, writer: &mut WriteState, ready: &[(ObjectId, IndexEntry)]) {
        let mut buf = Vec::with_capacity(ready.len() * INDEX_RECORD_BYTES);
        for (id, entry) in ready.iter().filter(|(_, e)| e.segment == writer.active) {
            let header = entry.header(id);
            buf.extend_from_slice(&encode_index_record(&IndexRecord {
                offset: entry.offset,
                len: header.frame_len(),
                slot: IndexSlot::Object(header),
            }));
        }
        let index_len = writer.segment.index_len;
        if writer.segment.index.write_all_at(&buf, index_len).is_ok() {
            writer.segment.index_len += buf.len() as u64;
        }
        for (id, entry) in ready {
            self.shard_for(id)
                .entries
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(*id, *entry);
        }
    }

    pub(crate) fn begin_collecting(&self) -> MutexGuard<'_, ()> {
        self.collecting.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn condemn(
        &self,
        unwanted: &HashSet<ObjectId>,
        grace: Duration,
    ) -> (usize, Vec<ObjectId>) {
        let mut condemned = self.condemned();
        condemned.retain(|id, _| unwanted.contains(id));
        for id in unwanted {
            condemned.entry(*id).or_insert_with(Instant::now);
        }
        let over = |since: &Instant| since.elapsed() >= grace;
        let dead = condemned.iter().filter(|(_, since)| over(since)).map(|(id, _)| *id).collect();
        (condemned.len(), dead)
    }

    pub(crate) fn drop_condemned(&self, id: &ObjectId) -> bool {
        let mut condemned = self.condemned();
        condemned.remove(id).is_some() && self.forget(id)
    }

    pub(crate) fn places(&self) -> Vec<(ObjectId, u32, u64)> {
        let mut all = Vec::new();
        for shard in &self.shards {
            let entries = shard.entries.read().unwrap_or_else(|e| e.into_inner());
            all.extend(
                entries.iter().map(|(id, own)| (*id, own.segment, own.header(id).frame_len())),
            );
        }
        all
    }

    pub(crate) fn sealed_segments(&self) -> Result<Vec<(u32, u64)>, StorageError> {
        let writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let in_flight: HashSet<u32> =
            writer.publishing.iter().chain(&writer.unpublished).map(|(_, e)| e.segment).collect();
        let packs = self.packs.read().unwrap_or_else(|e| e.into_inner());
        packs
            .iter()
            .filter(|(number, _)| **number != writer.active && !in_flight.contains(number))
            .map(|(number, pack)| Ok((*number, pack.metadata()?.len())))
            .collect()
    }

    pub(crate) fn rewrite(
        &self,
        frames: Vec<RawCasWireFrame>,
        leaving: u32,
    ) -> Result<(), StorageError> {
        let batch: Vec<EncodedObject> = frames
            .into_iter()
            .map(|frame| (frame.id, frame.kind, frame.raw_len, frame.payload, frame.compressed))
            .collect();
        let is_there = |id: &ObjectId| self.entry_for(id).is_some_and(|own| own.segment == leaving);
        match self.append_frames(&batch, is_there)? {
            Some(ticket) => self.make_durable(ticket),
            None => Ok(()),
        }
    }

    pub(crate) fn drop_segment(&self, number: u32, size: u64) -> Result<(), StorageError> {
        self.packs.write().unwrap_or_else(|e| e.into_inner()).remove(&number);
        for path in [segment_path(&self.root, number, "oakpack"), segment_path(&self.root, number, "oakidx")] {
            match fs::remove_file(path) {
                Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                    return Err(error.into());
                }
                _ => {}
            }
        }
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        writer.sealed_bytes = writer.sealed_bytes.saturating_sub(size);
        sync_dir(&self.root)
    }

    pub fn seal(&self) -> Result<(), StorageError> {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        if writer.segment.pack_len == 0 {
            return Ok(());
        }
        self.rotate_segment(&mut writer)
    }

    fn rotate_segment(&self, writer: &mut WriteState) -> Result<(), StorageError> {
        let used = writer.segment.pack_len;
        let Segment { pack, room, .. } = &mut writer.segment;
        let closed = room
            .give_back(pack, used)
            .map_err(|e| format!("a full pack could not be closed: {e}"))
            .and_then(|()| self.sync_pack(pack));
        if let Err(reason) = closed {
            self.trouble.note(&reason);
            return Err(StorageError::StoreUnavailable(reason));
        }
        let ready = std::mem::take(&mut writer.unpublished);
        self.publish(writer, &ready);
        let number = writer.active.checked_add(1).ok_or_else(|| {
            StorageError::StoreUnavailable("segment numbers are exhausted".to_string())
        })?;
        let mut recovery = RecoveryReport::default();
        let next = open_segment(&self.root, number, &self.config, &mut recovery, |_, _| {})?;
        sync_dir(&self.root)?;
        self.packs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(number, Arc::clone(&next.pack));
        let previous = std::mem::replace(&mut writer.segment, next);
        writer.sealed_bytes = writer.sealed_bytes.saturating_add(previous.pack_len);
        writer.active = number;
        Ok(())
    }
}

fn shard_index(id: &ObjectId, mask: usize) -> usize {
    let bytes = id.as_bytes();
    let prefix = u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]) as usize;
    prefix & mask
}

pub fn exclusive_lock(root: &Path, wait: Duration) -> Result<File, StorageError> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(root.join(LOCK_FILE))?;
    wait_for_store(wait, || match file.try_lock() {
        Ok(()) => Ok(()),
        Err(TryLockError::WouldBlock) => Err(StorageError::StoreBusy(root.display().to_string())),
        Err(TryLockError::Error(e)) => Err(StorageError::Io(e)),
    })?;
    Ok(file)
}

pub(crate) fn wait_for_store<T>(
    wait: Duration,
    mut attempt: impl FnMut() -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    let deadline = Instant::now() + wait;
    loop {
        match attempt() {
            Err(StorageError::StoreBusy(_)) if Instant::now() < deadline => {
                std::thread::sleep(LOCK_POLL);
            }
            outcome => return outcome,
        }
    }
}

fn ensure_format(root: &Path) -> Result<(), StorageError> {
    let path = root.join(FORMAT_FILE);
    match fs::read_to_string(&path) {
        Ok(tag) if tag == FORMAT_TAG => Ok(()),
        Ok(tag) => Err(StorageError::UnsupportedFormat(format!(
            "{} declares format {:?}, this build reads {:?}",
            root.display(),
            tag.trim(),
            FORMAT_TAG.trim()
        ))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if !list_segments(root)?.is_empty() {
                return Err(StorageError::UnsupportedFormat(format!(
                    "{} holds packs without a format marker; they were left untouched",
                    root.display()
                )));
            }
            write_file_atomic(&path, FORMAT_TAG.as_bytes())
        }
        Err(e) => Err(StorageError::Io(e)),
    }
}

pub fn encode_blob(
    chunker: ChunkerParams,
    data: &[u8],
) -> (ObjectId, Vec<(ObjectKind, Vec<u8>)>) {
    let (blob_id, descriptor, chunks) = FastCdcChunker::new(chunker).chunk_bytes(data);
    let mut objects: Vec<(ObjectKind, Vec<u8>)> =
        chunks.into_iter().map(|c| (ObjectKind::Chunk, c.data)).collect();
    objects.push((ObjectKind::BlobDescriptor, descriptor.encode_canonical()));
    (blob_id, objects)
}

pub fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    write_atomic(path, bytes, 0o666)
}

pub fn write_private_file(path: &Path, bytes: &[u8]) -> Result<(), StorageError> {
    write_atomic(path, bytes, 0o600)
}

fn write_atomic(path: &Path, bytes: &[u8], mode: u32) -> Result<(), StorageError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut rnd = [0u8; 8];
    oaktree_crypto::fill_random(&mut rnd)
        .map_err(|e| StorageError::Io(std::io::Error::other(e.to_string())))?;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let tmp = parent.join(format!(".{name}.{:016x}.tmp", u64::from_le_bytes(rnd)));
    let fresh = OpenOptions::new().write(true).create_new(true).mode(mode).open(&tmp);
    let written = fresh.and_then(|mut f| {
        f.write_all(bytes)?;
        f.sync_all()
    });
    if let Err(e) = written.and_then(|()| fs::rename(&tmp, path)) {
        let _ = fs::remove_file(&tmp);
        return Err(StorageError::Io(e));
    }
    sync_dir(parent)
}

pub fn make_dir(path: &Path) -> std::io::Result<()> {
    make_dir_for(path, 0o777)
}

pub fn make_private_dir(path: &Path) -> std::io::Result<()> {
    make_dir_for(path, 0o700)
}

fn make_dir_for(path: &Path, mode: u32) -> std::io::Result<()> {
    let above = match path.parent() {
        Some(above) if above.as_os_str().is_empty() => Path::new("."),
        Some(above) => above,
        None => return Ok(()),
    };
    if path.is_dir() {
        if let Err(error) = File::open(above).and_then(|above| above.sync_all()) {
            tracing::debug!(%error, above = %above.display(), "could not sync the folder above");
        }
        return Ok(());
    }
    make_dir_for(above, mode)?;
    match DirBuilder::new().mode(mode).create(path) {
        Err(error) if error.kind() != std::io::ErrorKind::AlreadyExists => return Err(error),
        _ => {}
    }
    File::open(above)?.sync_all()
}

pub fn sync_all_within(root: &Path) -> Result<(), StorageError> {
    Ok(rustix::fs::syncfs(File::open(root)?).map_err(std::io::Error::from)?)
}

pub fn sync_dirs<'a>(
    root: &Path,
    changed: impl IntoIterator<Item = &'a Path>,
) -> Result<(), StorageError> {
    let all: BTreeSet<&Path> = changed
        .into_iter()
        .flat_map(Path::ancestors)
        .filter(|dir| dir.starts_with(root))
        .collect();
    if all.len() >= SYNC_EACH_BELOW {
        return sync_all_within(root);
    }
    for dir in all {
        match sync_dir(dir) {
            Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {}
            synced => synced?,
        }
    }
    Ok(())
}

pub fn sync_dir(path: &Path) -> Result<(), StorageError> {
    Ok(File::open(path)?.sync_all()?)
}

fn segment_path(root: &Path, number: u32, extension: &str) -> PathBuf {
    root.join(format!("seg_{number:08}.{extension}"))
}

fn list_segments(root: &Path) -> Result<Vec<u32>, StorageError> {
    let mut out = Vec::new();
    for entry in fs::read_dir(root)? {
        let name = entry?.file_name();
        let number = name
            .to_str()
            .and_then(|n| n.strip_prefix("seg_"))
            .and_then(|n| n.strip_suffix(".oakpack"))
            .and_then(|n| n.parse::<u32>().ok());
        out.extend(number);
    }
    out.sort_unstable();
    Ok(out)
}

fn open_segment(
    root: &Path,
    number: u32,
    config: &SegmentCasConfig,
    recovery: &mut RecoveryReport,
    mut register: impl FnMut(&ObjectId, IndexEntry),
) -> Result<Segment, StorageError> {
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    let pack = options.open(segment_path(root, number, "oakpack"))?;
    let mut index = options.open(segment_path(root, number, "oakidx"))?;
    if config.sync_writes {
        see_what_is_on_disk(&pack)?;
        see_what_is_on_disk(&index)?;
    }
    let pack_len = pack.metadata()?.len();
    if pack_len == 0 {
        Room::after(0, config.room_bytes).prepare(&pack);
    }

    let mut raw_index = Vec::new();
    index.read_to_end(&mut raw_index)?;
    let (mut records, indexed_end) = decode_index_prefix(&raw_index, pack_len);
    let trusted = records.len();

    let max_stored = config.max_object_bytes as u64 + 4096;
    let mut scan = scan_pack(&pack, indexed_end, pack_len, max_stored)?;
    let ends_blank = is_blank(&pack, scan.valid_end, pack_len)?;
    if ends_blank && scan.valid_end < pack_len {
        while let Some(torn) = scan.events.pop_if(|last| last.slot == IndexSlot::Damage) {
            scan.valid_end = torn.offset;
        }
    }
    records.extend(scan.events.iter().map(|e| IndexRecord {
        offset: e.offset,
        len: e.len,
        slot: e.slot,
    }));

    for (position, rec) in records.iter().enumerate() {
        match rec.slot {
            IndexSlot::Object(header) => {
                recovery.objects_reindexed += usize::from(position >= trusted);
                register(&header.id, IndexEntry::new(number, rec.offset, &header));
            }
            IndexSlot::Damage => recovery.damaged_ranges.push(DamagedRange {
                segment: number,
                offset: rec.offset,
                len: rec.len,
            }),
        }
    }

    let is_whole = ends_blank && is_blank(&pack, scan.valid_end, pack_len)?;
    let mut room = Room::after(pack_len, config.room_bytes);
    if is_whole && config.room_bytes == 0 {
        room.give_back(&pack, scan.valid_end)?;
    }
    if !is_whole {
        let saved = quarantine_tail(root, number, &pack, scan.valid_end, pack_len)?;
        recovery.quarantined_files.push(saved);
        room.give_back(&pack, scan.valid_end)?;
        pack.sync_all()?;
    }

    let trusted_bytes = (trusted * INDEX_RECORD_BYTES) as u64;
    let mut index_len = trusted_bytes;
    if trusted < records.len() || trusted_bytes != raw_index.len() as u64 {
        index.set_len(trusted_bytes)?;
        let mut buf = Vec::with_capacity((records.len() - trusted) * INDEX_RECORD_BYTES);
        for rec in &records[trusted..] {
            buf.extend_from_slice(&encode_index_record(rec));
        }
        index.write_all_at(&buf, trusted_bytes)?;
        index_len += buf.len() as u64;
    }

    Ok(Segment {
        pack: Arc::new(pack),
        index,
        pack_len: scan.valid_end,
        index_len,
        room,
    })
}

fn quarantine_tail(
    root: &Path,
    number: u32,
    pack: &File,
    start: u64,
    end: u64,
) -> Result<PathBuf, StorageError> {
    let dir = root.join(QUARANTINE_DIR);
    make_dir(&dir)?;
    let mut attempt = 0u32;
    let (path, mut out) = loop {
        let path = dir.join(format!("seg_{number:08}_at_{start:016x}_{attempt}.bin"));
        match File::create_new(&path) {
            Ok(f) => break (path, f),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => attempt += 1,
            Err(e) => return Err(StorageError::Io(e)),
        }
    };
    let mut buf = vec![0u8; 1024 * 1024];
    let mut cursor = start;
    while cursor < end {
        let take = (end - cursor).min(buf.len() as u64) as usize;
        pack.read_exact_at(&mut buf[..take], cursor)?;
        out.write_all(&buf[..take])?;
        cursor += take as u64;
    }
    out.sync_all()?;
    sync_dir(&dir)?;
    Ok(path)
}

pub fn free_space(dir: &Path) -> Result<u64, StorageError> {
    let stat = rustix::fs::statvfs(dir).map_err(|e| StorageError::Io(e.into()))?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

fn ensure_free_space(root: &Path, incoming: u64, reserve: u64) -> Result<(), StorageError> {
    let available = free_space(root)?;
    let needed = incoming.saturating_add(reserve);
    if available < needed {
        return Err(StorageError::InsufficientStorage { available, needed });
    }
    Ok(())
}

const WORTH_SPREADING: usize = 512 << 10;

fn spread<T: Sync, R: Send>(
    items: &[T],
    size: usize,
    work: impl Fn(&T) -> Result<R, StorageError> + Sync,
) -> Result<Vec<R>, StorageError> {
    if size < WORTH_SPREADING {
        items.iter().map(work).collect()
    } else {
        items.par_iter().map(&work).collect()
    }
}

fn decode_zstd_bounded(compressed: &[u8], expected_raw_len: usize) -> Result<Vec<u8>, StorageError> {
    let mut decoder = zstd::stream::read::Decoder::new(compressed)
        .map_err(|e| StorageError::CorruptFrame(format!("zstd init failed: {e}")))?;
    let cap = (expected_raw_len as u64).saturating_add(1);
    let mut out = Vec::with_capacity(expected_raw_len.min(4 * 1024 * 1024));
    decoder
        .by_ref()
        .take(cap)
        .read_to_end(&mut out)
        .map_err(|e| StorageError::CorruptFrame(format!("zstd stream decode failed: {e}")))?;
    if out.len() != expected_raw_len {
        return Err(StorageError::CorruptFrame(format!(
            "zstd decoded size {} != declared {}",
            out.len(),
            expected_raw_len
        )));
    }
    Ok(out)
}

fn encode_payload(raw: &[u8], level: i32) -> Result<(Vec<u8>, bool), StorageError> {
    if raw.len() < 64 {
        return Ok((raw.to_vec(), false));
    }
    let compressed = zstd::bulk::compress(raw, level)?;
    if compressed.len() + 8 < raw.len() {
        Ok((compressed, true))
    } else {
        Ok((raw.to_vec(), false))
    }
}
