use std::fs::File;
use std::os::unix::fs::FileExt;
use oaktree_crypto::ObjectId;
use crate::StorageError;
use crate::segment_cas::ObjectKind;

pub const FRAME_MAGIC: [u8; 4] = *b"OKF2";
pub const FRAME_HEADER_BYTES: usize = 56;
pub const INDEX_RECORD_BYTES: usize = 64;
const INDEX_MAGIC: [u8; 2] = *b"O2";
const INDEX_KIND_DAMAGE: u8 = 0xff;
const RESYNC_WINDOW_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub id: ObjectId,
    pub kind: ObjectKind,
    pub compressed: bool,
    pub raw_len: u32,
    pub stored_len: u32,
    pub payload_crc: u32,
}

impl FrameHeader {
    pub fn frame_len(&self) -> u64 {
        FRAME_HEADER_BYTES as u64 + u64::from(self.stored_len)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexSlot {
    Object(FrameHeader),
    Damage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexRecord {
    pub offset: u64,
    pub len: u64,
    pub slot: IndexSlot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanEvent {
    pub offset: u64,
    pub len: u64,
    pub slot: IndexSlot,
}

pub struct ScanOutcome {
    pub events: Vec<ScanEvent>,
    pub valid_end: u64,
}

fn le_u32(bytes: &[u8]) -> u32 {
    let mut b = [0u8; 4];
    b.copy_from_slice(&bytes[..4]);
    u32::from_le_bytes(b)
}

fn le_u64(bytes: &[u8]) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&bytes[..8]);
    u64::from_le_bytes(b)
}

fn object_id(bytes: &[u8]) -> ObjectId {
    let mut b = [0u8; 32];
    b.copy_from_slice(&bytes[..32]);
    ObjectId::from_bytes(b)
}

pub fn encode_frame_header(h: &FrameHeader) -> [u8; FRAME_HEADER_BYTES] {
    let mut out = [0u8; FRAME_HEADER_BYTES];
    out[0..4].copy_from_slice(&FRAME_MAGIC);
    out[4] = h.kind.to_tag();
    out[5] = u8::from(h.compressed);
    out[8..12].copy_from_slice(&h.raw_len.to_le_bytes());
    out[12..16].copy_from_slice(&h.stored_len.to_le_bytes());
    out[16..48].copy_from_slice(h.id.as_bytes());
    out[48..52].copy_from_slice(&h.payload_crc.to_le_bytes());
    let crc = crc32fast::hash(&out[0..52]);
    out[52..56].copy_from_slice(&crc.to_le_bytes());
    out
}

pub fn parse_frame_header(raw: &[u8]) -> Option<FrameHeader> {
    if raw.len() < FRAME_HEADER_BYTES || raw[0..4] != FRAME_MAGIC {
        return None;
    }
    if crc32fast::hash(&raw[0..52]) != le_u32(&raw[52..56]) || raw[5] > 1 {
        return None;
    }
    Some(FrameHeader {
        id: object_id(&raw[16..48]),
        kind: ObjectKind::from_tag(raw[4]).ok()?,
        compressed: raw[5] == 1,
        raw_len: le_u32(&raw[8..12]),
        stored_len: le_u32(&raw[12..16]),
        payload_crc: le_u32(&raw[48..52]),
    })
}

pub fn encode_index_record(rec: &IndexRecord) -> [u8; INDEX_RECORD_BYTES] {
    let mut out = [0u8; INDEX_RECORD_BYTES];
    out[0..2].copy_from_slice(&INDEX_MAGIC);
    out[4..12].copy_from_slice(&rec.offset.to_le_bytes());
    match &rec.slot {
        IndexSlot::Object(h) => {
            out[2] = h.kind.to_tag();
            out[3] = u8::from(h.compressed);
            out[12..44].copy_from_slice(h.id.as_bytes());
            out[44..48].copy_from_slice(&h.raw_len.to_le_bytes());
            out[48..52].copy_from_slice(&h.stored_len.to_le_bytes());
            out[52..56].copy_from_slice(&h.payload_crc.to_le_bytes());
        }
        IndexSlot::Damage => {
            out[2] = INDEX_KIND_DAMAGE;
            out[12..20].copy_from_slice(&rec.len.to_le_bytes());
        }
    }
    let crc = crc32fast::hash(&out[0..60]);
    out[60..64].copy_from_slice(&crc.to_le_bytes());
    out
}

fn decode_index_record(raw: &[u8]) -> Option<IndexRecord> {
    if raw.len() < INDEX_RECORD_BYTES
        || raw[0..2] != INDEX_MAGIC
        || crc32fast::hash(&raw[0..60]) != le_u32(&raw[60..64])
    {
        return None;
    }
    let offset = le_u64(&raw[4..12]);
    if raw[2] == INDEX_KIND_DAMAGE {
        return Some(IndexRecord {
            offset,
            len: le_u64(&raw[12..20]),
            slot: IndexSlot::Damage,
        });
    }
    let header = FrameHeader {
        id: object_id(&raw[12..44]),
        kind: ObjectKind::from_tag(raw[2]).ok()?,
        compressed: raw[3] == 1,
        raw_len: le_u32(&raw[44..48]),
        stored_len: le_u32(&raw[48..52]),
        payload_crc: le_u32(&raw[52..56]),
    };
    Some(IndexRecord {
        offset,
        len: header.frame_len(),
        slot: IndexSlot::Object(header),
    })
}

pub fn decode_index_prefix(raw: &[u8], pack_len: u64) -> (Vec<IndexRecord>, u64) {
    let mut out = Vec::with_capacity(raw.len() / INDEX_RECORD_BYTES);
    let mut expected_offset = 0u64;
    for chunk in raw.as_chunks::<INDEX_RECORD_BYTES>().0 {
        let Some(rec) = decode_index_record(chunk) else {
            break;
        };
        let Some(end) = rec.offset.checked_add(rec.len) else {
            break;
        };
        if rec.offset != expected_offset || rec.len == 0 || end > pack_len {
            break;
        }
        expected_offset = end;
        out.push(rec);
    }
    (out, expected_offset)
}

pub fn scan_pack(
    pack: &File,
    start: u64,
    pack_len: u64,
    max_stored_len: u64,
) -> Result<ScanOutcome, StorageError> {
    let mut events = Vec::new();
    let mut offset = start;
    let mut valid_end = start;
    while offset < pack_len {
        match read_header_at(pack, offset, pack_len, max_stored_len)? {
            Some(h) => {
                let slot = if payload_matches(pack, offset, &h)? {
                    IndexSlot::Object(h)
                } else {
                    IndexSlot::Damage
                };
                let len = h.frame_len();
                events.push(ScanEvent { offset, len, slot });
                offset += len;
                valid_end = offset;
            }
            None => {
                let Some(next) = find_next_frame(pack, offset + 1, pack_len, max_stored_len)? else {
                    break;
                };
                events.push(ScanEvent {
                    offset,
                    len: next - offset,
                    slot: IndexSlot::Damage,
                });
                offset = next;
                valid_end = offset;
            }
        }
    }
    Ok(ScanOutcome { events, valid_end })
}

fn read_header_at(
    pack: &File,
    offset: u64,
    pack_len: u64,
    max_stored_len: u64,
) -> Result<Option<FrameHeader>, StorageError> {
    if offset.saturating_add(FRAME_HEADER_BYTES as u64) > pack_len {
        return Ok(None);
    }
    let mut raw = [0u8; FRAME_HEADER_BYTES];
    pack.read_exact_at(&mut raw, offset)?;
    Ok(parse_frame_header(&raw).filter(|h| {
        u64::from(h.stored_len) <= max_stored_len && offset + h.frame_len() <= pack_len
    }))
}

fn payload_matches(pack: &File, offset: u64, h: &FrameHeader) -> Result<bool, StorageError> {
    let mut payload = vec![0u8; h.stored_len as usize];
    pack.read_exact_at(&mut payload, offset + FRAME_HEADER_BYTES as u64)?;
    Ok(crc32fast::hash(&payload) == h.payload_crc)
}

fn find_next_frame(
    pack: &File,
    start: u64,
    pack_len: u64,
    max_stored_len: u64,
) -> Result<Option<u64>, StorageError> {
    let mut window_start = start;
    let mut buf = vec![0u8; RESYNC_WINDOW_BYTES];
    while window_start + FRAME_HEADER_BYTES as u64 <= pack_len {
        let want = (pack_len - window_start).min(RESYNC_WINDOW_BYTES as u64) as usize;
        pack.read_exact_at(&mut buf[..want], window_start)?;
        for (pos, probe) in buf[..want].windows(FRAME_MAGIC.len()).enumerate() {
            if probe != FRAME_MAGIC {
                continue;
            }
            let candidate = window_start + pos as u64;
            if let Some(h) = read_header_at(pack, candidate, pack_len, max_stored_len)?
                && payload_matches(pack, candidate, &h)?
            {
                return Ok(Some(candidate));
            }
        }
        if want < RESYNC_WINDOW_BYTES {
            break;
        }
        window_start += (want - (FRAME_MAGIC.len() - 1)) as u64;
    }
    Ok(None)
}
