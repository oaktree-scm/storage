use crate::replica::unavailable;
use oaktree_storage::placement::Shard;
use oaktree_storage::room::{Room, is_blank};
use oaktree_storage::{StorageError, Trouble, exclusive_lock, make_dir, see_what_is_on_disk, sync_dir, write_file_atomic};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

const FORMAT: &str = "oak-log-2";
const FORMAT_FILE: &str = "FORMAT";
const MAGIC: [u8; 4] = *b"OKJ1";
const GROUP_HEADER: usize = 24;
const RECORD_HEADER: usize = 17;
const CHECKSUM: usize = 4;
const CLOSING: Duration = Duration::from_secs(3);

const ENTRY: u8 = 1;
const FACT: u8 = 2;
const TRUNCATE: u8 = 3;
const PURGE: u8 = 4;
const REMOVE: u8 = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    Entry(Shard, u64, Vec<u8>),
    Fact(Shard, u8, Vec<u8>),
    Truncate(Shard, u64),
    Purge(Shard, u64),
    Remove(Shard),
}

impl Record {
    pub fn size(&self) -> usize {
        match self {
            Self::Entry(_, _, bytes) | Self::Fact(_, _, bytes) => bytes.len(),
            _ => 0,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    pub part: u64,
    pub spare: u64,
    pub moved_at_once: u64,
    pub room: u64,
}

impl Default for Sizes {
    fn default() -> Self {
        Self {
            part: 32 << 20,
            spare: 128 << 20,
            moved_at_once: 1 << 20,
            room: 4 << 20,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Place {
    part: u32,
    offset: u64,
    len: u32,
}

#[derive(Default)]
struct Held {
    entries: BTreeMap<u64, Place>,
    facts: BTreeMap<u8, Vec<u8>>,
}

struct Part {
    file: Arc<File>,
    len: u64,
    live: u64,
}

#[derive(Default)]
struct Index {
    held: BTreeMap<Shard, Held>,
    parts: BTreeMap<u32, Part>,
}

struct Writer {
    sequence: u64,
    leaving: Vec<(Shard, u64)>,
    leaving_part: u32,
    room: Room,
}

pub struct Journal {
    dir: PathBuf,
    sizes: Sizes,
    writer: Mutex<Writer>,
    trouble: Trouble,
    unsaved: Mutex<BTreeMap<(Shard, u8), Vec<u8>>>,
    index: RwLock<Index>,
    salt: Salt,
    _lock: File,
}

type Salt = [u8; 16];

fn salted(salt: Salt, raw: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&salt);
    hasher.update(raw);
    hasher.finalize()
}

struct Header {
    body: usize,
    sequence: u64,
    checksum: u32,
}

impl Header {
    fn write(salt: Salt, sequence: u64, body: &[u8]) -> Result<[u8; GROUP_HEADER], StorageError> {
        let size = u32::try_from(body.len())
            .map_err(|_| StorageError::Database("a group of log entries is too large".into()))?;
        let mut raw = [0; GROUP_HEADER];
        raw[..4].copy_from_slice(&MAGIC);
        raw[4..8].copy_from_slice(&size.to_le_bytes());
        raw[8..16].copy_from_slice(&sequence.to_le_bytes());
        raw[16..20].copy_from_slice(&crc32fast::hash(body).to_le_bytes());
        let own = salted(salt, &raw[..20]);
        raw[20..].copy_from_slice(&own.to_le_bytes());
        Ok(raw)
    }

    fn read(salt: Salt, raw: &[u8]) -> Option<Self> {
        let raw = raw.first_chunk::<GROUP_HEADER>()?;
        let is_whole = raw[..4] == MAGIC && number(&raw[20..])? == salted(salt, &raw[..20]);
        is_whole.then_some(Self {
            body: number(&raw[4..])? as usize,
            sequence: long_number(&raw[8..])?,
            checksum: number(&raw[16..])?,
        })
    }
}

fn number(raw: &[u8]) -> Option<u32> {
    raw.first_chunk().map(|raw| u32::from_le_bytes(*raw))
}

fn long_number(raw: &[u8]) -> Option<u64> {
    raw.first_chunk().map(|raw| u64::from_le_bytes(*raw))
}

fn read_group(salt: Salt, raw: &[u8]) -> Option<(u64, &[u8])> {
    let header = Header::read(salt, raw)?;
    let body = raw.get(GROUP_HEADER..GROUP_HEADER.checked_add(header.body)?)?;
    (crc32fast::hash(body) == header.checksum).then_some((header.sequence, body))
}

fn add_record(out: &mut Vec<u8>, record: &Record) -> Result<(), StorageError> {
    let (kind, shard, at, bytes): (u8, Shard, u64, &[u8]) = match record {
        Record::Entry(shard, index, bytes) => (ENTRY, *shard, *index, bytes),
        Record::Fact(shard, kind, bytes) => (FACT, *shard, u64::from(*kind), bytes),
        Record::Truncate(shard, from) => (TRUNCATE, *shard, *from, &[]),
        Record::Purge(shard, up_to) => (PURGE, *shard, *up_to, &[]),
        Record::Remove(shard) => (REMOVE, *shard, 0, &[]),
    };
    let size = u32::try_from(bytes.len())
        .map_err(|_| StorageError::Database("a log entry is too large".to_string()))?;
    let start = out.len();
    out.push(kind);
    out.extend_from_slice(&shard.to_le_bytes());
    out.extend_from_slice(&at.to_le_bytes());
    out.extend_from_slice(&size.to_le_bytes());
    out.extend_from_slice(bytes);
    let checksum = crc32fast::hash(&out[start..]);
    out.extend_from_slice(&checksum.to_le_bytes());
    Ok(())
}

fn read_record(raw: &[u8]) -> Option<(Record, usize)> {
    let shard = number(raw.get(1..)?)?;
    let at = long_number(raw.get(5..)?)?;
    let end = RECORD_HEADER.checked_add(number(raw.get(13..)?)? as usize)?;
    let bytes = raw.get(RECORD_HEADER..end)?;
    if number(raw.get(end..)?)? != crc32fast::hash(&raw[..end]) {
        return None;
    }
    let record = match *raw.first()? {
        ENTRY => Record::Entry(shard, at, bytes.to_vec()),
        FACT => Record::Fact(shard, u8::try_from(at).ok()?, bytes.to_vec()),
        TRUNCATE => Record::Truncate(shard, at),
        PURGE => Record::Purge(shard, at),
        REMOVE => Record::Remove(shard),
        _ => return None,
    };
    Some((record, end + CHECKSUM))
}

fn read_records(body: &[u8]) -> Option<Vec<(usize, usize, Record)>> {
    let mut all = Vec::new();
    let mut at = 0;
    while at < body.len() {
        let (record, len) = read_record(&body[at..])?;
        all.push((at, len, record));
        at += len;
    }
    Some(all)
}

impl Index {
    fn is_gone(&mut self, place: Place) {
        if let Some(part) = self.parts.get_mut(&place.part) {
            part.live = part.live.saturating_sub(u64::from(place.len));
        }
    }

    fn all_gone(&mut self, places: BTreeMap<u64, Place>) {
        for place in places.into_values() {
            self.is_gone(place);
        }
    }

    fn apply(&mut self, record: Record, place: Place) {
        match record {
            Record::Entry(shard, index, _) => {
                if let Some(part) = self.parts.get_mut(&place.part) {
                    part.live += u64::from(place.len);
                }
                let before = self.held.entry(shard).or_default().entries.insert(index, place);
                if let Some(before) = before {
                    self.is_gone(before);
                }
            }
            Record::Fact(shard, kind, bytes) => {
                self.held.entry(shard).or_default().facts.insert(kind, bytes);
            }
            Record::Truncate(shard, from) => {
                let gone = self
                    .held
                    .get_mut(&shard)
                    .map(|held| held.entries.split_off(&from))
                    .unwrap_or_default();
                self.all_gone(gone);
            }
            Record::Purge(shard, up_to) => {
                let gone = self.held.get_mut(&shard).map(|held| {
                    let kept = held.entries.split_off(&up_to.saturating_add(1));
                    std::mem::replace(&mut held.entries, kept)
                });
                self.all_gone(gone.unwrap_or_default());
            }
            Record::Remove(shard) => {
                let gone = self.held.remove(&shard).unwrap_or_default();
                self.all_gone(gone.entries);
            }
        }
    }

    fn facts(&self) -> impl Iterator<Item = Record> {
        self.held.iter().flat_map(|(shard, held)| {
            held.facts.iter().map(|(kind, raw)| Record::Fact(*shard, *kind, raw.clone()))
        })
    }

    fn sizes(&self) -> (u64, u64) {
        let parts = self.parts.values();
        parts.fold((0, 0), |(len, live), part| (len + part.len, live + part.live))
    }
}

fn part_path(dir: &Path, part: u32) -> PathBuf {
    dir.join(format!("{part:010}.log"))
}

fn parts_in(dir: &Path) -> Result<Vec<u32>, StorageError> {
    let mut all = Vec::new();
    for item in std::fs::read_dir(dir)? {
        let name = item?.file_name();
        let part = name.to_str().and_then(|name| name.strip_suffix(".log"));
        all.extend(part.and_then(|part| part.parse::<u32>().ok()));
    }
    all.sort_unstable();
    Ok(all)
}

fn open_format(dir: &Path) -> Result<Salt, StorageError> {
    let path = dir.join(FORMAT_FILE);
    let text = match std::fs::read_to_string(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && parts_in(dir)?.is_empty() => {
            let mut salt = Salt::default();
            oaktree_crypto::fill_random(&mut salt).map_err(unavailable)?;
            let text = format!("{FORMAT} {}\n", u128::from_le_bytes(salt));
            write_file_atomic(&path, text.as_bytes())?;
            return Ok(salt);
        }
        text => text?,
    };
    text.trim()
        .strip_prefix(FORMAT)
        .and_then(|salt| salt.trim().parse::<u128>().ok())
        .map(u128::to_le_bytes)
        .ok_or_else(|| {
            StorageError::UnsupportedFormat(format!("{} is not a log this version can read", path.display()))
        })
}

fn damaged(path: &Path, at: usize) -> StorageError {
    StorageError::CorruptFrame(format!(
        "{} is damaged at byte {at}; this server can't be trusted to remember what it promised, \
         so replace it as shown by 'oak-server guide damage'",
        path.display()
    ))
}

fn has_later_group(salt: Salt, raw: &[u8], sequence: u64) -> bool {
    raw.windows(MAGIC.len())
        .enumerate()
        .filter(|(_, window)| *window == MAGIC)
        .any(|(at, _)| read_group(salt, &raw[at..]).is_some_and(|(found, _)| found > sequence))
}

impl Journal {
    pub fn open(dir: &Path, sizes: Sizes) -> Result<Self, StorageError> {
        make_dir(dir)?;
        let lock = exclusive_lock(dir, CLOSING)?;
        sync_dir(dir)?;
        let salt = open_format(dir)?;
        let mut index = Index::default();
        let mut next = None;
        let parts = parts_in(dir)?;
        for (at, part) in parts.iter().enumerate() {
            if at > 0 && parts[at - 1].checked_add(1) != Some(*part) {
                return Err(StorageError::CorruptFrame(format!(
                    "{} is missing",
                    part_path(dir, parts[at - 1] + 1).display()
                )));
            }
            let is_last = at + 1 == parts.len();
            next = Some(load(dir, salt, *part, is_last, next, &mut index)?);
        }
        let last = index.parts.last_key_value().map(|(_, part)| part.file.metadata()).transpose()?;
        let room = Room::after(last.map_or(0, |held| held.len()), sizes.room);
        let journal = Self {
            dir: dir.to_path_buf(),
            sizes,
            writer: Mutex::new(Writer {
                sequence: next.unwrap_or(0),
                leaving: Vec::new(),
                leaving_part: 0,
                room,
            }),
            trouble: Trouble::default(),
            unsaved: Mutex::default(),
            index: RwLock::new(index),
            salt,
            _lock: lock,
        };
        if parts.is_empty() {
            journal.add_part(1)?;
        }
        Ok(journal)
    }

    fn index(&self) -> RwLockReadGuard<'_, Index> {
        self.index.read().unwrap_or_else(|e| e.into_inner())
    }

    fn change_index(&self) -> RwLockWriteGuard<'_, Index> {
        self.index.write().unwrap_or_else(|e| e.into_inner())
    }

    fn add_part(&self, number: u32) -> Result<(), StorageError> {
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(part_path(&self.dir, number))?;
        Room::after(0, self.sizes.room).prepare(&file);
        sync_dir(&self.dir)?;
        let part = Part {
            file: Arc::new(file),
            len: 0,
            live: 0,
        };
        self.change_index().parts.insert(number, part);
        Ok(())
    }

    fn active(&self) -> Result<(u32, Arc<File>, u64), StorageError> {
        let index = self.index();
        let (number, part) = index
            .parts
            .last_key_value()
            .ok_or_else(|| StorageError::Database("the log has no files".to_string()))?;
        Ok((*number, Arc::clone(&part.file), part.len))
    }

    pub fn fact(&self, shard: Shard, kind: u8) -> Option<Vec<u8>> {
        self.index().held.get(&shard)?.facts.get(&kind).cloned()
    }

    pub fn last(&self, shard: Shard) -> Result<Option<Vec<u8>>, StorageError> {
        let last = self
            .index()
            .held
            .get(&shard)
            .and_then(|held| held.entries.last_key_value())
            .map(|(index, _)| *index);
        match last {
            Some(index) => Ok(self.read(shard, index, index.saturating_add(1))?.pop()),
            None => Ok(None),
        }
    }

    pub fn sizes(&self, shard: Shard, start: u64, end: u64) -> Vec<usize> {
        let index = self.index();
        let held = index.held.get(&shard).filter(|_| start < end);
        held.map(|held| held.entries.range(start..end).map(|(_, place)| place.len as usize).collect())
            .unwrap_or_default()
    }

    pub fn read(&self, shard: Shard, start: u64, end: u64) -> Result<Vec<Vec<u8>>, StorageError> {
        let places: Vec<(u64, Place, Arc<File>)> = {
            let index = self.index();
            let Some(held) = index.held.get(&shard).filter(|_| start < end) else {
                return Ok(Vec::new());
            };
            held.entries
                .range(start..end)
                .filter_map(|(at, place)| {
                    let part = index.parts.get(&place.part)?;
                    Some((*at, *place, Arc::clone(&part.file)))
                })
                .collect()
        };
        places
            .into_iter()
            .map(|(at, place, file)| {
                let mut raw = vec![0; place.len as usize];
                file.read_exact_at(&mut raw, place.offset)?;
                match read_record(&raw) {
                    Some((Record::Entry(whose, index, bytes), _)) if (whose, index) == (shard, at) => {
                        Ok(bytes)
                    }
                    _ => Err(StorageError::CorruptFrame(format!(
                        "log entry {at} of shard {shard} is damaged"
                    ))),
                }
            })
            .collect()
    }

    fn unsaved(&self) -> MutexGuard<'_, BTreeMap<(Shard, u8), Vec<u8>>> {
        self.unsaved.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn write_later(&self, shard: Shard, kind: u8, fact: Vec<u8>) {
        self.unsaved().insert((shard, kind), fact);
    }

    pub fn trouble(&self) -> Option<String> {
        self.trouble.seen()
    }

    pub fn write(&self, records: Vec<Record>) -> Result<(), StorageError> {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(reason) = self.trouble.seen() {
            return Err(StorageError::StoreUnavailable(reason));
        }
        let outcome = self.write_group(&mut writer, records);
        if let Err(error) = &outcome {
            self.trouble.note(format_args!("writing {}: {error}", self.dir.display()));
        }
        outcome
    }

    fn write_group(&self, writer: &mut Writer, records: Vec<Record>) -> Result<(), StorageError> {
        let (mut number, mut file, mut len) = self.active()?;
        if len >= self.sizes.part {
            writer.room.give_back(&file, len)?;
            file.sync_all()?;
            writer.room = Room::after(0, self.sizes.room);
            number = number
                .checked_add(1)
                .ok_or_else(|| StorageError::Database("the log has too many files".to_string()))?;
            self.add_part(number)?;
            (number, file, len) = self.active()?;
        }
        let mut all: Vec<Record> = Vec::new();
        if len == 0 {
            all.extend(self.index().facts());
        }
        self.gather_leaving(writer, number, &mut all)?;
        let unsaved = std::mem::take(&mut *self.unsaved());
        all.extend(unsaved.into_iter().map(|((shard, kind), raw)| Record::Fact(shard, kind, raw)));
        all.extend(records);

        let mut body = Vec::new();
        let mut places = Vec::with_capacity(all.len());
        for record in &all {
            let start = body.len();
            add_record(&mut body, record)?;
            places.push((start, body.len() - start));
        }
        let mut raw = Header::write(self.salt, writer.sequence, &body)?.to_vec();
        raw.append(&mut body);
        writer.room.write(&file, &raw, len)?;
        file.sync_data()?;
        writer.sequence += 1;

        let mut index = self.change_index();
        for (record, (start, size)) in all.into_iter().zip(places) {
            index.apply(record, place(number, len, start, size));
        }
        if let Some(part) = index.parts.get_mut(&number) {
            part.len = len + raw.len() as u64;
        }
        drop(index);
        self.drop_empty_parts()
    }

    fn gather_leaving(
        &self,
        writer: &mut Writer,
        active: u32,
        out: &mut Vec<Record>,
    ) -> Result<(), StorageError> {
        {
            let index = self.index();
            let (len, live) = index.sizes();
            let Some(oldest) = index.parts.keys().next().copied().filter(|part| *part != active)
            else {
                return Ok(());
            };
            if len < live.saturating_mul(2).saturating_add(self.sizes.spare) {
                return Ok(());
            }
            if writer.leaving_part != oldest {
                writer.leaving_part = oldest;
                writer.leaving = index
                    .held
                    .iter()
                    .flat_map(|(shard, held)| {
                        held.entries.iter().map(move |(at, place)| (*shard, *at, place.part))
                    })
                    .filter(|(_, _, part)| *part == oldest)
                    .map(|(shard, at, _)| (shard, at))
                    .collect();
            }
        }
        let mut size = 0;
        while size < self.sizes.moved_at_once
            && let Some((shard, at)) = writer.leaving.pop()
        {
            let is_still_there = self
                .index()
                .held
                .get(&shard)
                .and_then(|held| held.entries.get(&at))
                .is_some_and(|place| place.part == writer.leaving_part);
            if is_still_there {
                for bytes in self.read(shard, at, at.saturating_add(1))? {
                    size += bytes.len() as u64;
                    out.push(Record::Entry(shard, at, bytes));
                }
            }
        }
        Ok(())
    }

    fn drop_empty_parts(&self) -> Result<(), StorageError> {
        loop {
            let empty = {
                let index = self.index();
                let is_old = index.parts.len() > 1;
                index
                    .parts
                    .first_key_value()
                    .filter(|(_, part)| is_old && part.live == 0)
                    .map(|(number, _)| *number)
            };
            let Some(number) = empty else {
                return Ok(());
            };
            std::fs::remove_file(part_path(&self.dir, number))?;
            sync_dir(&self.dir)?;
            self.change_index().parts.remove(&number);
        }
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        let has_failed = self.trouble.seen().is_some();
        let has_unsaved = !self.unsaved().is_empty();
        if has_unsaved && !has_failed && let Err(error) = self.write(Vec::new()) {
            tracing::warn!(%error, "the last facts were not saved");
        }
    }
}

fn place(part: u32, group: u64, start: usize, size: usize) -> Place {
    Place {
        part,
        offset: group + (GROUP_HEADER + start) as u64,
        len: u32::try_from(size).unwrap_or(u32::MAX),
    }
}

fn load(
    dir: &Path,
    salt: Salt,
    number: u32,
    is_last: bool,
    expected: Option<u64>,
    index: &mut Index,
) -> Result<u64, StorageError> {
    let path = part_path(dir, number);
    let file = OpenOptions::new().read(true).write(true).open(&path)?;
    see_what_is_on_disk(&file)?;
    let mut raw = vec![0; usize::try_from(file.metadata()?.len()).map_err(io::Error::other)?];
    file.read_exact_at(&mut raw, 0)?;
    let file = Arc::new(file);
    index.parts.insert(
        number,
        Part {
            file: Arc::clone(&file),
            len: 0,
            live: 0,
        },
    );
    let mut next = expected;
    let mut at = 0;
    while at < raw.len() {
        let group = read_group(salt, &raw[at..])
            .filter(|(sequence, _)| next.is_none_or(|next| next == *sequence))
            .and_then(|(sequence, body)| Some((sequence, body.len(), read_records(body)?)));
        let Some((sequence, size, records)) = group else {
            if is_last && is_blank(&file, at as u64, raw.len() as u64)? {
                break;
            }
            let is_torn = is_last && !has_later_group(salt, &raw[at..], next.unwrap_or(0));
            if !is_torn {
                return Err(damaged(&path, at));
            }
            tracing::info!(part = %path.display(), at, "dropped a write that was never finished");
            file.set_len(at as u64)?;
            file.sync_all()?;
            break;
        };
        for (start, len, record) in records {
            index.apply(record, place(number, at as u64, start, len));
        }
        next = Some(sequence + 1);
        at += GROUP_HEADER + size;
    }
    if let Some(part) = index.parts.get_mut(&number) {
        part.len = at as u64;
    }
    Ok(next.unwrap_or(0))
}
