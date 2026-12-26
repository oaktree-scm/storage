use crate::command::{Answer, Command, Oak, TxId, decode, encode};
use crate::replica::unavailable;
use oaktree_storage::meta_store::{
    RECORDS, apply_commit, apply_writes, begin_lasting, check_guards, database_error, load_records, open_tables,
    read_record, read_revision, scan_records,
};
use oaktree_storage::placement::Shard;
use oaktree_storage::{
    Commit, Committed, Guard, RecordPage, StorageError, Trouble, Versioned, sync_dir,
};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, StoredMembershipOf};
use openraft::EntryPayload;
use redb::{
    Database, Durability, ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata,
    TableDefinition, TableHandle, WriteTransaction,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::{Bound, Deref};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;

const RAFT: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_v1");
const HELD: TableDefinition<u128, &[u8]> = TableDefinition::new("held_v1");
const DECIDED: TableDefinition<u128, &[u8]> = TableDefinition::new("decided_v1");
const DONE: TableDefinition<u128, &[u8]> = TableDefinition::new("done_v1");
const DONE_ORDER: TableDefinition<u64, u128> = TableDefinition::new("done_order_v1");
const FENCES: TableDefinition<u64, &[u8]> = TableDefinition::new("fences_v1");
const APPLIED: &str = "applied";
const MEMBERSHIP: &str = "membership";
const FLUSHES: &str = "flushes";
const REMEMBER: u64 = 50_000;
const MOST_FENCES: usize = 512;
const EXPIRED: TxId = 0;
const IN_PROGRESS: &str = "a change in progress";
const FLUSH_AFTER_ENTRIES: u64 = 8192;
const FLUSH_AFTER: Duration = Duration::from_secs(60);
const SETTLE_WITHIN: Duration = Duration::from_secs(2);
pub const CACHE_BYTES: usize = 128 << 20;
const IMAGE_PART: usize = 512 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Held {
    pub decider: Shard,
    pub part: Commit,
    pub at_ns: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Decision {
    pub committed: Option<Committed>,
    pub others: Vec<Shard>,
    pub at_ns: i64,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ImagePart {
    Records(Vec<(String, Vec<u8>)>),
    Held(Vec<(TxId, Vec<u8>)>),
    Fences(Vec<(u64, Vec<u8>)>),
    Decided(Vec<(TxId, Vec<u8>)>),
    Done(Vec<(TxId, Vec<u8>)>),
    DoneOrder(Vec<(u64, TxId)>),
}

pub enum Image {
    Live(Reading),
    Stored(Incoming),
}

fn added_to(part: &Commit) -> impl Iterator<Item = &str> {
    part.appends.iter().map(|append| &append.stream).chain(part.adds.keys()).map(String::as_str)
}

fn in_stream(key: &str, stream: &str) -> bool {
    let key = key.strip_prefix("\u{1}counter\0").unwrap_or(key);
    key.strip_prefix(stream).is_some_and(|rest| rest.is_empty() || rest.starts_with('\0'))
}

fn writes_key(part: &Commit, key: &str) -> bool {
    part.writes.contains_key(key) || added_to(part).any(|stream| in_stream(key, stream))
}

fn writes_under(part: &Commit, prefix: &str) -> bool {
    part.writes
        .range::<str, _>((Bound::Included(prefix), Bound::Unbounded))
        .next()
        .is_some_and(|(key, _)| key.starts_with(prefix))
        || added_to(part).any(|stream| {
            format!("{stream}\0").starts_with(prefix) || in_stream(prefix, stream)
        })
}

fn touched<'a>(writer: &Commit, guards: &'a [Guard]) -> Option<&'a str> {
    guards.iter().find_map(|guard| match guard {
        Guard::Record { key, .. } => writes_key(writer, key).then_some(key.as_str()),
        Guard::Range { prefix, .. } => writes_under(writer, prefix).then_some(prefix.as_str()),
    })
}

fn clash<'a>(own: &'a Commit, held: &'a Commit) -> Option<&'a str> {
    let written = |by: &'a Commit, other: &Commit| {
        by.writes.keys().find(|key| writes_key(other, key)).map(String::as_str)
    };
    touched(own, &held.guards)
        .or_else(|| touched(held, &own.guards))
        .or_else(|| written(own, held))
        .or_else(|| written(held, own))
}

fn in_progress(subject: &str, own: &Commit) -> String {
    let own = || own.writes.keys().next().map(String::as_str);
    let named = Some(subject).filter(|subject| !subject.is_empty()).or_else(own);
    named.map_or_else(|| IN_PROGRESS.to_string(), |key| key.replace('\0', "/"))
}

fn stops_everything(part: &Commit) -> bool {
    part.is_empty()
        && part.guards.iter().any(|guard| matches!(guard, Guard::Range { prefix, .. } if prefix.is_empty()))
}

struct Work<'a> {
    transaction: &'a WriteTransaction,
    held: &'a mut BTreeMap<TxId, Held>,
    fences: &'a mut BTreeMap<u64, Vec<Guard>>,
    index: u64,
}

impl Work<'_> {
    fn blocked(&self, own: TxId, part: &Commit, seen: Option<u64>) -> Option<String> {
        let mut others = self.held.iter().filter(|(id, _)| **id != own);
        others
            .find_map(|(_, held)| clash(part, &held.part))
            .or_else(|| self.fenced(part, seen?))
            .map(|subject| in_progress(subject, part))
    }

    fn fenced<'a>(&'a self, part: &Commit, seen: u64) -> Option<&'a str> {
        let is_forgotten = self.fences.len() >= MOST_FENCES
            && self.fences.first_key_value().is_some_and(|(oldest, _)| seen < *oldest);
        if is_forgotten {
            return Some("");
        }
        self.fences
            .range(seen.saturating_add(1)..)
            .find_map(|(_, guards)| touched(part, guards))
    }

    fn fence(&mut self, guards: Vec<Guard>) -> Result<(), StorageError> {
        if guards.is_empty() {
            return Ok(());
        }
        let mut table = self.transaction.open_table(FENCES).map_err(database_error)?;
        table.insert(self.index, encode(&guards)?.as_slice()).map_err(database_error)?;
        self.fences.insert(self.index, guards);
        while self.fences.len() > MOST_FENCES {
            let Some((oldest, _)) = self.fences.pop_first() else {
                break;
            };
            table.remove(oldest).map_err(database_error)?;
        }
        Ok(())
    }

    fn remembered(&self, id: TxId) -> Result<Option<Committed>, StorageError> {
        let done = self.transaction.open_table(DONE).map_err(database_error)?;
        let found = done.get(id).map_err(database_error)?;
        found.map(|raw| decode(raw.value())).transpose()
    }

    fn remember(&self, id: TxId, committed: &Committed) -> Result<(), StorageError> {
        let mut done = self.transaction.open_table(DONE).map_err(database_error)?;
        let mut order = self.transaction.open_table(DONE_ORDER).map_err(database_error)?;
        done.insert(id, encode(committed)?.as_slice()).map_err(database_error)?;
        order.insert(self.index, id).map_err(database_error)?;
        let oldest = self.index.saturating_sub(REMEMBER);
        loop {
            let first = order.first().map_err(database_error)?;
            let Some((index, id)) = first.map(|(index, id)| (index.value(), id.value())) else {
                return Ok(());
            };
            if index >= oldest {
                return Ok(());
            }
            order.remove(index).map_err(database_error)?;
            done.remove(id).map_err(database_error)?;
        }
    }

    fn decision(&self, id: TxId) -> Result<Option<Decision>, StorageError> {
        let decided = self.transaction.open_table(DECIDED).map_err(database_error)?;
        let found = decided.get(id).map_err(database_error)?;
        found.map(|raw| decode(raw.value())).transpose()
    }

    fn record(&self, id: TxId, decision: &Decision) -> Result<(), StorageError> {
        let mut decided = self.transaction.open_table(DECIDED).map_err(database_error)?;
        decided.insert(id, encode(decision)?.as_slice()).map_err(database_error)?;
        Ok(())
    }

    fn write(&self, part: &Commit) -> Result<Result<Committed, String>, StorageError> {
        let mut records = self.transaction.open_table(RECORDS).map_err(database_error)?;
        match apply_commit(&mut records, part) {
            Ok(committed) => Ok(Ok(committed)),
            Err(StorageError::Conflict(subject)) => Ok(Err(subject)),
            Err(broken) => Err(broken),
        }
    }

    fn run(&mut self, command: &Command) -> Result<Answer, StorageError> {
        match command {
            Command::Load { records, revision } => {
                let mut table = self.transaction.open_table(RECORDS).map_err(database_error)?;
                load_records(&mut table, records, *revision)?;
                Ok(Answer::Done)
            }
            Command::Commit { id, commit, seen } => {
                if let Some(done) = self.remembered(*id)? {
                    return Ok(Answer::Committed(done));
                }
                if let Some(subject) = self.blocked(*id, commit, *seen) {
                    return Ok(Answer::Conflict(subject));
                }
                match self.write(commit)? {
                    Ok(committed) => {
                        self.remember(*id, &committed)?;
                        Ok(Answer::Committed(committed))
                    }
                    Err(subject) => Ok(Answer::Conflict(subject)),
                }
            }
            Command::Prepare { id, decider, part, at_ns } => {
                let (is_held, waits_in_line) = (self.held.contains_key(id), stops_everything(part));
                if (is_held && !waits_in_line) || self.remembered(*id)?.is_some() {
                    return Ok(Answer::Done);
                }
                let answer = self.blocked(*id, part, None).map_or(Answer::Done, Answer::Conflict);
                if is_held || (answer != Answer::Done && !waits_in_line) {
                    return Ok(answer);
                }
                let records = self.transaction.open_table(RECORDS).map_err(database_error)?;
                match check_guards(&records, &part.guards) {
                    Err(StorageError::Conflict(subject)) => return Ok(Answer::Conflict(subject)),
                    other => other?,
                }
                let held = Held {
                    decider: *decider,
                    part: part.clone(),
                    at_ns: *at_ns,
                };
                let mut table = self.transaction.open_table(HELD).map_err(database_error)?;
                table.insert(*id, encode(&held)?.as_slice()).map_err(database_error)?;
                self.held.insert(*id, held);
                Ok(answer)
            }
            Command::Decide { id, part, others, at_ns, seen } => {
                if let Some(decision) = self.decision(*id)? {
                    return Ok(Answer::Decided(decision.committed));
                }
                let expired = self.decision(EXPIRED)?.map_or(i64::MIN, |last| last.at_ns);
                let outcome = if *at_ns <= expired {
                    Err(IN_PROGRESS.to_string())
                } else if let Some(subject) = self.blocked(*id, part, *seen) {
                    Err(subject)
                } else {
                    self.write(part)?
                };
                let decision = Decision {
                    committed: outcome.as_ref().ok().cloned(),
                    others: others.clone(),
                    at_ns: *at_ns,
                };
                self.record(*id, &decision)?;
                Ok(match outcome {
                    Ok(committed) => Answer::Decided(Some(committed)),
                    Err(subject) => Answer::Conflict(subject),
                })
            }
            Command::Settle { id, at_ns } => {
                if let Some(decision) = self.decision(*id)? {
                    return Ok(Answer::Decided(decision.committed));
                }
                let decision = Decision {
                    committed: None,
                    others: Vec::new(),
                    at_ns: *at_ns,
                };
                self.record(*id, &decision)?;
                Ok(Answer::Decided(None))
            }
            Command::Finish { id, go } => {
                if let Some(done) = self.remembered(*id)? {
                    return Ok(Answer::Committed(done));
                }
                let Some(held) = self.held.remove(id) else {
                    return Ok(Answer::Done);
                };
                let mut table = self.transaction.open_table(HELD).map_err(database_error)?;
                table.remove(*id).map_err(database_error)?;
                drop(table);
                if !go {
                    return Ok(Answer::Done);
                }
                let mut records = self.transaction.open_table(RECORDS).map_err(database_error)?;
                let committed = apply_writes(&mut records, &held.part)?;
                drop(records);
                self.fence(held.part.guards)?;
                self.remember(*id, &committed)?;
                Ok(Answer::Committed(committed))
            }
            Command::Forget { ids } => {
                let mut expired = self.decision(EXPIRED)?.map_or(i64::MIN, |last| last.at_ns);
                for id in ids.iter().filter(|id| **id != EXPIRED) {
                    if let Some(decision) = self.decision(*id)?
                        && decision.committed.is_none()
                    {
                        expired = expired.max(decision.at_ns);
                    }
                    let mut decided =
                        self.transaction.open_table(DECIDED).map_err(database_error)?;
                    decided.remove(*id).map_err(database_error)?;
                }
                if expired > i64::MIN {
                    let last = Decision {
                        committed: None,
                        others: Vec::new(),
                        at_ns: expired,
                    };
                    self.record(EXPIRED, &last)?;
                }
                Ok(Answer::Done)
            }
        }
    }
}

pub struct Reading {
    transaction: ReadTransaction,
    _since: Arc<()>,
}

impl Deref for Reading {
    type Target = ReadTransaction;

    fn deref(&self) -> &ReadTransaction {
        &self.transaction
    }
}

#[derive(Default)]
struct Readers(Mutex<Arc<()>>);

impl Readers {
    fn enter(&self) -> Arc<()> {
        Arc::clone(&self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }

    fn so_far(&self) -> Option<Arc<()>> {
        let mut current = self.0.lock().unwrap_or_else(|e| e.into_inner());
        Some(std::mem::take(&mut *current)).filter(|earlier| Arc::strong_count(earlier) > 1)
    }
}

struct Writer {
    earlier_readers: Option<Arc<()>>,
    held: BTreeMap<TxId, Held>,
    fences: BTreeMap<u64, Vec<Guard>>,
    applied: u64,
    since_flush: u64,
    flushed_at: Instant,
}

pub struct ShardState {
    path: PathBuf,
    database: RwLock<Arc<Database>>,
    writer: Mutex<Writer>,
    readers: Readers,
    revision: watch::Sender<u64>,
    trouble: Trouble,
}

fn read_all<K, T>(
    transaction: &ReadTransaction,
    table: TableDefinition<'static, K, &'static [u8]>,
) -> Result<BTreeMap<K, T>, StorageError>
where
    K: for<'a> redb::Key<SelfType<'a> = K> + Ord + 'static,
    T: serde::de::DeserializeOwned,
{
    let table = transaction.open_table(table).map_err(database_error)?;
    if table.is_empty().map_err(database_error)? {
        return Ok(BTreeMap::new());
    }
    let mut all = BTreeMap::new();
    for item in table.iter().map_err(database_error)? {
        let (key, raw) = item.map_err(database_error)?;
        all.insert(key.value(), decode(raw.value())?);
    }
    Ok(all)
}

fn early_by() -> Result<Duration, StorageError> {
    let mut raw = [0u8; 2];
    oaktree_crypto::fill_random(&mut raw).map_err(unavailable)?;
    Ok(FLUSH_AFTER.mul_f64(f64::from(u16::from_le_bytes(raw)) / f64::from(u16::MAX)))
}

impl Writer {
    fn read(transaction: &ReadTransaction) -> Result<Self, StorageError> {
        let now = Instant::now();
        Ok(Self {
            earlier_readers: None,
            held: read_all(transaction, HELD)?,
            fences: read_all(transaction, FENCES)?,
            applied: read_applied(transaction)?.0.map_or(0, |id| id.index),
            since_flush: 0,
            flushed_at: now.checked_sub(early_by()?).unwrap_or(now),
        })
    }
}

fn open(path: &Path, trouble: &Trouble) -> Result<Database, StorageError> {
    let known = [
        RECORDS.name(),
        RAFT.name(),
        HELD.name(),
        DECIDED.name(),
        DONE.name(),
        DONE_ORDER.name(),
        FENCES.name(),
    ];
    let database = open_tables(path, &known, CACHE_BYTES, trouble)?;
    let transaction = begin_lasting(&database)?;
    transaction.open_table(RECORDS).map_err(database_error)?;
    transaction.open_table(RAFT).map_err(database_error)?;
    transaction.open_table(HELD).map_err(database_error)?;
    transaction.open_table(DECIDED).map_err(database_error)?;
    transaction.open_table(DONE).map_err(database_error)?;
    transaction.open_table(DONE_ORDER).map_err(database_error)?;
    transaction.open_table(FENCES).map_err(database_error)?;
    transaction.commit().map_err(database_error)?;
    Ok(database)
}

pub struct View {
    records: redb::ReadOnlyTable<&'static str, &'static [u8]>,
    held: BTreeMap<TxId, Held>,
    _since: Arc<()>,
}

impl View {
    pub fn revision(&self) -> Result<u64, StorageError> {
        read_revision(&self.records)
    }

    pub fn read(&self, key: &str) -> Result<Option<Versioned>, StorageError> {
        if self.held.values().any(|held| writes_key(&held.part, key)) {
            return Err(StorageError::Conflict(key.replace('\0', "/")));
        }
        read_record(&self.records, key)
    }

    pub fn check(&self, guards: &[Guard]) -> Result<(), StorageError> {
        if let Some(subject) = self.held.values().find_map(|held| touched(&held.part, guards)) {
            return Err(StorageError::Conflict(in_progress(subject, &Commit::default())));
        }
        check_guards(&self.records, guards)
    }

    pub fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError> {
        if self.held.values().any(|held| writes_under(&held.part, prefix)) {
            return Err(StorageError::Conflict(in_progress(prefix, &Commit::default())));
        }
        scan_records(&self.records, prefix, after, limit)
    }
}

impl ShardState {
    pub fn open(path: PathBuf) -> Result<Self, StorageError> {
        let trouble = Trouble::default();
        let database = open(&path, &trouble)?;
        let transaction = database.begin_read().map_err(database_error)?;
        let writer = Writer::read(&transaction)?;
        let revision = read_revision(&transaction.open_table(RECORDS).map_err(database_error)?)?;
        drop(transaction);
        Ok(Self {
            path,
            database: RwLock::new(Arc::new(database)),
            writer: Mutex::new(writer),
            readers: Readers::default(),
            revision: watch::channel(revision).0,
            trouble,
        })
    }

    fn database(&self) -> Arc<Database> {
        Arc::clone(&self.database.read().unwrap_or_else(|e| e.into_inner()))
    }

    fn begin_read(&self) -> Result<Reading, StorageError> {
        let since = self.readers.enter();
        let transaction = self.database().begin_read().map_err(database_error)?;
        Ok(Reading {
            transaction,
            _since: since,
        })
    }

    pub fn trouble(&self) -> Option<String> {
        self.trouble.seen()
    }

    pub fn revisions(&self) -> watch::Receiver<u64> {
        self.revision.subscribe()
    }

    pub fn applied_index(&self) -> u64 {
        self.writer.lock().unwrap_or_else(|e| e.into_inner()).applied
    }

    pub fn view(&self) -> Result<View, StorageError> {
        let transaction = self.begin_read()?;
        Ok(View {
            held: read_all(&transaction, HELD)?,
            records: transaction.open_table(RECORDS).map_err(database_error)?,
            _since: Arc::clone(&transaction._since),
        })
    }

    pub fn applied(&self) -> Result<(Option<LogIdOf<Oak>>, StoredMembershipOf<Oak>), StorageError> {
        let transaction = self.begin_read()?;
        read_applied(&transaction)
    }

    pub fn unfinished(&self, before_ns: i64) -> Result<Vec<(TxId, Shard)>, StorageError> {
        Ok(read_all::<_, Held>(&*self.begin_read()?, HELD)?
            .into_iter()
            .filter(|(_, held)| held.at_ns < before_ns)
            .map(|(id, held)| (id, held.decider))
            .collect())
    }

    pub fn old_decisions(&self, before_ns: i64) -> Result<Vec<(TxId, Decision)>, StorageError> {
        Ok(read_all::<_, Decision>(&*self.begin_read()?, DECIDED)?
            .into_iter()
            .filter(|(id, decision)| *id != EXPIRED && decision.at_ns < before_ns)
            .collect())
    }

    pub fn apply(&self, entries: &[EntryOf<Oak>]) -> Result<Vec<Answer>, StorageError> {
        let Some(last) = entries.last() else {
            return Ok(Vec::new());
        };
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let writer = &mut *writer;
        writer.since_flush += entries.len() as u64;
        let flush = writer.since_flush >= FLUSH_AFTER_ENTRIES
            || writer.flushed_at.elapsed() >= FLUSH_AFTER;
        let are_gone = writer.earlier_readers.as_ref().is_some_and(|all| Arc::strong_count(all) == 1);
        let is_settling = are_gone
            || (writer.earlier_readers.is_some() && writer.flushed_at.elapsed() < SETTLE_WITHIN);
        let database = self.database();
        let mut transaction = begin_lasting(&database)?;
        if !flush && !is_settling {
            transaction.set_quick_repair(false);
            transaction.set_durability(Durability::None).map_err(database_error)?;
        }
        let mut answers = Vec::with_capacity(entries.len());
        for entry in entries {
            let answer = match &entry.payload {
                EntryPayload::Blank => Answer::Done,
                EntryPayload::Normal(proposal) => Work {
                    transaction: &transaction,
                    held: &mut writer.held,
                    fences: &mut writer.fences,
                    index: entry.log_id.index,
                }
                .run(&proposal.0)?,
                EntryPayload::Membership(membership) => {
                    let stored = StoredMembershipOf::<Oak>::new(Some(entry.log_id), membership.clone());
                    let mut raft = transaction.open_table(RAFT).map_err(database_error)?;
                    raft.insert(MEMBERSHIP, encode(&stored)?.as_slice()).map_err(database_error)?;
                    Answer::Done
                }
            };
            answers.push(answer);
        }
        let revision = {
            let mut raft = transaction.open_table(RAFT).map_err(database_error)?;
            raft.insert(APPLIED, encode(&Some(last.log_id))?.as_slice()).map_err(database_error)?;
            read_revision(&transaction.open_table(RECORDS).map_err(database_error)?)?
        };
        transaction.commit().map_err(database_error)?;
        writer.applied = last.log_id.index;
        if flush {
            writer.since_flush = 0;
            writer.flushed_at = Instant::now();
            writer.earlier_readers = self.readers.so_far();
        } else if are_gone || !is_settling {
            writer.earlier_readers = None;
        }
        self.revision.send_if_modified(|seen| {
            let newer = revision != *seen;
            *seen = revision;
            newer
        });
        Ok(answers)
    }

    pub fn flush(&self) -> Result<(), StorageError> {
        self.save(&mut self.writer.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn lasting_image(&self) -> Result<Option<(SnapshotMetaOf<Oak>, Image)>, StorageError> {
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        self.save(&mut writer)?;
        self.image()
    }

    fn save(&self, writer: &mut Writer) -> Result<(), StorageError> {
        let transaction = begin_lasting(&self.database())?;
        {
            let mut raft = transaction.open_table(RAFT).map_err(database_error)?;
            let count = raft
                .get(FLUSHES)
                .map_err(database_error)?
                .map_or(Ok(0u64), |raw| decode(raw.value()))?;
            raft.insert(FLUSHES, encode(&count.wrapping_add(1))?.as_slice())
                .map_err(database_error)?;
        }
        transaction.commit().map_err(database_error)?;
        writer.since_flush = 0;
        writer.flushed_at = Instant::now();
        writer.earlier_readers = self.readers.so_far();
        Ok(())
    }

    pub fn image(&self) -> Result<Option<(SnapshotMetaOf<Oak>, Image)>, StorageError> {
        let transaction = self.begin_read()?;
        let (last_log_id, last_membership) = read_applied(&transaction)?;
        Ok(last_log_id.is_some().then(|| {
            let meta = SnapshotMetaOf::<Oak> {
                last_log_id,
                last_membership,
            };
            (meta, Image::Live(transaction))
        }))
    }

    pub fn incoming(&self) -> Result<Incoming, StorageError> {
        let mut raw = [0u8; 8];
        oaktree_crypto::fill_random(&mut raw)
            .map_err(|e| StorageError::Unavailable(e.to_string()))?;
        Ok(Incoming(self.path.with_extension(format!("{:016x}.incoming", u64::from_le_bytes(raw)))))
    }

    pub fn install(&self, meta: &SnapshotMetaOf<Oak>, image: Image) -> Result<(), StorageError> {
        let installed = self.replace_with(meta, image);
        if let Err(error @ (StorageError::Io(_) | StorageError::Database(_))) = &installed {
            self.trouble.note(format_args!("replacing {}: {error}", self.path.display()));
        }
        installed
    }

    fn replace_with(&self, meta: &SnapshotMetaOf<Oak>, image: Image) -> Result<(), StorageError> {
        let incoming = match image {
            Image::Stored(path) => path,
            Image::Live(transaction) => {
                let mut builder = ImageBuilder::new(self.incoming()?)?;
                send_image(&transaction, &mut |part| builder.add(part))?;
                builder.finish()?
            }
        };
        let mut writer = self.writer.lock().unwrap_or_else(|e| e.into_inner());
        let mut database = self.database.write().unwrap_or_else(|e| e.into_inner());
        let fresh = open(&incoming.0, &self.trouble)?;
        let transaction = begin_lasting(&fresh)?;
        {
            let mut raft = transaction.open_table(RAFT).map_err(database_error)?;
            raft.insert(APPLIED, encode(&meta.last_log_id)?.as_slice()).map_err(database_error)?;
            raft.insert(MEMBERSHIP, encode(&meta.last_membership)?.as_slice())
                .map_err(database_error)?;
        }
        transaction.commit().map_err(database_error)?;
        std::fs::rename(&incoming.0, &self.path)?;
        if let Some(parent) = self.path.parent() {
            sync_dir(parent)?;
        }
        let transaction = fresh.begin_read().map_err(database_error)?;
        *writer = Writer::read(&transaction)?;
        let revision = read_revision(&transaction.open_table(RECORDS).map_err(database_error)?)?;
        drop(transaction);
        *database = Arc::new(fresh);
        self.revision.send_replace(revision);
        Ok(())
    }
}

fn read_applied(
    transaction: &ReadTransaction,
) -> Result<(Option<LogIdOf<Oak>>, StoredMembershipOf<Oak>), StorageError> {
    let raft = transaction.open_table(RAFT).map_err(database_error)?;
    let applied = raft
        .get(APPLIED)
        .map_err(database_error)?
        .map_or(Ok(None), |raw| decode(raw.value()))?;
    let membership = raft
        .get(MEMBERSHIP)
        .map_err(database_error)?
        .map_or_else(|| Ok(StoredMembershipOf::<Oak>::default()), |raw| decode(raw.value()))?;
    Ok((applied, membership))
}

type Sink<'a> = &'a mut dyn FnMut(ImagePart) -> Result<(), StorageError>;

fn send_table<K, V, Key, Value>(
    transaction: &ReadTransaction,
    table: TableDefinition<'static, K, V>,
    own: impl Fn(K::SelfType<'_>, V::SelfType<'_>) -> (Key, Value, usize),
    wrap: impl Fn(Vec<(Key, Value)>) -> ImagePart,
    sink: Sink<'_>,
) -> Result<(), StorageError>
where
    K: redb::Key + 'static,
    V: redb::Value + 'static,
{
    let table = transaction.open_table(table).map_err(database_error)?;
    let (mut part, mut size) = (Vec::new(), 0);
    for item in table.iter().map_err(database_error)? {
        let (key, value) = item.map_err(database_error)?;
        let (key, value, bytes) = own(key.value(), value.value());
        part.push((key, value));
        size += bytes;
        if size >= IMAGE_PART {
            sink(wrap(std::mem::take(&mut part)))?;
            size = 0;
        }
    }
    if part.is_empty() { Ok(()) } else { sink(wrap(part)) }
}

pub fn send_image(transaction: &ReadTransaction, sink: Sink<'_>) -> Result<(), StorageError> {
    let numbered = |id: u128, raw: &[u8]| (id, raw.to_vec(), raw.len() + 16);
    send_table(
        transaction,
        RECORDS,
        |key: &str, raw: &[u8]| (key.to_string(), raw.to_vec(), key.len() + raw.len()),
        ImagePart::Records,
        sink,
    )?;
    send_table(transaction, HELD, numbered, ImagePart::Held, sink)?;
    send_table(
        transaction,
        FENCES,
        |at, raw: &[u8]| (at, raw.to_vec(), raw.len() + 8),
        ImagePart::Fences,
        sink,
    )?;
    send_table(transaction, DECIDED, numbered, ImagePart::Decided, sink)?;
    send_table(transaction, DONE, numbered, ImagePart::Done, sink)?;
    send_table(transaction, DONE_ORDER, |at, id| (at, id, 24), ImagePart::DoneOrder, sink)
}

pub struct Incoming(pub PathBuf);

impl Drop for Incoming {
    fn drop(&mut self) {
        drop(std::fs::remove_file(&self.0));
    }
}

pub struct ImageBuilder {
    database: Database,
    path: Incoming,
}

impl ImageBuilder {
    pub fn new(path: Incoming) -> Result<Self, StorageError> {
        Ok(Self {
            database: open(&path.0, &Trouble::default())?,
            path,
        })
    }

    pub fn add(&mut self, part: ImagePart) -> Result<(), StorageError> {
        let mut transaction = self.database.begin_write().map_err(database_error)?;
        transaction.set_durability(Durability::None).map_err(database_error)?;
        let numbered = |table: TableDefinition<u128, &[u8]>, all: Vec<(TxId, Vec<u8>)>| {
            let mut table = transaction.open_table(table).map_err(database_error)?;
            for (id, raw) in all {
                table.insert(id, raw.as_slice()).map_err(database_error)?;
            }
            Ok::<_, StorageError>(())
        };
        match part {
            ImagePart::Records(all) => {
                let mut table = transaction.open_table(RECORDS).map_err(database_error)?;
                for (key, raw) in all {
                    table.insert(key.as_str(), raw.as_slice()).map_err(database_error)?;
                }
            }
            ImagePart::Held(all) => numbered(HELD, all)?,
            ImagePart::Fences(all) => {
                let mut table = transaction.open_table(FENCES).map_err(database_error)?;
                for (at, raw) in all {
                    table.insert(at, raw.as_slice()).map_err(database_error)?;
                }
            }
            ImagePart::Decided(all) => numbered(DECIDED, all)?,
            ImagePart::Done(all) => numbered(DONE, all)?,
            ImagePart::DoneOrder(all) => {
                let mut table = transaction.open_table(DONE_ORDER).map_err(database_error)?;
                for (at, id) in all {
                    table.insert(at, id).map_err(database_error)?;
                }
            }
        }
        transaction.commit().map_err(database_error)
    }

    pub fn finish(self) -> Result<Incoming, StorageError> {
        let transaction = begin_lasting(&self.database)?;
        transaction
            .open_table(RAFT)
            .map_err(database_error)?
            .insert(FLUSHES, encode(&1u64)?.as_slice())
            .map_err(database_error)?;
        transaction.commit().map_err(database_error)?;
        Ok(self.path)
    }
}
