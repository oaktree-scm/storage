use crate::StorageError;
use crate::segment_cas::{make_dir, sync_dir, wait_for_store};
use crate::trouble::{Trouble, WatchedFile};
use oaktree_crypto::{HashDomain, ObjectId, hash_domain};
use redb::{
    Database, ReadableDatabase, ReadableTable, TableDefinition, TableHandle, WriteTransaction,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::sync::watch;

pub const RECORDS: TableDefinition<&str, &[u8]> = TableDefinition::new("records_v2");
const REVISION_KEY: &str = "\u{1}revision";
const COUNTER_SPACE: &str = "\u{1}counter\0";
const VERSION_BYTES: usize = 8;
pub const LARGEST_COMMIT: usize = 64 << 20;
const MAX_GROUPED_COMMITS: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Versioned {
    pub version: u64,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Guard {
    Record {
        key: String,
        version: Option<u64>,
    },
    Range {
        prefix: String,
        after: Option<String>,
        limit: usize,
        fingerprint: ObjectId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Append {
    pub stream: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Commit {
    pub guards: Vec<Guard>,
    pub writes: BTreeMap<String, Option<Vec<u8>>>,
    pub appends: Vec<Append>,
    pub adds: BTreeMap<String, u64>,
}

impl Commit {
    pub fn is_empty(&self) -> bool {
        self.writes.is_empty() && self.appends.is_empty() && self.adds.is_empty()
    }

    pub fn size(&self) -> usize {
        let guards = self.guards.iter().map(|guard| match guard {
            Guard::Record { key, .. } => key.len(),
            Guard::Range { prefix, after, .. } => prefix.len() + after.as_ref().map_or(0, String::len),
        });
        let writes = self.writes.iter().map(|(key, value)| key.len() + value.as_ref().map_or(0, Vec::len));
        let appends = self.appends.iter().map(|append| append.stream.len() + append.bytes.len());
        let adds = self.adds.keys().map(|key| key.len() + size_of::<u64>());
        guards.chain(writes).chain(appends).chain(adds).sum()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Committed {
    pub revision: u64,
    pub sequences: Vec<u64>,
}

pub type RecordPage = Vec<(String, Versioned)>;

pub trait Snapshot: Send {
    fn revision_for(&self, key: &str) -> Result<u64, StorageError>;
    fn holds_all_of(&self, prefix: &str) -> bool;
    fn read(&self, key: &str) -> Result<Option<Versioned>, StorageError>;
    fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError>;

    fn parts(&self) -> u32 {
        1
    }

    fn scan_part(
        &self,
        _part: u32,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError> {
        self.scan("", after, limit)
    }
}

pub trait MetaStore: Send + Sync {
    fn snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError>;
    fn commit(&self, commit: Commit) -> Result<Committed, StorageError>;

    fn consistent_snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError> {
        self.snapshot()
    }

    fn is_still_true(&self, _guards: Vec<Guard>) -> Result<bool, StorageError> {
        Ok(true)
    }

    fn read_fact(&self, key: &str) -> Result<Option<Versioned>, StorageError> {
        self.snapshot()?.read(key)
    }

    fn commit_facts(
        &self,
        facts: BTreeMap<String, Option<Vec<u8>>>,
    ) -> Result<(), StorageError> {
        let commit = Commit {
            writes: facts,
            ..Commit::default()
        };
        self.commit(commit).map(drop)
    }

    fn revisions(&self) -> watch::Receiver<u64>;

    fn trouble(&self) -> Option<String>;
}

pub fn database_error(error: impl std::fmt::Display) -> StorageError {
    StorageError::Database(error.to_string())
}

pub fn range_fingerprint(page: &[(String, Versioned)]) -> ObjectId {
    let mut seen = Vec::with_capacity(page.len() * 48);
    for (key, record) in page {
        seen.extend_from_slice(&(key.len() as u32).to_le_bytes());
        seen.extend_from_slice(key.as_bytes());
        seen.extend_from_slice(&record.version.to_le_bytes());
    }
    hash_domain(HashDomain::Token, &seen)
}

pub fn read_total(record: Option<&Versioned>) -> u64 {
    record.and_then(|held| serde_json::from_slice(&held.bytes).ok()).unwrap_or(0)
}

pub fn stream_key(stream: &str, sequence: u64) -> String {
    format!("{stream}\0{sequence:020}")
}

fn decode(raw: &[u8]) -> Result<Versioned, StorageError> {
    let (version, bytes) = raw
        .split_first_chunk::<VERSION_BYTES>()
        .ok_or_else(|| database_error("record is shorter than its version"))?;
    Ok(Versioned {
        version: u64::from_le_bytes(*version),
        bytes: bytes.to_vec(),
    })
}

fn encode(version: u64, bytes: &[u8]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(VERSION_BYTES + bytes.len());
    raw.extend_from_slice(&version.to_le_bytes());
    raw.extend_from_slice(bytes);
    raw
}

pub fn read_record(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<Option<Versioned>, StorageError> {
    table
        .get(key)
        .map_err(database_error)?
        .map(|raw| decode(raw.value()))
        .transpose()
}

fn read_counter(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> Result<u64, StorageError> {
    Ok(read_record(table, key)?.map_or(0, |record| record.version))
}

pub fn read_revision(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
) -> Result<u64, StorageError> {
    read_counter(table, REVISION_KEY)
}

pub fn counter_key(stream: &str) -> String {
    format!("{COUNTER_SPACE}{stream}")
}

pub fn scan_records(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    prefix: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<RecordPage, StorageError> {
    let start = after.filter(|a| *a >= prefix).unwrap_or(prefix);
    let mut page = Vec::new();
    for item in table.range(start..).map_err(database_error)? {
        if page.len() >= limit {
            break;
        }
        let (key, raw) = item.map_err(database_error)?;
        let key = key.value();
        if !key.starts_with(prefix) {
            break;
        }
        if after == Some(key) {
            continue;
        }
        page.push((key.to_string(), decode(raw.value())?));
    }
    Ok(page)
}

fn guard_holds(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    guard: &Guard,
) -> Result<bool, StorageError> {
    match guard {
        Guard::Record { key, version } => {
            Ok(read_record(table, key)?.map(|record| record.version) == *version)
        }
        Guard::Range {
            prefix,
            after,
            limit,
            fingerprint,
        } => {
            let page = scan_records(table, prefix, after.as_deref(), *limit)?;
            Ok(range_fingerprint(&page) == *fingerprint)
        }
    }
}

fn guard_subject(guard: &Guard) -> String {
    let (Guard::Record { key, .. } | Guard::Range { prefix: key, .. }) = guard;
    key.replace('\0', "/")
}

pub fn apply_commit(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    commit: &Commit,
) -> Result<Committed, StorageError> {
    check_guards(table, &commit.guards)?;
    apply_writes(table, commit)
}

pub fn check_guards(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    guards: &[Guard],
) -> Result<(), StorageError> {
    for guard in guards {
        if !guard_holds(table, guard)? {
            return Err(StorageError::Conflict(guard_subject(guard)));
        }
    }
    Ok(())
}

pub fn apply_writes(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    commit: &Commit,
) -> Result<Committed, StorageError> {
    let revision = read_revision(table)? + 1;
    for (key, value) in &commit.writes {
        match value {
            Some(bytes) => {
                table
                    .insert(key.as_str(), encode(revision, bytes).as_slice())
                    .map_err(database_error)?;
            }
            None => {
                table.remove(key.as_str()).map_err(database_error)?;
            }
        }
    }
    for (key, amount) in &commit.adds {
        let total = read_total(read_record(table, key)?.as_ref()).saturating_add(*amount);
        table
            .insert(key.as_str(), encode(revision, total.to_string().as_bytes()).as_slice())
            .map_err(database_error)?;
    }
    let mut sequences = Vec::with_capacity(commit.appends.len());
    for append in &commit.appends {
        let counter = counter_key(&append.stream);
        let sequence = read_counter(table, &counter)? + 1;
        table
            .insert(counter.as_str(), encode(sequence, &[]).as_slice())
            .map_err(database_error)?;
        table
            .insert(
                stream_key(&append.stream, sequence).as_str(),
                encode(revision, &append.bytes).as_slice(),
            )
            .map_err(database_error)?;
        sequences.push(sequence);
    }
    table
        .insert(REVISION_KEY, encode(revision, &[]).as_slice())
        .map_err(database_error)?;
    Ok(Committed {
        revision,
        sequences,
    })
}

pub fn load_records(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    records: &[(String, Versioned)],
    revision: u64,
) -> Result<(), StorageError> {
    let latest = read_revision(table)?.max(revision);
    for (key, record) in records.iter().filter(|(key, _)| key != REVISION_KEY) {
        table
            .insert(key.as_str(), encode(record.version, &record.bytes).as_slice())
            .map_err(database_error)?;
    }
    table
        .insert(REVISION_KEY, encode(latest, &[]).as_slice())
        .map_err(database_error)?;
    Ok(())
}

struct RedbSnapshot {
    table: redb::ReadOnlyTable<&'static str, &'static [u8]>,
}

impl Snapshot for RedbSnapshot {
    fn revision_for(&self, _: &str) -> Result<u64, StorageError> {
        read_revision(&self.table)
    }

    fn holds_all_of(&self, _: &str) -> bool {
        true
    }

    fn read(&self, key: &str) -> Result<Option<Versioned>, StorageError> {
        read_record(&self.table, key)
    }

    fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError> {
        scan_records(&self.table, prefix, after, limit)
    }
}

const CLOSING: Duration = Duration::from_secs(3);
const CACHE_BYTES: usize = 1 << 30;
const SMALL_ENOUGH_TO_CHECK: u64 = 256 << 20;

pub fn open_database(path: &Path, trouble: &Trouble) -> Result<Database, StorageError> {
    let known = [RECORDS.name()];
    let database = open_tables(path, &known, CACHE_BYTES, trouble)?;
    let transaction = database.begin_read().map_err(database_error)?;
    let is_new = transaction.list_tables().map_err(database_error)?.next().is_none();
    drop(transaction);
    if is_new {
        let transaction = begin_lasting(&database)?;
        transaction.open_table(RECORDS).map_err(database_error)?;
        transaction.commit().map_err(database_error)?;
    }
    Ok(database)
}

pub fn begin_lasting(database: &Database) -> Result<WriteTransaction, StorageError> {
    let mut transaction = database.begin_write().map_err(database_error)?;
    transaction.set_quick_repair(true);
    Ok(transaction)
}

pub fn open_tables(
    path: &Path,
    known: &[&str],
    cache_bytes: usize,
    trouble: &Trouble,
) -> Result<Database, StorageError> {
    let parent = path.parent().unwrap_or(Path::new("."));
    make_dir(parent)?;
    let database = wait_for_store(CLOSING, || {
        let file = WatchedFile::open(path, trouble.clone())?;
        let name = path.display().to_string();
        let opened = Database::builder()
            .set_cache_size(cache_bytes)
            .set_repair_callback(move |session| {
                let done = session.progress() * 100.0;
                tracing::warn!("{name} was not closed properly; checking all of it, {done:.0}% done");
            })
            .create_with_backend(file);
        opened.map_err(|error| match error {
            redb::DatabaseError::DatabaseAlreadyOpen => {
                StorageError::StoreBusy(path.display().to_string())
            }
            other => database_error(other),
        })
    })?;
    sync_dir(parent)?;
    let existing: Vec<String> = database
        .begin_read()
        .map_err(database_error)?
        .list_tables()
        .map_err(database_error)?
        .map(|table| table.name().to_string())
        .collect();
    if let Some(unknown) = existing.iter().find(|name| !known.contains(&name.as_str())) {
        return Err(StorageError::UnsupportedFormat(format!(
            "{} was written by an incompatible version (found table '{unknown}')",
            path.display()
        )));
    }
    Ok(database)
}

pub fn snapshot_of(database: &Database) -> Result<Box<dyn Snapshot>, StorageError> {
    let table = database
        .begin_read()
        .map_err(database_error)?
        .open_table(RECORDS)
        .map_err(database_error)?;
    Ok(Box::new(RedbSnapshot { table }))
}

fn apply_group<'a>(
    transaction: WriteTransaction,
    commits: impl Iterator<Item = &'a Commit>,
) -> Result<Vec<Result<Committed, StorageError>>, StorageError> {
    let mut results = Vec::new();
    {
        let mut table = transaction.open_table(RECORDS).map_err(database_error)?;
        for commit in commits {
            match apply_commit(&mut table, commit) {
                Err(conflict @ StorageError::Conflict(_)) => results.push(Err(conflict)),
                Err(broken) => return Err(broken),
                applied => results.push(applied),
            }
        }
    }
    transaction.commit().map_err(database_error)?;
    Ok(results)
}

struct Submission {
    commit: Commit,
    reply: mpsc::SyncSender<Result<Committed, StorageError>>,
}

pub struct RedbStore {
    database: std::sync::Arc<Database>,
    submissions: Option<mpsc::Sender<Submission>>,
    writer: Option<JoinHandle<()>>,
    revisions: watch::Receiver<u64>,
    trouble: Trouble,
}

impl RedbStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let trouble = Trouble::default();
        let database = std::sync::Arc::new(open_database(path.as_ref(), &trouble)?);
        let (announce, revisions) = watch::channel(snapshot_of(&database)?.revision_for("")?);
        let (submissions, inbox) = mpsc::channel();
        let (writer_database, own_path) = (std::sync::Arc::clone(&database), path.as_ref().to_path_buf());
        let writer = std::thread::Builder::new()
            .name("oak-meta-writer".to_string())
            .spawn(move || write_groups(&writer_database, &own_path, &inbox, &announce))?;
        Ok(Self {
            database,
            submissions: Some(submissions),
            writer: Some(writer),
            revisions,
            trouble,
        })
    }
}

impl RedbStore {
    pub fn load(&self, records: &RecordPage) -> Result<(), StorageError> {
        let transaction = begin_lasting(&self.database)?;
        let latest = records.iter().find(|(key, _)| key == REVISION_KEY);
        {
            let mut table = transaction.open_table(RECORDS).map_err(database_error)?;
            load_records(&mut table, records, latest.map_or(0, |(_, record)| record.version))?;
        }
        transaction.commit().map_err(database_error)
    }
}

fn write_groups(
    database: &Database,
    path: &Path,
    inbox: &mpsc::Receiver<Submission>,
    announce: &watch::Sender<u64>,
) {
    while let Ok(first) = inbox.recv() {
        let mut group = vec![first];
        group.extend(inbox.try_iter().take(MAX_GROUPED_COMMITS - 1));
        let is_small = std::fs::metadata(path).is_ok_and(|file| file.len() <= SMALL_ENOUGH_TO_CHECK);
        let begun = match is_small {
            true => database.begin_write().map_err(database_error),
            false => begin_lasting(database),
        };
        let applied = begun.and_then(|own| apply_group(own, group.iter().map(|s| &s.commit)));
        match applied {
            Ok(results) => {
                if let Some(latest) = results.iter().flatten().map(|c| c.revision).max() {
                    announce.send_replace(latest);
                }
                for (submission, result) in group.iter().zip(results) {
                    let _ = submission.reply.send(result);
                }
            }
            Err(error) => {
                let message = error.to_string();
                for submission in &group {
                    let _ = submission.reply.send(Err(database_error(&message)));
                }
            }
        }
    }
}

impl MetaStore for RedbStore {
    fn snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError> {
        snapshot_of(&self.database)
    }

    fn commit(&self, commit: Commit) -> Result<Committed, StorageError> {
        let (reply, answer) = mpsc::sync_channel(1);
        let stopped = || StorageError::StoreUnavailable("the metadata writer stopped".to_string());
        self.submissions
            .as_ref()
            .ok_or_else(stopped)?
            .send(Submission { commit, reply })
            .map_err(|_| stopped())?;
        answer.recv().map_err(|_| stopped())?
    }

    fn revisions(&self) -> watch::Receiver<u64> {
        self.revisions.clone()
    }

    fn trouble(&self) -> Option<String> {
        self.trouble.seen()
    }
}

impl Drop for RedbStore {
    fn drop(&mut self) {
        self.submissions.take();
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}
