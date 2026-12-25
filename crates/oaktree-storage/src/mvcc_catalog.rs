use crate::known::Known;
use crate::StorageError;
use crate::freshness::renew;
use crate::meta_store::{Committed, LARGEST_COMMIT, MetaStore, RedbStore, Snapshot};
use crate::transaction::{
    LARGEST_PAGE, Transaction, derived_key, event_stream, parse_object_id, parse_sequence, record_key, ref_key,
};
use oaktree_core::validate_kv_component;
use oaktree_crypto::ObjectId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::watch;

const SWEEP_PAGE: usize = 500;
pub const REFS: &str = "repo.refs";
pub const REF_LOCKS: &str = "repo.ref_locks";
pub const OPLOG: &str = "repo.oplog";
pub const EVENTS: &str = "log.events";
const ATTEMPTS_BEFORE_QUEUEING: usize = 2;
const QUEUES: usize = 64;
const SHORTEST_PAUSE: Duration = Duration::from_micros(500);
const LONGEST_PAUSE: Duration = Duration::from_millis(8);
const PATIENCE: Duration = Duration::from_secs(10);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
const MOST_WAITING: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DerivedSlot {
    TreeManifest,
    PathHistory,
    Blame,
    Copies,
    PathIndex,
    ContentIndex,
}

impl DerivedSlot {
    pub const fn key_prefix(self) -> &'static str {
        match self {
            Self::TreeManifest => "tree",
            Self::PathHistory => "phist",
            Self::Blame => "blame",
            Self::Copies => "copies",
            Self::PathIndex => "paths",
            Self::ContentIndex => "contents",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefOpLogEntry {
    #[serde(default)]
    pub seq: u64,
    pub timestamp_ns: i64,
    pub principal: String,
    pub ref_name: String,
    pub old_target: Option<ObjectId>,
    pub new_target: Option<ObjectId>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewEvent {
    pub timestamp_ns: i64,
    pub owner: String,
    pub kind: String,
    pub actor: String,
    pub detail: serde_json::Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub seq: u64,
    #[serde(flatten)]
    pub event: NewEvent,
}

#[derive(Debug, Clone, Copy)]
pub struct RefCasRequest<'a> {
    pub repo_ns: &'a str,
    pub ref_name: &'a str,
    pub expected: Option<ObjectId>,
    pub new_target: Option<ObjectId>,
    pub principal: &'a str,
    pub timestamp_ns: i64,
    pub reason: &'a str,
}

#[derive(Default)]
struct Queue {
    held: Mutex<Line>,
    free: Condvar,
}

#[derive(Default)]
struct Line {
    is_taken: bool,
    waiting: usize,
}

impl Queue {
    fn line(&self) -> MutexGuard<'_, Line> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn turn(&self) -> Option<Turn<'_>> {
        let mut line = self.line();
        if line.waiting >= MOST_WAITING {
            return None;
        }
        line.waiting += 1;
        let (mut line, _) = self
            .free
            .wait_timeout_while(line, LONGEST_WAIT, |line| line.is_taken)
            .unwrap_or_else(|e| e.into_inner());
        line.waiting -= 1;
        if line.is_taken {
            return None;
        }
        line.is_taken = true;
        Some(Turn(self))
    }
}

struct Turn<'a>(&'a Queue);

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.0.line().is_taken = false;
        self.0.free.notify_one();
    }
}

struct Turns {
    queues: [Queue; QUEUES],
    hasher: RandomState,
}

impl Default for Turns {
    fn default() -> Self {
        Self {
            queues: std::array::from_fn(|_| Queue::default()),
            hasher: RandomState::default(),
        }
    }
}

impl Turns {
    fn wait_for(&self, subject: &str) -> Option<Turn<'_>> {
        let place = self.hasher.hash_one(subject) as usize % QUEUES;
        self.queues[place].turn()
    }
}

struct Pause {
    next: Duration,
    until: Instant,
}

impl Pause {
    fn new() -> Self {
        Self {
            next: SHORTEST_PAUSE,
            until: Instant::now() + PATIENCE,
        }
    }

    fn take(&mut self) -> bool {
        if Instant::now() > self.until {
            return false;
        }
        std::thread::sleep(self.next);
        self.next = (self.next * 2).min(LONGEST_PAUSE);
        true
    }
}

pub struct MvccCatalog {
    store: Arc<dyn MetaStore>,
    turns: Turns,
    known: Arc<Known>,
}

impl MvccCatalog {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self::with_store(Arc::new(RedbStore::open(path)?)))
    }

    pub fn with_store(store: Arc<dyn MetaStore>) -> Self {
        Self {
            store,
            turns: Turns::default(),
            known: Arc::default(),
        }
    }

    pub fn trouble(&self) -> Option<String> {
        self.store.trouble()
    }

    pub fn begin(&self) -> Result<Transaction, StorageError> {
        Ok(Transaction::new(self.store.snapshot()?, Arc::clone(&self.known)))
    }

    pub fn snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError> {
        self.store.snapshot()
    }

    pub fn consistent_snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError> {
        self.store.consistent_snapshot()
    }

    pub fn visit<E: From<StorageError>>(
        &self,
        prefix: &str,
        mut each: impl FnMut(&str, &[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut after: Option<String> = None;
        loop {
            let page =
                self.look(|tx| tx.scan_raw(prefix, after.as_deref(), LARGEST_PAGE))?;
            for (key, bytes) in &page {
                each(key, bytes)?;
            }
            if page.len() < LARGEST_PAGE {
                return Ok(());
            }
            after = page.into_iter().next_back().map(|(key, _)| key);
        }
    }

    pub fn sweep<T: DeserializeOwned>(
        &self,
        space: &str,
        is_over: impl Fn(&str, &T) -> bool,
    ) -> Result<usize, StorageError> {
        self.sweep_with(space, is_over, |_, _| Ok(()))
    }

    pub fn sweep_with<T: DeserializeOwned>(
        &self,
        space: &str,
        is_over: impl Fn(&str, &T) -> bool,
        also: impl Fn(&mut Transaction, &T) -> Result<(), StorageError>,
    ) -> Result<usize, StorageError> {
        let mut after: Option<String> = None;
        let mut swept = 0;
        loop {
            let page: Vec<(String, T)> =
                self.look(|tx| tx.list(space, "", after.as_deref(), SWEEP_PAGE))?;
            let over: Vec<&str> = page
                .iter()
                .filter(|(key, value)| is_over(key, value))
                .map(|(key, _)| key.as_str())
                .collect();
            if !over.is_empty() {
                let (count, _) = self.transact(|tx| -> Result<usize, StorageError> {
                    let mut count = 0;
                    for key in &over {
                        if let Some(value) = tx.get::<T>(space, key)?
                            && is_over(key, &value)
                        {
                            tx.delete(space, key)?;
                            also(tx, &value)?;
                            count += 1;
                        }
                    }
                    Ok(count)
                })?;
                swept += count;
            }
            if page.len() < SWEEP_PAGE {
                return Ok(swept);
            }
            after = page.last().map(|(key, _)| key.clone());
        }
    }

    pub fn commit(&self, transaction: Transaction) -> Result<Committed, StorageError> {
        let commit = transaction.into_commit();
        if commit.is_empty() {
            return Ok(Committed::default());
        }
        let size = commit.size();
        if size > LARGEST_COMMIT {
            return Err(StorageError::CommitTooLarge { size, max: LARGEST_COMMIT });
        }
        self.store.commit(commit)
    }

    pub fn transact<T, E: From<StorageError>>(
        &self,
        work: impl FnMut(&mut Transaction) -> Result<T, E>,
    ) -> Result<(T, Committed), E> {
        self.attempt(true, work, |transaction| self.commit(transaction))
    }

    pub fn look<T, E: From<StorageError>>(
        &self,
        work: impl FnMut(&mut Transaction) -> Result<T, E>,
    ) -> Result<T, E> {
        Ok(self.attempt(false, work, |_| Ok(()))?.0)
    }

    fn attempt<T, C, E: From<StorageError>>(
        &self,
        takes_turns: bool,
        mut work: impl FnMut(&mut Transaction) -> Result<T, E>,
        end: impl Fn(Transaction) -> Result<C, StorageError>,
    ) -> Result<(T, C), E> {
        let mut last = String::new();
        let mut turn = None;
        let mut pause = Pause::new();
        for attempt in 0.. {
            if attempt == ATTEMPTS_BEFORE_QUEUEING && takes_turns {
                turn = self.turns.wait_for(&last);
                if turn.is_none() {
                    break;
                }
                pause = Pause::new();
            } else if attempt >= ATTEMPTS_BEFORE_QUEUEING && !pause.take() {
                break;
            }
            if attempt > 0 {
                renew();
            }
            let mut transaction = self.begin()?;
            let outcome = work(&mut transaction);
            if let Some(subject) = transaction.disturbance() {
                last = subject;
                continue;
            }
            match outcome {
                Ok(value) => match end(transaction) {
                    Ok(ended) => return Ok((value, ended)),
                    Err(StorageError::Conflict(subject)) => last = subject,
                    Err(error) => return Err(error.into()),
                },
                Err(error) => {
                    if self.store.is_still_true(transaction.into_commit().guards)? {
                        return Err(error);
                    }
                    last = "a change in progress".to_string();
                }
            }
        }
        drop(turn);
        Err(StorageError::Conflict(last).into())
    }

    pub fn revision(&self) -> u64 {
        *self.store.revisions().borrow()
    }

    pub fn revisions(&self) -> watch::Receiver<u64> {
        self.store.revisions()
    }

    pub fn read_events(
        &self,
        owner: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<Event>, StorageError> {
        let stream = event_stream(owner)?;
        let prefix = format!("{stream}\0");
        let page = self.snapshot()?.scan(
            &prefix,
            Some(&crate::meta_store::stream_key(&stream, after)),
            limit,
        )?;
        page.into_iter()
            .map(|(key, record)| {
                Ok(Event {
                    seq: parse_sequence(&key)?,
                    event: serde_json::from_slice(&record.bytes)?,
                })
            })
            .collect()
    }

    pub fn get_ref(&self, repo_ns: &str, ref_name: &str) -> Result<Option<ObjectId>, StorageError> {
        self.snapshot()?
            .read(&ref_key(REFS, repo_ns, ref_name)?)?
            .map(|record| parse_object_id(&record.bytes))
            .transpose()
    }

    pub fn list_refs(&self, repo_ns: &str) -> Result<Vec<(String, ObjectId)>, StorageError> {
        let prefix = format!("{}\0", record_key(REFS, repo_ns)?);
        self.snapshot()?
            .scan(&prefix, None, usize::MAX)?
            .into_iter()
            .map(|(key, record)| {
                Ok((
                    key[prefix.len()..].to_string(),
                    parse_object_id(&record.bytes)?,
                ))
            })
            .collect()
    }

    pub fn is_ref_locked(&self, repo_ns: &str, ref_name: &str) -> Result<bool, StorageError> {
        Ok(self
            .snapshot()?
            .read(&ref_key(REF_LOCKS, repo_ns, ref_name)?)?
            .is_some())
    }

    pub fn compare_and_swap_ref(&self, change: RefCasRequest<'_>) -> Result<u64, StorageError> {
        let (index, committed) =
            self.transact(|tx: &mut Transaction| tx.move_ref(change))?;
        Ok(committed.sequences[index.0])
    }

    pub fn read_oplog(
        &self,
        repo_ns: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<RefOpLogEntry>, StorageError> {
        let stream = record_key(OPLOG, repo_ns)?;
        self.look(|tx| tx.read_stream(&stream, after_seq, limit))?
            .into_iter()
            .map(|(seq, bytes)| {
                let entry: RefOpLogEntry = serde_json::from_slice(&bytes)?;
                Ok(RefOpLogEntry { seq, ..entry })
            })
            .collect()
    }

    pub fn get_derived(
        &self,
        slot: DerivedSlot,
        changeset_id: &ObjectId,
        subkey: &str,
    ) -> Result<Option<ObjectId>, StorageError> {
        self.store
            .read_fact(&derived_key(slot, changeset_id, subkey)?)?
            .map(|record| parse_object_id(&record.bytes))
            .transpose()
    }

    pub fn put_derived(
        &self,
        slot: DerivedSlot,
        changeset_id: &ObjectId,
        subkey: &str,
        derived_id: &ObjectId,
    ) -> Result<(), StorageError> {
        let record = (slot, *changeset_id, subkey.to_string(), *derived_id);
        self.put_derived_batch(&[record])
    }

    pub fn put_derived_batch(
        &self,
        entries: &[(DerivedSlot, ObjectId, String, ObjectId)],
    ) -> Result<(), StorageError> {
        let facts = entries.iter().map(|(slot, changeset_id, subkey, derived_id)| {
            let key = derived_key(*slot, changeset_id, subkey)?;
            Ok((key, Some(derived_id.as_bytes().to_vec())))
        });
        self.put_facts(facts.collect::<Result<_, StorageError>>()?)
    }

    pub fn put_fact_batch<T: Serialize>(
        &self,
        space: &str,
        items: &[(String, T)],
    ) -> Result<(), StorageError> {
        let facts = items
            .iter()
            .map(|(key, value)| Ok((record_key(space, key)?, Some(serde_json::to_vec(value)?))));
        self.put_facts(facts.collect::<Result<_, StorageError>>()?)
    }

    pub fn get_fact<T: DeserializeOwned>(
        &self,
        space: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        self.store
            .read_fact(&record_key(space, key)?)?
            .map(|record| Ok(serde_json::from_slice(&record.bytes)?))
            .transpose()
    }

    fn put_facts(&self, facts: BTreeMap<String, Option<Vec<u8>>>) -> Result<(), StorageError> {
        if facts.is_empty() {
            return Ok(());
        }
        let mut pause = Pause::new();
        loop {
            match self.store.commit_facts(facts.clone()) {
                Err(StorageError::Conflict(_)) if pause.take() => {}
                outcome => return outcome,
            }
        }
    }

    pub fn get_json<T: DeserializeOwned>(
        &self,
        space: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        self.snapshot()?
            .read(&record_key(space, key)?)?
            .map(|record| Ok(serde_json::from_slice(&record.bytes)?))
            .transpose()
    }

    pub fn list_domain_json<T: DeserializeOwned>(
        &self,
        space: &str,
        key_prefix: &str,
    ) -> Result<Vec<(String, T)>, StorageError> {
        self.list_domain_json_paginated(space, key_prefix, None, usize::MAX)
    }

    pub fn list_domain_json_paginated<T: DeserializeOwned>(
        &self,
        space: &str,
        key_prefix: &str,
        after_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, T)>, StorageError> {
        validate_kv_component(key_prefix)?;
        let after = after_key.map(|key| record_key(space, key)).transpose()?;
        self.snapshot()?
            .scan(&record_key(space, key_prefix)?, after.as_deref(), limit)?
            .into_iter()
            .map(|(key, record)| {
                Ok((
                    key[space.len() + 1..].to_string(),
                    serde_json::from_slice(&record.bytes)?,
                ))
            })
            .collect()
    }
}
