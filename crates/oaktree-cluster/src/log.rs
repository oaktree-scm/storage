use crate::command::{Oak, decode, encode};
use oaktree_storage::StorageError;
use oaktree_storage::meta_store::{database_error, open_tables};
use oaktree_storage::placement::Shard;
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::OptionalSend;
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition, TableHandle};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::thread::JoinHandle;
use tokio::sync::oneshot;

const ENTRIES: TableDefinition<(u32, u64), &[u8]> = TableDefinition::new("entries_v1");
const FACTS: TableDefinition<(u32, u8), &[u8]> = TableDefinition::new("facts_v1");
const VOTE: u8 = 0;
const COMMITTED: u8 = 1;
const PURGED: u8 = 2;
const WORK_AT_ONCE: usize = 1024;
const KEEP_CLOSE: usize = 256;

type Told = oneshot::Sender<Result<(), String>>;

enum Work {
    Append(Shard, Vec<(u64, Vec<u8>)>, Arc<Mutex<Lane>>, IOFlushed<Oak>),
    Fact(Shard, u8, Vec<u8>, Option<Told>),
    Truncate(Shard, u64, Told),
    Purge(Shard, u64, Vec<u8>, Told),
    Remove(Shard, Told),
}

#[derive(Default)]
struct Lane {
    close: BTreeMap<u64, EntryOf<Oak>>,
    vote: Option<VoteOf<Oak>>,
    committed: Option<LogIdOf<Oak>>,
    purged: Option<LogIdOf<Oak>>,
    last: Option<LogIdOf<Oak>>,
}

struct Shared {
    database: Arc<Database>,
    work: Mutex<Option<mpsc::Sender<Work>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
}

impl Lane {
    fn let_go(&mut self, stored: u64) {
        while self.close.len() > KEEP_CLOSE {
            match self.close.first_entry() {
                Some(oldest) if *oldest.key() <= stored => drop(oldest.remove()),
                _ => return,
            }
        }
    }
}

pub struct Logs {
    shared: Arc<Shared>,
}

#[derive(Clone)]
pub struct ShardLog {
    shared: Arc<Shared>,
    shard: Shard,
    lane: Arc<Mutex<Lane>>,
}

fn other(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

fn write_all(database: &Database, group: &[Work]) -> Result<(), StorageError> {
    let mut transaction = database.begin_write().map_err(database_error)?;
    let lazy = group.iter().all(|work| matches!(work, Work::Fact(_, _, _, None)));
    if lazy {
        transaction.set_durability(Durability::None).map_err(database_error)?;
    }
    {
        let mut entries = transaction.open_table(ENTRIES).map_err(database_error)?;
        let mut facts = transaction.open_table(FACTS).map_err(database_error)?;
        for work in group {
            match work {
                Work::Append(shard, all, ..) => {
                    for (index, raw) in all {
                        entries.insert((*shard, *index), raw.as_slice()).map_err(database_error)?;
                    }
                }
                Work::Fact(shard, kind, raw, _) => {
                    facts.insert((*shard, *kind), raw.as_slice()).map_err(database_error)?;
                }
                Work::Truncate(shard, from, _) => {
                    entries
                        .retain_in((*shard, *from)..=(*shard, u64::MAX), |_, _| false)
                        .map_err(database_error)?;
                }
                Work::Purge(shard, up_to, raw, _) => {
                    entries
                        .retain_in((*shard, 0)..=(*shard, *up_to), |_, _| false)
                        .map_err(database_error)?;
                    facts.insert((*shard, PURGED), raw.as_slice()).map_err(database_error)?;
                }
                Work::Remove(shard, _) => {
                    entries
                        .retain_in((*shard, 0)..=(*shard, u64::MAX), |_, _| false)
                        .map_err(database_error)?;
                    facts
                        .retain_in((*shard, 0)..=(*shard, u8::MAX), |_, _| false)
                        .map_err(database_error)?;
                }
            }
        }
    }
    transaction.commit().map_err(database_error)
}

fn keep_writing(database: &Database, inbox: &mpsc::Receiver<Work>) {
    while let Ok(first) = inbox.recv() {
        let mut group = vec![first];
        group.extend(inbox.try_iter().take(WORK_AT_ONCE - 1));
        let outcome = write_all(database, &group).map_err(|e| e.to_string());
        for work in group {
            match work {
                Work::Append(_, all, lane, flushed) => {
                    if let (Ok(()), Some((stored, _))) = (&outcome, all.last()) {
                        lane.lock().unwrap_or_else(|e| e.into_inner()).let_go(*stored);
                    }
                    flushed.io_completed(outcome.clone().map_err(io::Error::other));
                }
                Work::Fact(_, _, _, told) => {
                    told.map(|told| told.send(outcome.clone()));
                }
                Work::Truncate(_, _, told) | Work::Purge(_, _, _, told) | Work::Remove(_, told) => {
                    drop(told.send(outcome.clone()));
                }
            }
        }
    }
}

impl Logs {
    pub fn open(path: &Path) -> Result<Self, StorageError> {
        let database = Arc::new(open_tables(path, &[ENTRIES.name(), FACTS.name()])?);
        let transaction = database.begin_write().map_err(database_error)?;
        transaction.open_table(ENTRIES).map_err(database_error)?;
        transaction.open_table(FACTS).map_err(database_error)?;
        transaction.commit().map_err(database_error)?;
        let (work, inbox) = mpsc::channel();
        let own = Arc::clone(&database);
        let writer = std::thread::Builder::new()
            .name("oak-raft-log".to_string())
            .spawn(move || keep_writing(&own, &inbox))?;
        Ok(Self {
            shared: Arc::new(Shared {
                database,
                work: Mutex::new(Some(work)),
                writer: Mutex::new(Some(writer)),
            }),
        })
    }

    pub fn shard(&self, shard: Shard) -> Result<ShardLog, StorageError> {
        let transaction = self.shared.database.begin_read().map_err(database_error)?;
        let facts = transaction.open_table(FACTS).map_err(database_error)?;
        let entries = transaction.open_table(ENTRIES).map_err(database_error)?;
        let fact = |kind: u8| facts.get((shard, kind)).map_err(database_error);
        let purged: Option<LogIdOf<Oak>> =
            fact(PURGED)?.map(|raw| decode(raw.value())).transpose()?;
        let last = entries
            .range((shard, 0)..=(shard, u64::MAX))
            .map_err(database_error)?
            .next_back()
            .transpose()
            .map_err(database_error)?
            .map(|(_, raw)| decode::<EntryOf<Oak>>(raw.value()))
            .transpose()?
            .map(|entry| entry.log_id);
        let lane = Lane {
            close: BTreeMap::new(),
            vote: fact(VOTE)?.map(|raw| decode(raw.value())).transpose()?,
            committed: fact(COMMITTED)?.map(|raw| decode(raw.value())).transpose()?.flatten(),
            last: last.or(purged),
            purged,
        };
        Ok(ShardLog {
            shared: Arc::clone(&self.shared),
            shard,
            lane: Arc::new(Mutex::new(lane)),
        })
    }

    pub async fn remove(&self, shard: Shard) -> io::Result<()> {
        let (told, heard) = oneshot::channel();
        self.shared.send(Work::Remove(shard, told))?;
        heard.await.map_err(other)?.map_err(other)
    }
}

impl Shared {
    fn send(&self, work: Work) -> io::Result<()> {
        self.work
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|sender| sender.send(work).ok())
            .ok_or_else(|| other("the log writer stopped"))
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        self.work.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(writer) = self.writer.lock().unwrap_or_else(|e| e.into_inner()).take() {
            drop(writer.join());
        }
    }
}

impl ShardLog {
    fn lane(&self) -> MutexGuard<'_, Lane> {
        self.lane.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn stored(&self, start: u64, end: u64) -> Result<Vec<EntryOf<Oak>>, StorageError> {
        let transaction = self.shared.database.begin_read().map_err(database_error)?;
        let entries = transaction.open_table(ENTRIES).map_err(database_error)?;
        entries
            .range((self.shard, start)..(self.shard, end))
            .map_err(database_error)?
            .map(|item| decode(item.map_err(database_error)?.1.value()))
            .collect()
    }

    async fn wait(&self, work: impl FnOnce(Told) -> Work) -> io::Result<()> {
        let (told, heard) = oneshot::channel();
        self.shared.send(work(told))?;
        heard.await.map_err(other)?.map_err(other)
    }
}

impl RaftLogReader<Oak> for ShardLog {
    async fn try_get_log_entries<R>(&mut self, range: R) -> io::Result<Vec<EntryOf<Oak>>>
    where
        R: RangeBounds<u64> + Clone + Debug + OptionalSend,
    {
        let start = match range.start_bound() {
            Bound::Included(start) => *start,
            Bound::Excluded(start) => start.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(end) => end.saturating_add(1),
            Bound::Excluded(end) => *end,
            Bound::Unbounded => u64::MAX,
        };
        if start >= end {
            return Ok(Vec::new());
        }
        let (close, oldest) = {
            let lane = self.lane();
            let close: Vec<_> = lane.close.range(start..end).map(|(_, entry)| entry.clone()).collect();
            (close, lane.close.keys().next().copied())
        };
        let gap_end = oldest.unwrap_or(end).min(end);
        if start >= gap_end {
            return Ok(close);
        }
        let own = self.clone();
        let mut all = tokio::task::spawn_blocking(move || own.stored(start, gap_end))
            .await
            .map_err(other)?
            .map_err(other)?;
        all.extend(close);
        Ok(all)
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<Oak>>> {
        Ok(self.lane().vote)
    }
}

impl RaftLogStorage<Oak> for ShardLog {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> io::Result<LogState<Oak>> {
        let lane = self.lane();
        Ok(LogState {
            last_purged_log_id: lane.purged,
            last_log_id: lane.last,
        })
    }

    async fn get_log_reader(&mut self) -> Self {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Oak>) -> io::Result<()> {
        let raw = encode(vote).map_err(other)?;
        self.wait(|told| Work::Fact(self.shard, VOTE, raw, Some(told))).await?;
        self.lane().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<Oak>>) -> io::Result<()> {
        let raw = encode(&committed).map_err(other)?;
        self.shared.send(Work::Fact(self.shard, COMMITTED, raw, None))?;
        self.lane().committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> io::Result<Option<LogIdOf<Oak>>> {
        Ok(self.lane().committed)
    }

    async fn append<I>(&mut self, entries: I, flushed: IOFlushed<Oak>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<Oak>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let entries: Vec<EntryOf<Oak>> = entries.into_iter().collect();
        let raw: Result<Vec<_>, StorageError> = entries
            .iter()
            .map(|entry| Ok((entry.log_id.index, encode(entry)?)))
            .collect();
        let raw = raw.map_err(other)?;
        {
            let mut lane = self.lane();
            for entry in entries {
                lane.last = Some(entry.log_id);
                lane.close.insert(entry.log_id.index, entry);
            }
        }
        self.shared.send(Work::Append(self.shard, raw, Arc::clone(&self.lane), flushed))
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<Oak>>) -> io::Result<()> {
        let from = last.map_or(0, |last| last.index + 1);
        {
            let mut lane = self.lane();
            drop(lane.close.split_off(&from));
            lane.last = lane.last.min(last).max(lane.purged);
        }
        self.wait(|told| Work::Truncate(self.shard, from, told)).await
    }

    async fn purge(&mut self, up_to: LogIdOf<Oak>) -> io::Result<()> {
        let raw = encode(&up_to).map_err(other)?;
        {
            let mut lane = self.lane();
            lane.close = lane.close.split_off(&(up_to.index + 1));
            lane.purged = lane.purged.max(Some(up_to));
            lane.last = lane.last.max(Some(up_to));
        }
        self.wait(|told| Work::Purge(self.shard, up_to.index, raw, told)).await
    }
}
