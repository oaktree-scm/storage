use crate::command::{Oak, decode, encode};
use crate::journal::{Journal, Record, Sizes};
use crate::wire::LARGEST_HELPING;
use oaktree_storage::StorageError;
use oaktree_storage::placement::Shard;
use openraft::alias::{EntryOf, LogIdOf, VoteOf};
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use openraft::OptionalSend;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, mpsc};
use std::thread::JoinHandle;
use tokio::sync::oneshot;

const VOTE: u8 = 0;
const COMMITTED: u8 = 1;
const PURGED: u8 = 2;
const WORK_AT_ONCE: usize = 1024;
const BYTES_AT_ONCE: usize = 16 << 20;
const KEEP_CLOSE: usize = 256;
const BYTES_CLOSE: usize = 32 << 20;

type Told = oneshot::Sender<Result<(), String>>;

enum Work {
    Append(Vec<Record>, u64, Arc<Mutex<Lane>>, IOFlushed<Oak>),
    Keep(Vec<Record>, Told),
}

impl Work {
    fn take_records(&mut self) -> Vec<Record> {
        match self {
            Self::Append(records, ..) | Self::Keep(records, _) => std::mem::take(records),
        }
    }
}

fn size_of(records: &[Record]) -> usize {
    records.iter().map(Record::size).sum()
}

struct Near {
    entry: EntryOf<Oak>,
    size: usize,
}

#[derive(Default)]
struct Lane {
    close: BTreeMap<u64, Near>,
    bytes: usize,
    vote: Option<VoteOf<Oak>>,
    committed: Option<LogIdOf<Oak>>,
    purged: Option<LogIdOf<Oak>>,
    last: Option<LogIdOf<Oak>>,
}

struct Shared {
    journal: Arc<Journal>,
    work: Mutex<Option<mpsc::Sender<Work>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
}

impl Lane {
    fn let_go(&mut self, stored: u64) {
        while self.close.len() > KEEP_CLOSE || self.bytes > BYTES_CLOSE {
            match self.close.first_entry() {
                Some(oldest) if *oldest.key() <= stored => self.bytes -= oldest.remove().size,
                _ => return,
            }
        }
    }

    fn keep(&mut self, close: BTreeMap<u64, Near>) {
        self.bytes = close.values().map(|near| near.size).sum();
        self.close = close;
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

fn keep_writing(journal: &Journal, inbox: &mpsc::Receiver<Work>) {
    while let Ok(mut first) = inbox.recv() {
        let mut records = first.take_records();
        let mut size = size_of(&records);
        let mut group = vec![first];
        while group.len() < WORK_AT_ONCE
            && size < BYTES_AT_ONCE
            && let Ok(mut work) = inbox.try_recv()
        {
            let more = work.take_records();
            size += size_of(&more);
            records.extend(more);
            group.push(work);
        }
        let outcome = journal.write(records).map_err(|e| e.to_string());
        for work in group {
            match work {
                Work::Append(_, last, lane, flushed) => {
                    if outcome.is_ok() {
                        lane.lock().unwrap_or_else(|e| e.into_inner()).let_go(last);
                    }
                    flushed.io_completed(outcome.clone().map_err(io::Error::other));
                }
                Work::Keep(_, told) => drop(told.send(outcome.clone())),
            }
        }
    }
}

impl Logs {
    pub fn open(dir: &Path) -> Result<Self, StorageError> {
        let journal = Arc::new(Journal::open(dir, Sizes::default())?);
        let (work, inbox) = mpsc::channel();
        let own = Arc::clone(&journal);
        let writer = std::thread::Builder::new()
            .name("oak-raft-log".to_string())
            .spawn(move || keep_writing(&own, &inbox))?;
        Ok(Self {
            shared: Arc::new(Shared {
                journal,
                work: Mutex::new(Some(work)),
                writer: Mutex::new(Some(writer)),
            }),
        })
    }

    pub fn trouble(&self) -> Option<String> {
        self.shared.journal.trouble()
    }

    pub fn shard(&self, shard: Shard) -> Result<ShardLog, StorageError> {
        let journal = &self.shared.journal;
        let fact = |kind: u8| journal.fact(shard, kind);
        let purged: Option<LogIdOf<Oak>> = fact(PURGED).map(|raw| decode(&raw)).transpose()?;
        let last = journal
            .last(shard)?
            .map(|raw| decode::<EntryOf<Oak>>(&raw))
            .transpose()?
            .map(|entry| entry.log_id);
        let told: Option<LogIdOf<Oak>> =
            fact(COMMITTED).map(|raw| decode(&raw)).transpose()?.flatten();
        let committed = match told {
            Some(id) if purged.is_some_and(|purged| id <= purged) => told,
            Some(id) => {
                let held = journal.read(shard, id.index, id.index.saturating_add(1))?;
                let held = held.first().map(|raw| decode::<EntryOf<Oak>>(raw)).transpose()?;
                told.filter(|told| held.is_some_and(|entry| entry.log_id == *told))
            }
            None => None,
        };
        let lane = Lane {
            close: BTreeMap::new(),
            bytes: 0,
            vote: fact(VOTE).map(|raw| decode(&raw)).transpose()?,
            committed,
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
        self.shared.send(Work::Keep(vec![Record::Remove(shard)], told))?;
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
        let raw = self.shared.journal.read(self.shard, start, end)?;
        raw.iter().map(|raw| decode(raw)).collect()
    }

    fn helping(&self, start: u64, end: u64) -> u64 {
        let lane = self.lane();
        let oldest = lane.close.keys().next().map_or(end, |oldest| (*oldest).min(end));
        let stored = self.shared.journal.sizes(self.shard, start, oldest);
        let near = lane.close.range(start.max(oldest)..end).map(|(_, near)| near.size);
        let mut total = 0;
        let fitting = stored.into_iter().chain(near).take_while(|size| {
            total += size;
            total <= LARGEST_HELPING
        });
        (start + (fitting.count() as u64).max(1)).min(end)
    }

    async fn keep(&self, records: Vec<Record>) -> io::Result<()> {
        let (told, heard) = oneshot::channel();
        self.shared.send(Work::Keep(records, told))?;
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
            let close: Vec<_> = lane.close.range(start..end).map(|(_, near)| near.entry.clone()).collect();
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

    async fn limited_get_log_entries(&mut self, start: u64, end: u64) -> io::Result<Vec<EntryOf<Oak>>> {
        if start >= end {
            return Ok(Vec::new());
        }
        let end = self.helping(start, end);
        self.try_get_log_entries(start..end).await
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
        self.keep(vec![Record::Fact(self.shard, VOTE, raw)]).await?;
        self.lane().vote = Some(*vote);
        Ok(())
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<Oak>>) -> io::Result<()> {
        let raw = encode(&committed).map_err(other)?;
        self.shared.journal.write_later(self.shard, COMMITTED, raw);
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
        let records: Result<Vec<_>, StorageError> = entries
            .iter()
            .map(|entry| Ok(Record::Entry(self.shard, entry.log_id.index, encode(entry)?)))
            .collect();
        let records = records.map_err(other)?;
        let last = entries.last().map_or(0, |entry| entry.log_id.index);
        {
            let mut lane = self.lane();
            for (entry, record) in entries.into_iter().zip(&records) {
                lane.last = Some(entry.log_id);
                let (index, size) = (entry.log_id.index, record.size());
                lane.bytes += size;
                if let Some(old) = lane.close.insert(index, Near { entry, size }) {
                    lane.bytes -= old.size;
                }
            }
        }
        self.shared.send(Work::Append(records, last, Arc::clone(&self.lane), flushed))
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<Oak>>) -> io::Result<()> {
        let from = last.map_or(0, |last| last.index + 1);
        {
            let mut lane = self.lane();
            let mut close = std::mem::take(&mut lane.close);
            drop(close.split_off(&from));
            lane.keep(close);
            lane.last = lane.last.min(last).max(lane.purged);
        }
        self.keep(vec![Record::Truncate(self.shard, from)]).await
    }

    async fn purge(&mut self, up_to: LogIdOf<Oak>) -> io::Result<()> {
        let raw = encode(&up_to).map_err(other)?;
        {
            let mut lane = self.lane();
            let close = lane.close.split_off(&(up_to.index + 1));
            lane.keep(close);
            lane.purged = lane.purged.max(Some(up_to));
            lane.last = lane.last.max(Some(up_to));
        }
        let records =
            vec![Record::Purge(self.shard, up_to.index), Record::Fact(self.shard, PURGED, raw)];
        self.keep(records).await
    }
}
