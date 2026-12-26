use crate::node::{Cluster, random_number};
use crate::replica::unavailable;
use crate::state::View;
use crate::wire::{Ask, Reply};
use oaktree_core::LARGEST_PAGE;
use oaktree_storage::placement::Shard;
use oaktree_storage::{RecordPage, Snapshot, StorageError, Versioned};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const LENT_FOR: Duration = Duration::from_secs(60);
const MOST_LENT: usize = 65_536;

pub struct Lent {
    next: AtomicU64,
    views: Mutex<HashMap<u64, (Arc<View>, Instant)>>,
}

impl Lent {
    pub fn new() -> Result<Self, StorageError> {
        Ok(Self {
            next: AtomicU64::new(random_number()?),
            views: Mutex::default(),
        })
    }

    pub fn lend(&self, view: View) -> Result<u64, StorageError> {
        let mut views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        if views.len() >= MOST_LENT {
            return Err(unavailable("too many reads are open"));
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        views.insert(id, (Arc::new(view), Instant::now()));
        Ok(id)
    }

    pub fn get(&self, id: u64) -> Result<Arc<View>, StorageError> {
        self.views
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&id)
            .map(|(view, used)| {
                *used = Instant::now();
                Arc::clone(view)
            })
            .ok_or_else(|| StorageError::Conflict("a read that took too long".to_string()))
    }

    pub fn close(&self, id: u64) {
        self.views.lock().unwrap_or_else(|e| e.into_inner()).remove(&id);
    }

    pub fn sweep(&self) {
        let mut views = self.views.lock().unwrap_or_else(|e| e.into_inner());
        views.retain(|_, (_, used)| used.elapsed() < LENT_FOR);
    }
}

enum Opened {
    Here(View),
    There { address: String, id: u64, revision: u64 },
}

pub struct ClusterView {
    cluster: Arc<Cluster>,
    since: Instant,
    opened: Mutex<BTreeMap<Shard, Opened>>,
}

fn unexpected(reply: Reply) -> StorageError {
    match reply {
        Reply::Conflict(subject) => StorageError::Conflict(subject),
        Reply::Failed(reason) => unavailable(reason),
        other => unavailable(format!("unexpected answer: {other:?}")),
    }
}

impl Opened {
    fn read(&self, cluster: &Arc<Cluster>, key: &str) -> Result<Option<Versioned>, StorageError> {
        match self {
            Self::Here(view) => view.read(key),
            Self::There { address, id, .. } => {
                match cluster.ask_now(address, Ask::Read(*id, key.to_string()))? {
                    Reply::Record(record) => Ok(record),
                    other => Err(unexpected(other)),
                }
            }
        }
    }

    fn scan(
        &self,
        cluster: &Arc<Cluster>,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError> {
        match self {
            Self::Here(view) => view.scan(prefix, after, limit),
            Self::There { address, id, .. } => {
                let mut all = RecordPage::new();
                let mut at_once = LARGEST_PAGE;
                while all.len() < limit {
                    let wanted = at_once.min(limit - all.len());
                    let from = all.last().map(|(key, _)| key.as_str()).or(after).map(str::to_string);
                    match cluster.ask_now(address, Ask::Scan(*id, prefix.to_string(), from, wanted))? {
                        Reply::Page(page) => {
                            let is_last = page.len() < wanted;
                            all.extend(page);
                            if is_last {
                                break;
                            }
                        }
                        Reply::TooMuch if wanted > 1 => at_once = wanted / 2,
                        other => return Err(unexpected(other)),
                    }
                }
                Ok(all)
            }
        }
    }
}

impl ClusterView {
    pub fn new(cluster: Arc<Cluster>, since: Instant) -> Self {
        Self {
            cluster,
            since,
            opened: Mutex::default(),
        }
    }

    fn with<T>(
        &self,
        shard: Shard,
        work: impl Fn(&Opened) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut opened = self.opened.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(view) = opened.get(&shard) {
            return work(view);
        }
        let mut pause = Duration::from_millis(2);
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut since = self.since;
        loop {
            let view = self.cluster.open_view(shard, since)?;
            match work(&view) {
                Err(StorageError::Conflict(_)) if Instant::now() < deadline => {
                    self.give_back(view);
                    std::thread::sleep(pause);
                    pause = (pause * 2).min(Duration::from_millis(100));
                    since = Instant::now();
                }
                outcome => {
                    opened.insert(shard, view);
                    return outcome;
                }
            }
        }
    }

    pub(crate) fn open_every_shard(&self) -> Result<(), StorageError> {
        let mut opened = self.opened.lock().unwrap_or_else(|e| e.into_inner());
        let since = Instant::now();
        for shard in self.cluster.shards().all() {
            opened.insert(shard, self.cluster.open_view(shard, since)?);
        }
        Ok(())
    }

    fn give_back(&self, view: Opened) {
        if let Opened::There { address, id, .. } = view {
            self.cluster.tell(address, Ask::Close(id));
        }
    }
}

impl Drop for ClusterView {
    fn drop(&mut self) {
        let opened = std::mem::take(self.opened.get_mut().unwrap_or_else(|e| e.into_inner()));
        for view in opened.into_values() {
            self.give_back(view);
        }
    }
}

impl Cluster {
    fn open_view(self: &Arc<Self>, shard: Shard, since: Instant) -> Result<Opened, StorageError> {
        if let Some(replica) = self.fresh_replica(shard, since)? {
            return Ok(Opened::Here(replica.state.view()?));
        }
        let own = Arc::clone(self);
        let (address, reply) = self.wait(async move { own.ask_shard(shard, Ask::Open(shard)).await })??;
        match reply {
            Reply::Opened(id, revision) => Ok(Opened::There {
                address,
                id,
                revision,
            }),
            other => Err(unexpected(other)),
        }
    }
}

impl Snapshot for ClusterView {
    fn revision_for(&self, key: &str) -> Result<u64, StorageError> {
        self.with(self.cluster.shards().of_key(key), |view| match view {
            Opened::Here(view) => view.revision(),
            Opened::There { revision, .. } => Ok(*revision),
        })
    }

    fn holds_all_of(&self, prefix: &str) -> bool {
        self.cluster.shards().of_prefix(prefix).is_some()
    }

    fn read(&self, key: &str) -> Result<Option<Versioned>, StorageError> {
        self.with(self.cluster.shards().of_key(key), |view| view.read(&self.cluster, key))
    }

    fn scan(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError> {
        if let Some(shard) = self.cluster.shards().of_prefix(prefix) {
            return self.with(shard, |view| view.scan(&self.cluster, prefix, after, limit));
        }
        let mut all = RecordPage::new();
        for shard in self.cluster.shards().all() {
            all.extend(self.with(shard, |view| view.scan(&self.cluster, prefix, after, limit))?);
        }
        all.sort_by(|a, b| a.0.cmp(&b.0));
        all.truncate(limit);
        Ok(all)
    }

    fn parts(&self) -> u32 {
        u32::try_from(self.cluster.shards().all().count()).unwrap_or(u32::MAX)
    }

    fn scan_part(
        &self,
        part: u32,
        after: Option<&str>,
        limit: usize,
    ) -> Result<RecordPage, StorageError> {
        self.with(part, |view| view.scan(&self.cluster, "", after, limit))
    }
}
