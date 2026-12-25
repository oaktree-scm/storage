use crate::command::{Answer, Command, TxId};
use crate::node::{Cluster, caught_up};
use crate::replica::unavailable;
use crate::views::ClusterView;
use crate::wire::{Ask, Reply};
use futures_util::future::join_all;
use oaktree_storage::freshness::{needed, renew};
use oaktree_storage::placement::{SHARED, Shard};
use oaktree_storage::{
    Commit, Committed, Guard, MetaStore, Snapshot, StorageError, Versioned, range_fingerprint,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

const LONGEST_HOLD: Duration = Duration::from_secs(1);
const HOLD_ATTEMPTS: u32 = 10;

pub struct ClusterStore(pub Arc<Cluster>);

struct Plan {
    id: TxId,
    decider: Shard,
    own: Commit,
    others: BTreeMap<Shard, Commit>,
    shared: Option<Vec<Guard>>,
    seen: Option<u64>,
}

struct Split {
    parts: BTreeMap<Shard, Commit>,
    placed: Vec<(Shard, usize)>,
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_nanos()).ok())
        .unwrap_or(0)
}

fn new_id() -> Result<TxId, StorageError> {
    let mut raw = [0u8; 16];
    oaktree_crypto::fill_random(&mut raw).map_err(unavailable)?;
    Ok(TxId::from_le_bytes(raw))
}

impl Cluster {
    fn split(&self, commit: Commit) -> Result<Split, StorageError> {
        let shards = self.shards();
        let mut parts: BTreeMap<Shard, Commit> = BTreeMap::new();
        for guard in commit.guards {
            let shard = match &guard {
                Guard::Record { key, .. } => shards.of_key(key),
                Guard::Range { prefix, .. } => shards.of_prefix(prefix).ok_or_else(|| {
                    StorageError::Database("a guard covers more than one shard".to_string())
                })?,
            };
            parts.entry(shard).or_default().guards.push(guard);
        }
        for (key, value) in commit.writes {
            parts.entry(shards.of_key(&key)).or_default().writes.insert(key, value);
        }
        for (key, amount) in commit.adds {
            parts.entry(shards.of_key(&key)).or_default().adds.insert(key, amount);
        }
        let mut placed = Vec::with_capacity(commit.appends.len());
        for append in commit.appends {
            let shard = shards.of_key(&append.stream);
            let part = parts.entry(shard).or_default();
            placed.push((shard, part.appends.len()));
            part.appends.push(append);
        }
        Ok(Split { parts, placed })
    }

    async fn check(self: &Arc<Self>, shard: Shard, guards: Vec<Guard>) -> Result<(), StorageError> {
        if let Some(held) = self.replica(shard).filter(|held| held.is_staying())
            && let Some(held) = caught_up(held, Instant::now()).await
        {
            return tokio::task::spawn_blocking(move || held.state.view()?.check(&guards))
                .await
                .map_err(unavailable)?;
        }
        match self.ask_shard(shard, Ask::Check(shard, guards)).await?.1 {
            Reply::Done => Ok(()),
            Reply::Conflict(subject) => Err(StorageError::Conflict(subject)),
            other => Err(unavailable(format!("unexpected answer: {other:?}"))),
        }
    }

    async fn check_all(self: Arc<Self>, guards: Vec<Guard>) -> Result<bool, StorageError> {
        let reads = self.split(Commit {
            guards,
            ..Commit::default()
        })?;
        let checks = reads.parts.into_iter().map(|(shard, part)| self.check(shard, part.guards));
        for outcome in join_all(checks).await {
            match outcome {
                Err(StorageError::Conflict(_)) => return Ok(false),
                other => other?,
            }
        }
        Ok(true)
    }

    async fn applied(self: &Arc<Self>, shard: Shard) -> Result<u64, StorageError> {
        match self.replica(shard) {
            Some(held) => tokio::task::spawn_blocking(move || held.state.applied_index())
                .await
                .map_err(unavailable),
            None => match self.ask_shard(shard, Ask::Applied(shard)).await?.1 {
                Reply::Barrier(index) => Ok(index),
                other => Err(unavailable(format!("unexpected answer: {other:?}"))),
            },
        }
    }

    pub async fn run_commit(self: Arc<Self>, commit: Commit) -> Result<Committed, StorageError> {
        let Split { parts, placed } = self.split(commit)?;
        let Some(decider) = parts.iter().find(|(_, part)| !part.is_empty()).map(|(at, _)| *at)
        else {
            return Ok(Committed::default());
        };
        let mut others = parts;
        let own = others.remove(&decider).unwrap_or_default();
        let shared = others.remove(&SHARED).map(|part| part.guards);
        let seen = match shared {
            Some(_) => Some(self.applied(decider).await?),
            None => None,
        };
        let id = new_id()?;
        if !others.is_empty() {
            let plan = Plan {
                id,
                decider,
                own,
                others,
                shared,
                seen,
            };
            return self.commit_together(plan, &placed).await;
        }
        if let Some(guards) = shared {
            self.check(SHARED, guards).await?;
        }
        self.commit_in(decider, id, own, seen).await
    }

    async fn commit_in(
        self: &Arc<Self>,
        shard: Shard,
        id: TxId,
        commit: Commit,
        seen: Option<u64>,
    ) -> Result<Committed, StorageError> {
        match self.submit(shard, Command::Commit { id, commit, seen }).await? {
            Answer::Committed(committed) => Ok(committed),
            Answer::Conflict(subject) => Err(StorageError::Conflict(subject)),
            other => Err(unavailable(format!("unexpected outcome: {other}"))),
        }
    }

    async fn commit_apart(self: Arc<Self>, commit: Commit) -> Result<(), StorageError> {
        let parts = self.split(commit)?.parts;
        let commits = parts.into_iter().map(|(shard, part)| {
            let own = &self;
            async move { own.commit_in(shard, new_id()?, part, None).await.map(drop) }
        });
        join_all(commits).await.into_iter().collect()
    }

    async fn commit_together(
        self: &Arc<Self>,
        plan: Plan,
        placed: &[(Shard, usize)],
    ) -> Result<Committed, StorageError> {
        let Plan {
            id,
            decider,
            own,
            others,
            shared,
            seen,
        } = plan;
        let names: Vec<Shard> = others.keys().copied().collect();
        let at_ns = now_ns();
        let prepares = others.into_iter().map(|(shard, part)| {
            self.submit(shard, Command::Prepare { id, decider, part, at_ns })
        });
        let mut ready = Ok(());
        for answer in join_all(prepares).await {
            match answer {
                Ok(Answer::Conflict(subject)) => ready = Err(StorageError::Conflict(subject)),
                Ok(_) => {}
                Err(error) => ready = Err(error),
            }
        }
        if let (Ok(()), Some(guards)) = (&ready, shared) {
            ready = self.check(SHARED, guards).await;
        }
        if let Err(error) = ready {
            self.finish_later(id, names, false);
            return Err(error);
        }
        let decide = Command::Decide {
            id,
            part: own,
            others: names.clone(),
            at_ns,
            seen,
        };
        let decided = match self.submit(decider, decide).await {
            Err(_) => self.submit(decider, Command::Settle { id, at_ns: now_ns() }).await?,
            decided => decided?,
        };
        let first = match decided {
            Answer::Decided(Some(committed)) => committed,
            Answer::Decided(None) => {
                self.finish_later(id, names, false);
                return Err(StorageError::Conflict("a change that took too long".to_string()));
            }
            Answer::Conflict(subject) => {
                self.finish_later(id, names, false);
                return Err(StorageError::Conflict(subject));
            }
            other => return Err(unavailable(format!("unexpected outcome: {other}"))),
        };
        let mut done = self.finish(id, &names, true).await?;
        self.forget_later(decider, id);
        let revision = first.revision;
        done.insert(decider, first);
        let sequences = placed
            .iter()
            .map(|(shard, at)| {
                done.get(shard).and_then(|part| part.sequences.get(*at)).copied().unwrap_or(0)
            })
            .collect();
        Ok(Committed {
            revision,
            sequences,
        })
    }

    pub async fn finish(
        self: &Arc<Self>,
        id: TxId,
        others: &[Shard],
        go: bool,
    ) -> Result<BTreeMap<Shard, Committed>, StorageError> {
        let all = others.iter().map(|shard| async move {
            (*shard, self.submit(*shard, Command::Finish { id, go }).await)
        });
        let mut done = BTreeMap::new();
        for (shard, answer) in join_all(all).await {
            if let Answer::Committed(committed) = answer? {
                done.insert(shard, committed);
            }
        }
        Ok(done)
    }

    fn finish_later(self: &Arc<Self>, id: TxId, others: Vec<Shard>, go: bool) {
        let own = Arc::clone(self);
        self.spawn(async move {
            if let Err(error) = own.finish(id, &others, go).await {
                tracing::debug!(%error, "recovery will finish a change later");
            }
        });
    }
}

fn everything() -> Commit {
    Commit {
        guards: vec![Guard::Range {
            prefix: String::new(),
            after: None,
            limit: 0,
            fingerprint: range_fingerprint(&[]),
        }],
        ..Commit::default()
    }
}

impl Cluster {
    async fn hold_still(self: &Arc<Self>, shard: Shard, id: TxId, at_ns: i64) -> Result<(), StorageError> {
        let deadline = Instant::now() + LONGEST_HOLD;
        loop {
            let part = everything();
            match self.submit(shard, Command::Prepare { id, decider: SHARED, part, at_ns }).await? {
                Answer::Done => return Ok(()),
                Answer::Conflict(subject) if Instant::now() > deadline => {
                    return Err(StorageError::Conflict(subject));
                }
                Answer::Conflict(_) => tokio::time::sleep(Duration::from_millis(5)).await,
                other => return Err(unavailable(format!("unexpected outcome: {other}"))),
            }
        }
    }

    async fn hold_all_still(self: Arc<Self>, id: TxId) -> Result<(), StorageError> {
        let at_ns = now_ns();
        let holds = self.shards().all().map(|shard| self.hold_still(shard, id, at_ns));
        join_all(holds).await.into_iter().collect()
    }

    async fn let_all_move(self: Arc<Self>, id: TxId) -> Result<(), StorageError> {
        let all: Vec<Shard> = self.shards().all().collect();
        self.finish(id, &all, false).await.map(drop)
    }

    fn try_consistent_view(self: &Arc<Self>) -> Result<ClusterView, StorageError> {
        let (id, started) = (new_id()?, Instant::now());
        let view = ClusterView::new(Arc::clone(self), started);
        let opened = self
            .wait(Arc::clone(self).hold_all_still(id))?
            .and_then(|()| view.open_every_shard());
        let is_whole = started.elapsed() < LONGEST_HOLD * 2;
        self.wait(Arc::clone(self).let_all_move(id))??;
        opened?;
        if is_whole {
            Ok(view)
        } else {
            Err(StorageError::Conflict("a slow start".to_string()))
        }
    }
}

impl MetaStore for ClusterStore {
    fn consistent_snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError> {
        let mut last = StorageError::Conflict("other changes".to_string());
        for attempt in 0..HOLD_ATTEMPTS {
            match self.0.try_consistent_view() {
                Ok(view) => return Ok(Box::new(view)),
                Err(error @ StorageError::Conflict(_)) => last = error,
                Err(error) => return Err(error),
            }
            std::thread::sleep(Duration::from_millis(100 * u64::from(attempt + 1)));
        }
        Err(last)
    }

    fn snapshot(&self) -> Result<Box<dyn Snapshot>, StorageError> {
        Ok(Box::new(ClusterView::new(Arc::clone(&self.0), needed())))
    }

    fn commit(&self, commit: Commit) -> Result<Committed, StorageError> {
        let outcome = self.0.wait(Arc::clone(&self.0).run_commit(commit))?;
        renew();
        outcome
    }

    fn read_fact(&self, key: &str) -> Result<Option<Versioned>, StorageError> {
        if let Some(replica) = self.0.replica(self.0.shards().of_key(key))
            && let Some(found) = replica.state.view()?.read(key)?
        {
            return Ok(Some(found));
        }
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
        let outcome = self.0.wait(Arc::clone(&self.0).commit_apart(commit))?;
        renew();
        outcome
    }

    fn is_still_true(&self, guards: Vec<Guard>) -> Result<bool, StorageError> {
        let is_whole = {
            let shards = self.0.shards();
            let mut homes = guards.iter().map(|guard| match guard {
                Guard::Record { key, .. } => Some(shards.of_key(key)),
                Guard::Range { prefix, .. } => shards.of_prefix(prefix),
            });
            match homes.next() {
                Some(first) => homes.all(|home| home == first),
                None => true,
            }
        };
        if is_whole {
            return Ok(true);
        }
        self.0.wait(Arc::clone(&self.0).check_all(guards))?
    }

    fn revisions(&self) -> watch::Receiver<u64> {
        self.0.revisions()
    }

    fn trouble(&self) -> Option<String> {
        self.0.trouble()
    }
}
