use crate::blobs::answer_blobs;
use crate::command::{Answer, Command, NodeId, Proposal, TxId};
use crate::link::{Answerer, ImageReader, Lane, Links, serve, time_to_carry};
use crate::log::Logs;
use crate::placement::Layout;
use crate::replica::{Replica, unavailable};
use crate::state::{Image, ImageBuilder, Incoming};
use crate::store::now_ns;
use crate::views::Lent;
use crate::wire::{Ask, Founded, HeldShard, ImageFrame, LARGEST_HELPING, Member, Reply, Status, size_of};
use oaktree_crypto::LinkKey;
use oaktree_storage::placement::{SHARED, Shard, Shards};
use oaktree_storage::{SegmentCas, StorageError, make_dir, write_file_atomic};
use futures_util::StreamExt;
use futures_util::future::join_all;
use futures_util::stream::FuturesUnordered;
use openraft::storage::Snapshot;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::{mpsc, watch};
use tokio::task::{AbortHandle, JoinHandle, block_in_place};

const PATIENCE: Duration = Duration::from_secs(15);
const TIME_TO_ANSWER: Duration = Duration::from_secs(10);
const TIME_TO_TELL: Duration = Duration::from_secs(3);
const SLOW_ANSWER: Duration = Duration::from_millis(500);
const NAMED_BUT_SLOW: Duration = Duration::from_secs(1);
const TIME_TO_HAND_OVER: Duration = Duration::from_secs(3);
const LONGEST_FOLLOW: Duration = Duration::from_secs(20);
const TIME_TO_JOIN: Duration = Duration::from_secs(60);
const IDENTITY: &str = "node.json";

#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub dir: PathBuf,
    pub listen: SocketAddr,
    pub address: String,
    pub join: Vec<String>,
    pub shards: u32,
    pub copies: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Identity {
    node: NodeId,
    #[serde(flatten)]
    founded: Founded,
}

pub struct Cluster {
    config: ClusterConfig,
    own: Member,
    shards: Shards,
    founded: Founded,
    links: Arc<Links>,
    logs: Logs,
    replicas: RwLock<BTreeMap<Shard, Arc<Replica>>>,
    hints: Mutex<HashMap<Shard, Member>>,
    pub(crate) lent: Lent,
    pub(crate) forgotten: Mutex<BTreeMap<Shard, Vec<TxId>>>,
    revisions: watch::Sender<u64>,
    blobs: RwLock<Option<Arc<SegmentCas>>>,
    stop: watch::Sender<bool>,
    is_leaving: AtomicBool,
    no_objects: AtomicBool,
    runtime: Handle,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

fn shard_file(dir: &std::path::Path, shard: Shard) -> PathBuf {
    dir.join("shards").join(format!("{shard}.redb"))
}

fn open_logs(dir: &std::path::Path) -> Result<Logs, StorageError> {
    let before = dir.join("log.redb");
    if before.exists() {
        return Err(StorageError::UnsupportedFormat(format!(
            "{} was written by an earlier version; start this server with an empty directory",
            before.display()
        )));
    }
    Logs::open(&dir.join("log"))
}

pub(crate) fn random_number() -> Result<u64, StorageError> {
    let mut raw = [0u8; 8];
    oaktree_crypto::fill_random(&mut raw).map_err(unavailable)?;
    Ok(u64::from_le_bytes(raw))
}

fn save_identity(config: &ClusterConfig, identity: &Identity) -> Result<(), StorageError> {
    write_file_atomic(&config.dir.join(IDENTITY), &serde_json::to_vec_pretty(identity)?)
}

fn read_identity(config: &ClusterConfig) -> Result<Option<Identity>, StorageError> {
    match std::fs::read(config.dir.join(IDENTITY)) {
        Ok(raw) => Ok(Some(serde_json::from_slice(&raw)?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(crate) async fn caught_up(held: Arc<Replica>, since: Instant) -> Option<Arc<Replica>> {
    let caught_up = tokio::time::timeout(SLOW_ANSWER, held.catch_up(since)).await;
    matches!(caught_up, Ok(Ok(()))).then_some(held)
}

async fn join(
    config: &ClusterConfig,
    links: &Links,
    own: &Member,
) -> Result<Founded, StorageError> {
    let deadline = Instant::now() + TIME_TO_JOIN;
    loop {
        match announce(&config.join, links, own).await {
            Ok(founded) => return Ok(founded),
            Err(last) if Instant::now() > deadline => {
                return Err(unavailable(format!("could not join the cluster: {last}")));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(500)).await,
        }
    }
}

async fn announce(addresses: &[String], links: &Links, own: &Member) -> Result<Founded, String> {
    let mut last = "no address to join was given".to_string();
    for address in addresses {
        let ask = Ask::Join(own.clone());
        match links.ask(address.as_str(), Lane::Quick, &ask, PATIENCE * 2).await {
            Ok(Reply::Joined(founded)) => return Ok(founded),
            Ok(other) => last = format!("{address}: {other:?}"),
            Err(error) => last = error.to_string(),
        }
    }
    Err(last)
}

impl Cluster {
    pub async fn start(config: ClusterConfig, key: LinkKey) -> Result<Arc<Self>, StorageError> {
        make_dir(&config.dir.join("shards"))?;
        for entry in std::fs::read_dir(config.dir.join("shards"))? {
            let path = entry?.path();
            if path.extension().is_some_and(|kind| kind == "incoming") {
                std::fs::remove_file(path)?;
            }
        }
        let known = read_identity(&config)?;
        let node = match &known {
            Some(identity) => identity.node,
            None => random_number()? >> 1,
        };
        let own = Member {
            id: node,
            address: config.address.clone(),
        };
        let from = Some(config.listen.ip()).filter(|ip| !ip.is_unspecified());
        let links = Arc::new(Links::new(node, from, key.clone()).map_err(unavailable)?);
        let is_first = known.is_none() && config.join.is_empty();
        let founded = match &known {
            Some(identity) => identity.founded.clone(),
            None if is_first => Founded {
                shards: config.shards,
                copies: config.copies.max(1),
            },
            None => join(&config, &links, &own).await?,
        };
        let shards = Shards::new(founded.shards)?;
        let listener = TcpListener::bind(config.listen).await?;
        let cluster = Arc::new(Self {
            logs: open_logs(&config.dir)?,
            own,
            shards,
            founded: founded.clone(),
            links,
            replicas: RwLock::default(),
            hints: Mutex::default(),
            lent: Lent::new()?,
            forgotten: Mutex::default(),
            revisions: watch::channel(0).0,
            blobs: RwLock::default(),
            stop: watch::channel(false).0,
            is_leaving: AtomicBool::new(false),
            no_objects: AtomicBool::new(false),
            runtime: Handle::current(),
            tasks: Mutex::default(),
            config,
        });
        let is_here = |shard: &Shard| {
            is_first || *shard == SHARED || shard_file(&cluster.config.dir, *shard).exists()
        };
        let opening = shards.all().filter(is_here).map(|shard| cluster.hold(shard));
        for opened in join_all(opening).await {
            let replica = opened?;
            if is_first {
                replica.begin_alone(&cluster.own.address).await?;
            }
        }
        let answerer = Arc::clone(&cluster);
        let stopping = cluster.stop.subscribe();
        cluster.spawn(async move {
            if let Err(error) = serve(listener, node, key, answerer, stopping).await {
                tracing::error!(%error, "stopped listening for other nodes");
            }
        });
        if is_first {
            cluster.announce_first().await?;
        }
        save_identity(&cluster.config, &Identity { node, founded })?;
        cluster.find_the_others().await?;
        cluster.keep_tending();
        if cluster.has_moved()? {
            cluster.relocate(cluster.own.clone()).await?;
        }
        Ok(cluster)
    }

    fn has_moved(&self) -> Result<bool, StorageError> {
        let layout = self.layout()?;
        let listed = layout.nodes.get(&self.own.id);
        Ok(listed.is_some_and(|node| node.member.address != self.own.address))
    }

    async fn tell_where_it_is(&self) -> Result<(), StorageError> {
        let layout = self.layout()?;
        let known = layout.nodes.values().map(|node| &node.member);
        let mut addresses: BTreeSet<&str> = known
            .filter(|member| member.id != self.own.id)
            .map(|member| member.address.as_str())
            .chain(self.config.join.iter().map(String::as_str))
            .collect();
        addresses.remove(self.own.address.as_str());
        let ask = Ask::Moved(self.own.clone());
        let told = addresses.into_iter().map(|to| self.links.ask(to, Lane::Quick, &ask, TIME_TO_TELL));
        for answer in join_all(told).await {
            if !matches!(answer, Ok(Reply::Done)) {
                tracing::debug!(?answer, "could not tell another node where this one is");
            }
        }
        Ok(())
    }

    async fn find_the_others(&self) -> Result<(), StorageError> {
        let deadline = Instant::now() + TIME_TO_JOIN;
        let shared = self.replica(SHARED).ok_or_else(|| unavailable("no shared shard"))?;
        let mut may_be_unknown = self.has_moved()?;
        loop {
            if may_be_unknown {
                self.tell_where_it_is().await?;
            }
            match shared.catch_up(Instant::now()).await {
                Ok(()) => return Ok(()),
                Err(error) if Instant::now() > deadline => return Err(error),
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
            may_be_unknown = true;
        }
    }

    pub fn own(&self) -> &Member {
        &self.own
    }

    pub fn copies(&self) -> usize {
        self.founded.copies
    }

    pub fn founded(&self) -> &Founded {
        &self.founded
    }

    pub fn is_founded(dir: &std::path::Path) -> bool {
        dir.join(IDENTITY).exists()
    }

    pub fn status(&self) -> Result<Status, StorageError> {
        let layout = self.layout()?;
        Ok(Status {
            own: self.own.id,
            founded: self.founded.clone(),
            epoch: layout.epoch(),
            nodes: layout.nodes.into_values().collect(),
            shards: self
                .replicas()
                .iter()
                .map(|replica| HeldShard {
                    shard: replica.shard,
                    leader: replica.leader().map(|member| member.id),
                    applied: replica.state.applied_index(),
                })
                .collect(),
            objects: self.blobs().map(|cas| cas.object_count()),
        })
    }

    pub fn trouble(&self) -> Option<String> {
        self.logs
            .trouble()
            .or_else(|| self.replicas().iter().find_map(|replica| replica.state.trouble()))
    }

    pub fn shards(&self) -> Shards {
        self.shards
    }

    pub fn links(&self) -> &Arc<Links> {
        &self.links
    }

    pub fn revisions(&self) -> watch::Receiver<u64> {
        self.revisions.subscribe()
    }

    pub fn replica(&self, shard: Shard) -> Option<Arc<Replica>> {
        self.replicas.read().unwrap_or_else(|e| e.into_inner()).get(&shard).cloned()
    }

    pub fn replicas(&self) -> Vec<Arc<Replica>> {
        self.replicas.read().unwrap_or_else(|e| e.into_inner()).values().cloned().collect()
    }

    pub fn leads_shared(&self) -> bool {
        self.replica(SHARED).is_some_and(|replica| replica.leads())
    }

    pub(crate) fn spawn(&self, work: impl Future<Output = ()> + Send + 'static) -> AbortHandle {
        let mut stopping = self.stop.subscribe();
        let task = self.runtime.spawn(async move {
            tokio::select! {
                () = work => {}
                stop = stopping.wait_for(|stop| *stop) => drop(stop),
            }
        });
        let handle = task.abort_handle();
        let mut tasks = self.tasks.lock().unwrap_or_else(|e| e.into_inner());
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
        handle
    }

    pub(crate) fn fresh_replica(
        &self,
        shard: Shard,
        since: Instant,
    ) -> Result<Option<Arc<Replica>>, StorageError> {
        let Some(held) = self.replica(shard).filter(|held| held.is_staying()) else {
            return Ok(None);
        };
        if held.is_fresh(since) {
            return Ok(Some(held));
        }
        self.wait(caught_up(held, since))
    }

    pub fn wait<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, StorageError> {
        let (told, heard) = std::sync::mpsc::sync_channel(1);
        let mut stopping = self.stop.subscribe();
        self.runtime.spawn(async move {
            tokio::select! {
                done = work => drop(told.send(done)),
                stop = stopping.wait_for(|stop| *stop) => drop(stop),
            }
        });
        let on_a_worker = Handle::try_current()
            .is_ok_and(|own| own.runtime_flavor() == RuntimeFlavor::MultiThread);
        let answer = if on_a_worker { block_in_place(|| heard.recv()) } else { heard.recv() };
        answer.map_err(|_| unavailable("the cluster is stopping"))
    }

    pub(crate) async fn hold(self: &Arc<Self>, shard: Shard) -> Result<Arc<Replica>, StorageError> {
        if let Some(held) = self.replica(shard) {
            return Ok(held);
        }
        let path = shard_file(&self.config.dir, shard);
        let links = Arc::clone(&self.links);
        let replica = Replica::open(shard, self.own.id, path, &self.logs, links).await?;
        self.replicas
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(shard, Arc::clone(&replica));
        let mut revisions = replica.state.revisions();
        let all = self.revisions.clone();
        self.spawn(async move {
            while revisions.changed().await.is_ok() {
                all.send_modify(|count| *count += 1);
            }
        });
        Ok(replica)
    }

    pub(crate) async fn let_go(&self, shard: Shard) -> Result<(), StorageError> {
        let held = self.replicas.write().unwrap_or_else(|e| e.into_inner()).remove(&shard);
        let Some(replica) = held else {
            return Ok(());
        };
        replica.raft.shutdown().await.map_err(unavailable)?;
        self.logs.remove(shard).await?;
        std::fs::remove_file(shard_file(&self.config.dir, shard))?;
        tracing::info!(shard, "moved away");
        Ok(())
    }

    pub(crate) fn heard_of_change(&self) {
        self.revisions.send_modify(|count| *count += 1);
    }

    pub fn layout(&self) -> Result<Layout, StorageError> {
        match self.replica(SHARED) {
            Some(shared) => Layout::read(&shared.state.view()?),
            None => Ok(Layout::default()),
        }
    }

    fn hint(&self, shard: Shard) -> Option<Member> {
        self.hints.lock().unwrap_or_else(|e| e.into_inner()).get(&shard).cloned()
    }

    fn set_hint(&self, shard: Shard, hint: Option<Member>) {
        let mut hints = self.hints.lock().unwrap_or_else(|e| e.into_inner());
        match hint {
            Some(member) => drop(hints.insert(shard, member)),
            None => drop(hints.remove(&shard)),
        }
    }

    fn candidates(&self, shard: Shard) -> Vec<Member> {
        let mut all = Vec::new();
        all.extend(self.hint(shard));
        if let Some(replica) = self.replica(shard) {
            all.extend(replica.leader());
            all.push(self.own.clone());
            all.extend(replica.shape().voters);
        }
        if let Ok(layout) = self.layout() {
            all.extend(layout.members(shard));
        }
        for member in &mut all {
            *member = self.links.find(member);
        }
        let mut seen = Vec::new();
        all.retain(|member| {
            let is_new = !seen.contains(&member.address);
            seen.push(member.address.clone());
            is_new
        });
        all
    }

    async fn send(
        self: &Arc<Self>,
        address: &str,
        lane: Lane,
        ask: &Ask,
        limit: Duration,
    ) -> Result<Reply, StorageError> {
        if address == self.own.address {
            let answer = Arc::clone(self).answer(ask.clone());
            return Ok(Box::pin(answer).await);
        }
        self.links.ask(address, lane, ask, limit).await.map_err(unavailable)
    }

    pub(crate) async fn ask_shard(
        self: &Arc<Self>,
        shard: Shard,
        ask: Ask,
    ) -> Result<(String, Reply), StorageError> {
        self.ask_shard_for(shard, ask, TIME_TO_ANSWER, PATIENCE).await
    }

    async fn ask_shard_for(
        self: &Arc<Self>,
        shard: Shard,
        ask: Ask,
        limit: Duration,
        patience: Duration,
    ) -> Result<(String, Reply), StorageError> {
        let there_and_on = match &ask {
            Ask::Submit(_, proposal) => time_to_carry(proposal.size()) * 2,
            _ => Duration::ZERO,
        };
        let deadline = Instant::now() + patience + there_and_on;
        let mut pause = Duration::from_millis(5);
        let mut last = format!("nobody holds shard {shard}");
        let ask = &ask;
        let send = |member: Member| async move {
            let outcome = self.send(&member.address, Lane::Quick, ask, limit + there_and_on).await;
            (member, outcome)
        };
        loop {
            let mut waiting: VecDeque<Member> = self.candidates(shard).into();
            let mut asked = Vec::new();
            let mut open = FuturesUnordered::new();
            let mut slow = SLOW_ANSWER + there_and_on;
            loop {
                if open.is_empty() {
                    let Some(next) = waiting.pop_front() else {
                        break;
                    };
                    asked.push(next.address.clone());
                    open.push(send(next));
                }
                let has_others = !waiting.is_empty() || open.len() < asked.len();
                let (member, outcome) = tokio::select! {
                    Some(answered) = open.next() => answered,
                    () = tokio::time::sleep(slow), if limit <= TIME_TO_ANSWER && has_others => {
                        let Some(next) = waiting.pop_front() else {
                            break;
                        };
                        asked.push(next.address.clone());
                        open.push(send(next));
                        continue;
                    }
                };
                let hint = match outcome {
                    Ok(Reply::Elsewhere(hint)) => {
                        last = format!("shard {shard} has no leader right now");
                        hint
                    }
                    Ok(Reply::Failed(reason)) => {
                        last = reason;
                        None
                    }
                    Ok(reply) => {
                        self.set_hint(shard, Some(member.clone()));
                        return Ok((member.address, reply));
                    }
                    Err(error) => {
                        last = error.to_string();
                        None
                    }
                };
                self.set_hint(shard, hint.clone());
                if let Some(next) = hint {
                    if asked.contains(&next.address) {
                        slow = NAMED_BUT_SLOW + there_and_on;
                    } else {
                        waiting.retain(|other| other.address != next.address);
                        waiting.push_front(next);
                    }
                }
            }
            if Instant::now() + pause > deadline {
                return Err(unavailable(last));
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(250));
        }
    }

    pub(crate) fn ask_now(self: &Arc<Self>, address: &str, ask: Ask) -> Result<Reply, StorageError> {
        let (own, address) = (Arc::clone(self), address.to_string());
        self.wait(async move { own.send(&address, Lane::Quick, &ask, TIME_TO_ANSWER).await })?
    }

    pub(crate) fn tell(self: &Arc<Self>, address: String, ask: Ask) {
        let own = Arc::clone(self);
        self.spawn(async move {
            drop(own.send(&address, Lane::Quick, &ask, TIME_TO_ANSWER).await);
        });
    }

    pub async fn submit(
        self: &Arc<Self>,
        shard: Shard,
        command: Command,
    ) -> Result<Answer, StorageError> {
        let ask = Ask::Submit(shard, Proposal::from(command));
        match self.ask_shard(shard, ask).await?.1 {
            Reply::Answer(answer) => Ok(answer),
            other => Err(unavailable(format!("unexpected answer: {other:?}"))),
        }
    }

    pub(crate) async fn follow(self: &Arc<Self>, shard: Shard) {
        let mut seen = 0;
        loop {
            let limit = LONGEST_FOLLOW + TIME_TO_ANSWER;
            match self.ask_shard_for(shard, Ask::Follow(shard, seen), limit, PATIENCE).await {
                Ok((_, Reply::Revision(now))) => {
                    if now != seen {
                        seen = now;
                        self.heard_of_change();
                    }
                }
                _ => tokio::time::sleep(Duration::from_millis(500)).await,
            }
        }
    }

    pub(crate) fn wait_here<T>(
        &self,
        work: impl Future<Output = Result<T, StorageError>>,
    ) -> Result<T, StorageError> {
        let mut stopping = self.stop.subscribe();
        self.runtime.block_on(async move {
            tokio::select! {
                done = work => done,
                _ = stopping.wait_for(|stop| *stop) => Err(unavailable("this node is stopping")),
            }
        })
    }

    pub fn leave_objects_to_a_bucket(&self) {
        self.no_objects.store(true, Ordering::Release);
    }

    pub(crate) fn keeps_no_objects(&self) -> bool {
        self.no_objects.load(Ordering::Acquire)
    }

    pub(crate) fn offer_blobs(&self, cas: Arc<SegmentCas>) {
        *self.blobs.write().unwrap_or_else(|e| e.into_inner()) = Some(cas);
    }

    pub fn blobs(&self) -> Option<Arc<SegmentCas>> {
        self.blobs.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    async fn hand_over(&self) {
        self.is_leaving.store(true, Ordering::Release);
        let deadline = Instant::now() + TIME_TO_HAND_OVER;
        while Instant::now() < deadline {
            let leading: Vec<_> = self
                .replicas()
                .into_iter()
                .filter(|replica| replica.leads() && replica.shape().voters.len() > 1)
                .collect();
            if leading.is_empty() {
                return;
            }
            for replica in leading {
                if let Err(error) = replica.hand_over().await {
                    tracing::debug!(shard = replica.shard, %error, "could not hand over yet");
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    pub async fn stop(&self) {
        self.hand_over().await;
        self.stop.send_replace(true);
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|e| e.into_inner()));
        for task in tasks {
            drop(task.await);
        }
        for replica in self.replicas() {
            if let Err(error) = replica.raft.shutdown().await {
                tracing::warn!(shard = replica.shard, %error, "a shard did not stop cleanly");
            }
            let state = Arc::clone(&replica.state);
            drop(tokio::task::spawn_blocking(move || state.flush()).await);
        }
        self.replicas.write().unwrap_or_else(|e| e.into_inner()).clear();
        self.blobs.write().unwrap_or_else(|e| e.into_inner()).take();
    }

    async fn handle(self: Arc<Self>, ask: Ask) -> Result<Reply, StorageError> {
        let missing = || Ok(Reply::Elsewhere(None));
        let blocking = |work: Box<dyn FnOnce() -> Result<Reply, StorageError> + Send>| async move {
            tokio::task::spawn_blocking(work).await.map_err(unavailable)?
        };
        match ask {
            Ask::Append(shard, request) => match self.replica(shard) {
                None => missing(),
                Some(held) => {
                    let appended = held.raft.append_entries(request).await.map_err(unavailable)?;
                    Ok(Reply::Append(appended.into()))
                }
            },
            Ask::Vote(shard, request) => match self.replica(shard) {
                None => missing(),
                Some(held) => Ok(Reply::Vote(held.raft.vote(request).await.map_err(unavailable)?)),
            },
            Ask::PreVote(shard, request) => match self.replica(shard) {
                None => missing(),
                Some(held) => {
                    Ok(Reply::Vote(held.raft.pre_vote(request).await.map_err(unavailable)?))
                }
            },
            Ask::TakeOver(..) if self.is_leaving.load(Ordering::Acquire) => {
                Err(unavailable("this node is stopping"))
            }
            Ask::TakeOver(shard, request) => match self.replica(shard) {
                None => missing(),
                Some(held) => {
                    let taken = held.raft.handle_transfer_leader(request).await;
                    Ok(Reply::TakeOver(taken.map_err(unavailable)?))
                }
            },
            Ask::MayLead(shard) => match self.replica(shard) {
                Some(_) if !self.is_leaving.load(Ordering::Acquire) => Ok(Reply::Done),
                Some(_) => Err(unavailable("this node is stopping")),
                None => missing(),
            },
            Ask::Barrier(shard) => match self.replica(shard) {
                None => missing(),
                Some(held) => Ok(held
                    .barrier_index(Instant::now())
                    .await
                    .map_or_else(Reply::Elsewhere, Reply::Barrier)),
            },
            Ask::Confirm(shard, asker, vote) => match self.replica(shard) {
                None => missing(),
                Some(held) => match held.barrier_shared_with(asker, vote).await {
                    Some(index) => Ok(Reply::Barrier(index)),
                    None => Ok(held
                        .barrier_index(Instant::now())
                        .await
                        .map_or_else(Reply::Elsewhere, Reply::Barrier)),
                },
            },
            Ask::Applied(shard) => match self.replica(shard) {
                None => missing(),
                Some(held) => {
                    blocking(Box::new(move || Ok(Reply::Barrier(held.state.applied_index())))).await
                }
            },
            Ask::Submit(shard, proposal) => match self.replica(shard) {
                None => missing(),
                Some(held) => Ok(held
                    .submit(proposal)
                    .await
                    .map_or_else(Reply::Elsewhere, Reply::Answer)),
            },
            Ask::Check(shard, guards) => {
                let Some(held) = self.replica(shard) else {
                    return missing();
                };
                held.catch_up(Instant::now()).await?;
                blocking(Box::new(move || {
                    held.state.view()?.check(&guards)?;
                    Ok(Reply::Done)
                }))
                .await
            }
            Ask::Open(shard) => {
                let Some(held) = self.replica(shard) else {
                    return missing();
                };
                held.catch_up(Instant::now()).await?;
                let own = Arc::clone(&self);
                blocking(Box::new(move || {
                    let view = held.state.view()?;
                    let revision = view.revision()?;
                    Ok(Reply::Opened(own.lent.lend(view)?, revision))
                }))
                .await
            }
            Ask::Read(id, key) => {
                let view = self.lent.get(id)?;
                blocking(Box::new(move || Ok(Reply::Record(view.read(&key)?)))).await
            }
            Ask::Scan(id, prefix, after, limit) => {
                let view = self.lent.get(id)?;
                blocking(Box::new(move || {
                    let page = view.scan(&prefix, after.as_deref(), limit)?;
                    Ok(if page.len() > 1 && size_of(&page) > LARGEST_HELPING {
                        Reply::TooMuch
                    } else {
                        Reply::Page(page)
                    })
                }))
                .await
            }
            Ask::Close(id) => {
                self.lent.close(id);
                Ok(Reply::Done)
            }
            Ask::Follow(shard, seen) => {
                let Some(held) = self.replica(shard) else {
                    return missing();
                };
                let mut revisions = held.state.revisions();
                let moved = revisions.wait_for(|now| *now != seen);
                drop(tokio::time::timeout(LONGEST_FOLLOW, moved).await);
                let now = *held.state.revisions().borrow();
                Ok(Reply::Revision(now))
            }
            Ask::Join(member) => self.admit(member).await,
            Ask::Moved(member) => {
                self.links.hear_of(member.clone());
                let own = Arc::clone(&self);
                self.spawn(async move {
                    if let Err(error) = own.relocate(member).await {
                        tracing::debug!(%error, "could not write down where a node is");
                    }
                });
                Ok(Reply::Done)
            }
            Ask::Leave(node, lost) => self.dismiss(node, lost).await,
            Ask::Status => blocking(Box::new(move || Ok(Reply::Status(self.status()?)))).await,
            Ask::Have(_) | Ask::Keep(_) | Ask::Fetch(_) => {
                let cas = self.blobs().ok_or_else(|| unavailable("the objects are not open yet"))?;
                blocking(Box::new(move || answer_blobs(&cas, ask))).await
            }
            Ask::Shape(shard) => match self.replica(shard) {
                Some(held) if held.leads() => Ok(Reply::Shape(held.shape())),
                Some(held) => Ok(Reply::Elsewhere(held.leader())),
                None => missing(),
            },
            Ask::Reshape(shard, shape) => match self.replica(shard) {
                Some(held) if held.leads() => {
                    held.reshape(&shape).await?;
                    Ok(Reply::Done)
                }
                Some(held) => Ok(Reply::Elsewhere(held.leader())),
                None => missing(),
            },
        }
    }

    async fn take_image(&self, mut image: ImageReader) -> Result<Reply, StorageError> {
        let first = image.next().await.map_err(unavailable)?;
        let ImageFrame::Start(shard, vote, meta) = first else {
            return Err(unavailable("the image has no start"));
        };
        let Some(replica) = self.replica(shard) else {
            return Ok(Reply::Elsewhere(None));
        };
        let place = replica.state.incoming()?;
        let (parts, mut inbox) = mpsc::channel(4);
        let builder = tokio::task::spawn_blocking(move || -> Result<Incoming, StorageError> {
            let mut builder = ImageBuilder::new(place)?;
            while let Some(part) = inbox.blocking_recv() {
                match part {
                    ImageFrame::Part(part) => builder.add(part)?,
                    ImageFrame::End => return builder.finish(),
                    ImageFrame::Start(..) => break,
                }
            }
            Err(unavailable("the image ended early"))
        });
        let mut whole = false;
        while !whole {
            let frame = image.next().await.map_err(unavailable)?;
            whole = matches!(frame, ImageFrame::End);
            if parts.send(frame).await.is_err() {
                break;
            }
        }
        drop(parts);
        let snapshot = Snapshot {
            meta,
            snapshot: Image::Stored(builder.await.map_err(unavailable)??),
        };
        let response =
            replica.raft.install_full_snapshot(vote, snapshot).await.map_err(unavailable)?;
        Ok(Reply::Installed(response))
    }

    pub(crate) fn forget_later(&self, decider: Shard, id: TxId) {
        self.forgotten
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(decider)
            .or_default()
            .push(id);
    }

    pub(crate) async fn settle(self: &Arc<Self>, id: TxId, decider: Shard) -> Result<bool, StorageError> {
        match self.submit(decider, Command::Settle { id, at_ns: now_ns() }).await? {
            Answer::Decided(outcome) => Ok(outcome.is_some()),
            other => Err(unavailable(format!("unexpected outcome: {other}"))),
        }
    }
}

impl Answerer for Cluster {
    async fn answer(self: Arc<Self>, ask: Ask) -> Reply {
        let mut stopping = self.stop.subscribe();
        tokio::select! {
            reply = self.handle(ask) => reply.into(),
            _ = stopping.wait_for(|stop| *stop) => Reply::Failed("this node is stopping".to_string()),
        }
    }

    async fn receive(self: Arc<Self>, image: ImageReader) -> Reply {
        let mut stopping = self.stop.subscribe();
        tokio::select! {
            reply = self.take_image(image) => reply.into(),
            _ = stopping.wait_for(|stop| *stop) => Reply::Failed("this node is stopping".to_string()),
        }
    }
}
