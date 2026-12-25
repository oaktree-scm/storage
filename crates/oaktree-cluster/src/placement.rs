use crate::command::{Command, NodeId};
use crate::node::Cluster;
use crate::replica::unavailable;
use crate::spread::spread;
use crate::state::View;
use crate::store::{ClusterStore, now_ns};
use crate::wire::{Ask, Member, Reply, Shape};
use futures_util::{StreamExt, stream};
use oaktree_crypto::{HashDomain, ObjectId, hash_domain};
use oaktree_storage::placement::{SHARED, Shard, Shards};
use oaktree_storage::{MvccCatalog, StorageError, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;

const SPACE: &str = "sys.cluster";
const NODES: &str = "nodes/";
const PLACES: &str = "places/";
const TEND_EVERY: Duration = Duration::from_millis(500);
const RECOVER_EVERY: Duration = Duration::from_secs(1);
const LEFT_BEHIND_NS: i64 = 3_000_000_000;
const DECISION_KEPT_NS: i64 = 30_000_000_000;
const SURE_AFTER: Duration = Duration::from_secs(10);
const STEPS_AT_ONCE: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRecord {
    pub member: Member,
    pub leaving: bool,
    pub lost: bool,
    pub settled: u64,
}

impl NodeRecord {
    fn new(member: Member) -> Self {
        Self {
            member,
            leaving: false,
            lost: false,
            settled: 0,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Placement {
    pub nodes: Vec<NodeId>,
}

#[derive(Debug, Clone, Default)]
pub struct Layout {
    pub nodes: BTreeMap<NodeId, NodeRecord>,
    pub places: BTreeMap<Shard, Placement>,
}

fn node_place(node: NodeId) -> String {
    format!("{NODES}{node:020}")
}

fn shard_place(shard: Shard) -> String {
    format!("{PLACES}{shard:06}")
}

fn blob_weight(id: &ObjectId, node: NodeId) -> u64 {
    let mut own = [0u8; 8];
    own.copy_from_slice(&id.as_bytes()[8..16]);
    let mut mixed = u64::from_le_bytes(own) ^ node.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    for _ in 0..2 {
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^= mixed >> 31;
    }
    mixed
}

impl Layout {
    pub fn read(view: &View) -> Result<Self, StorageError> {
        let mut layout = Self::default();
        let prefix = format!("{SPACE}\0");
        for (key, record) in view.scan(&prefix, None, usize::MAX)? {
            let name = &key[prefix.len()..];
            if name.starts_with(NODES) {
                let node: NodeRecord = serde_json::from_slice(&record.bytes)?;
                layout.nodes.insert(node.member.id, node);
            } else if let Some(shard) = name.strip_prefix(PLACES).and_then(|n| n.parse().ok()) {
                layout.places.insert(shard, serde_json::from_slice(&record.bytes)?);
            }
        }
        Ok(layout)
    }

    pub fn staying(&self) -> impl Iterator<Item = &Member> {
        self.nodes.values().filter(|node| !node.leaving).map(|node| &node.member)
    }

    pub fn leaving(&self) -> impl Iterator<Item = &Member> {
        self.nodes.values().filter(|node| node.leaving && !node.lost).map(|node| &node.member)
    }

    pub fn epoch(&self) -> u64 {
        let ids: Vec<String> = self.staying().map(|member| member.id.to_string()).collect();
        let digest = hash_domain(HashDomain::Token, ids.join(",").as_bytes());
        digest.as_bytes().iter().take(8).fold(1, |all, byte| all.rotate_left(8) ^ u64::from(*byte))
    }

    pub fn is_settled(&self) -> bool {
        let epoch = self.epoch();
        self.nodes.values().filter(|node| !node.lost).all(|node| node.settled == epoch)
    }

    pub fn holders(&self, id: &ObjectId) -> Vec<Member> {
        let mut all: Vec<(u64, &Member)> =
            self.staying().map(|member| (blob_weight(id, member.id), member)).collect();
        all.sort_unstable_by_key(|(weight, member)| std::cmp::Reverse((*weight, member.id)));
        all.into_iter().map(|(_, member)| member.clone()).collect()
    }

    pub fn is_holder(&self, node: NodeId, id: &ObjectId, copies: usize) -> bool {
        let own = (blob_weight(id, node), node);
        let is_staying = self.staying().any(|member| member.id == node);
        let ahead = self.staying().filter(|member| (blob_weight(id, member.id), member.id) > own);
        is_staying && ahead.count() < copies
    }

    pub fn members(&self, shard: Shard) -> Vec<Member> {
        self.places
            .get(&shard)
            .into_iter()
            .flat_map(|place| &place.nodes)
            .filter_map(|id| Some(self.nodes.get(id)?.member.clone()))
            .collect()
    }

    fn wanted(&self, shards: Shards, copies: usize) -> BTreeMap<Shard, (Placement, Shape)> {
        let place = |shard| self.places.get(&shard).map(|place| place.nodes.clone());
        let now = shards.all().map(|shard| (shard, place(shard).unwrap_or_default())).collect();
        let staying = self.staying().map(|member| member.id).collect();
        let shape = |shard, nodes: &[NodeId]| {
            let mut voters: Vec<Member> =
                nodes.iter().filter_map(|id| Some(self.nodes.get(id)?.member.clone())).collect();
            let mut learners = voters.split_off(voters.len().min(copies));
            if shard == SHARED {
                learners.extend(self.leaving().cloned());
            }
            Shape {
                voters: voters.into_iter().collect(),
                learners: learners.into_iter().collect(),
                leader: nodes.first().copied(),
            }
        };
        spread(&now, &staying, copies)
            .into_iter()
            .map(|(shard, nodes)| (shard, (Placement { nodes: nodes.clone() }, shape(shard, &nodes))))
            .collect()
    }
}

impl Cluster {
    fn catalog(self: &Arc<Self>) -> MvccCatalog {
        MvccCatalog::with_store(Arc::new(ClusterStore(Arc::clone(self))))
    }

    async fn change<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl Fn(&mut Transaction) -> Result<T, StorageError> + Send + 'static,
    ) -> Result<T, StorageError> {
        let catalog = self.catalog();
        tokio::task::spawn_blocking(move || Ok(catalog.transact(|tx| work(tx))?.0))
            .await
            .map_err(unavailable)?
    }

    pub(crate) async fn announce_first(self: &Arc<Self>) -> Result<(), StorageError> {
        let (own, all) = (self.own().clone(), self.shards());
        self.change(move |tx| {
            let record = NodeRecord::new(own.clone());
            tx.put(SPACE, &node_place(own.id), &record)?;
            for shard in all.all() {
                let place = Placement { nodes: vec![own.id] };
                tx.put(SPACE, &shard_place(shard), &place)?;
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn admit(self: &Arc<Self>, member: Member) -> Result<Reply, StorageError> {
        self.change(move |tx| {
            let place = node_place(member.id);
            let known = tx.get::<NodeRecord>(SPACE, &place)?;
            let mut record = known.unwrap_or_else(|| NodeRecord::new(member.clone()));
            record.member = member.clone();
            tx.put(SPACE, &place, &record)
        })
        .await?;
        Ok(Reply::Joined(self.founded().clone()))
    }

    pub(crate) async fn relocate(self: &Arc<Self>, member: Member) -> Result<(), StorageError> {
        self.change(move |tx| {
            let place = node_place(member.id);
            let mut record: NodeRecord = tx
                .get(SPACE, &place)?
                .ok_or_else(|| unavailable("that node was removed from the cluster"))?;
            if record.member != member {
                record.member = member.clone();
                tx.put(SPACE, &place, &record)?;
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn announce_settled(self: &Arc<Self>, epoch: u64) -> Result<(), StorageError> {
        let place = node_place(self.own().id);
        self.change(move |tx| {
            if let Some(mut own) = tx.get::<NodeRecord>(SPACE, &place)? {
                own.settled = epoch;
                tx.put(SPACE, &place, &own)?;
            }
            Ok(())
        })
        .await
    }

    pub(crate) async fn dismiss(
        self: &Arc<Self>,
        node: NodeId,
        lost: bool,
    ) -> Result<Reply, StorageError> {
        self.change(move |tx| {
            let all: Vec<(String, NodeRecord)> = tx.list(SPACE, NODES, None, usize::MAX)?;
            if all.iter().filter(|(_, record)| !record.leaving).count() < 2 {
                return Err(StorageError::Conflict("the last node can't leave".to_string()));
            }
            let place = node_place(node);
            let mut record: NodeRecord = tx
                .get(SPACE, &place)?
                .ok_or_else(|| unavailable(format!("there is no node {node}")))?;
            record.leaving = true;
            record.lost |= lost;
            tx.put(SPACE, &place, &record)
        })
        .await?;
        Ok(Reply::Done)
    }

    pub(crate) fn keep_tending(self: &Arc<Self>) {
        let own = Arc::clone(self);
        self.spawn(async move { own.tend_forever().await });
        let own = Arc::clone(self);
        self.spawn(async move { own.recover_forever().await });
        let own = Arc::clone(self);
        self.spawn(async move { own.arrange_forever().await });
    }

    async fn tend_forever(self: Arc<Self>) {
        let mut followers: HashMap<Shard, AbortHandle> = HashMap::new();
        let mut unwanted: HashMap<Shard, Instant> = HashMap::new();
        loop {
            tokio::time::sleep(TEND_EVERY).await;
            self.lent.sweep();
            let layout = match self.layout() {
                Ok(layout) => layout,
                Err(error) => {
                    tracing::debug!(%error, "could not read the layout");
                    continue;
                }
            };
            for shard in self.shards().all() {
                let place = layout.places.get(&shard);
                let wanted = shard == SHARED
                    || place.is_some_and(|place| place.nodes.contains(&self.own().id));
                let held = self.replica(shard);
                if let Some(replica) = held.as_ref().filter(|_| place.is_some()) {
                    replica.set_moving_away(!wanted);
                }
                if wanted {
                    unwanted.remove(&shard);
                    if held.is_none() {
                        followers.remove(&shard).inspect(|task| task.abort());
                        if let Err(error) = self.hold(shard).await {
                            tracing::error!(shard, %error, "could not open a shard");
                        }
                    }
                } else if held.is_some() && place.is_some() {
                    let since = *unwanted.entry(shard).or_insert_with(Instant::now);
                    if since.elapsed() > SURE_AFTER && self.is_dismissed_from(shard).await {
                        unwanted.remove(&shard);
                        if let Err(error) = self.let_go(shard).await {
                            tracing::error!(shard, %error, "could not close a shard");
                        }
                    }
                } else if held.is_none() && !followers.contains_key(&shard) {
                    let own = Arc::clone(&self);
                    let following = self.spawn(async move { own.follow(shard).await });
                    followers.insert(shard, following);
                }
            }
        }
    }

    async fn is_dismissed_from(self: &Arc<Self>, shard: Shard) -> bool {
        match self.ask_shard(shard, Ask::Shape(shard)).await {
            Ok((_, Reply::Shape(shape))) => {
                let id = self.own().id;
                !shape.voters.iter().chain(&shape.learners).any(|member| member.id == id)
            }
            _ => false,
        }
    }

    async fn recover_forever(self: Arc<Self>) {
        loop {
            tokio::time::sleep(RECOVER_EVERY).await;
            let forgotten =
                std::mem::take(&mut *self.forgotten.lock().unwrap_or_else(|e| e.into_inner()));
            for (shard, ids) in forgotten {
                drop(self.submit(shard, Command::Forget { ids }).await);
            }
            for replica in self.replicas().into_iter().filter(|replica| replica.leads()) {
                if let Err(error) = self.recover(&replica).await {
                    tracing::debug!(shard = replica.shard, %error, "recovery will try again");
                }
            }
        }
    }

    async fn recover(
        self: &Arc<Self>,
        replica: &Arc<crate::replica::Replica>,
    ) -> Result<(), StorageError> {
        let state = Arc::clone(&replica.state);
        let now = now_ns();
        let (held, decided) = tokio::task::spawn_blocking(move || -> Result<_, StorageError> {
            Ok((
                state.unfinished(now - LEFT_BEHIND_NS)?,
                state.old_decisions(now - DECISION_KEPT_NS)?,
            ))
        })
        .await
        .map_err(unavailable)??;
        for (id, decider) in held {
            let go = self.settle(id, decider).await?;
            self.submit(replica.shard, Command::Finish { id, go }).await?;
            tracing::info!(shard = replica.shard, go, "finished a change that was left behind");
        }
        let mut done = Vec::new();
        for (id, decision) in decided {
            self.finish(id, &decision.others, decision.committed.is_some()).await?;
            done.push(id);
        }
        if !done.is_empty() {
            self.submit(replica.shard, Command::Forget { ids: done }).await?;
        }
        Ok(())
    }

    async fn arrange_forever(self: Arc<Self>) {
        loop {
            tokio::time::sleep(TEND_EVERY).await;
            if !self.leads_shared() {
                continue;
            }
            if let Err(error) = self.arrange().await {
                tracing::debug!(%error, "arranging shards will be tried again");
            }
        }
    }

    async fn arrange(self: &Arc<Self>) -> Result<(), StorageError> {
        let layout = self.layout()?;
        let wanted = layout.wanted(self.shards(), self.copies());
        let news: Vec<(Shard, Placement)> = wanted
            .iter()
            .filter(|(shard, (place, _))| layout.places.get(shard) != Some(place))
            .map(|(shard, (place, _))| (*shard, place.clone()))
            .collect();
        if !news.is_empty() {
            self.change(move |tx| {
                for (shard, place) in &news {
                    tx.put(SPACE, &shard_place(*shard), place)?;
                }
                Ok(())
            })
            .await?;
        }
        let steps = wanted.into_iter().map(|(shard, (_, shape))| self.move_closer(shard, shape));
        let outcomes: Vec<bool> = stream::iter(steps).buffered(STEPS_AT_ONCE).collect().await;
        let has_moved = outcomes.into_iter().all(|is_there| is_there);
        if has_moved && (layout.is_settled() || self.keeps_no_objects()) {
            for (id, _) in layout.nodes.iter().filter(|(_, node)| node.leaving) {
                let place = node_place(*id);
                self.change(move |tx| tx.delete(SPACE, &place)).await?;
                tracing::info!(node = id, "a node has left");
            }
        }
        Ok(())
    }

    async fn move_closer(self: &Arc<Self>, shard: Shard, wanted: Shape) -> bool {
        let Ok((_, Reply::Shape(now))) = self.ask_shard(shard, Ask::Shape(shard)).await else {
            return false;
        };
        if now == wanted {
            return true;
        }
        let is_there = now.voters == wanted.voters && now.learners == wanted.learners;
        match self.ask_shard(shard, Ask::Reshape(shard, wanted)).await {
            Ok((_, Reply::Done)) => {}
            Ok((_, other)) => tracing::debug!(shard, ?other, "a shard could not move yet"),
            Err(error) => tracing::debug!(shard, %error, "a shard could not move yet"),
        }
        is_there
    }

}
