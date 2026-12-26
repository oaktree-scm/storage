use crate::command::NodeId;
use crate::link::Lane;
use crate::node::Cluster;
use crate::placement::Layout;
use crate::replica::unavailable;
use crate::threads::apart;
use crate::wire::{Ask, Member, Reply};
use futures_util::future::join_all;
use oaktree_core::RawCasWireFrame;
use oaktree_crypto::ObjectId;
use oaktree_storage::{Copies, ObjectSource, Past, SegmentCas, StorageError};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const KEPT_FOR: Duration = Duration::from_secs(600);
const MOST_REMEMBERED: usize = 1 << 20;
const TIME_TO_LIST: Duration = Duration::from_secs(3);
const TIME_TO_MOVE: Duration = Duration::from_secs(20);
const AVOID_FOR: Duration = Duration::from_secs(5);
const SEND_AT_ONCE: usize = 8 << 20;
const NOT_WORTH_ASKING: usize = 64 << 10;
const CHECK_AT_ONCE: usize = 4096;
const TIDY_AFTER: Duration = Duration::from_secs(10);
const CHECK_EVERY: Duration = Duration::from_secs(24 * 3600);

pub type Found = tokio::sync::mpsc::Sender<Vec<RawCasWireFrame>>;

#[derive(Default)]
pub struct Lately {
    young: HashSet<ObjectId>,
    old: HashSet<ObjectId>,
    turned: Option<Instant>,
}

impl Lately {
    pub fn add(&mut self, ids: impl IntoIterator<Item = ObjectId>) {
        let is_due = self.turned.is_none_or(|at| at.elapsed() > KEPT_FOR);
        if is_due || self.young.len() > MOST_REMEMBERED {
            self.old = if is_due && self.turned.is_some_and(|at| at.elapsed() > KEPT_FOR * 2) {
                HashSet::new()
            } else {
                std::mem::take(&mut self.young)
            };
            self.young.clear();
            self.turned = Some(Instant::now());
        }
        self.young.extend(ids);
    }

    pub fn has(&self, id: &ObjectId) -> bool {
        let Some(age) = self.turned.map(|at| at.elapsed()) else {
            return false;
        };
        age < KEPT_FOR * 2 && self.young.contains(id) || age < KEPT_FOR && self.old.contains(id)
    }
}

#[derive(Default)]
struct Avoided(Mutex<HashMap<NodeId, Instant>>);

impl Avoided {
    fn add(&self, node: NodeId) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).insert(node, Instant::now());
    }

    fn has(&self, node: NodeId) -> bool {
        let held = self.0.lock().unwrap_or_else(|e| e.into_inner());
        held.get(&node).is_some_and(|since| since.elapsed() < AVOID_FOR)
    }
}

pub struct PeerBlobs {
    cluster: Arc<Cluster>,
    lately: Mutex<Lately>,
    avoided: Avoided,
    is_untidy: AtomicBool,
}

fn parts(frames: Vec<RawCasWireFrame>) -> Vec<Vec<RawCasWireFrame>> {
    let mut all = Vec::new();
    let (mut part, mut size) = (Vec::new(), 0);
    for frame in frames {
        size += frame.payload.len();
        part.push(frame);
        if size >= SEND_AT_ONCE {
            all.push(std::mem::take(&mut part));
            size = 0;
        }
    }
    if !part.is_empty() {
        all.push(part);
    }
    all
}

pub fn pass_along(
    find: impl FnOnce(Found) -> Result<(), StorageError> + Send,
    keep: &mut dyn FnMut(&[RawCasWireFrame]) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let (out, mut frames) = tokio::sync::mpsc::channel(4);
    std::thread::scope(|scope| {
        let finding = scope.spawn(move || find(out));
        let mut kept = Ok(());
        while let Some(part) = frames.blocking_recv() {
            kept = keep(&part);
            if kept.is_err() {
                break;
            }
        }
        drop(frames);
        let found = finding.join().map_err(|_| unavailable("fetching crashed"))?;
        kept.and(found)
    })
}

impl PeerBlobs {
    pub fn install(cluster: &Arc<Cluster>, cas: &Arc<SegmentCas>) -> Arc<Self> {
        let blobs = Arc::new(Self {
            cluster: Arc::clone(cluster),
            lately: Mutex::default(),
            avoided: Avoided::default(),
            is_untidy: AtomicBool::new(false),
        });
        cas.copy_to(Arc::clone(&blobs) as Arc<dyn Copies>);
        cas.upstream().install(Arc::clone(&blobs) as Arc<dyn ObjectSource>);
        cluster.offer_blobs(Arc::clone(cas));
        let own = Arc::clone(&blobs);
        cluster.spawn(async move { own.repair_forever().await });
        blobs
    }

    fn lately(&self) -> std::sync::MutexGuard<'_, Lately> {
        self.lately.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn own(&self) -> NodeId {
        self.cluster.own().id
    }

    async fn ask(
        &self,
        member: &Member,
        lane: Lane,
        ask: Ask,
        limit: Duration,
    ) -> Result<Reply, StorageError> {
        match self.cluster.links().ask(&self.cluster.links().find(member), lane, &ask, limit).await {
            Ok(Reply::Failed(reason)) => Err(unavailable(reason)),
            Ok(reply) => Ok(reply),
            Err(error) => {
                self.avoided.add(member.id);
                Err(unavailable(error))
            }
        }
    }

    async fn give(
        &self,
        member: &Member,
        ids: &[ObjectId],
        size: usize,
        load: impl Fn(&[ObjectId]) -> Result<Vec<RawCasWireFrame>, StorageError>,
    ) -> Result<(), StorageError> {
        let missing = if size < NOT_WORTH_ASKING {
            ids.to_vec()
        } else {
            match self.ask(member, Lane::Quick, Ask::Have(ids.to_vec()), TIME_TO_LIST).await? {
                Reply::Missing(missing) => missing,
                other => return Err(unavailable(format!("unexpected answer: {other:?}"))),
            }
        };
        for part in parts(load(&missing)?) {
            match self.ask(member, Lane::Bulk, Ask::Keep(part), TIME_TO_MOVE).await? {
                Reply::Done => {}
                other => return Err(unavailable(format!("unexpected answer: {other:?}"))),
            }
        }
        Ok(())
    }

    async fn held_elsewhere(&self, layout: &Layout, mut ids: Vec<ObjectId>) -> Vec<ObjectId> {
        let copies = self.cluster.copies();
        let mut unsure = HashSet::new();
        for part in ids.chunks(CHECK_AT_ONCE) {
            let mut holders: BTreeMap<NodeId, (Member, Vec<ObjectId>)> = BTreeMap::new();
            for id in part {
                for member in layout.holders(id).into_iter().take(copies) {
                    holders.entry(member.id).or_insert((member, Vec::new())).1.push(*id);
                }
            }
            let answers = holders.into_values().map(|(member, ids)| async move {
                match self.ask(&member, Lane::Quick, Ask::Have(ids.clone()), TIME_TO_LIST).await {
                    Ok(Reply::Missing(missing)) => missing,
                    _ => ids,
                }
            });
            unsure.extend(join_all(answers).await.into_iter().flatten());
        }
        ids.retain(|id| !unsure.contains(id));
        ids
    }

    async fn spread(&self, frames: &[RawCasWireFrame]) -> Result<(), StorageError> {
        let layout = self.cluster.layout()?;
        let known: HashMap<ObjectId, &RawCasWireFrame> =
            frames.iter().map(|frame| (frame.id, frame)).collect();
        let copies = self.cluster.copies();
        let mut waiting: HashMap<ObjectId, (Vec<Member>, usize)> = HashMap::new();
        for id in known.keys() {
            let mut holders = layout.holders(id);
            holders.sort_by_key(|member| self.avoided.has(member.id));
            let is_own = holders.iter().take(copies).any(|member| member.id == self.own());
            waiting.insert(*id, (holders, usize::from(is_own)));
        }
        if layout.staying().any(|member| self.avoided.has(member.id)) {
            self.is_untidy.store(true, Ordering::Relaxed);
        }
        let all = layout.staying().count().min(copies);
        let enough = if all < 3 { all } else { all / 2 + 1 };
        let mut last = "there are too few nodes".to_string();
        let load = |ids: &[ObjectId]| -> Result<Vec<RawCasWireFrame>, StorageError> {
            Ok(ids.iter().filter_map(|id| known.get(id).map(|frame| (*frame).clone())).collect())
        };
        let (mut from, mut to) = (0, copies);
        while waiting.values().any(|(_, held)| *held < enough) {
            let mut targets: BTreeMap<NodeId, (Member, Vec<ObjectId>, usize)> = BTreeMap::new();
            for (id, (holders, held)) in &waiting {
                if from > 0 && *held >= enough {
                    continue;
                }
                let ranks = holders.iter().skip(from).take(to - from);
                for member in ranks.filter(|member| member.id != self.own()) {
                    let target =
                        targets.entry(member.id).or_insert((member.clone(), Vec::new(), 0));
                    target.1.push(*id);
                    target.2 += known.get(id).map_or(0, |frame| frame.payload.len());
                }
            }
            if targets.is_empty() {
                return Err(unavailable(format!("could not store enough copies: {last}")));
            }
            let gifts = targets.values().map(|(member, ids, size)| async move {
                (ids, self.give(member, ids, *size, load).await)
            });
            for (ids, outcome) in join_all(gifts).await {
                match outcome {
                    Ok(()) => {
                        for id in ids {
                            if let Some((_, held)) = waiting.get_mut(id) {
                                *held += 1;
                            }
                        }
                    }
                    Err(error) => {
                        self.is_untidy.store(true, Ordering::Relaxed);
                        last = error.to_string();
                    }
                }
            }
            (from, to) = (to, to + 1);
        }
        self.lately().add(known.into_keys());
        Ok(())
    }

    async fn find(
        &self,
        wanted: &[ObjectId],
        out: &Found,
    ) -> Result<(), StorageError> {
        let layout = self.cluster.layout()?;
        let mut places: HashMap<ObjectId, Vec<Member>> = HashMap::new();
        for id in wanted {
            let mut holders = layout.holders(id);
            holders.extend(layout.leaving().cloned());
            holders.retain(|member| member.id != self.own());
            holders.sort_by_key(|member| self.avoided.has(member.id));
            holders.reverse();
            places.insert(*id, holders);
        }
        let mut trouble = None;
        while !places.is_empty() {
            let mut asks: BTreeMap<NodeId, (Member, Vec<ObjectId>)> = BTreeMap::new();
            for (id, holders) in &mut places {
                let Some(member) = holders.pop() else {
                    return Err(match trouble {
                        Some(reason) => unavailable(reason),
                        None => StorageError::NotFound(*id),
                    });
                };
                asks.entry(member.id).or_insert((member, Vec::new())).1.push(*id);
            }
            let fetches = asks.into_values().map(|(member, ids)| self.take(member, ids, out));
            for (found, error) in join_all(fetches).await {
                for id in found {
                    places.remove(&id);
                }
                trouble = error.map(|error| error.to_string()).or(trouble);
            }
        }
        Ok(())
    }

    async fn take(
        &self,
        member: Member,
        mut ids: Vec<ObjectId>,
        out: &Found,
    ) -> (Vec<ObjectId>, Option<StorageError>) {
        let mut found = Vec::new();
        while !ids.is_empty() {
            let fetched = self.ask(&member, Lane::Bulk, Ask::Fetch(ids.clone()), TIME_TO_MOVE).await;
            let (frames, missing) = match fetched {
                Ok(Reply::Frames(frames, missing)) => (frames, missing),
                Ok(other) => {
                    return (found, Some(unavailable(format!("unexpected answer: {other:?}"))));
                }
                Err(error) => return (found, Some(error)),
            };
            let got: HashSet<ObjectId> = frames.iter().map(|frame| frame.id).collect();
            if got.is_empty() && missing.is_empty() {
                return (found, Some(unavailable("a node sent nothing")));
            }
            ids.retain(|id| !got.contains(id) && !missing.contains(id));
            found.extend(got);
            if out.send(frames).await.is_err() {
                return (found, None);
            }
        }
        (found, None)
    }

    async fn repair_forever(self: Arc<Self>) {
        let mut done_for = None;
        let mut done_at = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let is_untidy = self.is_untidy.load(Ordering::Relaxed);
            if done_at.elapsed() > if is_untidy { TIDY_AFTER } else { CHECK_EVERY } {
                done_for = None;
            }
            let Ok(layout) = self.cluster.layout() else {
                continue;
            };
            let epoch = layout.epoch();
            let is_told = layout.nodes.get(&self.own()).is_some_and(|own| own.settled == epoch);
            if done_for == Some(epoch) && is_told {
                continue;
            }
            if done_for != Some(epoch) {
                self.is_untidy.store(false, Ordering::Relaxed);
                if let Err(error) = self.repair(&layout).await {
                    tracing::debug!(%error, "copying objects to their nodes will be retried");
                    self.is_untidy.store(true, Ordering::Relaxed);
                    continue;
                }
                done_for = Some(epoch);
                done_at = Instant::now();
            }
            if let Err(error) = self.cluster.announce_settled(epoch).await {
                tracing::debug!(%error, "could not say that every object is in place");
            }
        }
    }

    pub async fn repair(&self, layout: &Layout) -> Result<(), StorageError> {
        let Some(cas) = self.cluster.blobs() else {
            return Ok(());
        };
        let own = Arc::clone(&cas);
        let ids = apart(move || own.ids()).await?;
        let copies = self.cluster.copies();
        let load = |ids: &[ObjectId]| -> Result<Vec<RawCasWireFrame>, StorageError> {
            let mut frames = Vec::with_capacity(ids.len());
            for id in ids {
                match cas.frame_here(id) {
                    Ok(frame) => frames.push(frame),
                    Err(error) => tracing::warn!(%id, %error, "could not copy an object"),
                }
            }
            Ok(frames)
        };
        for part in ids.chunks(CHECK_AT_ONCE) {
            let mut targets: BTreeMap<NodeId, (Member, Vec<ObjectId>)> = BTreeMap::new();
            for id in part {
                for member in layout.holders(id).into_iter().take(copies) {
                    if member.id != self.own() {
                        targets.entry(member.id).or_insert((member, Vec::new())).1.push(*id);
                    }
                }
            }
            let gifts =
                targets.values().map(|(member, ids)| self.give(member, ids, usize::MAX, load));
            join_all(gifts).await.into_iter().collect::<Result<Vec<()>, _>>()?;
        }
        Ok(())
    }
}

impl Copies for PeerBlobs {
    fn keep(&self, frames: &[RawCasWireFrame]) -> Result<(), StorageError> {
        self.cluster.wait_here(self.spread(frames))
    }

    fn kept_lately(&self, id: &ObjectId) -> bool {
        self.lately().has(id)
    }

    fn spares(&self, held: &[ObjectId]) -> Result<Vec<ObjectId>, StorageError> {
        let layout = self.cluster.layout()?;
        if !layout.is_settled() {
            return Ok(Vec::new());
        }
        let copies = self.cluster.copies();
        let is_spare = |id: &&ObjectId| !layout.is_holder(self.own(), id, copies);
        let spare: Vec<ObjectId> = held.iter().filter(is_spare).copied().collect();
        self.cluster.wait_here(async { Ok(self.held_elsewhere(&layout, spare).await) })
    }
}

impl ObjectSource for PeerBlobs {
    fn fetch(
        &self,
        wanted: &[ObjectId],
        keep: &mut dyn FnMut(&[RawCasWireFrame]) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let find = |out: Found| {
            self.cluster.wait_here(async move { self.find(wanted, &out).await })
        };
        pass_along(find, keep)
    }

    fn past(&self, _: &ObjectId, _: usize) -> Result<Option<Past>, StorageError> {
        Ok(None)
    }

    fn is_peer(&self) -> bool {
        true
    }
}

pub fn answer_blobs(cas: &SegmentCas, ask: Ask) -> Result<Reply, StorageError> {
    match ask {
        Ask::Have(ids) => {
            let missing = ids.into_iter().filter(|id| !cas.is_wanted_here(id)).collect();
            Ok(Reply::Missing(missing))
        }
        Ask::Keep(frames) => {
            cas.receive(&frames)?;
            Ok(Reply::Done)
        }
        Ask::Fetch(ids) => {
            let (mut frames, mut missing, mut size) = (Vec::new(), Vec::new(), 0);
            for id in ids {
                if size >= SEND_AT_ONCE {
                    break;
                }
                match cas.frame_here(&id) {
                    Ok(frame) => {
                        size += frame.payload.len();
                        frames.push(frame);
                    }
                    Err(_) => missing.push(id),
                }
            }
            Ok(Reply::Frames(frames, missing))
        }
        other => Err(unavailable(format!("not a question about objects: {other:?}"))),
    }
}
