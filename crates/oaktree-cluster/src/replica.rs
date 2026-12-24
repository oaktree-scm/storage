use crate::command::{Answer, NodeId, Oak, Proposal};
use crate::link::{Lane, Links};
use crate::log::Logs;
use crate::machine::Machine;
use crate::peers::Peers;
use crate::state::ShardState;
use crate::turns::Turns;
use crate::wire::{Ask, Member, Reply, Shape};
use oaktree_storage::StorageError;
use oaktree_storage::placement::{SHARED, Shard};
use openraft::alias::VoteOf;
use openraft::async_runtime::{Instant as _, WatchReceiver};
use openraft::errors::{ClientWriteError, RaftError};
use openraft::vote::RaftLeaderId;
use openraft::{BasicNode, ChangeMembers, Config, Raft, ReadPolicy, ServerState, SnapshotPolicy};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const HEARTBEAT_MS: u64 = 150;
const ELECTION_MS: (u64, u64) = (600, 1200);
const SNAPSHOT_AFTER: u64 = 20_000;
const KEEP_LOGS: u64 = 5_000;
const TIME_FOR_BARRIER: Duration = Duration::from_secs(1);
const TIME_TO_APPLY: Duration = Duration::from_secs(5);
const ANSWERED_LATELY: Duration = Duration::from_millis(600);
const CLOSE_BEHIND: u64 = 256;

pub fn unavailable(reason: impl std::fmt::Display) -> StorageError {
    StorageError::Unavailable(reason.to_string())
}

pub struct Replica {
    pub shard: Shard,
    pub raft: Raft<Oak, Machine>,
    pub state: Arc<ShardState>,
    own: NodeId,
    links: Arc<Links>,
    leading: Arc<Turns<Result<u64, Option<Member>>>>,
    catching_up: Arc<Turns<Result<(), String>>>,
    fresh_as_of: Mutex<Option<Instant>>,
    shaping: tokio::sync::Mutex<()>,
    is_moving_away: AtomicBool,
}

fn settings() -> Result<Arc<Config>, StorageError> {
    let config = Config {
        cluster_name: "oak".to_string(),
        heartbeat_interval: HEARTBEAT_MS,
        election_timeout_min: ELECTION_MS.0,
        election_timeout_max: ELECTION_MS.1,
        max_in_snapshot_log_to_keep: KEEP_LOGS,
        purge_batch_size: 256,
        replication_lag_threshold: SNAPSHOT_AFTER,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(SNAPSHOT_AFTER),
        enable_pre_vote: Some(true),
        ..Config::default()
    };
    Ok(Arc::new(config.validate().map_err(unavailable)?))
}

pub fn member(id: NodeId, node: &BasicNode) -> Member {
    Member {
        id,
        address: node.addr.clone(),
    }
}

impl Replica {
    pub async fn open(
        shard: Shard,
        own: NodeId,
        path: PathBuf,
        logs: &Logs,
        links: Arc<Links>,
    ) -> Result<Arc<Self>, StorageError> {
        let state = tokio::task::spawn_blocking(move || ShardState::open(path))
            .await
            .map_err(unavailable)??;
        let state = Arc::new(state);
        let peers = Peers {
            links: Arc::clone(&links),
            shard,
        };
        let log = logs.shard(shard)?;
        let raft = Raft::new(own, settings()?, peers, log, Machine(Arc::clone(&state)))
            .await
            .map_err(unavailable)?;
        Ok(Arc::new(Self {
            shard,
            raft,
            state,
            own,
            links,
            leading: Arc::default(),
            catching_up: Arc::default(),
            fresh_as_of: Mutex::default(),
            shaping: tokio::sync::Mutex::default(),
            is_moving_away: AtomicBool::new(false),
        }))
    }

    pub async fn begin_alone(&self, address: &str) -> Result<(), StorageError> {
        if self.raft.is_initialized().await.map_err(unavailable)? {
            return Ok(());
        }
        let members = BTreeMap::from([(self.own, BasicNode::new(address))]);
        self.raft.initialize(members).await.map_err(unavailable)
    }

    pub fn leads(&self) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        metrics.running_state.is_ok() && metrics.state == ServerState::Leader
    }

    pub fn set_moving_away(&self, is_moving_away: bool) {
        self.is_moving_away.store(is_moving_away, Ordering::Release);
    }

    pub fn is_staying(&self) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let members = metrics.membership_config.membership();
        let keeps_copy = if self.shard == SHARED {
            members.get_node(&self.own).is_some()
        } else {
            members.voter_ids().any(|id| id == self.own)
        };
        keeps_copy && !self.is_moving_away.load(Ordering::Acquire)
    }

    pub fn leader(&self) -> Option<Member> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let leader = metrics.current_leader.filter(|_| metrics.running_state.is_ok())?;
        let membership = metrics.membership_config.membership();
        membership.get_node(&leader).map(|node| member(leader, node))
    }

    pub fn shape(&self) -> Shape {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let membership = metrics.membership_config.membership();
        let voters: BTreeSet<NodeId> = membership.voter_ids().collect();
        let (inside, outside): (Vec<_>, Vec<_>) = membership
            .nodes()
            .map(|(id, node)| member(*id, node))
            .partition(|member| voters.contains(&member.id));
        Shape {
            voters: inside.into_iter().collect(),
            learners: outside.into_iter().collect(),
            leader: metrics.current_leader,
        }
    }

    pub async fn submit(&self, proposal: Proposal) -> Result<Answer, Option<Member>> {
        match self.raft.client_write(proposal).await {
            Ok(response) => Ok(response.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(to))) => {
                Err(to.leader_id.zip(to.leader_node).map(|(id, node)| member(id, &node)))
            }
            Err(error) => {
                tracing::debug!(shard = self.shard, %error, "a proposal was not taken");
                Err(None)
            }
        }
    }

    pub async fn barrier_index(
        self: &Arc<Self>,
        since: Instant,
    ) -> Result<u64, Option<Member>> {
        if !self.leads() {
            return Err(self.leader());
        }
        let own = Arc::clone(self);
        let work = move || {
            let own = Arc::clone(&own);
            async move { own.confirm_leading().await }
        };
        self.leading.share(since, work).await.unwrap_or(Err(None))
    }

    async fn confirm_leading(&self) -> Result<u64, Option<Member>> {
        let barrier = self.raft.ensure_linearizable(ReadPolicy::ReadIndex);
        match tokio::time::timeout(TIME_FOR_BARRIER, barrier).await {
            Err(_) => Err(None),
            Ok(Ok(id)) => Ok(id.index()),
            Ok(Err(error)) => Err(error
                .forward_to_leader()
                .and_then(|to| to.leader_id.zip(to.leader_node.clone()))
                .map(|(id, node)| member(id, &node))),
        }
    }

    async fn followed_vote(&self) -> Option<VoteOf<Oak>> {
        let vote = self.raft.with_raft_state(|state| *state.vote_ref()).await.ok()?;
        vote.is_committed().then_some(vote)
    }

    pub async fn barrier_shared_with(&self, asker: NodeId, vote: VoteOf<Oak>) -> Option<u64> {
        let own = self.own;
        let look = self.raft.with_raft_state(move |state| {
            let leads = *state.vote_ref() == vote
                && vote.is_committed()
                && *vote.leader_id().node_id() == own
                && asker != own;
            let config = state.membership_state.effective().membership().get_joint_config().clone();
            let are_enough = !config.is_empty()
                && config.iter().all(|voters| {
                    let sure = [own, asker].iter().filter(|id| voters.contains(id)).count();
                    sure * 2 > voters.len()
                });
            state
                .cluster_committed()
                .filter(|last| last.leader_id == vote.leader_id().to_committed())
                .filter(|_| leads && are_enough)
                .map(|last| last.index)
        });
        look.await.ok().flatten()
    }

    async fn pass_barrier(self: &Arc<Self>, since: Instant) -> Result<(), String> {
        let mut leader = match self.barrier_index(since).await {
            Ok(_) => return Ok(()),
            Err(leader) => leader.or_else(|| self.leader()),
        };
        let mut vote = self.followed_vote().await;
        let mut last = format!("shard {} keeps changing its leader", self.shard);
        for _ in 0..3 {
            let Some(to) = leader.take().filter(|to| to.id != self.own) else {
                return Err(format!("shard {} has no leader right now", self.shard));
            };
            let to = self.links.find(&to);
            let ask = match vote.take() {
                Some(vote) => Ask::Confirm(self.shard, self.own, vote),
                None => Ask::Barrier(self.shard),
            };
            let reply = match self.links.ask(&to, Lane::Quick, &ask, TIME_FOR_BARRIER).await {
                Ok(reply) => reply,
                Err(error) if matches!(ask, Ask::Confirm(..)) => {
                    last = error.to_string();
                    leader = Some(to);
                    continue;
                }
                Err(error) => return Err(error.to_string()),
            };
            match reply {
                Reply::Barrier(index) => {
                    return self
                        .raft
                        .wait(Some(TIME_TO_APPLY))
                        .applied_index_at_least(Some(index), "a read")
                        .await
                        .map(|_| ())
                        .map_err(|e| e.to_string());
                }
                Reply::Elsewhere(hint) => leader = hint,
                other => return Err(format!("unexpected answer: {other:?}")),
            }
        }
        Err(last)
    }

    pub fn is_fresh(&self, since: Instant) -> bool {
        let fresh = self.fresh_as_of.lock().unwrap_or_else(|e| e.into_inner());
        fresh.is_some_and(|as_of| as_of >= since)
    }

    pub async fn catch_up(self: &Arc<Self>, since: Instant) -> Result<(), StorageError> {
        let own = Arc::clone(self);
        let work = move || {
            let own = Arc::clone(&own);
            async move {
                let began = Instant::now();
                own.pass_barrier(began).await?;
                let mut fresh = own.fresh_as_of.lock().unwrap_or_else(|e| e.into_inner());
                *fresh = (*fresh).max(Some(began));
                Ok(())
            }
        };
        let passed = self.catching_up.share(since, work).await;
        passed.unwrap_or_else(|| Err("a read was dropped".to_string())).map_err(unavailable)
    }

    fn keeps_up(&self, node: NodeId) -> bool {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        let answered = metrics.heartbeat.as_ref().and_then(|all| all.get(&node).copied().flatten());
        let stored = metrics.replication.as_ref().and_then(|all| all.get(&node).copied().flatten());
        let behind = metrics
            .last_log_index
            .unwrap_or(0)
            .saturating_sub(stored.map_or(0, |id| id.index));
        answered.is_some_and(|at| at.elapsed() < ANSWERED_LATELY) && behind <= CLOSE_BEHIND
    }

    pub async fn hand_over_to(&self, to: &Member) -> Result<bool, StorageError> {
        if !self.keeps_up(to.id) {
            return Ok(false);
        }
        let ask = Ask::MayLead(self.shard);
        let answer = self.links.ask(to, Lane::Quick, &ask, ANSWERED_LATELY).await;
        if !matches!(answer, Ok(Reply::Done)) {
            return Ok(false);
        }
        self.raft.trigger().transfer_leader(to.id).await.map_err(unavailable)?;
        Ok(true)
    }

    pub async fn hand_over(&self) -> Result<bool, StorageError> {
        for member in self.shape().voters.into_iter().filter(|member| member.id != self.own) {
            if self.hand_over_to(&member).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn change(&self, change: ChangeMembers<NodeId, BasicNode>) -> Result<(), StorageError> {
        self.raft.change_membership(change, true).await.map_err(unavailable).map(|_| ())
    }

    pub async fn reshape(&self, wanted: &Shape) -> Result<(), StorageError> {
        let _only = self
            .shaping
            .try_lock()
            .map_err(|_| StorageError::Conflict("it is already being moved".to_string()))?;
        let now = self.shape();
        let known: BTreeMap<NodeId, &Member> =
            now.voters.iter().chain(&now.learners).map(|member| (member.id, member)).collect();
        let stay: BTreeMap<NodeId, &Member> =
            wanted.voters.iter().chain(&wanted.learners).map(|member| (member.id, member)).collect();
        for member in stay.values().filter(|member| !known.contains_key(&member.id)) {
            self.raft
                .add_learner(member.id, BasicNode::new(&member.address), false)
                .await
                .map_err(unavailable)?;
        }
        let moved: BTreeMap<NodeId, BasicNode> = stay
            .values()
            .filter(|member| known.get(&member.id).is_some_and(|held| held != *member))
            .map(|member| (member.id, BasicNode::new(&member.address)))
            .collect();
        if !moved.is_empty() {
            self.change(ChangeMembers::SetNodes(moved)).await?;
        }
        let voters: BTreeSet<NodeId> = wanted.voters.iter().map(|member| member.id).collect();
        let current: BTreeSet<NodeId> = now.voters.iter().map(|member| member.id).collect();
        if voters != current {
            let are_ready = voters.iter().all(|id| *id == self.own || self.keeps_up(*id));
            if are_ready && !voters.is_empty() {
                self.change(ChangeMembers::ReplaceAllVoters(voters.clone())).await?;
            }
        }
        let leaving: BTreeSet<NodeId> = self
            .shape()
            .learners
            .iter()
            .map(|member| member.id)
            .filter(|id| !stay.contains_key(id))
            .collect();
        if !leaving.is_empty() {
            self.change(ChangeMembers::RemoveNodes(leaving)).await?;
        }
        if let Some(leader) = wanted.leader
            && self.leads()
            && leader != self.own
            && let Some(leader) = self.shape().voters.iter().find(|member| member.id == leader)
        {
            self.hand_over_to(leader).await?;
        }
        Ok(())
    }

}
