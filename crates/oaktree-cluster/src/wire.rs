use crate::command::{Answer, NodeId, Oak, Proposal};
use crate::placement::NodeRecord;
use crate::state::ImagePart;
use oaktree_core::RawCasWireFrame;
use oaktree_storage::placement::Shard;
use oaktree_crypto::ObjectId;
use oaktree_storage::{Guard, RecordPage, StorageError, Versioned};
use openraft::alias::{LogIdOf, SnapshotMetaOf, VoteOf};
use openraft::raft::{TransferLeaderRequest, TransferLeaderResponse};
use openraft::raft::{
    AppendEntriesRequest, AppendError, AppendResult, ConflictHint, SnapshotResponse, VoteRequest,
    VoteResponse,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const LARGEST_MESSAGE: usize = 256 << 20;
pub const LARGEST_HELPING: usize = 4 << 20;

pub fn size_of(page: &[(String, Versioned)]) -> usize {
    page.iter().map(|(key, record)| key.len() + record.bytes.len()).sum()
}

pub fn helpings(page: RecordPage) -> Vec<RecordPage> {
    let mut all = vec![RecordPage::new()];
    let mut size = 0;
    for record in page {
        let more = size_of(std::slice::from_ref(&record));
        if size > 0 && size + more > LARGEST_HELPING {
            all.push(RecordPage::new());
            size = 0;
        }
        size += more;
        if let Some(last) = all.last_mut() {
            last.push(record);
        }
    }
    all
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Appended(Result<Option<LogIdOf<Oak>>, Refused>);

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Refused {
    Conflict(LogIdOf<Oak>, Option<Vec<LogIdOf<Oak>>>),
    HigherVote(VoteOf<Oak>),
}

impl From<AppendResult<Oak>> for Appended {
    fn from(result: AppendResult<Oak>) -> Self {
        Self(result.map_err(|error| match error {
            AppendError::Conflict { log_id, hint } => {
                Refused::Conflict(log_id, hint.map(|hint| hint.log_ids))
            }
            AppendError::HigherVote(vote) => Refused::HigherVote(vote),
        }))
    }
}

impl From<Appended> for AppendResult<Oak> {
    fn from(appended: Appended) -> Self {
        appended.0.map_err(|refused| match refused {
            Refused::Conflict(log_id, hint) => AppendError::Conflict {
                log_id,
                hint: hint.map(ConflictHint::new),
            },
            Refused::HigherVote(vote) => AppendError::HigherVote(vote),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub id: NodeId,
    pub address: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Ask {
    Append(Shard, AppendEntriesRequest<Oak>),
    Vote(Shard, VoteRequest<Oak>),
    PreVote(Shard, VoteRequest<Oak>),
    TakeOver(Shard, TransferLeaderRequest<Oak>),
    Barrier(Shard),
    Applied(Shard),
    Submit(Shard, Proposal),
    Check(Shard, Vec<Guard>),
    Open(Shard),
    Read(u64, String),
    Scan(u64, String, Option<String>, usize),
    Close(u64),
    Follow(Shard, u64),
    Join(Member),
    Leave(NodeId, bool),
    Shape(Shard),
    Reshape(Shard, Shape),
    Have(Vec<ObjectId>),
    Keep(Vec<RawCasWireFrame>),
    Fetch(Vec<ObjectId>),
    Status,
    MayLead(Shard),
    Confirm(Shard, NodeId, VoteOf<Oak>),
    Moved(Member),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Founded {
    pub shards: u32,
    pub copies: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeldShard {
    pub shard: Shard,
    pub leader: Option<NodeId>,
    pub applied: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Status {
    pub own: NodeId,
    pub founded: Founded,
    pub nodes: Vec<NodeRecord>,
    pub epoch: u64,
    pub shards: Vec<HeldShard>,
    pub objects: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shape {
    pub voters: BTreeSet<Member>,
    pub learners: BTreeSet<Member>,
    pub leader: Option<NodeId>,
}

impl PartialOrd for Member {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Member {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.id, &self.address).cmp(&(other.id, &other.address))
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Reply {
    Append(Appended),
    Vote(VoteResponse<Oak>),
    TakeOver(TransferLeaderResponse<Oak>),
    Barrier(u64),
    Answer(Answer),
    Opened(u64, u64),
    Record(Option<Versioned>),
    Page(RecordPage),
    Revision(u64),
    Joined(Founded),
    Status(Status),
    Shape(Shape),
    Installed(SnapshotResponse<Oak>),
    Missing(Vec<ObjectId>),
    Frames(Vec<RawCasWireFrame>, Vec<ObjectId>),
    Done,
    Elsewhere(Option<Member>),
    Conflict(String),
    Failed(String),
    TooMuch,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ImageFrame {
    Start(Shard, VoteOf<Oak>, SnapshotMetaOf<Oak>),
    Part(ImagePart),
    End,
}

impl From<Result<Self, StorageError>> for Reply {
    fn from(result: Result<Self, StorageError>) -> Self {
        match result {
            Ok(reply) => reply,
            Err(StorageError::Conflict(subject)) => Self::Conflict(subject),
            Err(error) => Self::Failed(error.to_string()),
        }
    }
}
