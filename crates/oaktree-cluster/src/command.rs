use crate::wire::size_of;
use oaktree_storage::placement::Shard;
use oaktree_storage::{Commit, Committed, StorageError, Versioned};
use openraft::BasicNode;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::Arc;

pub type NodeId = u64;
pub type TxId = u128;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Command {
    Commit {
        id: TxId,
        commit: Commit,
        seen: Option<u64>,
    },
    Prepare {
        id: TxId,
        decider: Shard,
        part: Commit,
        at_ns: i64,
    },
    Decide {
        id: TxId,
        part: Commit,
        others: Vec<Shard>,
        at_ns: i64,
        seen: Option<u64>,
    },
    Settle {
        id: TxId,
        at_ns: i64,
    },
    Finish {
        id: TxId,
        go: bool,
    },
    Forget {
        ids: Vec<TxId>,
    },
    Load {
        records: Vec<(String, Versioned)>,
        revision: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Answer {
    Done,
    Committed(Committed),
    Conflict(String),
    Decided(Option<Committed>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Proposal(pub Arc<Command>);

impl Proposal {
    pub fn size(&self) -> usize {
        match self.0.as_ref() {
            Command::Commit { commit: part, .. }
            | Command::Prepare { part, .. }
            | Command::Decide { part, .. } => part.size(),
            Command::Load { records, .. } => size_of(records),
            Command::Settle { .. } | Command::Finish { .. } | Command::Forget { .. } => 0,
        }
    }
}

impl From<Command> for Proposal {
    fn from(command: Command) -> Self {
        Self(Arc::new(command))
    }
}

impl fmt::Display for Proposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (name, id) = match self.0.as_ref() {
            Command::Commit { id, .. } => ("commit", *id),
            Command::Prepare { id, .. } => ("prepare", *id),
            Command::Decide { id, .. } => ("decide", *id),
            Command::Settle { id, .. } => ("settle", *id),
            Command::Finish { id, .. } => ("finish", *id),
            Command::Forget { ids } => ("forget", ids.len() as TxId),
            Command::Load { records, .. } => ("load", records.len() as TxId),
        };
        write!(f, "{name} {id:x}")
    }
}

impl fmt::Display for Answer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

openraft::declare_raft_types!(
    pub Oak:
        D = Proposal,
        R = Answer,
        NodeId = NodeId,
        Node = BasicNode,
);

pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, StorageError> {
    postcard::to_stdvec(value).map_err(|e| StorageError::Database(e.to_string()))
}

pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, StorageError> {
    postcard::from_bytes(bytes).map_err(|e| StorageError::Database(e.to_string()))
}
