use crate::command::{Command, NodeId};
use crate::link::{Lane, Links};
use crate::node::Cluster;
use crate::replica::unavailable;
use crate::wire::{Ask, Reply, Status, helpings};
use oaktree_crypto::LinkKey;
use oaktree_storage::placement::Shard;
use oaktree_storage::{MetaStore, RecordPage, StorageError};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const TIME_TO_ANSWER: Duration = Duration::from_secs(20);
const NOBODY: NodeId = 0;
const RECORDS_AT_ONCE: usize = 500;

pub struct Operator {
    links: Links,
    address: String,
}

impl Operator {
    pub fn new(address: String, key: LinkKey) -> Result<Self, StorageError> {
        let links = Links::new(NOBODY, None, key).map_err(unavailable)?;
        Ok(Self { links, address })
    }

    async fn ask(&self, address: &str, ask: &Ask) -> Result<Reply, StorageError> {
        match self.links.ask(address, Lane::Quick, ask, TIME_TO_ANSWER).await {
            Ok(Reply::Failed(reason)) => Err(unavailable(reason)),
            Ok(Reply::Conflict(reason)) => Err(StorageError::Conflict(reason)),
            Ok(reply) => Ok(reply),
            Err(error) => Err(unavailable(error)),
        }
    }

    pub async fn status_of(&self, address: &str) -> Result<Status, StorageError> {
        match self.ask(address, &Ask::Status).await? {
            Reply::Status(status) => Ok(status),
            other => Err(unavailable(format!("unexpected answer: {other:?}"))),
        }
    }

    pub async fn status(&self) -> Result<Status, StorageError> {
        self.status_of(&self.address).await
    }

    pub async fn remove(&self, node: NodeId, lost: bool) -> Result<(), StorageError> {
        match self.ask(&self.address, &Ask::Leave(node, lost)).await? {
            Reply::Done => Ok(()),
            other => Err(unavailable(format!("unexpected answer: {other:?}"))),
        }
    }
}

impl Cluster {
    pub async fn load(self: &Arc<Self>, from: Arc<dyn MetaStore>) -> Result<usize, StorageError> {
        let mut after: Option<String> = None;
        let mut loaded = 0;
        loop {
            let (source, start) = (Arc::clone(&from), after.clone());
            let (page, revision) = tokio::task::spawn_blocking(move || -> Result<_, StorageError> {
                let view = source.snapshot()?;
                Ok((view.scan("", start.as_deref(), RECORDS_AT_ONCE)?, view.revision_for("")?))
            })
            .await
            .map_err(unavailable)??;
            let is_last = page.len() < RECORDS_AT_ONCE;
            after = page.last().map(|(key, _)| key.clone());
            loaded += page.len();
            let mut parts: BTreeMap<Shard, RecordPage> = BTreeMap::new();
            for (key, record) in page {
                parts.entry(self.shards().of_key(&key)).or_default().push((key, record));
            }
            if is_last {
                for shard in self.shards().all() {
                    parts.entry(shard).or_default();
                }
            }
            for (shard, records) in parts {
                for records in helpings(records) {
                    self.submit(shard, Command::Load { records, revision }).await?;
                }
            }
            if is_last {
                return Ok(loaded);
            }
        }
    }
}
