use oaktree_cluster::command::Oak;
use oaktree_cluster::log::{Logs, ShardLog};
use oaktree_cluster::machine::Machine;
use oaktree_cluster::state::ShardState;
use openraft::{ErrorSubject, ErrorVerb, StorageError};
use openraft::testing::log::{StoreBuilder, Suite};
use std::sync::Arc;
use tempfile::TempDir;

struct Builder;

impl StoreBuilder<Oak, ShardLog, Machine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, ShardLog, Machine), StorageError<Oak>> {
        let failed = |e: String| StorageError::from_io_error(ErrorSubject::Store, ErrorVerb::Read, std::io::Error::other(e));
        let dir = tempfile::tempdir().map_err(|e| failed(e.to_string()))?;
        let logs = Logs::open(&dir.path().join("log.redb")).map_err(|e| failed(e.to_string()))?;
        let log = logs.shard(3).map_err(|e| failed(e.to_string()))?;
        let state = ShardState::open(dir.path().join("3.redb")).map_err(|e| failed(e.to_string()))?;
        Ok((dir, log, Machine(Arc::new(state))))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_library_accepts_this_storage() -> Result<(), StorageError<Oak>> {
    Suite::test_all(Builder).await
}
