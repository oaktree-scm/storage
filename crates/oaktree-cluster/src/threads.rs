use crate::replica::unavailable;
use oaktree_storage::StorageError;
use std::sync::LazyLock;
use tokio::runtime::{Builder, Runtime};
use tokio::task::JoinHandle;

static OWN: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
    Builder::new_multi_thread().worker_threads(1).thread_name("oak-shards").build()
});

pub fn start_apart<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<JoinHandle<T>, StorageError> {
    let own = OWN.as_ref().map_err(unavailable)?;
    Ok(own.spawn_blocking(work))
}

pub async fn apart<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, StorageError> {
    start_apart(work)?.await.map_err(unavailable)
}
