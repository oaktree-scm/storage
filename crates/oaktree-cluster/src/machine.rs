use crate::command::Oak;
use crate::state::{Image, ShardState};
use crate::threads::apart;
use futures_util::{Stream, StreamExt};
use oaktree_storage::StorageError;
use openraft::OptionalSend;
use openraft::alias::{LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf};
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use std::io;
use std::sync::Arc;

const APPLY_AT_ONCE: usize = 512;

#[derive(Clone)]
pub struct Machine(pub Arc<ShardState>);

impl Machine {
    async fn work<T: Send + 'static>(
        &self,
        work: impl FnOnce(&ShardState) -> Result<T, StorageError> + Send + 'static,
    ) -> io::Result<T> {
        let state = Arc::clone(&self.0);
        apart(move || work(&state)).await.flatten().map_err(io::Error::other)
    }

    async fn image(&self) -> io::Result<Option<SnapshotOf<Oak, Image>>> {
        let found = self.work(ShardState::image).await?;
        Ok(found.map(|(meta, snapshot)| Snapshot { meta, snapshot }))
    }
}

impl RaftSnapshotBuilder<Oak> for Machine {
    type SnapshotData = Image;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Oak, Image>> {
        let (meta, snapshot) = self
            .work(ShardState::lasting_image)
            .await?
            .ok_or_else(|| io::Error::other("nothing has been applied yet"))?;
        Ok(Snapshot { meta, snapshot })
    }
}

impl RaftStateMachine<Oak> for Machine {
    type SnapshotData = Image;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<Oak>>, StoredMembershipOf<Oak>)> {
        self.work(ShardState::applied).await
    }

    async fn apply<S>(&mut self, entries: S) -> io::Result<()>
    where
        S: Stream<Item = Result<EntryResponder<Oak>, io::Error>> + Unpin + OptionalSend,
    {
        let mut chunks = entries.ready_chunks(APPLY_AT_ONCE);
        while let Some(chunk) = chunks.next().await {
            let (mut entries, mut waiting) = (Vec::new(), Vec::new());
            for item in chunk {
                let (entry, responder) = item?;
                entries.push(entry);
                waiting.push(responder);
            }
            let answers = self.work(move |state| state.apply(&entries)).await?;
            for (responder, answer) in waiting.into_iter().zip(answers) {
                if let Some(responder) = responder {
                    responder.send(answer);
                }
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Oak>,
        snapshot: Image,
    ) -> io::Result<()> {
        let meta = meta.clone();
        self.work(move |state| state.install(&meta, snapshot)).await
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Oak, Image>>> {
        self.image().await
    }
}
