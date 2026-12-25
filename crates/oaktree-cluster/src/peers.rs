use crate::command::{NodeId, Oak};
use crate::link::{Lane, Links};
use crate::state::{Image, send_image};
use crate::threads::start_apart;
use crate::wire::{Ask, ImageFrame, Member, Reply};
use oaktree_storage::StorageError;
use oaktree_storage::placement::Shard;
use openraft::BasicNode;
use openraft::alias::{SnapshotOf, VoteOf};
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, TransferLeaderRequest,
    TransferLeaderResponse, VoteRequest, VoteResponse,
};
use std::io;
use std::sync::Arc;
use tokio::sync::mpsc;

const PARTS_WAITING: usize = 8;

pub struct Peers {
    pub links: Arc<Links>,
    pub shard: Shard,
}

pub struct Peer {
    links: Arc<Links>,
    shard: Shard,
    known: Member,
}

struct Trip<'a> {
    links: &'a Links,
    to: Member,
    has_arrived: bool,
}

impl Drop for Trip<'_> {
    fn drop(&mut self) {
        if !self.has_arrived {
            self.links.missed(&self.to);
        }
    }
}

impl RaftNetworkFactory<Oak> for Peers {
    type Network = Peer;

    async fn new_client(&mut self, id: NodeId, node: &BasicNode) -> Peer {
        Peer {
            links: Arc::clone(&self.links),
            shard: self.shard,
            known: Member {
                id,
                address: node.addr.clone(),
            },
        }
    }
}

fn unreachable(error: &(impl std::error::Error + 'static)) -> RPCError<Oak> {
    RPCError::Unreachable(Unreachable::new(error))
}

fn odd(reply: &Reply) -> RPCError<Oak> {
    unreachable(&io::Error::other(format!("unexpected answer: {reply:?}")))
}

impl Peer {
    fn set_out(&self) -> Trip<'_> {
        Trip {
            links: &self.links,
            to: self.links.find(&self.known),
            has_arrived: false,
        }
    }

    async fn ask(&self, ask: Ask, option: &RPCOption) -> Result<Reply, RPCError<Oak>> {
        let mut trip = self.set_out();
        let reply = self.links.ask(&trip.to, Lane::Quick, &ask, option.hard_ttl()).await;
        trip.has_arrived = reply.is_ok();
        reply.map_err(|error| unreachable(&error))
    }
}

pub fn read_image(
    image: Image,
    out: &mpsc::Sender<Result<ImageFrame, String>>,
) -> Result<(), StorageError> {
    let gone = |_| StorageError::Unavailable("the receiver went away".to_string());
    match image {
        Image::Live(transaction) => send_image(&transaction, &mut |part| {
            out.blocking_send(Ok(ImageFrame::Part(part))).map_err(gone)
        })?,
        Image::Stored(path) => {
            return Err(StorageError::Unavailable(format!(
                "{} is still being received",
                path.0.display()
            )));
        }
    }
    out.blocking_send(Ok(ImageFrame::End)).map_err(gone)
}

impl RaftNetworkV2<Oak> for Peer {
    type SnapshotData = Image;

    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<Oak>,
        option: RPCOption,
    ) -> Result<AppendResult<Oak>, RPCError<Oak>> {
        match self.ask(Ask::Append(self.shard, request), &option).await? {
            Reply::Append(appended) => Ok(appended.into()),
            other => Err(odd(&other)),
        }
    }

    async fn vote(
        &mut self,
        request: VoteRequest<Oak>,
        option: RPCOption,
    ) -> Result<VoteResponse<Oak>, RPCError<Oak>> {
        match self.ask(Ask::Vote(self.shard, request), &option).await? {
            Reply::Vote(vote) => Ok(vote),
            other => Err(odd(&other)),
        }
    }

    async fn pre_vote(
        &mut self,
        request: VoteRequest<Oak>,
        option: RPCOption,
    ) -> Result<VoteResponse<Oak>, RPCError<Oak>> {
        match self.ask(Ask::PreVote(self.shard, request), &option).await? {
            Reply::Vote(vote) => Ok(vote),
            other => Err(odd(&other)),
        }
    }

    async fn transfer_leader(
        &mut self,
        request: TransferLeaderRequest<Oak>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Oak>, RPCError<Oak>> {
        match self.ask(Ask::TakeOver(self.shard, request), &option).await? {
            Reply::TakeOver(response) => Ok(response),
            other => Err(odd(&other)),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Oak>,
        snapshot: SnapshotOf<Oak, Image>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        _: RPCOption,
    ) -> Result<SnapshotResponse<Oak>, StreamingError<Oak>> {
        let (out, frames) = mpsc::channel(PARTS_WAITING);
        let start = ImageFrame::Start(self.shard, vote, snapshot.meta);
        let image = snapshot.snapshot;
        start_apart(move || {
            if out.blocking_send(Ok(start)).is_err() {
                return;
            }
            if let Err(error) = read_image(image, &out) {
                drop(out.blocking_send(Err(error.to_string())));
            }
        })
        .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        let mut trip = self.set_out();
        let to = trip.to.clone();
        let sent = self.links.send_image(&to, frames);
        let reply = tokio::select! {
            closed = cancel => return Err(StreamingError::Closed(closed)),
            reply = sent => reply.map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?,
        };
        trip.has_arrived = true;
        match reply {
            Reply::Installed(response) => Ok(response),
            other => {
                let error = io::Error::other(format!("unexpected answer: {other:?}"));
                Err(StreamingError::Unreachable(Unreachable::new(&error)))
            }
        }
    }
}
