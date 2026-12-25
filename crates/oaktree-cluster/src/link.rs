use crate::command::{NodeId, decode, encode};
use crate::wire::{Ask, ImageFrame, LARGEST_MESSAGE, Member, Reply};
use bytes::{Bytes, BytesMut};
use futures_util::stream::unfold;
use http::{Method, Request, Response, StatusCode};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Body, Frame, Incoming};
use hyper::client::conn::http2::{self, SendRequest};
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use oaktree_client::first_to_answer;
use oaktree_crypto::{
    LinkEnd, LinkKey, constant_time_eq, link_client_config, link_server_config,
};
use std::collections::HashMap;
use std::convert::Infallible;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex as Held};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::{Mutex, Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::{TlsAcceptor, TlsConnector};

const TIME_TO_CONNECT: Duration = Duration::from_secs(3);
const TIME_FOR_IMAGE: Duration = Duration::from_secs(3600);
const PING_EVERY: Duration = Duration::from_secs(2);
const PING_ANSWER: Duration = Duration::from_secs(3);
const PING_ANSWER_BEHIND_DATA: Duration = Duration::from_secs(15);
const IMAGES_AT_ONCE: usize = 4;
const LARGE: usize = 256 << 10;
const SLOWEST_BYTES_A_MS: u64 = 1 << 10;
const WINDOW: u32 = 8 << 20;
const STREAMS: u32 = 4096;
const ASK: &str = "/ask";
const IMAGE: &str = "/image";

pub type Failure = Box<dyn std::error::Error + Send + Sync>;
type Outgoing = BoxBody<Bytes, io::Error>;

#[derive(Debug, Clone, thiserror::Error)]
#[error("node at {address} did not answer: {reason}")]
pub struct LinkError {
    address: String,
    reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lane {
    Quick,
    Bulk,
}

#[derive(Debug, Clone, Copy)]
pub struct Whom<'a> {
    address: &'a str,
    id: Option<NodeId>,
}

impl<'a> From<&'a str> for Whom<'a> {
    fn from(address: &'a str) -> Self {
        Self { address, id: None }
    }
}

impl<'a> From<&'a Member> for Whom<'a> {
    fn from(member: &'a Member) -> Self {
        Self {
            address: &member.address,
            id: Some(member.id),
        }
    }
}

struct News {
    address: String,
    is_trusted: bool,
}

#[derive(Default)]
struct Line {
    sender: Option<(SendRequest<Outgoing>, NodeId)>,
    failed: Option<(Instant, String)>,
}

type Slot = Arc<Mutex<Line>>;

pub struct Links {
    own: NodeId,
    from: Option<IpAddr>,
    key: LinkKey,
    tls: TlsConnector,
    slots: Held<HashMap<(String, Lane), Slot>>,
    images: Semaphore,
    news: Held<HashMap<NodeId, News>>,
}

pub fn time_to_carry(bytes: usize) -> Duration {
    Duration::from_millis(bytes as u64 / SLOWEST_BYTES_A_MS)
}

async fn dial(from: Option<IpAddr>, to: SocketAddr) -> io::Result<TcpStream> {
    let socket = if to.is_ipv4() { TcpSocket::new_v4() } else { TcpSocket::new_v6() }?;
    if let Some(from) = from.filter(|from| from.is_ipv4() == to.is_ipv4()) {
        socket.bind(SocketAddr::new(from, 0))?;
    }
    socket.connect(to).await
}

async fn show_proof(
    stream: &mut (impl AsyncWrite + Unpin),
    node: NodeId,
    proof: [u8; 32],
) -> io::Result<()> {
    stream.write_all(&node.to_le_bytes()).await?;
    stream.write_all(&proof).await?;
    stream.flush().await
}

async fn see_proof(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<(NodeId, [u8; 32])> {
    let (mut node, mut proof) = ([0u8; 8], [0u8; 32]);
    stream.read_exact(&mut node).await?;
    stream.read_exact(&mut proof).await?;
    Ok((u64::from_le_bytes(node), proof))
}

fn whole(bytes: Vec<u8>) -> Outgoing {
    Full::new(Bytes::from(bytes)).map_err(|never| match never {}).boxed()
}

async fn read_whole<B>(body: B) -> Result<Vec<u8>, Failure>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    let mut body = body;
    let mut all = Vec::new();
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame?.into_data() {
            if all.len() + data.len() > LARGEST_MESSAGE {
                return Err("the message is too large".into());
            }
            all.extend_from_slice(&data);
        }
    }
    Ok(all)
}

impl Links {
    pub fn new(
        own: NodeId,
        from: Option<IpAddr>,
        key: LinkKey,
    ) -> Result<Self, oaktree_crypto::CryptoError> {
        Ok(Self {
            own,
            from,
            key,
            tls: TlsConnector::from(link_client_config()?),
            slots: Held::default(),
            images: Semaphore::new(IMAGES_AT_ONCE),
            news: Held::default(),
        })
    }

    pub fn hear_of(&self, member: Member) {
        let news = News {
            address: member.address,
            is_trusted: true,
        };
        self.news.lock().unwrap_or_else(|e| e.into_inner()).insert(member.id, news);
    }

    pub fn find(&self, member: &Member) -> Member {
        let news = self.news.lock().unwrap_or_else(|e| e.into_inner());
        let heard = news.get(&member.id).filter(|news| news.is_trusted);
        Member {
            id: member.id,
            address: heard.map_or_else(|| member.address.clone(), |news| news.address.clone()),
        }
    }

    pub fn missed(&self, member: &Member) {
        let mut news = self.news.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(heard) = news.get_mut(&member.id) {
            heard.is_trusted = heard.address != member.address;
        }
    }

    async fn connect(
        &self,
        address: &str,
        lane: Lane,
    ) -> Result<(SendRequest<Outgoing>, NodeId), Failure> {
        let found = tokio::net::lookup_host(address).await?.collect();
        let tcp = first_to_answer(found, |to| dial(self.from, to))
            .await
            .map_err(|error| error.map_or_else(|| "no address".to_string(), |e| e.to_string()))?;
        tcp.set_nodelay(true)?;
        let name = ServerName::try_from("cluster.invalid")?;
        let mut stream = self.tls.connect(name, tcp).await?;
        let own = self.key.proof(stream.get_ref().1, LinkEnd::Dialer, self.own)?;
        show_proof(&mut stream, self.own, own).await?;
        let (node, theirs) = see_proof(&mut stream).await?;
        let wanted = self.key.proof(stream.get_ref().1, LinkEnd::Answerer, node)?;
        if !constant_time_eq(&theirs, &wanted) {
            return Err("it does not hold this cluster's key".into());
        }
        let (sender, connection) = http2::Builder::new(TokioExecutor::new())
            .timer(TokioTimer::new())
            .initial_stream_window_size(WINDOW)
            .initial_connection_window_size(WINDOW * 4)
            .keep_alive_interval(PING_EVERY)
            .keep_alive_timeout(match lane {
                Lane::Quick => PING_ANSWER,
                Lane::Bulk => PING_ANSWER_BEHIND_DATA,
            })
            .keep_alive_while_idle(true)
            .handshake(TokioIo::new(stream))
            .await?;
        tokio::spawn(connection);
        Ok((sender, node))
    }

    fn slot(&self, address: &str, lane: Lane) -> Slot {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(slots.entry((address.to_string(), lane)).or_default())
    }

    async fn open(&self, whom: Whom<'_>, lane: Lane) -> Result<SendRequest<Outgoing>, Failure> {
        let (sender, node) = self.open_any(whom.address, lane).await?;
        if whom.id.is_some_and(|wanted| wanted != node) {
            return Err(format!("node {node} is there now").into());
        }
        Ok(sender)
    }

    async fn open_any(
        &self,
        address: &str,
        lane: Lane,
    ) -> Result<(SendRequest<Outgoing>, NodeId), Failure> {
        let slot = self.slot(address, lane);
        let asked = Instant::now();
        let mut line = slot.lock().await;
        if let Some(sender) = line.sender.as_ref().filter(|(sender, _)| !sender.is_closed()) {
            return Ok(sender.clone());
        }
        if let Some((_, reason)) = line.failed.as_ref().filter(|(at, _)| *at > asked) {
            return Err(reason.clone().into());
        }
        line.sender = None;
        let connected = match timeout(TIME_TO_CONNECT, self.connect(address, lane)).await {
            Ok(connected) => connected,
            Err(_) => Err("it took too long to connect".into()),
        };
        match connected {
            Ok(sender) => {
                line.sender = Some(sender.clone());
                Ok(sender)
            }
            Err(error) => {
                line.failed = Some((Instant::now(), error.to_string()));
                Err(error)
            }
        }
    }

    async fn send(
        &self,
        whom: Whom<'_>,
        lane: Lane,
        path: &str,
        body: Outgoing,
    ) -> Result<Reply, Failure> {
        let mut sender = self.open(whom, lane).await?;
        let request = Request::builder()
            .method(Method::POST)
            .uri(format!("https://cluster.invalid{path}"))
            .body(body)?;
        let answer = sender.send_request(request).await?;
        if answer.status() != StatusCode::OK {
            return Err(format!("it answered {}", answer.status()).into());
        }
        Ok(decode(&read_whole(answer.into_body()).await?)?)
    }

    pub async fn ask(
        &self,
        whom: impl Into<Whom<'_>>,
        lane: Lane,
        ask: &Ask,
        limit: Duration,
    ) -> Result<Reply, LinkError> {
        let whom = whom.into();
        let failed = |reason: String| LinkError {
            address: whom.address.to_string(),
            reason,
        };
        let raw = encode(ask).map_err(|e| failed(e.to_string()))?;
        let lane = if raw.len() > LARGE { Lane::Bulk } else { lane };
        timeout(limit + time_to_carry(raw.len()), self.send(whom, lane, ASK, whole(raw)))
            .await
            .map_err(|_| failed("it took too long".to_string()))?
            .map_err(|e| failed(e.to_string()))
    }

    pub async fn send_image(
        &self,
        to: &Member,
        frames: mpsc::Receiver<Result<ImageFrame, String>>,
    ) -> Result<Reply, LinkError> {
        let failed = |reason: String| LinkError {
            address: to.address.clone(),
            reason,
        };
        let _turn = self.images.acquire().await.map_err(|e| failed(e.to_string()))?;
        let parts = unfold(frames, |mut frames| async move {
            let frame = frames.recv().await?;
            let part = frame.map_err(io::Error::other).and_then(|frame| {
                let raw = encode(&frame).map_err(io::Error::other)?;
                let size = u32::try_from(raw.len()).map_err(io::Error::other)?;
                let mut out = BytesMut::with_capacity(raw.len() + 4);
                out.extend_from_slice(&size.to_le_bytes());
                out.extend_from_slice(&raw);
                Ok(Frame::data(out.freeze()))
            });
            Some((part, frames))
        });
        let body = BodyExt::boxed(StreamBody::new(parts));
        timeout(TIME_FOR_IMAGE, self.send(to.into(), Lane::Bulk, IMAGE, body))
            .await
            .map_err(|_| failed("it took too long".to_string()))?
            .map_err(|e| failed(e.to_string()))
    }
}

pub struct ImageReader {
    body: Incoming,
    held: BytesMut,
}

impl ImageReader {
    pub async fn next(&mut self) -> Result<ImageFrame, Failure> {
        loop {
            if let Some(size) = self.held.first_chunk::<4>() {
                let size = u32::from_le_bytes(*size) as usize;
                if size > LARGEST_MESSAGE {
                    return Err("a part of the image is too large".into());
                }
                if self.held.len() >= 4 + size {
                    let part = self.held.split_to(4 + size);
                    return Ok(decode(&part[4..])?);
                }
            }
            let frame = self.body.frame().await.ok_or("the image ended early")??;
            if let Ok(data) = frame.into_data() {
                self.held.extend_from_slice(&data);
            }
        }
    }
}

pub trait Answerer: Send + Sync + 'static {
    fn answer(self: Arc<Self>, ask: Ask) -> impl Future<Output = Reply> + Send;
    fn receive(self: Arc<Self>, image: ImageReader) -> impl Future<Output = Reply> + Send;
}

async fn handle(
    answerer: Arc<impl Answerer>,
    request: Request<Incoming>,
) -> Result<Response<Outgoing>, Failure> {
    let reply = match request.uri().path() {
        ASK => {
            let ask = decode(&read_whole(request.into_body()).await?)?;
            answerer.answer(ask).await
        }
        IMAGE => {
            let reader = ImageReader {
                body: request.into_body(),
                held: BytesMut::new(),
            };
            answerer.receive(reader).await
        }
        _ => return Err("there is no such request".into()),
    };
    Ok(Response::new(whole(encode(&reply)?)))
}

async fn converse(
    own: NodeId,
    key: LinkKey,
    tls: TlsAcceptor,
    tcp: TcpStream,
    answerer: Arc<impl Answerer>,
) -> Result<(), Failure> {
    tcp.set_nodelay(true)?;
    let greet = async {
        let mut stream = tls.accept(tcp).await?;
        let proof = key.proof(stream.get_ref().1, LinkEnd::Answerer, own)?;
        let (node, theirs) = see_proof(&mut stream).await?;
        let wanted = key.proof(stream.get_ref().1, LinkEnd::Dialer, node)?;
        if !constant_time_eq(&theirs, &wanted) {
            return Err::<_, Failure>("a caller does not hold this cluster's key".into());
        }
        show_proof(&mut stream, own, proof).await?;
        Ok(stream)
    };
    let stream = timeout(TIME_TO_CONNECT, greet).await.map_err(|_| "a caller was too slow")??;
    let service = service_fn(move |request| {
        let answerer = Arc::clone(&answerer);
        async move {
            Ok::<_, Infallible>(handle(answerer, request).await.unwrap_or_else(|error| {
                tracing::warn!(%error, "could not understand another node");
                let mut refused = Response::new(whole(Vec::new()));
                *refused.status_mut() = StatusCode::BAD_REQUEST;
                refused
            }))
        }
    });
    hyper::server::conn::http2::Builder::new(TokioExecutor::new())
        .timer(TokioTimer::new())
        .max_concurrent_streams(STREAMS)
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(WINDOW * 4)
        .keep_alive_interval(PING_EVERY)
        .keep_alive_timeout(PING_ANSWER_BEHIND_DATA)
        .serve_connection(TokioIo::new(stream), service)
        .await?;
    Ok(())
}

pub async fn serve(
    listener: TcpListener,
    own: NodeId,
    key: LinkKey,
    answerer: Arc<impl Answerer>,
    mut stopping: watch::Receiver<bool>,
) -> Result<(), Failure> {
    let tls = TlsAcceptor::from(link_server_config()?);
    let mut open = JoinSet::new();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = stopping.wait_for(|stop| *stop) => return Ok(()),
            Some(_) = open.join_next() => continue,
        };
        match accepted {
            Ok((tcp, from)) => {
                let (key, tls, answerer) = (key.clone(), tls.clone(), Arc::clone(&answerer));
                open.spawn(async move {
                    if let Err(error) = converse(own, key, tls, tcp, answerer).await {
                        tracing::debug!(%from, %error, "a cluster link closed");
                    }
                });
            }
            Err(error) => {
                tracing::warn!(%error, "could not accept a cluster link");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}
