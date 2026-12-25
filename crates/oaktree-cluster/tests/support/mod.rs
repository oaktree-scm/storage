use oaktree_cluster::command::NodeId;
use oaktree_cluster::link::{Lane, Links};
use oaktree_cluster::wire::{Ask, Reply};
use oaktree_cluster::{Cluster, ClusterConfig, ClusterStore, Operator, PeerBlobs};
use oaktree_crypto::{LinkKey, RootKey};
use oaktree_storage::{MvccCatalog, SegmentCas, SegmentCasConfig};
use oaktree_storage::placement::SHARED;
use std::collections::HashSet;
use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

pub mod history;

pub type Tested<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

static NEXT: AtomicU16 = AtomicU16::new(0);

type Cuts = HashSet<(usize, usize)>;

pub struct Node {
    pub cluster: Option<Arc<Cluster>>,
    pub cas: Option<Arc<SegmentCas>>,
    config: ClusterConfig,
    _dir: TempDir,
}

pub struct Net {
    pub nodes: Vec<Node>,
    cuts: watch::Sender<Cuts>,
    pace: Arc<AtomicU64>,
    network: u8,
    pub key: LinkKey,
    pub shards: u32,
}

fn ip(network: u8, node: usize) -> IpAddr {
    IpAddr::V4(Ipv4Addr::new(127, network, 0, u8::try_from(node + 2).unwrap_or(250)))
}

async fn copy(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut cuts: watch::Receiver<Cuts>,
    pace: Arc<AtomicU64>,
    way: (usize, usize),
) {
    let mut part = vec![0; 64 * 1024];
    let mut free_at = tokio::time::Instant::now();
    while let Ok(size @ 1..) = from.read(&mut part).await {
        if let Some(micros) = (size as u64 * 1_000_000).checked_div(pace.load(Ordering::Relaxed)) {
            free_at = free_at.max(tokio::time::Instant::now()) + Duration::from_micros(micros);
            tokio::time::sleep_until(free_at).await;
        }
        if cuts.wait_for(|cuts| !cuts.contains(&way)).await.is_err()
            || to.write_all(&part[..size]).await.is_err()
        {
            return;
        }
    }
}

async fn relay(
    listener: TcpListener,
    network: u8,
    to: usize,
    target: SocketAddr,
    cuts: watch::Receiver<Cuts>,
    pace: Arc<AtomicU64>,
) {
    while let Ok((left, from)) = listener.accept().await {
        let IpAddr::V4(from) = from.ip() else { continue };
        let [_, from_network, _, last] = from.octets();
        let way = (usize::from(last.saturating_sub(2)), to);
        if from_network != network {
            continue;
        }
        let (mut cuts, pace) = (cuts.clone(), Arc::clone(&pace));
        tokio::spawn(async move {
            drop(cuts.wait_for(|cuts| !cuts.contains(&way)).await.map(|_| ()));
            if let Ok(right) = TcpStream::connect(target).await {
                drop(left.set_nodelay(true).and_then(|()| right.set_nodelay(true)));
                let ((read, write), (inner_read, inner_write)) =
                    (left.into_split(), right.into_split());
                tokio::select! {
                    () = copy(read, inner_write, cuts.clone(), Arc::clone(&pace), way) => {}
                    () = copy(inner_read, write, cuts, pace, way) => {}
                }
            }
        });
    }
}

impl Net {
    pub async fn start(count: usize, shards: u32) -> Tested<Self> {
        let process = std::process::id() % 200;
        let turn = NEXT.fetch_add(1, Ordering::Relaxed);
        let network = u8::try_from(20 + (process + u32::from(turn)) % 200)?;
        let mut net = Self {
            nodes: Vec::new(),
            cuts: watch::channel(Cuts::new()).0,
            pace: Arc::default(),
            network,
            key: LinkKey::derive(&RootKey::generate()?),
            shards,
        };
        for _ in 0..count {
            net.add().await?;
        }
        Ok(net)
    }

    async fn place(&self, at: usize) -> Tested<(SocketAddr, String)> {
        let own = ip(self.network, at);
        let held = TcpListener::bind((own, 0)).await?;
        let listen = held.local_addr()?;
        drop(held);
        let door = TcpListener::bind((own, 0)).await?;
        let address = door.local_addr()?.to_string();
        let (cuts, pace) = (self.cuts.subscribe(), Arc::clone(&self.pace));
        tokio::spawn(relay(door, self.network, at, listen, cuts, pace));
        Ok((listen, address))
    }

    pub async fn wake_in_the_place_of(&mut self, at: usize, other: usize) -> Tested {
        let config = &self.nodes[other].config;
        let (listen, address) = (config.listen, config.address.clone());
        let config = &mut self.nodes[at].config;
        (config.listen, config.address) = (listen, address);
        self.wake(at).await
    }

    pub fn heal_after(&self, time: Duration) {
        let cuts = self.cuts.clone();
        tokio::spawn(async move {
            tokio::time::sleep(time).await;
            cuts.send_replace(Cuts::new());
        });
    }

    pub fn listens_at(&self, at: usize) -> SocketAddr {
        self.nodes[at].config.listen
    }

    pub async fn ask(&self, at: usize, ask: Ask) -> Tested<Reply> {
        let links = Links::new(0, None, self.key.clone())?;
        let address = self.listens_at(at).to_string();
        Ok(links.ask(address.as_str(), Lane::Quick, &ask, Duration::from_secs(5)).await?)
    }

    pub async fn wake_elsewhere(&mut self, at: usize) -> Tested {
        let (listen, address) = self.place(at).await?;
        let config = &mut self.nodes[at].config;
        (config.listen, config.address) = (listen, address);
        self.wake(at).await
    }

    pub async fn add(&mut self) -> Tested<usize> {
        let at = self.nodes.len();
        let (listen, address) = self.place(at).await?;
        let dir = tempfile::tempdir()?;
        let config = ClusterConfig {
            dir: dir.path().to_path_buf(),
            listen,
            address,
            join: self.nodes.iter().map(|node| node.config.address.clone()).collect(),
            shards: self.shards,
            copies: 3,
        };
        self.nodes.push(Node {
            cluster: None,
            cas: None,
            config,
            _dir: dir,
        });
        self.wake(at).await?;
        Ok(at)
    }

    pub async fn wake(&mut self, at: usize) -> Tested {
        let key = self.key.clone();
        let config = self.nodes[at].config.clone();
        let objects = config.dir.join("objects");
        let cas = Arc::new(SegmentCas::open(objects, SegmentCasConfig::default())?);
        let cluster = Cluster::start(config, key).await?;
        PeerBlobs::install(&cluster, &cas);
        self.nodes[at].cluster = Some(cluster);
        self.nodes[at].cas = Some(cas);
        Ok(())
    }

    pub fn half_done(&self, at: usize) -> Tested<usize> {
        let files = std::fs::read_dir(self.nodes[at].config.dir.join("shards"))?;
        let is_incoming = |path: std::path::PathBuf| path.extension().is_some_and(|kind| kind == "incoming");
        Ok(files.flatten().filter(|file| is_incoming(file.path())).count())
    }

    pub fn cas(&self, at: usize) -> Tested<Arc<SegmentCas>> {
        self.nodes[at].cas.clone().ok_or_else(|| "that node is stopped".into())
    }

    pub async fn stop(&mut self, at: usize) {
        self.nodes[at].cas = None;
        if let Some(cluster) = self.nodes[at].cluster.take() {
            cluster.stop().await;
        }
    }

    pub fn node(&self, at: usize) -> Tested<Arc<Cluster>> {
        self.nodes[at].cluster.clone().ok_or_else(|| "that node is stopped".into())
    }

    pub fn catalog(&self, at: usize) -> Tested<Arc<MvccCatalog>> {
        Ok(Arc::new(MvccCatalog::with_store(Arc::new(ClusterStore(self.node(at)?)))))
    }

    pub async fn remove(&self, node: NodeId, lost: bool, through: usize) -> Tested {
        let address = self.nodes[through].config.listen.to_string();
        Ok(Operator::new(address, self.key.clone())?.remove(node, lost).await?)
    }

    pub fn cut_off(&self, alone: &[usize]) {
        let all = 0..self.nodes.len();
        self.cuts.send_modify(|cuts| {
            for from in all.clone() {
                for to in all.clone() {
                    if from != to && alone.contains(&from) != alone.contains(&to) {
                        cuts.insert((from, to));
                    }
                }
            }
        });
    }

    pub fn cut_between(&self, from: usize, to: usize, both_ways: bool) {
        self.cuts.send_modify(|cuts| {
            cuts.insert((from, to));
            if both_ways {
                cuts.insert((to, from));
            }
        });
    }

    pub fn slow_down_to(&self, bytes_a_second: u64) {
        self.pace.store(bytes_a_second, Ordering::Relaxed);
    }

    pub fn heal(&self) {
        self.cuts.send_replace(Cuts::new());
    }

    pub fn leader(&self, shard: u32) -> Option<usize> {
        self.nodes.iter().position(|node| {
            let replica = node.cluster.as_ref().and_then(|own| own.replica(shard));
            replica.is_some_and(|replica| replica.leads())
        })
    }

    pub async fn settle(&self) -> Tested {
        let copies = 3.min(self.nodes.iter().filter(|node| node.cluster.is_some()).count());
        eventually("every shard to have its copies", || {
            (SHARED..=self.shards).all(|shard| {
                self.leader(shard).is_some_and(|leader| {
                    let own = self.nodes[leader].cluster.as_ref();
                    let shape = own.and_then(|own| own.replica(shard)).map(|held| held.shape());
                    shape.is_some_and(|shape| shape.voters.len() == copies)
                })
            })
        })
        .await
    }
}

pub async fn eventually(what: &str, mut is_so: impl FnMut() -> bool) -> Tested {
    let deadline = Instant::now() + Duration::from_secs(40);
    while !is_so() {
        if Instant::now() > deadline {
            return Err(format!("waited too long for {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

pub async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Tested<T> {
    Ok(tokio::task::spawn_blocking(work).await?)
}

