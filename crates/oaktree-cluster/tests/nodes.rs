mod support;

use oaktree_cluster::link::{Lane, Links};
use oaktree_cluster::state::{Image, send_image};
use oaktree_cluster::wire::{Ask, Member, Reply};
use oaktree_crypto::{
    LinkEnd, LinkKey, ObjectId, RootKey, link_client_config, link_server_config,
};
use oaktree_storage::placement::SHARED;
use oaktree_storage::{MvccCatalog, StorageError, Transaction};
use openraft::async_runtime::WatchReceiver;
use std::collections::{BTreeMap, BTreeSet};
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};
use support::history::{Done, check};
use support::{Net, Tested, blocking, eventually};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::{TlsAcceptor, TlsConnector};

fn trace() {
    drop(
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init(),
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn one_node_keeps_what_it_is_told() -> Tested {
    trace();
    let mut net = Net::start(1, 4).await?;
    let catalog = net.catalog(0)?;
    blocking(move || -> Result<(), StorageError> {
        catalog.transact(|tx| -> Result<(), StorageError> {
            tx.put("sys.names", "one", &1)?;
            tx.put("repo.things", "a/x", &2)?;
            tx.put("repo.things", "b/x", &3)
        })?;
        Ok(())
    })
    .await??;
    net.stop(0).await;
    net.wake(0).await?;
    let catalog = net.catalog(0)?;
    let found = blocking(move || {
        catalog.look(|tx| -> Result<_, StorageError> {
            let one: Option<i32> = tx.get("sys.names", "one")?;
            let all: Vec<(String, i32)> = tx.list("repo.things", "", None, 10)?;
            Ok((one, all))
        })
    })
    .await??;
    assert_eq!(found, (Some(1), vec![("a/x".to_string(), 2), ("b/x".to_string(), 3)]));
    Ok(())
}

async fn shake_hands(
    stream: &mut (impl AsyncRead + AsyncWrite + Unpin),
    node: u64,
    proof: [u8; 32],
) -> Tested<bool> {
    stream.write_all(&[&node.to_le_bytes()[..], &proof].concat()).await?;
    stream.flush().await?;
    let mut answer = [0; 40];
    Ok(stream.read_exact(&mut answer).await.is_ok())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_talks_only_to_who_holds_the_key_of_its_cluster() -> Tested {
    let net = Net::start(1, 1).await?;
    let stranger = LinkKey::derive(&RootKey::generate()?);
    let cases = [
        (&net.key, LinkEnd::Dialer, 7, true),
        (&net.key, LinkEnd::Dialer, 8, false),
        (&net.key, LinkEnd::Answerer, 7, false),
        (&stranger, LinkEnd::Dialer, 7, false),
    ];
    let name = ServerName::try_from("cluster.invalid")?;
    for (number, (key, end, node, is_let_in)) in cases.into_iter().enumerate() {
        let tcp = TcpStream::connect(net.listens_at(0)).await?;
        let connector = TlsConnector::from(link_client_config()?);
        let mut stream = connector.connect(name.clone(), tcp).await?;
        let proof = key.proof(stream.get_ref().1, end, node)?;
        assert_eq!(shake_hands(&mut stream, 7, proof).await?, is_let_in, "case {number}");
    }

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    let acceptor = TlsAcceptor::from(link_server_config()?);
    let impostor = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await?;
        let mut stream = acceptor.accept(tcp).await?;
        let mut shown = [0; 40];
        stream.read_exact(&mut shown).await?;
        stream.write_all(&shown).await?;
        stream.flush().await?;
        Ok::<_, std::io::Error>(stream.read(&mut shown).await.unwrap_or(0))
    });
    let links = Links::new(7, None, net.key.clone())?;
    let limit = Duration::from_secs(5);
    let refused = links.ask(address.as_str(), Lane::Quick, &Ask::Barrier(0), limit).await;
    let refused = refused.err().ok_or("it trusted an impostor")?.to_string();
    assert!(refused.contains("does not hold this cluster's key"), "{refused}");
    assert_eq!(impostor.await??, 0, "it said something to an impostor");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_agree() -> Tested {
    trace();
    let net = Net::start(3, 4).await?;
    net.settle().await?;
    for writer in 0..3u32 {
        let catalog = net.catalog(writer as usize)?;
        blocking(move || {
            catalog.transact(|tx| -> Result<(), StorageError> {
                tx.put("sys.names", &format!("n{writer}"), &writer)?;
                tx.put("repo.things", &format!("r{writer}/x"), &writer)
            })
        })
        .await??;
        for reader in 0..3 {
            let catalog = net.catalog(reader)?;
            let found = blocking(move || {
                catalog.look(|tx| -> Result<_, StorageError> {
                    let name: Option<u32> = tx.get("sys.names", &format!("n{writer}"))?;
                    let thing: Option<u32> = tx.get("repo.things", &format!("r{writer}/x"))?;
                    Ok((name, thing))
                })
            })
            .await??;
            assert_eq!(found, (Some(writer), Some(writer)), "node {reader} after {writer}");
        }
    }
    Ok(())
}

const KEYS: [(&str, &str); 8] = [
    ("sys.lists", "a"),
    ("sys.lists", "b"),
    ("repo.lists", "one/a"),
    ("repo.lists", "one/b"),
    ("repo.lists", "two/a"),
    ("repo.lists", "three/a"),
    ("repo.lists", "four/a"),
    ("repo.lists", "five/a"),
];

fn change(
    catalog: &MvccCatalog,
    id: u32,
    picks: &[usize],
    adds: usize,
) -> (Done, Result<(), StorageError>) {
    let mut done = Done {
        id,
        began: Instant::now(),
        ended: None,
        saw: BTreeMap::new(),
        added_to: BTreeSet::new(),
    };
    let mut work = |tx: &mut Transaction| -> Result<(), StorageError> {
        done.saw.clear();
        done.added_to.clear();
        for (at, pick) in picks.iter().enumerate() {
            let (space, key) = KEYS[*pick];
            let mut list: Vec<u32> = tx.get(space, key)?.unwrap_or_default();
            done.saw.insert(key.to_string(), list.clone());
            if at < adds {
                list.push(id);
                done.added_to.insert(key.to_string());
                tx.put(space, key, &list)?;
            }
        }
        Ok(())
    };
    let outcome = if adds == 0 {
        catalog.look(&mut work)
    } else {
        catalog.transact(&mut work).map(|_| ())
    };
    if outcome.is_ok() {
        done.ended = Some(Instant::now());
    }
    (done, outcome)
}

fn keep_changing(
    catalogs: &watch::Receiver<Vec<Option<Arc<MvccCatalog>>>>,
    seed: u64,
    next: &AtomicU32,
    until: Instant,
) -> Vec<Done> {
    let mut dice = Dice(seed);
    let mut all = Vec::new();
    while Instant::now() < until {
        let node = dice.below(catalogs.borrow().len());
        let Some(catalog) = catalogs.borrow()[node].clone() else {
            continue;
        };
        let mut picks: Vec<usize> = (0..3).map(|_| dice.below(KEYS.len())).collect();
        picks.sort_unstable();
        picks.dedup();
        let turn = dice.below(picks.len());
        picks.rotate_left(turn);
        let adds = dice.below(3).min(picks.len());
        if adds == 0 {
            picks.truncate(1);
        }
        let (done, outcome) = change(&catalog, next.fetch_add(1, Ordering::Relaxed), &picks, adds);
        let is_certain_failure = matches!(outcome, Err(StorageError::Conflict(_)));
        if outcome.is_ok() || !is_certain_failure {
            all.push(done);
        }
    }
    all
}

struct Dice(u64);

impl Dice {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit.max(1) as u64) as usize
    }
}

async fn make_trouble(
    net: &mut Net,
    catalogs: &watch::Sender<Vec<Option<Arc<MvccCatalog>>>>,
    until: Instant,
    dice: &mut Dice,
) -> Tested<usize> {
    let mut troubles = 0;
    while Instant::now() + Duration::from_secs(8) < until {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        let victim = match net.leader(u32::try_from(dice.below(4))?) {
            Some(leader) if dice.below(2) == 0 => leader,
            _ => dice.below(net.nodes.len()),
        };
        troubles += 1;
        let kind = dice.below(3);
        if kind < 2 {
            let other = (victim + 1 + dice.below(net.nodes.len() - 1)) % net.nodes.len();
            match kind {
                0 => net.cut_off(&[victim]),
                _ => net.cut_between(victim, other, dice.below(2) == 0),
            }
            tokio::time::sleep(Duration::from_millis(2500)).await;
            net.heal();
        } else {
            catalogs.send_modify(|all| all[victim] = None);
            net.stop(victim).await;
            tokio::time::sleep(Duration::from_millis(1500)).await;
            net.wake(victim).await?;
            let catalog = net.catalog(victim)?;
            catalogs.send_modify(|all| all[victim] = Some(catalog));
        }
    }
    Ok(troubles)
}

async fn torture(nodes: usize, seconds: u64, with_trouble: bool) -> Tested {
    trace();
    let mut net = Net::start(nodes, 3).await?;
    net.settle().await?;
    let seed = u64::from(std::process::id()) * 7919 + 1;
    eprintln!("seed {seed}");
    let until = Instant::now() + Duration::from_secs(seconds);
    let all: Vec<_> = (0..nodes).map(|at| net.catalog(at).ok()).collect();
    let catalogs = watch::channel(all).0;
    let next = Arc::new(AtomicU32::new(1));
    let workers: Vec<_> = (0..12u64)
        .map(|own| {
            let (catalogs, next) = (catalogs.subscribe(), Arc::clone(&next));
            let seed = (seed + own + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            tokio::task::spawn_blocking(move || keep_changing(&catalogs, seed, &next, until))
        })
        .collect();
    let troubles = if with_trouble {
        make_trouble(&mut net, &catalogs, until, &mut Dice(seed)).await?
    } else {
        0
    };
    let mut all = Vec::new();
    for worker in workers {
        all.extend(worker.await?);
    }
    net.settle().await?;
    let mut pictures = Vec::new();
    for at in 0..nodes {
        let catalog = net.catalog(at)?;
        let lists = blocking(move || {
            catalog.look(|tx| -> Result<_, StorageError> {
                let mut lists = BTreeMap::new();
                for (space, key) in KEYS {
                    let list: Vec<u32> = tx.get(space, key)?.unwrap_or_default();
                    lists.insert(key.to_string(), list);
                }
                Ok(lists)
            })
        })
        .await??;
        pictures.push(lists);
    }
    assert!(pictures.windows(2).all(|pair| pair[0] == pair[1]), "nodes disagree");
    let unsure = all.iter().filter(|done| done.ended.is_none()).count();
    let count = blocking(move || check(&all, &pictures[0], &["a", "b"])).await??;
    eprintln!("{count} changes in order, {unsure} unsure, {troubles} troubles");
    assert!(count > 200, "too little happened: {count}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_on_many_shards_have_one_order() -> Tested {
    torture(3, 10, false).await
}

#[tokio::test(flavor = "multi_thread")]
async fn trouble_loses_and_reorders_nothing() -> Tested {
    torture(3, 40, true).await
}

#[tokio::test(flavor = "multi_thread")]
async fn five_nodes_survive_trouble() -> Tested {
    torture(5, 40, true).await
}

async fn longest_wait(net: &mut Net, is_stopped: bool) -> Tested<Duration> {
    net.settle().await?;
    let lost = net.leader(SHARED).ok_or("no leader")?;
    let writers: Vec<_> = (0..3).filter(|at| *at != lost).collect();
    let until = Instant::now() + Duration::from_secs(9);
    let mut working = Vec::new();
    for at in writers {
        for keys in [[0usize, 2], [4, 5]] {
            let catalog = net.catalog(at)?;
            working.push(tokio::task::spawn_blocking(move || -> Result<_, StorageError> {
                let mut longest = Duration::ZERO;
                while Instant::now() < until {
                    let start = Instant::now();
                    let (_, outcome) = change(&catalog, 1, &keys, 2);
                    outcome?;
                    longest = longest.max(start.elapsed());
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(longest)
            }));
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    if is_stopped {
        net.stop(lost).await;
    } else {
        net.cut_off(&[lost]);
    }
    let mut longest = Duration::ZERO;
    for work in working {
        longest = longest.max(work.await??);
    }
    net.heal();
    if is_stopped {
        net.wake(lost).await?;
    }
    Ok(longest)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_leader_is_replaced_quickly() -> Tested {
    trace();
    let mut net = Net::start(3, 3).await?;
    let cut = longest_wait(&mut net, false).await?;
    let stopped = longest_wait(&mut net, true).await?;
    eprintln!("longest wait: {cut:?} when cut off, {stopped:?} when stopped");
    assert!(cut < Duration::from_secs(5), "{cut:?}");
    assert!(stopped < Duration::from_secs(2), "{stopped:?}");
    Ok(())
}

fn work_until(
    catalog: &MvccCatalog,
    at: usize,
    is_over: &AtomicBool,
) -> Result<(Duration, usize), StorageError> {
    let (mut longest, mut rounds) = (Duration::ZERO, 0);
    while !is_over.load(Ordering::Relaxed) {
        let start = Instant::now();
        let owned: Vec<(String, String)> =
            catalog.look(|tx| tx.list("repo.filled", "", None, 9999))?;
        assert_eq!(owned.len(), 100);
        catalog.transact(|tx| -> Result<(), StorageError> {
            let key = format!("r{}/count", rounds % 7 + at * 7);
            let before: usize = tx.get("repo.counted", &key)?.unwrap_or(0);
            assert_eq!(before, rounds / 7, "node {at} forgot a write");
            tx.put("repo.counted", &key, &(before + 1))
        })?;
        longest = longest.max(start.elapsed());
        rounds += 1;
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok((longest, rounds))
}

#[tokio::test(flavor = "multi_thread")]
async fn work_goes_on_while_shards_move() -> Tested {
    trace();
    let mut net = Net::start(3, 6).await?;
    fill(&net, 0, 0).await?;
    net.settle().await?;
    let is_over = Arc::new(AtomicBool::new(false));
    let mut reading = Vec::new();
    for at in 0..5 {
        if at > 2 {
            net.add().await?;
        }
        let (catalog, is_over) = (net.catalog(at)?, Arc::clone(&is_over));
        reading.push(tokio::task::spawn_blocking(move || work_until(&catalog, at, &is_over)));
    }
    let nodes = (0..5).map(|at| net.node(at)).collect::<Tested<Vec<_>>>()?;
    let moved = eventually("the shards to be spread out", || {
        nodes.iter().all(|node| node.replicas().len() < 7)
    })
    .await;
    is_over.store(true, Ordering::Relaxed);
    for (at, work) in reading.into_iter().enumerate() {
        let (longest, rounds) = work.await??;
        eprintln!("node {at}: {rounds} rounds, the longest took {longest:?}");
        assert!(longest < Duration::from_secs(3), "node {at}: {longest:?}");
    }
    moved
}

async fn fill(net: &Net, at: usize, from: u32) -> Tested {
    let catalog = net.catalog(at)?;
    blocking(move || {
        for id in from..from + 100 {
            catalog.transact(|tx| -> Result<(), StorageError> {
                tx.put("sys.filled", &format!("{id:04}"), &id)?;
                tx.put("repo.filled", &format!("r{id}/x"), &"y".repeat(2000))
            })?;
        }
        Ok::<_, StorageError>(())
    })
    .await??;
    Ok(())
}

async fn count(net: &Net, at: usize) -> Tested<(usize, usize)> {
    let catalog = net.catalog(at)?;
    Ok(blocking(move || {
        catalog.look(|tx| -> Result<_, StorageError> {
            let shared: Vec<(String, u32)> = tx.list("sys.filled", "", None, 9999)?;
            let owned: Vec<(String, String)> = tx.list("repo.filled", "", None, 9999)?;
            Ok((shared.len(), owned.len()))
        })
    })
    .await??)
}

#[tokio::test(flavor = "multi_thread")]
async fn nodes_come_go_and_are_replaced() -> Tested {
    trace();
    let mut net = Net::start(1, 6).await?;
    fill(&net, 0, 0).await?;
    for _ in 0..3 {
        net.add().await?;
    }
    net.settle().await?;
    fill(&net, 3, 100).await?;
    let (first, second) = (net.node(0)?.own().id, net.node(1)?.own().id);
    net.remove(first, false, 2).await?;
    let left = net.node(2)?;
    eventually("the first node to leave", || {
        left.layout().is_ok_and(|layout| !layout.nodes.contains_key(&first))
    })
    .await?;
    net.stop(0).await;
    net.settle().await?;
    fill(&net, 1, 200).await?;
    let newest = net.add().await?;
    net.stop(1).await;
    net.remove(second, true, newest).await?;
    let left = net.node(newest)?;
    eventually("the lost node to be replaced", || {
        left.layout().is_ok_and(|layout| {
            layout.nodes.len() == 3 && layout.places.values().all(|place| place.nodes.len() == 3)
        })
    })
    .await?;
    net.settle().await?;
    fill(&net, 2, 300).await?;
    for at in [2, 3, newest] {
        assert_eq!(count(&net, at).await?, (400, 400), "node {at}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_can_come_back_at_another_address() -> Tested {
    trace();
    let mut net = Net::start(3, 6).await?;
    net.settle().await?;
    fill(&net, 0, 0).await?;
    for at in 0..3 {
        let before = net.node(at)?.own().clone();
        net.stop(at).await;
        let busy = net.catalog((at + 1) % 3)?;
        blocking(move || busy.transact(|tx| tx.put("sys.test", &format!("{at}"), &at))).await??;
        net.wake_elsewhere(at).await?;
        let now = net.node(at)?.own().clone();
        assert!(now.id == before.id && now.address != before.address, "{now:?}");
        let watcher = net.node((at + 1) % 3)?;
        eventually("the others to hear of the new address", || {
            watcher.layout().is_ok_and(|layout| {
                layout.nodes.get(&now.id).is_some_and(|held| held.member.address == now.address)
            })
        })
        .await?;
        let from = 100 * (u32::try_from(at)? + 1);
        fill(&net, (at + 1) % 3, from).await?;
        net.settle().await?;
    }
    for at in 0..3 {
        assert_eq!(count(&net, at).await?, (400, 400), "node {at}");
    }
    net.stop(0).await;
    fill(&net, 1, 400).await?;
    assert_eq!(count(&net, 2).await?, (500, 500), "two at new addresses are still a majority");
    Ok(())
}

async fn put(net: &Net, at: usize, from: u32) -> Tested<Vec<ObjectId>> {
    let cas = net.cas(at)?;
    Ok(blocking(move || {
        (from..from + 30)
            .map(|id| cas.put_blob_bytes(id.to_string().repeat(9000).as_bytes()))
            .collect::<Result<Vec<_>, _>>()
    })
    .await??)
}

async fn all_there(net: &Net, at: usize, ids: &[ObjectId]) -> Tested {
    let (cas, ids) = (net.cas(at)?, ids.to_vec());
    blocking(move || -> Result<(), StorageError> {
        for id in ids {
            cas.get_blob_bytes(&id)?;
        }
        Ok(())
    })
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn contents_survive_the_loss_of_the_node_that_took_them() -> Tested {
    trace();
    let mut net = Net::start(5, 3).await?;
    net.settle().await?;
    let first = put(&net, 0, 0).await?;
    let unrelated = put(&net, 0, 1000).await?;
    for at in 1..5 {
        all_there(&net, at, &first).await?;
    }
    let lost = net.node(0)?.own().id;
    net.cut_off(&[0]);
    let second = put(&net, 1, 100).await?;
    assert!(put(&net, 0, 200).await.is_err(), "a lonely node took something");
    all_there(&net, 2, &unrelated).await?;
    let known = net.node(2)?;
    net.remove(lost, true, 2).await?;
    eventually("copies to be made again", || {
        known.layout().is_ok_and(|layout| layout.nodes.len() == 4 && layout.is_settled())
    })
    .await?;
    let layout = known.layout()?;
    for id in first.iter().chain(&second).chain(&unrelated) {
        let held = layout.holders(id).into_iter().take(3).filter(|member| {
            net.nodes.iter().any(|node| {
                let is_it = node.cluster.as_ref().is_some_and(|own| own.own() == member);
                is_it && node.cas.as_ref().is_some_and(|cas| cas.contains(id))
            })
        });
        assert_eq!(held.count(), 3, "{id}");
    }
    net.stop(3).await;
    all_there(&net, 4, &first).await?;
    all_there(&net, 4, &second).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_consistent_snapshot_never_shows_half_a_change() -> Tested {
    trace();
    let net = Net::start(3, 4).await?;
    net.settle().await?;
    let is_over = Arc::new(AtomicU32::new(0));
    let mut writers = Vec::new();
    for writer in 0..4u32 {
        let (catalog, is_over) = (net.catalog(writer as usize % 3)?, Arc::clone(&is_over));
        writers.push(tokio::task::spawn_blocking(move || -> Result<u32, StorageError> {
            let mut count = 0;
            while is_over.load(Ordering::Relaxed) == 0 {
                count += 1;
                catalog.transact(|tx| -> Result<(), StorageError> {
                    tx.put("sys.same", &format!("w{writer}"), &count)?;
                    (0..5).try_for_each(|owner| {
                        tx.put("repo.same", &format!("r{owner}/w{writer}"), &count)
                    })
                }).inspect_err(|error| eprintln!("writer {writer} gave up on change {count}: {error}"))?;
            }
            Ok(count)
        }));
    }
    let mut longest = Duration::ZERO;
    for round in 0..20 {
        let catalog = net.catalog(round % 3)?;
        let (taken, seen) = blocking(move || -> Result<_, StorageError> {
            let began = Instant::now();
            let view = catalog.consistent_snapshot().inspect_err(|error| {
                eprintln!("round {round}: no snapshot after {:?}: {error}", began.elapsed());
            })?;
            let taken = began.elapsed();
            let mut seen: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
            for part in 0..view.parts() {
                for (key, record) in view.scan_part(part, None, usize::MAX)? {
                    if key.contains(".same\0") {
                        let writer = key[key.len() - 2..].to_string();
                        seen.entry(writer).or_default().push(record.bytes);
                    }
                }
            }
            Ok((taken, seen))
        })
        .await??;
        longest = longest.max(taken);
        tokio::time::sleep(Duration::from_millis(300)).await;
        for (writer, values) in seen {
            assert_eq!(values.len(), 6, "{writer}: {values:?}");
            assert!(values.iter().all(|value| *value == values[0]), "{writer}: {values:?}");
        }
    }
    is_over.store(1, Ordering::Relaxed);
    let mut total = 0;
    for writer in writers {
        total += writer.await??;
    }
    println!("{total} changes; the slowest snapshot began after {longest:?}");
    assert!(total > 50);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_copy_is_replaced_from_another_node() -> Tested {
    trace();
    let net = Net::start(3, 3).await?;
    net.settle().await?;
    let ids = put(&net, 0, 0).await?;
    let cas = net.cas(1)?;
    let (own, wanted) = (Arc::clone(&cas), ids.clone());
    eventually("every node to hold everything", move || {
        wanted.iter().all(|id| own.contains(id))
    })
    .await?;
    let pack = std::fs::read_dir(cas.root())?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .find(|path| path.extension().is_some_and(|kind| kind == "oakpack"))
        .ok_or("no pack")?;
    let mut bytes = std::fs::read(&pack)?;
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xFF;
    std::fs::OpenOptions::new().write(true).open(&pack)?.write_all_at(&bytes, 0)?;
    let own = Arc::clone(&cas);
    blocking(move || own.check_for(Duration::from_secs(60))).await?;
    let report = cas.health();
    assert_eq!((report.healed, report.damaged), (1, 0), "{report:?}");
    assert!(cas.check_integrity().is_intact());
    all_there(&net, 1, &ids).await
}

async fn put_shared(net: &Net, at: usize, name: &'static str) -> Tested {
    let catalog = net.catalog(at)?;
    blocking(move || catalog.transact(|tx| tx.put("sys.test", name, &name))).await??;
    Ok(())
}

async fn has_shared(net: &Net, at: usize, name: &'static str) -> Tested<bool> {
    let catalog = net.catalog(at)?;
    let found = blocking(move || catalog.look(|tx| tx.get::<String>("sys.test", name))).await??;
    Ok(found.is_some_and(|found| found == name))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_in_the_place_of_another_never_counts_as_both() -> Tested {
    trace();
    let alone = Duration::from_secs(6);
    let mut net = Net::start(3, 2).await?;
    net.settle().await?;
    net.stop(0).await;
    put_shared(&net, 1, "accepted").await?;
    net.stop(1).await;
    net.cut_off(&[2]);
    net.heal_after(alone);
    let began = Instant::now();
    net.wake_in_the_place_of(0, 1).await?;
    assert!(began.elapsed() >= alone, "it was a majority by itself");
    assert!(has_shared(&net, 0, "accepted").await?, "it forgot what was accepted without it");
    assert!(has_shared(&net, 2, "accepted").await?);
    net.wake_elsewhere(1).await?;
    net.settle().await?;
    assert!(has_shared(&net, 1, "accepted").await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_comes_back_after_a_wrong_address_was_written_down() -> Tested {
    trace();
    let mut net = Net::start(3, 2).await?;
    net.settle().await?;
    let own = net.node(0)?.own().clone();
    net.stop(0).await;
    let wrong = Member { id: own.id, address: "127.0.0.1:1".to_string() };
    assert!(matches!(net.ask(1, Ask::Moved(wrong.clone())).await?, Reply::Done));
    let watcher = net.node(1)?;
    let listed = |address: &str| {
        let layout = watcher.layout().ok();
        layout.and_then(|all| Some(all.nodes.get(&own.id)?.member.address == address)) == Some(true)
    };
    eventually("the wrong address to be written down", || listed(&wrong.address)).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    put_shared(&net, 1, "meanwhile").await?;
    net.wake(0).await?;
    assert!(has_shared(&net, 0, "meanwhile").await?);
    eventually("the right address to be written down", || listed(&own.address)).await?;
    net.stop(2).await;
    put_shared(&net, 0, "after").await?;
    assert!(has_shared(&net, 1, "after").await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_moved_node_and_one_other_are_enough_to_go_on() -> Tested {
    trace();
    let mut net = Net::start(3, 2).await?;
    net.settle().await?;
    net.stop(1).await;
    put_shared(&net, 0, "without it").await?;
    net.stop(0).await;
    net.wake_elsewhere(1).await?;
    assert!(has_shared(&net, 1, "without it").await?);
    put_shared(&net, 1, "with two").await?;
    assert!(has_shared(&net, 2, "with two").await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_the_leader_cannot_reach_still_gets_its_work_done() -> Tested {
    trace();
    let net = Net::start(3, 2).await?;
    net.settle().await?;
    let leader = net.leader(SHARED).ok_or("no leader")?;
    let cut = (leader + 1) % 3;
    net.cut_between(leader, cut, false);
    put_shared(&net, leader, "unseen").await?;
    let began = Instant::now();
    let catalog = net.catalog(cut)?;
    blocking(move || {
        catalog.transact(|tx| -> Result<(), StorageError> {
            let seen: Option<String> = tx.get("sys.test", "unseen")?;
            assert_eq!(seen.as_deref(), Some("unseen"));
            tx.put("repo.test", "r1/x", &1u32)
        })
    })
    .await??;
    assert!(began.elapsed() < Duration::from_secs(4), "it took {:?}", began.elapsed());
    Ok(())
}

async fn forget_old_logs(net: &Net, at: usize) -> Tested {
    let node = net.node(at)?;
    for replica in (SHARED..=net.shards).filter_map(|shard| node.replica(shard)) {
        let upto = replica.state.applied_index();
        replica.raft.trigger().snapshot().await?;
        let seen = replica.raft.metrics();
        eventually("an image to be ready", || {
            seen.borrow_watched().snapshot.as_ref().is_some_and(|id| id.index() >= upto)
        })
        .await?;
        replica.raft.trigger().purge_log(upto).await?;
        eventually("the old log to go", || {
            seen.borrow_watched().purged.as_ref().is_some_and(|id| id.index() >= upto)
        })
        .await?;
    }
    Ok(())
}

async fn fill_well(net: &Net, at: usize, from: u32) -> Tested {
    let catalog = net.catalog(at)?;
    blocking(move || {
        for id in from..from + 100 {
            catalog.transact(|tx| -> Result<(), StorageError> {
                tx.put("sys.filled", &format!("{id:04}"), &id)?;
                (0..4).try_for_each(|part| {
                    tx.put("repo.filled", &format!("r{id}/{part}"), &"y".repeat(20_000))
                })
            })?;
        }
        Ok::<_, StorageError>(())
    })
    .await??;
    Ok(())
}

fn held(net: &Net, at: usize, shard: u32) -> Tested<String> {
    let replica = net.node(at)?.replica(shard).ok_or("no such shard here")?;
    let (meta, image) = replica.state.image()?.ok_or("nothing is held")?;
    let Image::Live(transaction) = image else {
        return Err("not a live image".into());
    };
    let mut all = format!("{:?}\n", meta.last_membership.membership());
    send_image(&transaction, &mut |part| {
        all.push_str(&format!("{part:?}\n"));
        Ok(())
    })?;
    Ok(all)
}

async fn is_the_same_everywhere(net: &Net, nodes: &[usize]) -> Tested {
    for shard in SHARED..=net.shards {
        eventually("every node to hold the same", || {
            let all: Vec<Option<String>> = nodes.iter().map(|at| held(net, *at, shard).ok()).collect();
            all[0].is_some() && all.iter().all(|one| *one == all[0])
        })
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_fell_far_behind_gets_a_whole_copy_even_through_trouble() -> Tested {
    trace();
    let mut net = Net::start(3, 2).await?;
    net.settle().await?;
    fill_well(&net, 0, 0).await?;
    net.stop(2).await;
    fill_well(&net, 1, 100).await?;
    let mut dice = Dice(u64::from(std::process::id()) | 1);
    let mut broken = 0;
    for round in 0..5 {
        for at in [0, 1] {
            forget_old_logs(&net, at).await?;
        }
        net.wake(2).await?;
        let started = Instant::now();
        while net.half_done(2)? == 0 && started.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_micros(300)).await;
        }
        broken += usize::from(net.half_done(2)? > 0);
        tokio::time::sleep(Duration::from_millis(dice.below(20) as u64)).await;
        if round % 2 == 1 {
            let sender = net.leader(1).filter(|at| *at < 2).unwrap_or(0);
            net.stop(sender).await;
            net.wake(sender).await?;
            net.settle().await?;
            eventually("every broken copy to be cleaned up", || {
                net.half_done(2).is_ok_and(|left| left == 0)
            })
            .await?;
        }
        net.stop(2).await;
        fill(&net, 0, 300 + 100 * round).await?;
    }
    for at in [0, 1] {
        forget_old_logs(&net, at).await?;
    }
    net.wake(2).await?;
    is_the_same_everywhere(&net, &[0, 1, 2]).await?;
    assert!(broken > 2, "only {broken} copies were cut short");

    let newest = net.add().await?;
    let lost = net.node(1)?.own().id;
    net.stop(1).await;
    net.remove(lost, true, 0).await?;
    let left = net.node(0)?;
    eventually("the lost node to be replaced", || {
        left.layout().is_ok_and(|layout| {
            layout.nodes.len() == 3 && layout.places.values().all(|place| place.nodes.len() == 3)
        })
    })
    .await?;
    net.settle().await?;
    is_the_same_everywhere(&net, &[0, 2, newest]).await?;
    assert_eq!(net.half_done(newest)?, 0);
    let catalog = net.catalog(newest)?;
    let found = blocking(move || {
        catalog.look(|tx| -> Result<_, StorageError> {
            let owned: Vec<(String, String)> = tx.list("repo.filled", "", None, 9999)?;
            Ok(owned.iter().filter(|(_, text)| text.len() == 20_000).count())
        })
    })
    .await??;
    assert_eq!((found, count(&net, newest).await?), (800, (700, 1300)));
    Ok(())
}

async fn put_large(net: &Net, at: usize, ids: std::ops::Range<u32>, megabytes: usize) -> Tested {
    let catalog = net.catalog(at)?;
    blocking(move || {
        for id in ids {
            let text = char::from(b'a' + (id % 26) as u8).to_string().repeat(megabytes << 20);
            catalog.transact(|tx| tx.put("repo.large", &format!("r{id:03}/x"), &text))?;
        }
        Ok::<_, StorageError>(())
    })
    .await??;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn large_changes_reach_every_node_over_slow_lines() -> Tested {
    trace();
    let mut net = Net::start(3, 1).await?;
    net.settle().await?;
    net.slow_down_to(3 << 20);
    put_large(&net, 0, 0..1, 14).await?;
    put_large(&net, 1, 1..2, 7).await?;
    put_large(&net, 2, 2..3, 7).await?;
    is_the_same_everywhere(&net, &[0, 1, 2]).await?;
    net.stop(2).await;
    put_large(&net, 0, 3..11, 3).await?;
    let started = Instant::now();
    net.wake(2).await?;
    is_the_same_everywhere(&net, &[0, 1, 2]).await?;
    assert!(started.elapsed() < Duration::from_secs(30), "it took {:?}", started.elapsed());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_list_is_read_whole_from_another_node_over_slow_lines() -> Tested {
    trace();
    let net = Net::start(4, 1).await?;
    net.settle().await?;
    put_large(&net, 0, 0..30, 1).await?;
    let far = (0..4)
        .find(|at| net.node(*at).is_ok_and(|node| node.replica(1).is_none()))
        .ok_or("every node holds the shard")?;
    let catalog = net.catalog(far)?;
    net.slow_down_to(2 << 20);
    let found = blocking(move || {
        catalog.look(|tx| -> Result<Vec<(String, String)>, StorageError> {
            let five: Vec<(String, String)> = tx.list("repo.large", "", None, 5)?;
            assert_eq!(five.len(), 5);
            tx.list("repo.large", "", None, 9999)
        })
    })
    .await??;
    assert_eq!(found.len(), 30);
    for (at, (name, text)) in found.iter().enumerate() {
        assert_eq!(*name, format!("r{at:03}/x"));
        assert_eq!(text.len(), 1 << 20);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn more_people_can_wait_than_there_are_threads() -> Tested {
    const PEOPLE: usize = 700;
    trace();
    let net = Net::start(1, 1).await?;
    net.settle().await?;
    let catalog = net.catalog(0)?;
    for (space, is_shared) in [("own", false), ("one", true)] {
        let began = Instant::now();
        let all: Vec<_> = (0..PEOPLE)
            .map(|person| {
                let catalog = Arc::clone(&catalog);
                let key = if is_shared { "shared".to_string() } else { person.to_string() };
                tokio::task::spawn_blocking(move || {
                    catalog.transact(|tx| -> Result<(), StorageError> {
                        let count: u32 = tx.get(space, &key)?.unwrap_or_default();
                        tx.put(space, &key, &(count + 1))
                    })
                })
            })
            .collect();
        let mut done = 0;
        for one in all {
            one.await??;
            done += 1;
        }
        eprintln!("{done} of {PEOPLE} in {:?}", began.elapsed());
        let look = Arc::clone(&catalog);
        let kept = blocking(move || look.look(|tx| tx.get::<u32>(space, "shared"))).await??;
        assert_eq!(kept, is_shared.then_some(done));
        assert!(began.elapsed() < Duration::from_secs(60), "{:?}", began.elapsed());
    }
    Ok(())
}
