mod crash;

use crash::{copy_while_open, needs_a_walk};
use oaktree_core::ObjectKind;
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use oaktree_crypto::ObjectId;
use oaktree_storage::{Commit, MetaStore, RedbStore, SegmentCas, SegmentCasConfig, StorageError};

type TestResult = Result<(), Box<dyn Error>>;
type Stored = BTreeMap<ObjectId, Vec<u8>>;

const CHILD_STORE: &str = "OAK_TEST_CRASH_STORE";
const LARGE_STORE: u64 = 256 << 20;

fn config() -> SegmentCasConfig {
    SegmentCasConfig {
        lock_wait_ms: 50,
        ..SegmentCasConfig::default()
    }
}

fn roomy() -> SegmentCasConfig {
    SegmentCasConfig {
        room_bytes: 4096,
        ..config()
    }
}

fn sample(n: usize) -> Vec<u8> {
    let mut data = format!("object {n} ").into_bytes();
    let mut state = n as u64 + 1;
    for _ in 0..(n % 7) * 40 {
        state = state.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        data.push((state >> 40) as u8);
    }
    data
}

fn fill(root: &Path, count: usize) -> Result<Stored, StorageError> {
    let cas = SegmentCas::open(root, config())?;
    let mut stored = Stored::new();
    for n in 0..count {
        let data = sample(n);
        stored.insert(cas.put(ObjectKind::Chunk, &data)?, data);
    }
    Ok(stored)
}

fn pack(root: &Path, number: u32) -> PathBuf {
    root.join(format!("seg_{number:08}.oakpack"))
}

fn index(root: &Path, number: u32) -> PathBuf {
    root.join(format!("seg_{number:08}.oakidx"))
}

fn flip_byte(path: &Path, offset: u64) -> Result<(), std::io::Error> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let mut byte = [0u8; 1];
    file.read_exact_at(&mut byte, offset)?;
    file.write_all_at(&[byte[0] ^ 0x40], offset)
}

fn copy_store(from: &Path, to: &Path) -> Result<(), std::io::Error> {
    fs::create_dir_all(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            fs::copy(entry.path(), to.join(entry.file_name()))?;
        }
    }
    Ok(())
}

fn assert_all_present(cas: &SegmentCas, stored: &Stored) -> TestResult {
    for (id, data) in stored {
        assert_eq!(&cas.get(id)?.data, data);
    }
    Ok(())
}

#[test]
fn losing_or_emptying_the_index_loses_no_objects() -> TestResult {
    let dir = tempfile::tempdir()?;
    let stored = fill(dir.path(), 60)?;
    for remove in [true, false] {
        if remove {
            fs::remove_file(index(dir.path(), 1))?;
        } else {
            fs::write(index(dir.path(), 1), b"")?;
        }
        let cas = SegmentCas::open(dir.path(), config())?;
        assert_eq!(cas.recovery_report().objects_reindexed, stored.len());
        assert_all_present(&cas, &stored)?;
    }
    Ok(())
}

#[test]
fn any_damaged_index_byte_loses_no_objects() -> TestResult {
    let dir = tempfile::tempdir()?;
    let origin = dir.path().join("origin");
    let stored = fill(&origin, 12)?;
    let len = fs::metadata(index(&origin, 1))?.len();
    for offset in 0..len {
        let copy = dir.path().join(format!("copy_{offset}"));
        copy_store(&origin, &copy)?;
        flip_byte(&index(&copy, 1), offset)?;
        assert_all_present(&SegmentCas::open(&copy, config())?, &stored)?;
        assert_eq!(
            SegmentCas::open(&copy, config())?.recovery_report().objects_reindexed,
            0
        );
        fs::remove_dir_all(&copy)?;
    }
    Ok(())
}

#[test]
fn any_damaged_pack_byte_costs_at_most_one_object() -> TestResult {
    let dir = tempfile::tempdir()?;
    let origin = dir.path().join("origin");
    let stored = fill(&origin, 12)?;
    let len = fs::metadata(pack(&origin, 1))?.len();
    for offset in 0..len {
        for keep_index in [true, false] {
            let copy = dir.path().join("copy");
            copy_store(&origin, &copy)?;
            flip_byte(&pack(&copy, 1), offset)?;
            if !keep_index {
                fs::remove_file(index(&copy, 1))?;
            }
            let cas = SegmentCas::open(&copy, config())?;
            let readable = stored
                .iter()
                .filter(|(id, data)| cas.get(id).is_ok_and(|o| &o.data == *data))
                .count();
            assert_eq!(readable, stored.len() - 1, "offset {offset}");
            let report = cas.check_integrity();
            let noticed = !report.is_intact()
                || !cas.recovery_report().quarantined_files.is_empty();
            assert!(noticed, "damage at {offset} went unreported");
            for data in stored.values() {
                cas.put(ObjectKind::Chunk, data)?;
            }
            assert_all_present(&cas, &stored)?;
            drop(cas);
            assert_all_present(&SegmentCas::open(&copy, config())?, &stored)?;
            fs::remove_dir_all(&copy)?;
        }
    }
    Ok(())
}

#[test]
fn damage_is_found_in_the_background_and_ends_when_the_object_comes_back() -> TestResult {
    let dir = tempfile::tempdir()?;
    let stored = fill(dir.path(), 40)?;
    let len = fs::metadata(pack(dir.path(), 1))?.len();
    let cas = SegmentCas::open(dir.path(), config())?;
    flip_byte(&pack(dir.path(), 1), len / 2)?;
    let forever = Duration::from_secs(600);
    assert_eq!(cas.check_for(Duration::ZERO), 0);
    assert_eq!(cas.check_for(forever), 40);
    let report = cas.health();
    assert_eq!((report.damaged, report.healed, report.rounds), (1, 0, 1));
    for data in stored.values() {
        cas.put(ObjectKind::Chunk, data)?;
    }
    assert_eq!(cas.health().damaged, 0);
    assert_eq!(cas.check_for(forever), 40);
    assert_eq!(cas.health().damaged, 0);
    assert_all_present(&cas, &stored)
}

#[test]
fn a_torn_tail_is_kept_aside_and_earlier_objects_survive() -> TestResult {
    let dir = tempfile::tempdir()?;
    let origin = dir.path().join("origin");
    let stored = fill(&origin, 8)?;
    let len = fs::metadata(pack(&origin, 1))?.len();
    for cut in 0..len {
        let copy = dir.path().join("copy");
        copy_store(&origin, &copy)?;
        OpenOptions::new().write(true).open(pack(&copy, 1))?.set_len(cut)?;
        let cas = SegmentCas::open(&copy, config())?;
        let kept = cas.total_stored_bytes();
        let saved: u64 = cas
            .recovery_report()
            .quarantined_files
            .iter()
            .filter_map(|p| fs::metadata(p).ok())
            .map(|m| m.len())
            .sum();
        assert_eq!(kept + saved, cut);
        let readable = stored.keys().filter(|id| cas.contains(id)).count();
        assert_eq!(readable, cas.object_count());
        let checked = cas.check_integrity();
        assert_eq!((checked.verified_objects, checked.damaged_objects), (readable, Vec::new()));
        drop(cas);
        fs::remove_dir_all(&copy)?;
    }
    Ok(())
}

#[test]
fn a_write_torn_inside_its_reserved_room_costs_nothing_else() -> TestResult {
    let dir = tempfile::tempdir()?;
    let origin = dir.path().join("origin");
    let stored = fill(&origin, 8)?;
    let len = fs::metadata(pack(&origin, 1))?.len();
    for cut in 0..=len {
        let copy = dir.path().join("copy");
        copy_store(&origin, &copy)?;
        let file = OpenOptions::new().write(true).open(pack(&copy, 1))?;
        file.set_len(cut)?;
        file.set_len(len + 5000)?;
        fs::remove_file(index(&copy, 1))?;
        let cas = SegmentCas::open(&copy, roomy())?;
        assert!(cas.recovery_report().damaged_ranges.is_empty(), "cut at {cut}");
        let mut left: Stored =
            stored.clone().into_iter().filter(|(id, _)| cas.contains(id)).collect();
        assert_eq!(left.len(), cas.object_count());
        assert!(cut < len || left.len() == stored.len());
        let data = sample(99);
        left.insert(cas.put(ObjectKind::Chunk, &data)?, data);
        drop(cas);
        let cas = SegmentCas::open(&copy, roomy())?;
        assert!(cas.recovery_report().quarantined_files.is_empty());
        assert_all_present(&cas, &left)?;
        cas.seal()?;
        assert_eq!(fs::metadata(pack(&copy, 1))?.len(), cas.total_stored_bytes());
        drop(cas);
        fs::remove_dir_all(&copy)?;
    }
    Ok(())
}

#[test]
fn stored_content_that_imitates_frames_cannot_hide_real_objects() -> TestResult {
    let dir = tempfile::tempdir()?;
    let inner = dir.path().join("inner");
    fill(&inner, 10)?;
    let imitation = fs::read(pack(&inner, 1))?;
    let outer = dir.path().join("outer");
    let cas = SegmentCas::open(&outer, config())?;
    let first = cas.put(ObjectKind::Chunk, &imitation)?;
    let after = cas.put(ObjectKind::Chunk, b"written after the imitation")?;
    drop(cas);
    flip_byte(&pack(&outer, 1), 0)?;
    fs::remove_file(index(&outer, 1))?;
    let cas = SegmentCas::open(&outer, config())?;
    assert!(!cas.contains(&first));
    assert_eq!(cas.get(&after)?.data, b"written after the imitation");
    Ok(())
}

#[test]
fn a_second_opener_is_refused_until_the_first_closes() -> TestResult {
    let dir = tempfile::tempdir()?;
    let first = SegmentCas::open(dir.path(), config())?;
    let id = first.put(ObjectKind::Chunk, b"held")?;
    assert!(matches!(
        SegmentCas::open(dir.path(), config()),
        Err(StorageError::StoreBusy(_))
    ));
    drop(first);
    assert_eq!(SegmentCas::open(dir.path(), config())?.get(&id)?.data, b"held");
    Ok(())
}

#[test]
fn an_older_store_is_refused_and_left_untouched() -> TestResult {
    let dir = tempfile::tempdir()?;
    fs::write(pack(dir.path(), 1), b"OKPKlegacy bytes")?;
    assert!(matches!(
        SegmentCas::open(dir.path(), config()),
        Err(StorageError::UnsupportedFormat(_))
    ));
    assert_eq!(fs::read(pack(dir.path(), 1))?, b"OKPKlegacy bytes");
    Ok(())
}

#[test]
fn packs_rotate_and_reopen_across_segments() -> TestResult {
    let dir = tempfile::tempdir()?;
    let cfg = SegmentCasConfig {
        max_segment_bytes: 2048,
        ..roomy()
    };
    let cas = Arc::new(SegmentCas::open(dir.path(), cfg)?);
    let mut workers = Vec::new();
    for worker in 0..8usize {
        let cas = Arc::clone(&cas);
        workers.push(std::thread::spawn(move || {
            (0..50)
                .map(|n| {
                    let data = sample(worker * 1000 + n);
                    cas.put(ObjectKind::Chunk, &data).map(|id| (id, data))
                })
                .collect::<Result<Stored, StorageError>>()
        }));
    }
    let mut stored = Stored::new();
    for worker in workers {
        stored.extend(worker.join().map_err(|_| "writer panicked")??);
    }
    assert_all_present(&cas, &stored)?;
    drop(cas);
    assert!(pack(dir.path(), 5).is_file());
    let reopened = SegmentCas::open(dir.path(), cfg)?;
    assert!(reopened.recovery_report().damaged_ranges.is_empty());
    assert_all_present(&reopened, &stored)?;
    fs::remove_file(index(dir.path(), 2))?;
    drop(reopened);
    assert_all_present(&SegmentCas::open(dir.path(), cfg)?, &stored)
}

#[test]
fn writes_stop_before_the_disk_is_full() -> TestResult {
    let dir = tempfile::tempdir()?;
    let cas = SegmentCas::open(
        dir.path(),
        SegmentCasConfig {
            min_free_bytes: u64::MAX / 2,
            ..config()
        },
    )?;
    assert!(matches!(
        cas.put(ObjectKind::Chunk, b"no room"),
        Err(StorageError::InsufficientStorage { .. })
    ));
    assert_eq!(cas.object_count(), 0);
    Ok(())
}

#[test]
fn crash_child_writer() -> TestResult {
    let Some(root) = std::env::var_os(CHILD_STORE) else {
        return Ok(());
    };
    let cas = Arc::new(SegmentCas::open(root, roomy())?);
    let mut workers = Vec::new();
    for worker in 0..4usize {
        let cas = Arc::clone(&cas);
        workers.push(std::thread::spawn(move || -> Result<(), StorageError> {
            for n in 0..1_000_000usize {
                let id = cas.put(ObjectKind::Chunk, &sample(worker * 10_000_000 + n))?;
                let line = format!("ack {id}\n");
                std::io::stderr().write_all(line.as_bytes())?;
            }
            Ok(())
        }));
    }
    for worker in workers {
        worker.join().map_err(|_| "writer panicked")??;
    }
    Ok(())
}

#[test]
fn killing_a_writer_never_loses_an_acknowledged_object() -> TestResult {
    let dir = tempfile::tempdir()?;
    let mut acknowledged = Vec::new();
    for round in 0..6u64 {
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--exact", "crash_child_writer", "--nocapture"])
            .env(CHILD_STORE, dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let stderr = child.stderr.take().ok_or("child has no stderr")?;
        let reader = std::thread::spawn(move || {
            BufReader::new(stderr)
                .lines()
                .map_while(Result::ok)
                .filter_map(|l| l.strip_prefix("ack ").and_then(|id| id.parse().ok()))
                .collect::<Vec<ObjectId>>()
        });
        std::thread::sleep(Duration::from_millis(120 + round * 37));
        child.kill()?;
        child.wait()?;
        acknowledged.extend(reader.join().map_err(|_| "reader panicked")?);
        let cas = SegmentCas::open(dir.path(), roomy())?;
        assert!(cas.recovery_report().damaged_ranges.is_empty());
        for id in &acknowledged {
            cas.get(id)?;
        }
    }
    assert!(acknowledged.len() > 50, "only {} writes ran", acknowledged.len());
    Ok(())
}

#[test]
fn a_large_store_that_lost_power_reopens_whole_without_a_walk() -> TestResult {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("catalog.redb");
    let store = RedbStore::open(&path)?;
    let put = |at: u8| {
        let writes = BTreeMap::from([(format!("{at:03}"), Some(vec![at; 33 << 20]))]);
        store.commit(Commit { writes, ..Commit::default() })
    };
    let mut count = 0;
    while fs::metadata(&path)?.len() <= LARGE_STORE {
        put(count)?;
        count += 1;
    }
    for at in [count, 0] {
        put(at)?;
        let crashed = copy_while_open(&path, "crashed.redb")?;
        assert!(!needs_a_walk(&crashed)?, "after writing {at}");
        let held = store.snapshot()?.scan("", None, usize::MAX)?;
        let reopened = RedbStore::open(&crashed)?.snapshot()?.scan("", None, usize::MAX)?;
        assert!(held == reopened, "after writing {at}");
    }
    Ok(())
}
