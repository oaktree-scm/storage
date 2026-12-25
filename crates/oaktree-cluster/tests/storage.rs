#[path = "../../oaktree-storage/tests/crash/mod.rs"]
mod crash;

use crash::{copy_while_open, needs_a_walk};
use oaktree_cluster::command::{Answer, Command, Oak, Proposal};
use oaktree_cluster::log::{Logs, ShardLog};
use oaktree_cluster::machine::Machine;
use oaktree_cluster::state::ShardState;
use oaktree_cluster::wire::helpings;
use oaktree_storage::{Commit, Guard, StorageError as Failure, Versioned, range_fingerprint};
use openraft::alias::{EntryOf, LeaderIdOf, LogIdOf};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, RaftLogReader, RaftLogStorage};
use openraft::vote::RaftLeaderIdExt;
use openraft::{EntryPayload, ErrorSubject, ErrorVerb, StorageError};
use openraft::testing::log::{StoreBuilder, Suite};
use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use tempfile::TempDir;

struct Builder;

impl StoreBuilder<Oak, ShardLog, Machine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, ShardLog, Machine), StorageError<Oak>> {
        let failed = |e: String| StorageError::from_io_error(ErrorSubject::Store, ErrorVerb::Read, std::io::Error::other(e));
        let dir = tempfile::tempdir().map_err(|e| failed(e.to_string()))?;
        let logs = Logs::open(&dir.path().join("log")).map_err(|e| failed(e.to_string()))?;
        let log = logs.shard(3).map_err(|e| failed(e.to_string()))?;
        let state = ShardState::open(dir.path().join("3.redb")).map_err(|e| failed(e.to_string()))?;
        Ok((dir, log, Machine(Arc::new(state))))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_library_accepts_this_storage() -> Result<(), StorageError<Oak>> {
    Suite::test_all(Builder).await
}

fn entry(index: u64, command: Command) -> EntryOf<Oak> {
    let id = LogIdOf::<Oak>::new(LeaderIdOf::<Oak>::new_committed(1, 1), index);
    EntryOf::<Oak>::new(id, EntryPayload::Normal(Proposal::from(command)))
}

fn large(index: u64, size: usize) -> EntryOf<Oak> {
    let writes = BTreeMap::from([(format!("{:04}", index % 1000), Some(vec![7; size]))]);
    let commit = Commit { writes, ..Commit::default() };
    entry(index, Command::Commit { id: u128::from(index), commit, seen: None })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_is_sent_its_log_in_parts_that_arrive_in_time() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let sizes: Vec<usize> = (0..60_u32).map(|at| [100, 900_000, 9_000_000, 10][at as usize % 4]).collect();
    for is_reopened in [false, true] {
        let logs = Logs::open(dir.path())?;
        let mut log = logs.shard(3)?;
        if !is_reopened {
            for (index, size) in (1..).zip(&sizes) {
                log.append([large(index, *size)], IOFlushed::noop()).await?;
            }
        }
        let mut next = 1;
        let mut parts = 0;
        while next < 61 {
            let part = log.limited_get_log_entries(next, 61).await?;
            let indexes: Vec<u64> = part.iter().map(|entry| entry.log_id.index).collect();
            assert_eq!(indexes, (next..next + part.len() as u64).collect::<Vec<_>>());
            let bytes: usize = indexes.iter().map(|index| sizes[*index as usize - 1]).sum();
            assert!(part.len() == 1 || (part.len() > 1 && bytes <= 4 << 20), "{indexes:?}");
            next += part.len() as u64;
            parts += 1;
        }
        assert_eq!(parts, 31, "small entries travel together");
    }
    Ok(())
}

#[test]
fn records_are_loaded_in_parts_that_arrive_in_time() {
    let page: Vec<_> = [9_000_000, 10, 3_000_000, 2_000_000, 5, 5_000_000, 1]
        .into_iter()
        .enumerate()
        .map(|(at, size)| (format!("{at}"), Versioned { version: 1, bytes: vec![0; size] }))
        .collect();
    let parts = helpings(page.clone());
    let lengths: Vec<usize> = parts.iter().map(Vec::len).collect();
    assert_eq!(lengths, [1, 2, 2, 1, 1]);
    assert_eq!(parts.concat(), page);
    assert_eq!(helpings(Vec::new()), [Vec::new()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_never_starts_by_believing_in_an_entry_it_does_not_hold() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let id = |term: u64, index: u64| LogIdOf::<Oak>::new(LeaderIdOf::<Oak>::new_committed(term, 1), index);
    for (shard, told, believed) in [
        (1, id(1, 2), Some(id(1, 2))),
        (2, id(1, 9), None),
        (3, id(2, 3), None),
    ] {
        let logs = Logs::open(dir.path())?;
        let mut log = logs.shard(shard)?;
        for index in 1..=3 {
            log.append([large(index, 10)], IOFlushed::noop()).await?;
        }
        log.save_committed(Some(told)).await?;
        log.append([large(4, 10)], IOFlushed::noop()).await?;
        log.save_vote(&openraft::vote::RaftVote::from_leader_id(LeaderIdOf::<Oak>::new_committed(5, 1), false)).await?;
        drop((log, logs));
        let logs = Logs::open(dir.path())?;
        assert_eq!(logs.shard(shard)?.read_committed().await?, believed, "shard {shard}");
    }
    Ok(())
}

#[test]
fn a_shard_that_lost_power_reopens_without_a_walk_and_holds_all_it_flushed() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("3.redb");
    let state = ShardState::open(path.clone())?;
    let mut next = 1;
    let mut apply = |count: u64| {
        let entries: Vec<_> = (next..next + count).map(|index| large(index, 1000)).collect();
        next += count;
        state.apply(&entries)
    };
    for (count, is_asked_to_flush) in [(8192, false), (3000, true)] {
        apply(count)?;
        if is_asked_to_flush {
            state.flush()?;
        }
        let flushed = (state.applied_index(), state.view()?.scan("", None, usize::MAX)?);
        for _ in 0..4 {
            apply(500)?;
        }
        let crashed = copy_while_open(&path, "crashed.redb")?;
        assert!(!needs_a_walk(&crashed)?, "asked to flush: {is_asked_to_flush}");
        let reopened = ShardState::open(crashed)?;
        let held = (reopened.applied_index(), reopened.view()?.scan("", None, usize::MAX)?);
        assert!(held == flushed, "asked to flush: {is_asked_to_flush}");
    }
    Ok(())
}

#[test]
fn whoever_asks_a_shard_to_hold_still_is_next_in_line() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let state = ShardState::open(dir.path().join("3.redb"))?;
    let mut index = 0;
    let mut run = |command: Command| -> Result<Answer, Failure> {
        index += 1;
        Ok(state.apply(&[entry(index, command)])?.remove(0))
    };
    let write = |key: &str| Commit {
        writes: BTreeMap::from([(key.to_string(), Some(vec![1]))]),
        ..Commit::default()
    };
    let everything = Commit {
        guards: vec![Guard::Range {
            prefix: String::new(),
            after: None,
            limit: 0,
            fingerprint: range_fingerprint(&[]),
        }],
        ..Commit::default()
    };
    let prepare = |id: u128, part: &Commit| Command::Prepare { id, decider: 0, part: part.clone(), at_ns: 1 };
    let commit = |id: u128| Command::Commit { id, commit: write("d"), seen: None };
    let waits_for = |key: &str| Answer::Conflict(key.to_string());
    let wait = waits_for("a change in progress");
    assert_eq!(run(prepare(1, &write("a")))?, Answer::Done);
    assert_eq!(run(prepare(2, &write("b")))?, Answer::Done);
    assert_eq!(run(prepare(9, &everything))?, wait);
    assert_eq!(run(prepare(3, &write("c")))?, waits_for("c"), "a newcomer got in first");
    assert_eq!(run(commit(4))?, waits_for("d"), "a newcomer got in first");
    assert!(matches!(run(Command::Finish { id: 1, go: true })?, Answer::Committed(_)));
    assert_eq!(run(prepare(9, &everything))?, wait, "one change is still in progress");
    assert_eq!(run(Command::Finish { id: 2, go: false })?, Answer::Done);
    assert_eq!(run(prepare(9, &everything))?, Answer::Done);
    let seen = state.view()?.scan("", None, usize::MAX)?;
    let keys: Vec<_> = seen.iter().map(|(key, _)| key.as_str()).filter(|key| !key.starts_with('\u{1}')).collect();
    assert_eq!(keys, ["a"]);
    assert_eq!(run(commit(5))?, waits_for("d"));
    assert_eq!(run(Command::Finish { id: 9, go: false })?, Answer::Done);
    assert!(matches!(run(commit(6))?, Answer::Committed(_)));
    assert_eq!(run(prepare(3, &write("c")))?, Answer::Done);
    Ok(())
}

#[test]
fn after_a_save_a_shard_saves_until_everyone_who_was_reading_is_done() -> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("3.redb");
    let state = ShardState::open(path.clone())?;
    let mut next = 1;
    let mut apply = || -> Result<_, Failure> {
        state.apply(&[large(next, 100)])?;
        next += 1;
        Ok((state.applied_index(), state.view()?.scan("", None, usize::MAX)?))
    };
    let kept = |name: &str| -> Result<_, Box<dyn Error>> {
        let reopened = ShardState::open(copy_while_open(&path, name)?)?;
        Ok((reopened.applied_index(), reopened.view()?.scan("", None, usize::MAX)?))
    };
    apply()?;
    let reader = state.view()?;
    let before = reader.scan("", None, usize::MAX)?;
    state.flush()?;
    let while_reading = apply()?;
    assert!(kept("reading.redb")? == while_reading, "it stopped saving too early");
    assert!(reader.scan("", None, usize::MAX)? == before, "a reader saw a newer change");
    drop(reader);
    let settled = apply()?;
    assert!(kept("settled.redb")? == settled, "it did not save once the reader was done");
    apply()?;
    assert!(kept("later.redb")? == settled, "it still saves every change");
    Ok(())
}
