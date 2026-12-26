use oaktree_cluster::command::{Answer, Command, Oak, encode};
use oaktree_cluster::wire::{Ask, Founded, Member, Reply};
use oaktree_core::{ObjectKind, RawCasWireFrame};
use oaktree_crypto::{HashDomain, ObjectId, hash_domain};
use oaktree_storage::{Append, Commit, Committed, Guard, StorageError, Versioned};
use openraft::alias::VoteOf;
use std::collections::BTreeMap;

fn commit() -> Commit {
    Commit {
        guards: vec![
            Guard::Record { key: "a".to_string(), version: Some(300) },
            Guard::Range {
                prefix: "b".to_string(),
                after: None,
                limit: 9,
                fingerprint: ObjectId::from_bytes([7; 32]),
            },
        ],
        writes: BTreeMap::from([("c".to_string(), Some(vec![1, 2])), ("d".to_string(), None)]),
        appends: vec![Append { stream: "e".to_string(), bytes: vec![3] }],
        adds: BTreeMap::from([("f".to_string(), 700)]),
    }
}

fn mark<T: serde::Serialize>(value: &T) -> Result<String, StorageError> {
    let raw = encode(value)?;
    let digest = hash_domain(HashDomain::Token, &raw).to_hex();
    Ok(format!("{} {}", raw.len(), &digest[..12]))
}

#[test]
fn what_nodes_tell_each_other_keeps_its_format() -> Result<(), StorageError> {
    let record = Versioned { version: 5, bytes: vec![9] };
    let frame = RawCasWireFrame::plain(ObjectKind::Chunk, vec![1, 2, 3]);
    let member = Member { id: 7, address: "n:1".to_string() };
    let id = ObjectId::from_bytes([1; 32]);
    let done = Committed { revision: 4, sequences: vec![1] };
    let founded = Founded { shards: 16, copies: 3 };
    let commands = [
        Command::Commit { id: 1, commit: commit(), seen: Some(3) },
        Command::Prepare { id: 1, decider: 2, part: commit(), at_ns: -5 },
        Command::Decide { id: 1, part: commit(), others: vec![1, 2], at_ns: 5, seen: None },
        Command::Settle { id: 1, at_ns: 5 },
        Command::Finish { id: 1, go: true },
        Command::Forget { ids: vec![1, 2] },
        Command::Load { records: vec![("k".to_string(), record.clone())], revision: 8 },
    ];
    let mut marks = commands.iter().map(mark).collect::<Result<Vec<_>, _>>()?;
    let answers = [
        Answer::Done,
        Answer::Committed(done.clone()),
        Answer::Conflict("x".to_string()),
        Answer::Decided(Some(done)),
    ];
    marks.extend(answers.iter().map(mark).collect::<Result<Vec<_>, _>>()?);
    let asks = [
        Ask::Applied(1),
        Ask::Check(1, commit().guards),
        Ask::Read(1, "k".to_string()),
        Ask::Scan(1, "k".to_string(), None, 5),
        Ask::Follow(1, 2),
        Ask::Join(member.clone()),
        Ask::Leave(7, true),
        Ask::Keep(vec![frame.clone()]),
        Ask::Fetch(vec![id]),
        Ask::Status,
        Ask::MayLead(3),
        Ask::Confirm(3, 7, VoteOf::<Oak>::new_committed(4, 2)),
        Ask::Moved(member.clone()),
    ];
    marks.extend(asks.iter().map(mark).collect::<Result<Vec<_>, _>>()?);
    let replies = [
        Reply::Barrier(1),
        Reply::Record(Some(record)),
        Reply::Joined(founded),
        Reply::Frames(vec![frame], vec![id]),
        Reply::Elsewhere(Some(member)),
        Reply::Failed("x".to_string()),
        Reply::TooMuch,
    ];
    marks.extend(replies.iter().map(mark).collect::<Result<Vec<_>, _>>()?);
    let known: Vec<&str> = include_str!("formats.txt").lines().collect();
    assert_eq!(
        marks, known,
        "nodes of the last version could not understand this one; add new variants at the end \
         instead of changing old ones"
    );
    Ok(())
}
