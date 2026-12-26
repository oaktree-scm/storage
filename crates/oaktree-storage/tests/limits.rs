use oaktree_core::{Changeset, FileMode, FileMutation, ObjectKind, RawCasWireFrame, RepoPath};
use oaktree_crypto::{HashDomain, ObjectId, hash_domain};
use oaktree_storage::{
    LARGEST_COMMIT, MvccCatalog, SegmentCas, SegmentCasConfig, StorageError, pack_frame,
    unpack_frame,
};
use std::collections::BTreeMap;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn id(number: usize) -> ObjectId {
    hash_domain(HashDomain::Blob, &number.to_le_bytes())
}

fn change(parents: usize, notes: usize, files: usize) -> Result<Changeset, StorageError> {
    let mut mutations = BTreeMap::new();
    for number in 0..files {
        let file = FileMutation::Upsert { blob_id: id(0), mode: FileMode::Regular, size: 1 };
        mutations.insert(RepoPath::new(format!("f{number}"))?, file);
    }
    Ok(Changeset {
        parents: (0..parents).map(id).collect(),
        depth: 1,
        author: "alice".to_string(),
        author_key_id: [0; 16],
        timestamp_ns: 1,
        message: "change".to_string(),
        metadata: (0..notes).map(|n| (format!("k{n}"), "v".to_string())).collect(),
        mutations,
        signature: None,
    })
}

#[test]
fn a_change_is_only_kept_if_it_can_be_read_again() -> TestResult {
    let dir = tempfile::tempdir()?;
    let cas = SegmentCas::open(dir.path(), SegmentCasConfig::default())?;
    for (parents, notes, files) in [(64, 0, 1), (1, 1_024, 1), (1, 0, 500_000)] {
        let fine = change(parents, notes, files)?;
        assert!(cas.get_changeset(&cas.put_changeset(&fine)?)? == fine);
    }
    for (parents, notes, files) in [(65, 0, 1), (1, 1_025, 1), (1, 0, 500_001)] {
        let error = cas.put_changeset(&change(parents, notes, files)?).err();
        let told = error.map(|e| e.to_string()).unwrap_or_default();
        assert!(told.contains("one change may have at most"), "{told}");
    }
    let mut change = change(1, 0, 1)?;
    for (size, fine) in [(1 << 20, true), ((1 << 20) + 1, false)] {
        change.message = "m".repeat(size);
        assert_eq!(cas.put_changeset(&change).is_ok(), fine);
    }
    Ok(())
}

#[test]
fn an_object_over_the_limit_is_refused_however_it_arrives() -> TestResult {
    let dir = tempfile::tempdir()?;
    let config = SegmentCasConfig { max_object_bytes: 1_000, ..SegmentCasConfig::default() };
    let cas = SegmentCas::open(dir.path(), config)?;
    let (fits, over) = (vec![7u8; 1_000], vec![7u8; 1_001]);
    let too_large = |outcome: Result<(), StorageError>| {
        matches!(outcome, Err(StorageError::SizeLimitExceeded { .. }))
    };
    let kept = cas.put(ObjectKind::Chunk, &fits)?;
    assert_eq!(cas.get(&kept)?.data, fits);
    assert!(too_large(cas.put(ObjectKind::Chunk, &over).map(|_| ())));
    let batch = [(ObjectKind::Chunk, vec![1]), (ObjectKind::Chunk, over.clone())];
    assert!(too_large(cas.put_batch(&batch).map(|_| ())));
    for frame in [
        RawCasWireFrame::plain(ObjectKind::Chunk, over.clone()),
        pack_frame(ObjectKind::Chunk, &over)?,
    ] {
        assert!(too_large(cas.put_raw_wire_batch_verified(std::slice::from_ref(&frame))));
        for claimed in [0, 10, 999, 1_000] {
            let lying = RawCasWireFrame { raw_len: claimed, ..frame.clone() };
            assert!(cas.put_raw_wire_batch_verified(std::slice::from_ref(&lying)).is_err(), "claims {claimed}");
            assert!(!cas.contains(&lying.id));
        }
    }
    let renamed = RawCasWireFrame { id: id(9), ..RawCasWireFrame::plain(ObjectKind::Chunk, vec![2]) };
    let refused = cas.put_raw_wire_batch_verified(std::slice::from_ref(&renamed));
    assert!(matches!(refused, Err(StorageError::IntegrityMismatch { .. })));
    assert!(matches!(unpack_frame(&renamed), Err(StorageError::IntegrityMismatch { .. })));
    assert!(!cas.contains(&renamed.id) && !cas.contains(&hash_domain(HashDomain::Chunk, &[1])));
    Ok(())
}

#[test]
fn a_store_made_by_another_version_is_refused_and_left_alone() -> TestResult {
    let dir = tempfile::tempdir()?;
    let kept = SegmentCas::open(dir.path(), SegmentCasConfig::default())?.put(ObjectKind::Chunk, b"kept")?;
    let mark = dir.path().join("FORMAT");
    let ours = std::fs::read(&mark)?;
    std::fs::write(&mark, "oak-pack-99\n")?;
    let refused = SegmentCas::open(dir.path(), SegmentCasConfig::default());
    assert!(matches!(refused, Err(StorageError::UnsupportedFormat(_))));
    assert_eq!(std::fs::read(&mark)?, b"oak-pack-99\n");
    std::fs::write(&mark, ours)?;
    assert_eq!(SegmentCas::open(dir.path(), SegmentCasConfig::default())?.get(&kept)?.data, b"kept");
    Ok(())
}

#[test]
fn a_change_of_records_too_large_for_other_nodes_is_refused_whole() -> TestResult {
    let dir = tempfile::tempdir()?;
    let catalog = MvccCatalog::open(dir.path().join("catalog.redb"))?;
    let put = |names: usize| {
        catalog.transact(|tx| -> Result<(), StorageError> {
            (0..names).try_for_each(|name| tx.put("sys.large", &format!("{name}"), &"x".repeat(1 << 20)))
        })
    };
    let count = || catalog.look(|tx| Ok::<_, StorageError>(tx.list::<String>("sys.large", "", None, 999)?.len()));
    let refused = put(LARGEST_COMMIT >> 20);
    assert!(matches!(refused, Err(StorageError::CommitTooLarge { .. })));
    assert_eq!(count()?, 0);
    put((LARGEST_COMMIT >> 20) - 1)?;
    assert_eq!(count()?, (LARGEST_COMMIT >> 20) - 1);
    Ok(())
}
