use oaktree_crypto::{HashDomain, ObjectId, hash_domain};
use oaktree_storage::{MvccCatalog, NewEvent, RefCasRequest, StorageError, Transaction};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn id(label: &str) -> ObjectId {
    hash_domain(HashDomain::Changeset, label.as_bytes())
}

fn open() -> Result<(tempfile::TempDir, MvccCatalog), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let catalog = MvccCatalog::open(dir.path().join("catalog.redb"))?;
    Ok((dir, catalog))
}

fn change<'a>(name: &'a str, from: Option<ObjectId>, to: Option<ObjectId>) -> RefCasRequest<'a> {
    RefCasRequest {
        repo_ns: "repo-1",
        ref_name: name,
        expected: from,
        new_target: to,
        principal: "alice",
        timestamp_ns: 1,
        reason: "test",
    }
}

fn put<T: serde::Serialize>(catalog: &MvccCatalog, key: &str, value: &T) -> Result<(), StorageError> {
    catalog.transact(|tx| tx.put("space", key, value)).map(|_| ())
}

#[test]
fn a_transaction_applies_whole_or_not_at_all() -> TestResult {
    let (_dir, catalog) = open()?;
    let failed: Result<((), _), StorageError> = catalog.transact(|tx| {
        tx.put("space", "first", &1u32)?;
        tx.move_ref(change("heads/main", Some(id("absent")), Some(id("next"))))?;
        Ok(())
    });
    assert!(matches!(failed, Err(StorageError::CasMismatch { .. })));
    assert_eq!(catalog.get_json::<u32>("space", "first")?, None);
    assert_eq!(catalog.revision(), 0);

    catalog.transact(|tx| -> Result<(), StorageError> {
        tx.put("space", "first", &1u32)?;
        tx.move_ref(change("heads/main", None, Some(id("one"))))?;
        tx.move_ref(change("heads/main", Some(id("one")), Some(id("two"))))?;
        Ok(())
    })?;
    assert_eq!(catalog.get_json::<u32>("space", "first")?, Some(1));
    assert_eq!(catalog.get_ref("repo-1", "heads/main")?, Some(id("two")));
    let log = catalog.read_oplog("repo-1", 0, 10)?;
    assert_eq!(log.iter().map(|e| e.seq).collect::<Vec<_>>(), [1, 2]);
    assert_eq!(log[1].old_target, Some(id("one")));
    Ok(())
}

#[test]
fn a_stale_read_or_a_changed_listing_forces_a_retry() -> TestResult {
    let (_dir, catalog) = open()?;
    put(&catalog, "balance", &10u64)?;
    let mut stale = catalog.begin()?;
    let seen: Option<u64> = stale.get("space", "balance")?;
    stale.put("space", "copy", &seen)?;
    put(&catalog, "balance", &10u64)?;
    assert!(matches!(catalog.commit(stale), Err(StorageError::Conflict(_))));

    let mut lister = catalog.begin()?;
    let members: Vec<(String, u64)> = lister.list("space", "", None, 100)?;
    lister.put("other", "count", &members.len())?;
    put(&catalog, "newcomer", &1u64)?;
    assert!(matches!(catalog.commit(lister), Err(StorageError::Conflict(_))));
    Ok(())
}

#[test]
fn a_transaction_sees_its_own_writes_in_order() -> TestResult {
    let (_dir, catalog) = open()?;
    for key in ["a", "b", "c", "d"] {
        put(&catalog, key, &key)?;
    }
    let mut tx = catalog.begin()?;
    tx.delete("space", "b")?;
    tx.put("space", "bb", &"bb")?;
    tx.put("space", "z", &"z")?;
    let keys = |page: Vec<(String, String)>| page.into_iter().map(|(k, _)| k).collect::<Vec<_>>();
    assert_eq!(keys(tx.list("space", "", None, 3)?), ["a", "bb", "c"]);
    assert_eq!(keys(tx.list("space", "", Some("c"), 3)?), ["d", "z"]);
    assert_eq!(tx.get::<String>("space", "b")?, None);
    Ok(())
}

#[test]
fn concurrent_increments_never_lose_an_update() -> TestResult {
    let (_dir, catalog) = open()?;
    let catalog = Arc::new(catalog);
    let attempts = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..25 {
                    let done = catalog.transact(|tx: &mut Transaction| {
                        attempts.fetch_add(1, Ordering::Relaxed);
                        tx.next_number("space", "counter")
                    });
                    assert!(done.is_ok());
                }
            });
        }
    });
    assert_eq!(catalog.get_json::<u64>("space", "counter")?, Some(200));
    assert!(attempts.load(Ordering::Relaxed) >= 200);
    Ok(())
}

#[test]
fn totals_grow_without_anyone_waiting() -> TestResult {
    let (_dir, catalog) = open()?;
    let attempts = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for amount in 0..25 {
                    let done = catalog.transact(|tx: &mut Transaction| {
                        attempts.fetch_add(1, Ordering::Relaxed);
                        let before = tx.total("space", "total")?;
                        tx.add("space", "total", amount)?;
                        assert_eq!(tx.total("space", "total")?, before + amount);
                        Ok::<_, StorageError>(())
                    });
                    assert!(done.is_ok());
                }
            });
        }
    });
    assert_eq!(attempts.load(Ordering::Relaxed), 200);
    assert_eq!(catalog.get_json::<u64>("space", "total")?, Some(8 * 300));
    Ok(())
}

#[test]
fn locked_refs_hostile_names_and_old_stores_are_refused() -> TestResult {
    let (dir, catalog) = open()?;
    catalog.compare_and_swap_ref(change("tags/v1", None, Some(id("one"))))?;
    catalog.transact(|tx: &mut Transaction| tx.lock_ref("repo-1", "tags/v1", "release"))?;
    let hijack = catalog.compare_and_swap_ref(change("tags/v1", Some(id("one")), Some(id("two"))));
    assert!(matches!(hijack, Err(StorageError::WormImmutableRef(_))));
    assert!(catalog.get_ref("repo-1\0evil", "heads/main").is_err());
    assert!(catalog.get_ref("repo-1", "heads/main\0evil").is_err());

    let busy = MvccCatalog::open(dir.path().join("catalog.redb"));
    assert!(matches!(busy, Err(StorageError::StoreBusy(_))));

    let old_path = dir.path().join("old.redb");
    let old = redb::Database::create(&old_path)?;
    let transaction = old.begin_write()?;
    transaction.open_table(redb::TableDefinition::<&str, u64>::new("refs_v1"))?;
    transaction.commit()?;
    drop(old);
    let before = std::fs::read(&old_path)?;
    let refused = MvccCatalog::open(&old_path);
    assert!(matches!(refused, Err(StorageError::UnsupportedFormat(_))));
    assert_eq!(before.len(), std::fs::read(&old_path)?.len());
    Ok(())
}

#[test]
fn events_are_ordered_and_kept_apart_per_owner() -> TestResult {
    let (_dir, catalog) = open()?;
    let event = |owner: &str, kind: &str| NewEvent {
        timestamp_ns: 5,
        owner: owner.to_string(),
        kind: kind.to_string(),
        actor: "alice".to_string(),
        detail: serde_json::Value::Null,
    };
    catalog.transact(|tx| -> Result<(), StorageError> {
        tx.emit(&event("r_1", "first"))?;
        tx.emit(&event("r_2", "elsewhere"))?;
        tx.emit(&event("r_1", "second"))?;
        Ok(())
    })?;
    let seen = catalog.read_events("r_1", 0, 10)?;
    let kinds: Vec<(u64, &str)> = seen.iter().map(|e| (e.seq, e.event.kind.as_str())).collect();
    assert_eq!(kinds, [(1, "first"), (2, "second")]);
    assert_eq!(catalog.read_events("r_1", 1, 10)?.len(), 1);
    Ok(())
}
