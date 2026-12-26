use oaktree_core::{ObjectKind, RawCasWireFrame};
use oaktree_crypto::ObjectId;
use oaktree_storage::{
    Copies, ObjectSource, Past, SegmentCas, SegmentCasConfig, StorageError, pack_frame,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Tested = Result<(), Box<dyn std::error::Error + Send + Sync>>;

fn small() -> SegmentCasConfig {
    SegmentCasConfig {
        max_segment_bytes: 64 * 1024,
        ..SegmentCasConfig::default()
    }
}

fn contents(at: u32) -> Vec<u8> {
    let mut state = u64::from(at) + 1;
    (0..4000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn size_on_disk(root: &std::path::Path) -> std::io::Result<u64> {
    std::fs::read_dir(root)?.map(|entry| Ok(entry?.metadata()?.len())).sum()
}

#[test]
fn unwanted_objects_are_removed_and_the_rest_stay_readable() -> Tested {
    let dir = tempfile::tempdir()?;
    let cas = SegmentCas::open(dir.path(), small())?;
    let ids: Vec<ObjectId> = (0..200)
        .map(|at| cas.put(ObjectKind::Chunk, &contents(at)))
        .collect::<Result<_, _>>()?;
    let before = size_on_disk(dir.path())?;
    let unwanted: HashSet<ObjectId> = ids.iter().skip(1).step_by(2).copied().collect();
    let first = cas.collect(&unwanted, Duration::from_secs(3600))?;
    assert_eq!((first.condemned, first.removed), (100, 0));
    assert!(ids.iter().all(|id| cas.get(id).is_ok()), "nothing goes before the grace period");
    cas.put_batch(&[(ObjectKind::Chunk, contents(1))])?;
    assert_eq!(cas.collect(&unwanted, Duration::from_secs(3600))?.condemned, 100);
    cas.put_batch(&[(ObjectKind::Chunk, contents(1))])?;
    assert!(cas.is_wanted_here(&ids[1]), "storing an object again saves it");
    let stop = AtomicBool::new(false);
    let second = std::thread::scope(|scope| {
        let reader = scope.spawn(|| -> Result<(), StorageError> {
            while !stop.load(Ordering::Relaxed) {
                for id in ids.iter().step_by(2) {
                    cas.get(id)?;
                }
            }
            Ok(())
        });
        let writer = scope.spawn(|| -> Result<Vec<ObjectId>, StorageError> {
            let mut written = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let next = 1000 + written.len() as u32;
                written.push(cas.put(ObjectKind::Chunk, &contents(next))?);
            }
            Ok(written)
        });
        let mut still: HashSet<ObjectId> = unwanted.clone();
        still.remove(&ids[1]);
        let second = cas.collect(&still, Duration::ZERO);
        stop.store(true, Ordering::Relaxed);
        drop(reader.join().map(|read| assert!(read.is_ok(), "{read:?}")));
        let written = writer.join().unwrap_or_else(|_| Ok(Vec::new()));
        assert!(written.is_ok_and(|ids| !ids.is_empty() && ids.iter().all(|id| cas.get(id).is_ok())));
        second
    })?;
    assert_eq!(second.removed, 99);
    assert!(size_on_disk(dir.path())? < before * 7 / 10);
    drop(cas);
    let cas = SegmentCas::open(dir.path(), small())?;
    for (at, id) in ids.iter().enumerate() {
        if at % 2 == 0 || at == 1 {
            assert_eq!(cas.get(id)?.data, contents(at as u32));
        }
    }
    assert!(cas.check_integrity().is_intact());
    Ok(())
}

#[derive(Default)]
struct Shelf {
    frames: Mutex<HashMap<ObjectId, RawCasWireFrame>>,
    is_down: AtomicBool,
}

impl Copies for Shelf {
    fn keep(&self, frames: &[RawCasWireFrame]) -> Result<(), StorageError> {
        if self.is_down.load(Ordering::Relaxed) {
            return Err(StorageError::Unavailable("no copy could be made".to_string()));
        }
        let mut held = self.frames.lock().unwrap_or_else(|e| e.into_inner());
        held.extend(frames.iter().map(|frame| (frame.id, frame.clone())));
        Ok(())
    }

    fn kept_lately(&self, _: &ObjectId) -> bool {
        false
    }
}

impl ObjectSource for Shelf {
    fn fetch(
        &self,
        wanted: &[ObjectId],
        keep: &mut dyn FnMut(&[RawCasWireFrame]) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        for id in wanted {
            let held = self.frames.lock().unwrap_or_else(|e| e.into_inner()).get(id).cloned();
            keep(&[held.ok_or(StorageError::NotFound(*id))?])?;
        }
        Ok(())
    }

    fn past(&self, _: &ObjectId, _: usize) -> Result<Option<Past>, StorageError> {
        Ok(None)
    }

    fn is_peer(&self) -> bool {
        true
    }
}

#[test]
fn nothing_counts_as_stored_until_a_copy_exists_and_damage_heals() -> Tested {
    let dir = tempfile::tempdir()?;
    let cas = SegmentCas::open(dir.path(), SegmentCasConfig::default())?;
    let shelf = Arc::new(Shelf::default());
    assert!(cas.copy_to(Arc::clone(&shelf) as Arc<dyn Copies>));
    assert!(cas.upstream().install(Arc::clone(&shelf) as Arc<dyn ObjectSource>));
    shelf.is_down.store(true, Ordering::Relaxed);
    assert!(cas.put(ObjectKind::Chunk, &contents(1)).is_err());
    assert!(cas.ids().iter().all(|id| !cas.is_safe(id)));
    shelf.is_down.store(false, Ordering::Relaxed);
    let id = cas.put(ObjectKind::Chunk, &contents(1))?;
    assert!(shelf.frames.lock().unwrap_or_else(|e| e.into_inner()).contains_key(&id));
    let blob = cas.put_blob_bytes(&contents(2).repeat(40))?;
    for entry in std::fs::read_dir(dir.path())? {
        let path = entry?.path();
        if path.extension().is_some_and(|kind| kind == "oakpack") {
            let mut raw = std::fs::read(&path)?;
            raw[200] ^= 0xff;
            std::fs::write(&path, raw)?;
        }
    }
    assert_eq!(cas.get(&id)?.data, contents(1));
    assert_eq!(cas.get_blob_bytes(&blob)?, contents(2).repeat(40));
    assert!(cas.check_integrity().is_intact());
    Ok(())
}

#[test]
fn a_description_without_its_parts_does_not_stop_the_contents_from_being_kept() -> Tested {
    let dir = tempfile::tempdir()?;
    let cas = SegmentCas::open(dir.path(), SegmentCasConfig::default())?;
    let text = contents(3).repeat(40);
    let (id, objects) = cas.encode_blob(&text);
    let (kind, description) = objects.last().ok_or("no description")?;
    cas.put_raw_wire_batch_verified(&[pack_frame(*kind, description)?])?;
    assert!(cas.contains(&id) && cas.get_blob_bytes(&id).is_err());
    assert_eq!(cas.put_blob_bytes(&text)?, id);
    assert_eq!(cas.get_blob_bytes(&id)?, text);
    Ok(())
}
