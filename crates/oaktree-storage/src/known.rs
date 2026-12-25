use std::any::Any;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, MutexGuard};

const SHELVES: usize = 64;
const ROOM_PER_SHELF: usize = 512 << 10;
const LARGEST_KEPT: usize = 64 << 10;

struct Kept {
    version: u64,
    size: usize,
    value: Arc<dyn Any + Send + Sync>,
}

#[derive(Default)]
struct Shelf {
    kept: HashMap<String, Kept>,
    size: usize,
}

impl Shelf {
    fn remove(&mut self, key: &str) {
        if let Some(old) = self.kept.remove(key) {
            self.size -= old.size;
        }
    }
}

pub struct Known {
    shelves: Vec<Mutex<Shelf>>,
    places: RandomState,
}

impl Default for Known {
    fn default() -> Self {
        Self {
            shelves: (0..SHELVES).map(|_| Mutex::default()).collect(),
            places: RandomState::new(),
        }
    }
}

impl Known {
    fn shelf(&self, key: &str) -> MutexGuard<'_, Shelf> {
        let place = self.places.hash_one(key) % SHELVES as u64;
        self.shelves[place as usize].lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get<T: Send + Sync + 'static>(&self, key: &str, version: u64) -> Option<Arc<T>> {
        let value = {
            let shelf = self.shelf(key);
            let held = shelf.kept.get(key).filter(|held| held.version == version)?;
            Arc::clone(&held.value)
        };
        value.downcast().ok()
    }

    pub fn keep<T: Send + Sync + 'static>(
        &self,
        key: String,
        version: u64,
        bytes: usize,
        value: Arc<T>,
    ) {
        let size = 2 * (key.len() + bytes) + size_of::<Kept>();
        if size > LARGEST_KEPT {
            return;
        }
        let mut shelf = self.shelf(&key);
        shelf.remove(&key);
        while shelf.size + size > ROOM_PER_SHELF
            && let Some(any) = shelf.kept.keys().next().cloned()
        {
            shelf.remove(&any);
        }
        shelf.size += size;
        shelf.kept.insert(
            key,
            Kept {
                version,
                size,
                value,
            },
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MvccCatalog, StorageError, Transaction};

    #[test]
    fn only_the_same_version_of_the_same_kind_is_known() {
        let known = Known::default();
        known.keep("a".to_string(), 3, 10, Arc::new(7u32));
        assert_eq!(known.get::<u32>("a", 3).as_deref(), Some(&7));
        assert!(known.get::<u32>("a", 2).is_none());
        assert!(known.get::<u32>("a", 4).is_none());
        assert!(known.get::<u64>("a", 3).is_none());
        assert!(known.get::<u32>("b", 3).is_none());
        known.keep("a".to_string(), 4, 10, Arc::new(8u32));
        assert!(known.get::<u32>("a", 3).is_none());
        assert_eq!(known.get::<u32>("a", 4).as_deref(), Some(&8));
    }

    #[test]
    fn a_known_record_is_always_what_the_store_holds() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let catalog = MvccCatalog::open(dir.path().join("catalog.redb"))?;
        let both = |tx: &mut Transaction, key: &str| -> Result<Option<u64>, StorageError> {
            let known: Option<u64> = tx.get_known("space", key)?;
            assert_eq!(known, tx.get("space", key)?);
            Ok(known)
        };
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..4u64)
                .map(|own| {
                    let (catalog, both) = (&catalog, &both);
                    scope.spawn(move || -> Result<(), StorageError> {
                        for turn in 0..60 {
                            let key = format!("k{}", (own + turn) % 3);
                            catalog.look(|tx| both(tx, &key))?;
                            catalog.transact(|tx| {
                                let held = both(tx, &key)?;
                                if turn % 7 == 0 {
                                    tx.delete("space", &key)?;
                                } else {
                                    tx.put("space", &key, &(held.unwrap_or(0) + 1))?;
                                }
                                both(tx, &key)
                            })?;
                        }
                        Ok(())
                    })
                })
                .collect();
            for worker in workers {
                worker.join().map_err(|_| "a worker stopped")??;
            }
            Ok(())
        })
    }

    #[test]
    fn what_is_known_stays_within_its_room() {
        let known = Known::default();
        known.keep("huge".to_string(), 1, LARGEST_KEPT, Arc::new(0u32));
        assert!(known.get::<u32>("huge", 1).is_none());
        for turn in 0..50_000u32 {
            known.keep(format!("{}", turn % 30_000), u64::from(turn), 2_000, Arc::new(turn));
        }
        for shelf in &known.shelves {
            let shelf = shelf.lock().unwrap_or_else(|e| e.into_inner());
            assert!(shelf.size <= ROOM_PER_SHELF && !shelf.kept.is_empty());
            assert_eq!(shelf.size, shelf.kept.values().map(|held| held.size).sum::<usize>());
        }
    }
}
