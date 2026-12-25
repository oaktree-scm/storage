use crate::StorageError;
use crate::known::Known;
use crate::meta_store::{
    Append, Commit, Guard, Snapshot, counter_key, range_fingerprint, stream_key,
};
use crate::mvcc_catalog::{
    DerivedSlot, EVENTS, NewEvent, OPLOG, REF_LOCKS, REFS, RefCasRequest, RefOpLogEntry,
};
use oaktree_core::{validate_kv_component, validate_ref_name};
use oaktree_crypto::ObjectId;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::cell::OnceCell;
use std::collections::BTreeMap;
use std::ops::{Bound, ControlFlow};
use std::sync::Arc;

pub const LARGEST_PAGE: usize = 1000;
const MOST_AT_ONCE: usize = 64;
pub const DERIVED: &str = "derived";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendIndex(pub usize);

pub struct Transaction {
    snapshot: Box<dyn Snapshot>,
    known: Arc<Known>,
    reads: BTreeMap<String, Option<u64>>,
    ranges: Vec<Guard>,
    writes: BTreeMap<String, Option<Vec<u8>>>,
    appends: Vec<Append>,
    disturbance: OnceCell<String>,
}

pub fn record_key(space: &str, key: &str) -> Result<String, StorageError> {
    validate_kv_component(space)?;
    validate_kv_component(key)?;
    Ok(format!("{space}\0{key}"))
}

pub fn ref_key(space: &str, repo_ns: &str, ref_name: &str) -> Result<String, StorageError> {
    validate_kv_component(repo_ns)?;
    validate_ref_name(ref_name)?;
    Ok(format!("{space}\0{repo_ns}\0{ref_name}"))
}

pub fn derived_key(
    slot: DerivedSlot,
    changeset_id: &ObjectId,
    subkey: &str,
) -> Result<String, StorageError> {
    validate_kv_component(subkey)?;
    Ok(format!(
        "{DERIVED}\0{}\0{}\0{subkey}",
        slot.key_prefix(),
        changeset_id.to_hex()
    ))
}

pub fn event_stream(owner: &str) -> Result<String, StorageError> {
    record_key(EVENTS, owner)
}

impl Transaction {
    pub(crate) fn new(snapshot: Box<dyn Snapshot>, known: Arc<Known>) -> Self {
        Self {
            snapshot,
            known,
            reads: BTreeMap::new(),
            ranges: Vec::new(),
            writes: BTreeMap::new(),
            appends: Vec::new(),
            disturbance: OnceCell::new(),
        }
    }

    pub fn disturbance(&self) -> Option<String> {
        self.disturbance.get().cloned()
    }

    fn noting<T>(&self, outcome: Result<T, StorageError>) -> Result<T, StorageError> {
        if let Err(StorageError::Conflict(subject)) = &outcome {
            self.disturbance.get_or_init(|| subject.clone());
        }
        outcome
    }

    pub fn into_commit(self) -> Commit {
        let records = self
            .reads
            .into_iter()
            .map(|(key, version)| Guard::Record { key, version });
        Commit {
            guards: records.chain(self.ranges).collect(),
            writes: self.writes,
            appends: self.appends,
        }
    }

    pub fn revision_for(&self, space: &str, key: &str) -> Result<u64, StorageError> {
        self.noting(self.snapshot.revision_for(&record_key(space, key)?))
    }

    pub fn read_raw(&mut self, key: &str) -> Result<Option<Vec<u8>>, StorageError> {
        if let Some(pending) = self.writes.get(key) {
            return Ok(pending.clone());
        }
        let found = self.noting(self.snapshot.read(key))?;
        self.reads
            .insert(key.to_string(), found.as_ref().map(|r| r.version));
        Ok(found.map(|r| r.bytes))
    }

    pub fn version_of(&mut self, space: &str, key: &str) -> Result<Option<u64>, StorageError> {
        let key = record_key(space, key)?;
        if let Some(pending) = self.writes.get(&key) {
            return Ok(pending.as_ref().map(|_| u64::MAX));
        }
        self.read_raw(&key)?;
        Ok(self.reads.get(&key).copied().flatten())
    }

    pub fn write_raw(&mut self, key: String, bytes: Option<Vec<u8>>) {
        self.writes.insert(key, bytes);
    }

    pub fn get<T: DeserializeOwned>(
        &mut self,
        space: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        self.read_raw(&record_key(space, key)?)?
            .map(|bytes| Ok(serde_json::from_slice(&bytes)?))
            .transpose()
    }

    pub fn get_known<T: DeserializeOwned + Clone + Send + Sync + 'static>(
        &mut self,
        space: &str,
        key: &str,
    ) -> Result<Option<T>, StorageError> {
        let key = record_key(space, key)?;
        let Some(bytes) = self.read_raw(&key)? else {
            return Ok(None);
        };
        let version = (!self.writes.contains_key(&key))
            .then(|| self.reads.get(&key).copied().flatten())
            .flatten();
        if let Some(version) = version
            && let Some(known) = self.known.get::<T>(&key, version)
        {
            return Ok(Some(T::clone(&known)));
        }
        let value: T = serde_json::from_slice(&bytes)?;
        if let Some(version) = version {
            self.known.keep(key, version, bytes.len(), Arc::new(value.clone()));
        }
        Ok(Some(value))
    }

    pub fn put<T: Serialize>(
        &mut self,
        space: &str,
        key: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        self.write_raw(record_key(space, key)?, Some(serde_json::to_vec(value)?));
        Ok(())
    }

    pub fn delete(&mut self, space: &str, key: &str) -> Result<(), StorageError> {
        self.write_raw(record_key(space, key)?, None);
        Ok(())
    }

    pub fn list<T: DeserializeOwned>(
        &mut self,
        space: &str,
        key_prefix: &str,
        after_key: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, T)>, StorageError> {
        let prefix = record_key(space, key_prefix)?;
        let after = after_key.map(|key| record_key(space, key)).transpose()?;
        let space_len = space.len() + 1;
        self.scan_raw(&prefix, after.as_deref(), limit)?
            .into_iter()
            .map(|(key, bytes)| Ok((key[space_len..].to_string(), serde_json::from_slice(&bytes)?)))
            .collect()
    }

    pub fn each<T: DeserializeOwned>(
        &mut self,
        space: &str,
        key_prefix: &str,
        after_key: Option<&str>,
        at_once: usize,
        mut work: impl FnMut(String, T, usize) -> ControlFlow<()>,
    ) -> Result<(), StorageError> {
        let prefix = record_key(space, key_prefix)?;
        let mut after = after_key.map(|key| record_key(space, key)).transpose()?;
        let space_len = space.len() + 1;
        let at_once = at_once.clamp(1, MOST_AT_ONCE);
        loop {
            let some = self.scan_raw(&prefix, after.as_deref(), at_once)?;
            let is_last = some.len() < at_once;
            after = some.last().map(|(key, _)| key.clone());
            for (key, bytes) in some {
                let item = serde_json::from_slice(&bytes)?;
                if work(key[space_len..].to_string(), item, bytes.len()).is_break() {
                    return Ok(());
                }
            }
            if is_last {
                return Ok(());
            }
        }
    }

    pub fn scan_raw(
        &mut self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(String, Vec<u8>)>, StorageError> {
        let start = match after {
            Some(after) if after >= prefix => Bound::Excluded(after),
            _ => Bound::Included(prefix),
        };
        let pending: Vec<(String, Option<Vec<u8>>)> = self
            .writes
            .range::<str, _>((start, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        let fetch = limit.saturating_add(pending.len());
        let page = self.noting(self.snapshot.scan(prefix, after, fetch))?;
        if self.snapshot.holds_all_of(prefix) {
            self.ranges.push(Guard::Range {
                prefix: prefix.to_string(),
                after: after.map(str::to_owned),
                limit: fetch,
                fingerprint: range_fingerprint(&page),
            });
        } else {
            for (key, record) in &page {
                self.reads.insert(key.clone(), Some(record.version));
            }
        }
        let last_seen = (page.len() == fetch)
            .then(|| page.last().map(|(key, _)| key.clone()))
            .flatten();
        let mut merged: BTreeMap<String, Vec<u8>> = page
            .into_iter()
            .map(|(key, record)| (key, record.bytes))
            .collect();
        for (key, value) in pending {
            if last_seen.as_ref().is_some_and(|last| &key > last) {
                continue;
            }
            match value {
                Some(bytes) => {
                    merged.insert(key, bytes);
                }
                None => {
                    merged.remove(&key);
                }
            }
        }
        Ok(merged.into_iter().take(limit).collect())
    }

    pub fn append(&mut self, stream: String, bytes: Vec<u8>) -> AppendIndex {
        self.appends.push(Append { stream, bytes });
        AppendIndex(self.appends.len() - 1)
    }

    pub fn next_number(&mut self, space: &str, key: &str) -> Result<u64, StorageError> {
        let next = self.get::<u64>(space, key)?.unwrap_or(0) + 1;
        self.put(space, key, &next)?;
        Ok(next)
    }

    pub fn emit(&mut self, event: &NewEvent) -> Result<AppendIndex, StorageError> {
        let stream = event_stream(&event.owner)?;
        Ok(self.append(stream, serde_json::to_vec(event)?))
    }

    pub fn ref_target(
        &mut self,
        repo_ns: &str,
        ref_name: &str,
    ) -> Result<Option<ObjectId>, StorageError> {
        self.read_raw(&ref_key(REFS, repo_ns, ref_name)?)?
            .map(|bytes| parse_object_id(&bytes))
            .transpose()
    }

    pub fn is_ref_locked(&mut self, repo_ns: &str, ref_name: &str) -> Result<bool, StorageError> {
        Ok(self.read_raw(&ref_key(REF_LOCKS, repo_ns, ref_name)?)?.is_some())
    }

    pub fn lock_ref(
        &mut self,
        repo_ns: &str,
        ref_name: &str,
        reason: &str,
    ) -> Result<(), StorageError> {
        validate_kv_component(reason)?;
        let key = ref_key(REF_LOCKS, repo_ns, ref_name)?;
        self.write_raw(key, Some(reason.as_bytes().to_vec()));
        Ok(())
    }

    pub fn unlock_ref(&mut self, repo_ns: &str, ref_name: &str) -> Result<bool, StorageError> {
        let existed = self.is_ref_locked(repo_ns, ref_name)?;
        self.write_raw(ref_key(REF_LOCKS, repo_ns, ref_name)?, None);
        Ok(existed)
    }

    pub fn move_ref(&mut self, change: RefCasRequest<'_>) -> Result<AppendIndex, StorageError> {
        let RefCasRequest {
            repo_ns, ref_name, ..
        } = change;
        validate_kv_component(change.principal)?;
        if self.is_ref_locked(repo_ns, ref_name)? {
            return Err(StorageError::WormImmutableRef(ref_name.to_string()));
        }
        let actual = self.ref_target(repo_ns, ref_name)?;
        if actual != change.expected {
            return Err(StorageError::CasMismatch {
                ref_name: ref_name.to_string(),
                expected: change.expected,
                actual,
            });
        }
        self.write_raw(
            ref_key(REFS, repo_ns, ref_name)?,
            change.new_target.map(|id| id.as_bytes().to_vec()),
        );
        let entry = RefOpLogEntry {
            seq: 0,
            timestamp_ns: change.timestamp_ns,
            principal: change.principal.to_string(),
            ref_name: ref_name.to_string(),
            old_target: actual,
            new_target: change.new_target,
            reason: change.reason.to_string(),
        };
        let stream = record_key(OPLOG, repo_ns)?;
        Ok(self.append(stream, serde_json::to_vec(&entry)?))
    }

    pub fn derived(
        &mut self,
        slot: DerivedSlot,
        changeset_id: &ObjectId,
        subkey: &str,
    ) -> Result<Option<ObjectId>, StorageError> {
        self.read_raw(&derived_key(slot, changeset_id, subkey)?)?
            .map(|bytes| parse_object_id(&bytes))
            .transpose()
    }

    pub fn put_derived(
        &mut self,
        slot: DerivedSlot,
        changeset_id: &ObjectId,
        subkey: &str,
        derived_id: &ObjectId,
    ) -> Result<(), StorageError> {
        let key = derived_key(slot, changeset_id, subkey)?;
        self.write_raw(key, Some(derived_id.as_bytes().to_vec()));
        Ok(())
    }

    pub fn last_sequence(&self, stream: &str) -> Result<u64, StorageError> {
        let counter = self.noting(self.snapshot.read(&counter_key(stream)))?;
        Ok(counter.map_or(0, |held| held.version))
    }

    pub fn read_stream(
        &mut self,
        stream: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>, StorageError> {
        let prefix = format!("{stream}\0");
        let start = stream_key(stream, after);
        self.scan_raw(&prefix, Some(&start), limit)?
            .into_iter()
            .map(|(key, bytes)| Ok((parse_sequence(&key)?, bytes)))
            .collect()
    }
}

pub fn parse_sequence(key: &str) -> Result<u64, StorageError> {
    key.rsplit('\0')
        .next()
        .and_then(|digits| digits.parse().ok())
        .ok_or_else(|| StorageError::Database("stream entry has no sequence number".to_string()))
}

pub fn derived_subject(key: &str) -> Result<ObjectId, StorageError> {
    let subject = key.split('\0').nth(2).and_then(|text| text.parse().ok());
    subject.ok_or_else(|| StorageError::CorruptFrame(format!("{key:?} names no object")))
}

pub fn parse_object_id(bytes: &[u8]) -> Result<ObjectId, StorageError> {
    let raw: [u8; 32] = bytes
        .try_into()
        .map_err(|_| StorageError::Database("stored object id is not 32 bytes".to_string()))?;
    Ok(ObjectId::from_bytes(raw))
}
