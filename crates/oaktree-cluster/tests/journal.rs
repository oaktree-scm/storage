use oaktree_cluster::journal::{Journal, Record, Sizes};
use oaktree_storage::StorageError;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

type Any<T> = Result<T, Box<dyn std::error::Error>>;

const SMALL: Sizes = Sizes {
    part: 4096,
    spare: 8192,
    moved_at_once: 1024,
    room: 0,
};

const ROOMY: Sizes = Sizes {
    room: 700,
    ..SMALL
};

struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (self.0 >> 33) % sides
    }

    fn bytes(&mut self) -> Vec<u8> {
        let size = self.roll(300);
        (0..size).map(|_| self.roll(256) as u8).collect()
    }
}

#[derive(Default)]
struct Model {
    entries: BTreeMap<(u32, u64), Vec<u8>>,
    facts: BTreeMap<(u32, u8), Vec<u8>>,
}

impl Model {
    fn apply(&mut self, record: &Record) {
        match record {
            Record::Entry(shard, at, bytes) => drop(self.entries.insert((*shard, *at), bytes.clone())),
            Record::Fact(shard, kind, bytes) => drop(self.facts.insert((*shard, *kind), bytes.clone())),
            Record::Truncate(shard, from) => {
                self.entries.retain(|(whose, at), _| whose != shard || at < from);
            }
            Record::Purge(shard, up_to) => {
                self.entries.retain(|(whose, at), _| whose != shard || at > up_to);
            }
            Record::Remove(shard) => {
                self.entries.retain(|(whose, _), _| whose != shard);
                self.facts.retain(|(whose, _), _| whose != shard);
            }
        }
    }

    fn check(&self, journal: &Journal) -> Any<()> {
        for shard in 0..4 {
            let held = journal.read(shard, 0, u64::MAX)?;
            let own = self.entries.range((shard, 0)..=(shard, u64::MAX));
            assert!(held.iter().eq(own.map(|(_, bytes)| bytes)), "shard {shard}");
            for kind in 0..3 {
                assert_eq!(journal.fact(shard, kind).as_ref(), self.facts.get(&(shard, kind)));
            }
        }
        Ok(())
    }
}

fn parts(dir: &Path) -> Any<Vec<PathBuf>> {
    let mut all = Vec::new();
    for item in std::fs::read_dir(dir)? {
        let path = item?.path();
        if path.extension().is_some_and(|kind| kind == "log") {
            all.push(path);
        }
    }
    all.sort();
    Ok(all)
}

#[test]
fn it_remembers_exactly_what_was_written() -> Any<()> {
    for seed in 0..12 {
        let dir = tempfile::tempdir()?;
        let (mut dice, mut model) = (Dice(seed), Model::default());
        let sizes = if seed % 2 == 0 { SMALL } else { ROOMY };
        let mut next = [1u64; 4];
        let mut journal = Journal::open(dir.path(), sizes)?;
        for _ in 0..700 {
            let mut group = Vec::new();
            for _ in 0..=dice.roll(3) {
                let shard = dice.roll(4) as u32;
                let top = &mut next[shard as usize];
                match dice.roll(40) {
                    0 => {
                        *top = top.saturating_sub(dice.roll(6)).max(1);
                        group.push(Record::Truncate(shard, *top));
                    }
                    1 | 2 if shard != 3 => {
                        group.push(Record::Purge(shard, top.saturating_sub(1 + dice.roll(12))));
                    }
                    3 if dice.roll(6) == 0 => {
                        *top = 1;
                        group.push(Record::Remove(shard));
                    }
                    4..=7 => group.push(Record::Fact(shard, dice.roll(2) as u8, dice.bytes())),
                    _ => {
                        group.push(Record::Entry(shard, *top, dice.bytes()));
                        *top += 1;
                    }
                }
            }
            group.iter().for_each(|record| model.apply(record));
            journal.write(group)?;
            if dice.roll(60) == 0 {
                let last = Record::Fact(1, 2, dice.bytes());
                model.apply(&last);
                if let Record::Fact(shard, kind, bytes) = last {
                    journal.write_later(shard, kind, bytes);
                }
                drop(journal);
                journal = Journal::open(dir.path(), sizes)?;
                model.check(&journal)?;
            }
        }
        model.check(&journal)?;
        let mut size = 0;
        for part in parts(dir.path())? {
            size += part.metadata()?.len();
        }
        let live: usize = model.entries.values().map(|bytes| bytes.len() + 21).sum();
        assert!(size < 3 * live as u64 + 32_768, "{size} bytes hold {live}");
    }
    Ok(())
}

#[test]
fn an_unfinished_write_is_dropped_wherever_it_stopped() -> Any<()> {
    let dir = tempfile::tempdir()?;
    let entry = |at: u64| Record::Entry(0, at, format!("entry {at}").into_bytes());
    let journal = Journal::open(dir.path(), SMALL)?;
    journal.write(vec![entry(1), entry(2)])?;
    let part = parts(dir.path())?.pop().ok_or("no file")?;
    let whole = std::fs::read(&part)?.len();
    journal.write(vec![entry(3), entry(4)])?;
    drop(journal);
    let raw = std::fs::read(&part)?;
    for end in whole..raw.len() {
        for fill in [None, Some(0u8), Some(0xff)] {
            let mut torn = raw[..end].to_vec();
            if let Some(fill) = fill {
                torn.resize(raw.len(), fill);
            }
            if torn == raw {
                continue;
            }
            std::fs::write(&part, &torn)?;
            let journal = Journal::open(dir.path(), SMALL)?;
            assert_eq!(journal.read(0, 0, 9)?.len(), 2, "cut at {end}");
            journal.write(vec![entry(3)])?;
            drop(journal);
            assert_eq!(Journal::open(dir.path(), SMALL)?.read(0, 0, 9)?.len(), 3);
        }
    }
    Ok(())
}

#[test]
fn an_unfinished_write_into_reserved_room_is_dropped_wherever_it_stopped() -> Any<()> {
    let entry = |at: u64| Record::Entry(0, at, format!("entry {at}").into_bytes());
    let written = |sizes: Sizes| -> Any<(tempfile::TempDir, Vec<u8>, usize)> {
        let dir = tempfile::tempdir()?;
        let journal = Journal::open(dir.path(), sizes)?;
        journal.write(vec![entry(1), entry(2)])?;
        let part = parts(dir.path())?.pop().ok_or("no file")?;
        let whole = std::fs::read(&part)?.len();
        journal.write(vec![entry(3), entry(4)])?;
        let raw = std::fs::read(&part)?;
        Ok((dir, raw, whole))
    };
    let (_, close, whole) = written(SMALL)?;
    let (dir, raw, _) = written(ROOMY)?;
    assert!(raw.len() > close.len() && raw[close.len()..].iter().all(|byte| *byte == 0));
    let part = parts(dir.path())?.pop().ok_or("no file")?;
    for end in whole..=close.len() {
        let mut torn = raw[..end].to_vec();
        torn.resize(raw.len(), 0);
        let expected = if torn == raw { 4 } else { 2 };
        std::fs::write(&part, &torn)?;
        let journal = Journal::open(dir.path(), ROOMY)?;
        assert_eq!(journal.read(0, 0, 9)?.len(), expected, "cut at {end}");
        journal.write(vec![entry(expected as u64 + 1)])?;
        drop(journal);
        for sizes in [ROOMY, SMALL] {
            assert_eq!(Journal::open(dir.path(), sizes)?.read(0, 0, 9)?.len(), expected + 1);
        }
    }
    Ok(())
}

#[test]
fn damage_to_what_was_promised_is_never_passed_over() -> Any<()> {
    let dir = tempfile::tempdir()?;
    let journal = Journal::open(dir.path(), SMALL)?;
    for at in 0..60 {
        journal.write(vec![Record::Entry(0, at, vec![at as u8; 200])])?;
    }
    drop(journal);
    let all = parts(dir.path())?;
    assert!(all.len() > 2);
    for part in &all {
        let raw = std::fs::read(part)?;
        let is_last = Some(part) == all.last();
        let promised = raw.len() - if is_last { 24 + 221 } else { 0 };
        for at in (0..promised).step_by(37) {
            let mut damaged = raw.clone();
            damaged[at] ^= 0x10;
            std::fs::write(part, &damaged)?;
            let opened = Journal::open(dir.path(), SMALL);
            assert!(matches!(opened, Err(StorageError::CorruptFrame(_))), "{part:?} at {at}");
        }
        std::fs::write(part, &raw)?;
    }
    let kept = std::fs::read(&all[1])?;
    std::fs::remove_file(&all[1])?;
    assert!(matches!(Journal::open(dir.path(), SMALL), Err(StorageError::CorruptFrame(_))));
    std::fs::write(&all[1], kept)?;
    assert_eq!(Journal::open(dir.path(), SMALL)?.read(0, 0, 99)?.len(), 60);
    Ok(())
}
