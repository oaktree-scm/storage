use redb::backends::FileBackend;
use redb::{BackendError, StorageBackend};
use rustix::fs::{Advice, fadvise};
use std::fmt::{Display, Formatter};
use std::fs::File;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

#[derive(Clone, Debug, Default)]
pub struct Trouble(Arc<OnceLock<String>>);

impl Trouble {
    pub fn note(&self, what: impl Display) {
        self.0.get_or_init(|| what.to_string());
    }

    pub fn seen(&self) -> Option<String> {
        self.0.get().cloned()
    }
}

pub fn see_what_is_on_disk(file: &File) -> std::io::Result<()> {
    file.sync_all()?;
    fadvise(file, 0, None, Advice::DontNeed)?;
    Ok(())
}

struct Shown<'a>(&'a BackendError);

impl Display for Shown<'_> {
    fn fmt(&self, out: &mut Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            BackendError::Io(error) => error.fmt(out),
            BackendError::Other(error) => error.fmt(out),
            _ => out.write_str("not supported"),
        }
    }
}

#[derive(Debug)]
pub struct WatchedFile {
    file: FileBackend,
    path: PathBuf,
    trouble: Trouble,
}

type Done<T> = Result<T, BackendError>;

impl WatchedFile {
    pub fn open(path: &Path, trouble: Trouble) -> std::io::Result<Self> {
        let file = File::options().read(true).write(true).create(true).truncate(false).open(path)?;
        see_what_is_on_disk(&file)?;
        Ok(Self {
            file: FileBackend::new(file),
            path: path.to_path_buf(),
            trouble,
        })
    }

    fn watch<T>(&self, doing: &str, done: Done<T>) -> Done<T> {
        if let Err(error) = &done {
            self.trouble.note(format_args!("{doing} {}: {}", self.path.display(), Shown(error)));
        }
        done
    }
}

impl StorageBackend for WatchedFile {
    fn len(&self) -> Done<u64> {
        self.watch("looking at", self.file.len())
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Done<()> {
        self.watch("reading", self.file.read(offset, out))
    }

    fn set_len(&self, len: u64) -> Done<()> {
        self.watch("growing", self.file.set_len(len))
    }

    fn sync_data(&self) -> Done<()> {
        self.watch("syncing", self.file.sync_data())
    }

    fn write(&self, offset: u64, data: &[u8]) -> Done<()> {
        self.watch("writing", self.file.write(offset, data))
    }

    fn close(&self) -> Done<()> {
        self.file.close()
    }

    fn try_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Done<bool> {
        self.file.try_lock_range(start, end)
    }

    fn try_lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Done<bool> {
        self.file.try_lock_shared_range(start, end)
    }

    fn lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Done<()> {
        self.file.lock_range(start, end)
    }

    fn lock_shared_range(&self, start: Bound<u64>, end: Bound<u64>) -> Done<()> {
        self.file.lock_shared_range(start, end)
    }

    fn unlock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Done<()> {
        self.file.unlock_range(start, end)
    }

    fn query_lock_range(&self, start: Bound<u64>, end: Bound<u64>) -> Done<bool> {
        self.file.query_lock_range(start, end)
    }
}
