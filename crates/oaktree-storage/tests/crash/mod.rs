use redb::{Builder, DatabaseError};
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

pub fn copy_while_open(store: &Path, name: &str) -> Result<PathBuf, std::io::Error> {
    let copy = store.with_file_name(name);
    fs::copy(store, &copy)?;
    Ok(copy)
}

pub fn needs_a_walk(crashed: &Path) -> Result<bool, Box<dyn Error>> {
    let looked_at = copy_while_open(crashed, "looked_at.redb")?;
    match Builder::new().set_repair_callback(|walk| walk.abort()).open(looked_at) {
        Ok(_) => Ok(false),
        Err(DatabaseError::RepairAborted) => Ok(true),
        Err(other) => Err(other.into()),
    }
}
