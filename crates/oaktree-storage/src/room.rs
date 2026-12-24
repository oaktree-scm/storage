use rustix::fs::{IFlags, ioctl_getflags, ioctl_setflags};
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

const READ_AT_ONCE: u64 = 1 << 20;

#[derive(Debug, Clone, Copy)]
pub struct Room {
    step: u64,
    end: u64,
}

impl Room {
    pub fn after(end: u64, step: u64) -> Self {
        Self { step, end }
    }

    pub fn prepare(&self, file: &File) {
        if self.step > 0
            && let Ok(flags) = ioctl_getflags(file)
            && let Err(error) = ioctl_setflags(file, flags | IFlags::NOCOW)
        {
            tracing::debug!(%error, "this file system always writes in place or never does");
        }
    }

    pub fn write(&mut self, file: &File, bytes: &[u8], at: u64) -> io::Result<()> {
        let end = at + bytes.len() as u64;
        if self.step == 0 || end <= self.end {
            return file.write_all_at(bytes, at);
        }
        let wanted = end + self.step;
        let mut all = Vec::with_capacity(usize::try_from(wanted - at).map_err(io::Error::other)?);
        all.extend_from_slice(bytes);
        all.resize(all.capacity(), 0);
        file.write_all_at(&all, at)?;
        self.end = wanted;
        Ok(())
    }

    pub fn give_back(&mut self, file: &File, used: u64) -> io::Result<()> {
        if self.end > used {
            file.set_len(used)?;
            self.end = used;
        }
        Ok(())
    }
}

pub fn is_blank(file: &File, from: u64, to: u64) -> io::Result<bool> {
    let mut at = from;
    let mut raw = vec![0; usize::try_from(READ_AT_ONCE).map_err(io::Error::other)?];
    while at < to {
        let size = usize::try_from((to - at).min(READ_AT_ONCE)).map_err(io::Error::other)?;
        file.read_exact_at(&mut raw[..size], at)?;
        if raw[..size].iter().any(|byte| *byte != 0) {
            return Ok(false);
        }
        at += size as u64;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_go_into_room_made_before_and_the_rest_is_blank() -> io::Result<()> {
        let file = tempfile::tempfile()?;
        let mut room = Room::after(0, 100);
        room.prepare(&file);
        room.write(&file, &[1; 30], 0)?;
        assert_eq!(file.metadata()?.len(), 130);
        room.write(&file, &[2; 100], 30)?;
        assert_eq!(file.metadata()?.len(), 130);
        room.write(&file, &[3; 10], 130)?;
        assert_eq!(file.metadata()?.len(), 240);
        assert!(is_blank(&file, 140, 240)? && !is_blank(&file, 139, 240)?);
        room.give_back(&file, 140)?;
        assert_eq!(file.metadata()?.len(), 140);
        let mut none = Room::after(140, 0);
        none.write(&file, &[4; 10], 140)?;
        assert_eq!(file.metadata()?.len(), 150);
        Ok(())
    }
}
