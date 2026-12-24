use crate::StorageError;
use crate::transaction::DERIVED;
use oaktree_crypto::{HashDomain, hash_domain};

pub type Shard = u32;

pub const SHARED: Shard = 0;
const COUNTERS: &str = "\u{1}counter\0";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shards {
    owned: u32,
}

#[derive(Debug, PartialEq, Eq)]
enum Home<'a> {
    Shared,
    Owner(&'a str),
    Anywhere,
}

fn home(key: &str, is_whole: bool) -> Home<'_> {
    let key = key.strip_prefix(COUNTERS).unwrap_or(key);
    let Some((space, rest)) = key.split_once('\0') else {
        return if key.starts_with("sys.") { Home::Shared } else { Home::Anywhere };
    };
    if space.starts_with("sys.") {
        return Home::Shared;
    }
    let rest = match space {
        DERIVED => match rest.split_once('\0') {
            Some((_, rest)) => rest,
            None => return Home::Anywhere,
        },
        _ => rest,
    };
    match rest.split_once(['\0', '/']) {
        Some((owner, _)) => Home::Owner(owner),
        None if is_whole => Home::Owner(rest),
        None => Home::Anywhere,
    }
}

impl Shards {
    pub fn new(owned: u32) -> Result<Self, StorageError> {
        if (1..=4096).contains(&owned) {
            Ok(Self { owned })
        } else {
            Err(StorageError::UnsupportedFormat(format!(
                "{owned} is not a number of shards from 1 to 4096"
            )))
        }
    }

    pub fn all(self) -> impl Iterator<Item = Shard> {
        0..=self.owned
    }

    fn of_owner(self, owner: &str) -> Shard {
        let digest = hash_domain(HashDomain::Token, format!("oaktree.shard.v1\0{owner}").as_bytes());
        let bytes = digest.as_bytes();
        let place = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        1 + u32::try_from(place % u64::from(self.owned)).unwrap_or(0)
    }

    pub fn of_key(self, key: &str) -> Shard {
        match home(key, true) {
            Home::Shared | Home::Anywhere => SHARED,
            Home::Owner(owner) => self.of_owner(owner),
        }
    }

    pub fn of_prefix(self, prefix: &str) -> Option<Shard> {
        match home(prefix, false) {
            Home::Shared => Some(SHARED),
            Home::Owner(owner) => Some(self.of_owner(owner)),
            Home::Anywhere => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn everything_of_one_owner_lives_together() -> Result<(), StorageError> {
        let shards = Shards::new(16)?;
        let home = shards.of_key("repo.search\0r_1");
        for key in [
            "repo.issues\0r_1/0001",
            "repo.refs\0r_1\0heads/main",
            "log.events\0r_1",
            "log.events\0r_1\u{0}00000000000000000007",
            "\u{1}counter\0log.events\0r_1",
        ] {
            assert_eq!(shards.of_key(key), home, "{key:?}");
        }
        for prefix in ["repo.issues\0r_1/", "repo.refs\0r_1\0", "log.events\0r_1\0"] {
            assert_eq!(shards.of_prefix(prefix), Some(home), "{prefix:?}");
        }
        for prefix in ["repo.issues\0", "repo.issues\0r_", "derived\0tree\0ab", "repo."] {
            assert_eq!(shards.of_prefix(prefix), None, "{prefix:?}");
        }
        assert_eq!(shards.of_key("sys.accounts\0ana"), SHARED);
        assert_eq!(shards.of_prefix("sys.accounts\0"), Some(SHARED));
        assert_eq!(
            shards.of_key("derived\0tree\0abcd\0x"),
            shards.of_key("derived\0blame\0abcd\0y")
        );
        Ok(())
    }

    #[test]
    fn owners_spread_out() -> Result<(), StorageError> {
        let shards = Shards::new(8)?;
        let mut counts = [0usize; 9];
        for number in 0..8000 {
            counts[shards.of_key(&format!("repo.search\0r_{number}")) as usize] += 1;
        }
        assert_eq!(counts[0], 0);
        assert!(counts[1..].iter().all(|count| (800..1200).contains(count)), "{counts:?}");
        Ok(())
    }
}
