use std::cell::RefCell;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const OLDEST: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct Since(Arc<Mutex<Instant>>);

thread_local! {
    static SINCE: RefCell<Option<Since>> = const { RefCell::new(None) };
}

struct Before(Option<Since>);

impl Drop for Before {
    fn drop(&mut self) {
        SINCE.replace(self.0.take());
    }
}

impl Default for Since {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}

impl Since {
    pub fn during<T>(self, work: impl FnOnce() -> T) -> T {
        let _before = Before(SINCE.replace(Some(self)));
        work()
    }
}

pub fn needed() -> Instant {
    let now = Instant::now();
    SINCE.with_borrow(|since| match since {
        Some(Since(at)) => {
            let at = *at.lock().unwrap_or_else(|e| e.into_inner());
            now.checked_sub(OLDEST).map_or(at, |oldest| at.max(oldest))
        }
        None => now,
    })
}

pub fn renew() {
    SINCE.with_borrow(|since| {
        if let Some(Since(at)) = since {
            *at.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_reads_what_was_true_when_it_began_or_later() {
        let since = Since::default();
        let began = Instant::now();
        assert!(needed() >= began);
        since.clone().during(|| {
            assert!(needed() <= began);
            Since::default().during(|| assert!(needed() >= began));
            assert!(needed() <= began);
        });
        since.clone().during(renew);
        since.during(|| assert!(needed() > began));
        renew();
        assert!(needed() > began);
    }

    #[test]
    fn a_long_request_does_not_read_old_facts() {
        let Some(long_ago) = Instant::now().checked_sub(OLDEST * 5) else {
            return;
        };
        let since = Since(Arc::new(Mutex::new(long_ago)));
        since.during(|| assert!(needed().elapsed() < OLDEST * 2));
    }
}
