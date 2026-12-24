use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;
use tokio::sync::oneshot;

struct Line<T> {
    began: Option<Instant>,
    moving: Vec<oneshot::Sender<T>>,
    waiting: Vec<oneshot::Sender<T>>,
}

pub struct Turns<T>(Mutex<Line<T>>);

impl<T> Default for Turns<T> {
    fn default() -> Self {
        Self(Mutex::new(Line {
            began: None,
            moving: Vec::new(),
            waiting: Vec::new(),
        }))
    }
}

impl<T: Clone + Send + 'static> Turns<T> {
    fn line(&self) -> MutexGuard<'_, Line<T>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn end_turn(&self) -> (Vec<oneshot::Sender<T>>, bool) {
        let mut line = self.line();
        let next = std::mem::take(&mut line.waiting);
        line.began = (!next.is_empty()).then(Instant::now);
        (std::mem::replace(&mut line.moving, next), line.began.is_some())
    }

    pub async fn share<F>(
        self: &Arc<Self>,
        since: Instant,
        work: impl Fn() -> F + Send + 'static,
    ) -> Option<T>
    where
        F: Future<Output = T> + Send,
    {
        let (told, heard) = oneshot::channel();
        let starts = {
            let mut line = self.line();
            let moves = line.began;
            match moves {
                Some(began) if began < since => line.waiting.push(told),
                Some(_) => line.moving.push(told),
                None => {
                    line.moving.push(told);
                    line.began = Some(Instant::now());
                }
            }
            moves.is_none()
        };
        if starts {
            let own = Arc::clone(self);
            tokio::spawn(async move {
                let mut goes_on = true;
                while goes_on {
                    let answer = AssertUnwindSafe(work()).catch_unwind().await;
                    let (group, more) = own.end_turn();
                    goes_on = more;
                    if let Ok(answer) = answer {
                        for told in group {
                            drop(told.send(answer.clone()));
                        }
                    }
                }
            });
        }
        heard.await.ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::time::Duration;

    #[tokio::test]
    async fn a_turn_is_shared_by_all_it_is_recent_enough_for() {
        let (turns, rounds) = (Arc::new(Turns::default()), Arc::new(AtomicU32::new(0)));
        let start = Instant::now();
        let ask = |after: u64, since: u64| {
            let (turns, rounds) = (Arc::clone(&turns), Arc::clone(&rounds));
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(after)).await;
                let work = move || {
                    let rounds = Arc::clone(&rounds);
                    async move {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        rounds.fetch_add(1, Ordering::Relaxed) + 1
                    }
                };
                turns.share(start + Duration::from_millis(since), work).await
            })
        };
        let first = ask(0, 0);
        let later: Vec<_> = (0..20).map(|_| ask(80, 80)).collect();
        let content = ask(80, 0);
        assert_eq!(first.await.ok().flatten(), Some(1));
        assert_eq!(content.await.ok().flatten(), Some(1));
        for one in later {
            assert_eq!(one.await.ok().flatten(), Some(2));
        }
        assert_eq!(ask(0, 400).await.ok().flatten(), Some(3));
    }
}
