use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::oneshot;

struct Line<T> {
    waiting: Vec<oneshot::Sender<T>>,
    is_moving: bool,
}

pub struct Turns<T>(Mutex<Line<T>>);

impl<T> Default for Turns<T> {
    fn default() -> Self {
        Self(Mutex::new(Line {
            waiting: Vec::new(),
            is_moving: false,
        }))
    }
}

impl<T: Clone + Send + 'static> Turns<T> {
    fn line(&self) -> MutexGuard<'_, Line<T>> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn next_group(&self) -> Option<Vec<oneshot::Sender<T>>> {
        let mut line = self.line();
        line.is_moving = !line.waiting.is_empty();
        line.is_moving.then(|| std::mem::take(&mut line.waiting))
    }

    pub async fn share<F>(self: &Arc<Self>, work: impl Fn() -> F + Send + 'static) -> Option<T>
    where
        F: Future<Output = T> + Send,
    {
        let (told, heard) = oneshot::channel();
        let starts = {
            let mut line = self.line();
            line.waiting.push(told);
            !std::mem::replace(&mut line.is_moving, true)
        };
        if starts {
            let own = Arc::clone(self);
            tokio::spawn(async move {
                while let Some(group) = own.next_group() {
                    let Ok(answer) = AssertUnwindSafe(work()).catch_unwind().await else {
                        continue;
                    };
                    for told in group {
                        drop(told.send(answer.clone()));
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
    async fn those_who_arrive_during_a_turn_share_the_next_one() {
        let (turns, rounds) = (Arc::new(Turns::default()), Arc::new(AtomicU32::new(0)));
        let ask = |after: u64| {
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
                turns.share(work).await
            })
        };
        let first = ask(0);
        let later: Vec<_> = (0..20).map(|_| ask(80)).collect();
        assert_eq!(first.await.ok().flatten(), Some(1));
        for one in later {
            assert_eq!(one.await.ok().flatten(), Some(2));
        }
        assert_eq!(ask(0).await.ok().flatten(), Some(3));
    }
}
