//! Hashes the contents of many connections together, see [`Md5::update_many`].

use std::cell::RefCell;
use std::rc::Rc;

use afs_hash::Md5;
use futures_lite::future::yield_now;

/// One for each thread.
#[derive(Default)]
pub(crate) struct Md5Queue {
    waiting: RefCell<Vec<Rc<Slot>>>,
}

type Slot = RefCell<Job>;

struct Job {
    md5: Md5,
    data: Vec<u8>,
    done: bool,
}

impl Md5Queue {
    /// Adds `data` to `md5`, and returns both.
    ///
    /// Everyone gives the others one turn to join. Whoever comes back first
    /// does the work for all, so nobody depends on a connection that is gone.
    pub async fn update(&self, md5: Md5, data: Vec<u8>) -> (Md5, Vec<u8>) {
        let done = false;
        let slot = Rc::new(RefCell::new(Job { md5, data, done }));
        self.waiting.borrow_mut().push(slot.clone());
        yield_now().await;
        if !slot.borrow().done {
            self.run();
        }
        let job = slot.replace(Job {
            md5: Md5::new(),
            data: Vec::new(),
            done,
        });
        (job.md5, job.data)
    }

    fn run(&self) {
        let slots = std::mem::take(&mut *self.waiting.borrow_mut());
        // Without the connections that are gone.
        let slots = slots.iter().filter(|slot| Rc::strong_count(slot) > 1);
        let mut jobs: Vec<_> = slots.map(|slot| slot.borrow_mut()).collect();
        let mut all: Vec<(&mut Md5, &[u8])> = jobs
            .iter_mut()
            .map(|job| {
                let job = &mut **job;
                job.done = true;
                (&mut job.md5, &job.data[..])
            })
            .collect();
        Md5::update_many(&mut all);
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;

    use futures_lite::future::{block_on, poll_once};
    use futures_util::future::join_all;

    use super::*;

    fn md5(data: &[u8]) -> [u8; 16] {
        let mut md5 = Md5::new();
        md5.update(data);
        md5.finish()
    }

    #[test]
    fn everyone_gets_their_own() {
        let queue = Md5Queue::default();
        let hash = |i: usize| {
            let queue = &queue;
            async move {
                let (mut md5, mut data) = (Md5::new(), Vec::new());
                for round in 0..3 {
                    data = vec![(i + round) as u8; i * 100];
                    (md5, data) = queue.update(md5, data).await;
                }
                assert_eq!(data, vec![(i + 2) as u8; i * 100]);
                md5.finish()
            }
        };
        let found = block_on(join_all((0..40).map(hash)));
        for (i, found) in found.into_iter().enumerate() {
            let content: Vec<u8> = (0..3).flat_map(|r| vec![(i + r) as u8; i * 100]).collect();
            assert_eq!(found, md5(&content), "{i}");
        }
    }

    #[test]
    fn one_works_for_all_even_if_others_are_gone() {
        let queue = Md5Queue::default();
        block_on(async {
            let mut gone = Box::pin(queue.update(Md5::new(), b"gone".to_vec()));
            let mut first = pin!(queue.update(Md5::new(), b"first".to_vec()));
            let mut second = pin!(queue.update(Md5::new(), b"second".to_vec()));
            assert!(poll_once(&mut gone).await.is_none());
            assert!(poll_once(&mut first).await.is_none());
            assert!(poll_once(&mut second).await.is_none());
            drop(gone);
            assert_eq!(second.await.0.finish(), md5(b"second"));
            assert!(queue.waiting.borrow().is_empty());
            assert_eq!(first.await.0.finish(), md5(b"first"));
        });
    }
}
