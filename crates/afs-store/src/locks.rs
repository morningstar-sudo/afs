use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use event_listener::Event;

const SHARDS: usize = 1024;

/// Locks on single keys, held across threads and awaits. A write holds its key
/// from the moment it gets its place in the log until the index has it, so for
/// any one key the log and the index agree on the order.
pub(crate) struct KeyLocks {
    shards: Vec<Shard>,
    hasher: RandomState,
}

#[derive(Default)]
struct Shard {
    held: Mutex<HashSet<Box<[u8]>>>,
    released: Event,
}

pub(crate) struct KeyGuard {
    locks: Arc<KeyLocks>,
    shard: usize,
    key: Box<[u8]>,
}

impl KeyLocks {
    pub fn new() -> Self {
        KeyLocks {
            shards: (0..SHARDS).map(|_| Shard::default()).collect(),
            hasher: RandomState::new(),
        }
    }

    pub async fn lock(self: &Arc<Self>, key: &[u8]) -> KeyGuard {
        let n = self.hasher.hash_one(key) as usize % SHARDS;
        let shard = &self.shards[n];
        while !shard.held().insert(key.into()) {
            let released = shard.released.listen();
            // It may have been released before we began to listen.
            if shard.held().insert(key.into()) {
                break;
            }
            released.await;
        }
        KeyGuard {
            locks: self.clone(),
            shard: n,
            key: key.into(),
        }
    }
}

impl Shard {
    fn held(&self) -> MutexGuard<'_, HashSet<Box<[u8]>>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for KeyGuard {
    fn drop(&mut self) {
        let shard = &self.locks.shards[self.shard];
        shard.held().remove(&self.key);
        // Others in this shard may wait for other keys, so wake them all.
        shard.released.notify(usize::MAX);
    }
}
