use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::hash::{BuildHasher, RandomState};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use event_listener::{Event, EventListener, Listener};

const SHARDS: usize = 1024;
const ALONE: u32 = u32::MAX;

/// Locks on single keys, held across threads and awaits. A write holds its key
/// from the moment it gets its place in the log until the index has it, so for
/// any one key the log and the index agree on the order.
pub(crate) struct KeyLocks {
    shards: Vec<Shard>,
    hasher: RandomState,
}

#[derive(Default)]
struct Shard {
    /// How often each key is held, or `ALONE`.
    held: Mutex<HashMap<Box<[u8]>, u32>>,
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
        self.wait(key, true).await
    }

    /// Lets others have the same lock, if they get it here too.
    pub async fn lock_shared(self: &Arc<Self>, key: &[u8]) -> KeyGuard {
        self.wait(key, false).await
    }

    async fn wait(self: &Arc<Self>, key: &[u8], alone: bool) -> KeyGuard {
        loop {
            match self.try_lock(key, alone) {
                Ok(guard) => return guard,
                Err(released) => released.await,
            }
        }
    }

    /// Like `lock`, for threads that may block.
    pub fn lock_blocking(self: &Arc<Self>, key: &[u8], alone: bool) -> KeyGuard {
        loop {
            match self.try_lock(key, alone) {
                Ok(guard) => return guard,
                Err(released) => released.wait(),
            }
        }
    }

    /// Fails with something to wait for before trying again.
    fn try_lock(self: &Arc<Self>, key: &[u8], alone: bool) -> Result<KeyGuard, EventListener> {
        let n = self.hasher.hash_one(key) as usize % SHARDS;
        let shard = &self.shards[n];
        if !shard.take(key, alone) {
            let released = shard.released.listen();
            // It may have been released before we began to listen.
            if !shard.take(key, alone) {
                return Err(released);
            }
        }
        Ok(KeyGuard {
            locks: self.clone(),
            shard: n,
            key: key.into(),
        })
    }
}

impl Shard {
    fn held(&self) -> MutexGuard<'_, HashMap<Box<[u8]>, u32>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&self, key: &[u8], alone: bool) -> bool {
        match self.held().entry(key.into()) {
            Entry::Vacant(e) => {
                e.insert(if alone { ALONE } else { 1 });
                true
            }
            Entry::Occupied(mut e) if !alone && *e.get() != ALONE => {
                *e.get_mut() += 1;
                true
            }
            Entry::Occupied(_) => false,
        }
    }
}

impl Drop for KeyGuard {
    fn drop(&mut self) {
        let shard = &self.locks.shards[self.shard];
        let mut held = shard.held();
        match held.get_mut(&self.key) {
            Some(n) if *n != ALONE && *n > 1 => *n -= 1,
            _ => {
                held.remove(&self.key);
            }
        }
        drop(held);
        // Others in this shard may wait for other keys, so wake them all.
        shard.released.notify(usize::MAX);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_locks_exclude_only_exclusive_ones() {
        let locks = Arc::new(KeyLocks::new());
        let a = locks.lock_blocking(b"k", false);
        let b = locks.lock_blocking(b"k", false);
        assert!(locks.try_lock(b"k", true).is_err());
        drop(a);
        assert!(locks.try_lock(b"k", true).is_err());
        drop(b);
        let alone = locks.lock_blocking(b"k", true);
        assert!(locks.try_lock(b"k", false).is_err());
        assert!(locks.try_lock(b"k", true).is_err());
        assert!(locks.try_lock(b"other", true).is_ok());
        drop(alone);
        assert!(locks.try_lock(b"k", true).is_ok());
    }
}
