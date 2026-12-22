//! Deletes blobs that are no longer used, but not while they are being read.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;

use crate::index::Index;
use crate::{Error, blob};

/// Deletes blobs one by one on a thread of its own, so that this does not get
/// in the way of everything else. What is not done in time is done at the next
/// start.
#[derive(Clone)]
pub(crate) struct Trash {
    queue: Sender<Vec<u64>>,
    pins: Arc<Mutex<Pins>>,
}

/// Dropping it ends the deletion.
pub(crate) struct TrashThread {
    queue: Sender<Vec<u64>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Drop for TrashThread {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.queue.send(Vec::new());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Objects being read, by their first blob.
type Pins = HashMap<u64, Pinned>;

#[derive(Default)]
struct Pinned {
    readers: usize,
    /// To be deleted after the last reader.
    blobs: Vec<u64>,
}

/// Keeps the blobs of an object from being deleted. An open file does that as
/// well, but large objects have too many to open them all at once.
pub(crate) struct Pin {
    trash: Trash,
    first_blob: u64,
}

impl Trash {
    pub fn new(dir: PathBuf, index: Arc<Index>) -> io::Result<(Trash, TrashThread)> {
        let (queue, receiver) = channel::<Vec<u64>>();
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = stop.clone();
        let run = move || {
            let next = receiver.into_iter().flat_map(|mut blobs| {
                // One more, to notice the end even when there are none.
                blobs.push(0);
                blobs
            });
            for id in next {
                if stopped.load(Ordering::Relaxed) {
                    return;
                }
                if id == 0 {
                    continue;
                }
                let deleted = blob::delete(&dir, id).map_err(Error::from);
                if let Err(e) = deleted.and_then(|()| index.blob_deleted(id)) {
                    eprintln!("afs: cannot delete a file: {e}");
                }
            }
        };
        let thread = std::thread::Builder::new()
            .name("trash".into())
            .spawn(run)?;
        let trash = Trash {
            queue: queue.clone(),
            pins: Arc::default(),
        };
        let thread = TrashThread {
            queue,
            stop,
            thread: Some(thread),
        };
        Ok((trash, thread))
    }

    fn pins(&self) -> MutexGuard<'_, Pins> {
        self.pins.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Deletes groups of blobs, each of one object and in its order. The index
    /// must not refer to them any more.
    pub fn delete(&self, groups: Vec<Vec<u64>>) {
        for blobs in groups {
            let Some(first) = blobs.first() else {
                continue;
            };
            if let Some(pinned) = self.pins().get_mut(first) {
                pinned.blobs.extend(blobs);
                continue;
            }
            let _ = self.queue.send(blobs);
        }
    }

    /// The caller must look the object up again afterwards. If it is still the
    /// same, its blobs stay until the pin is dropped.
    pub fn pin(&self, first_blob: u64) -> Pin {
        self.pins().entry(first_blob).or_default().readers += 1;
        Pin {
            trash: self.clone(),
            first_blob,
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let mut pins = self.trash.pins();
        let Some(pinned) = pins.get_mut(&self.first_blob) else {
            return;
        };
        pinned.readers -= 1;
        if pinned.readers == 0
            && let Some(Pinned { blobs, .. }) = pins.remove(&self.first_blob)
            && !blobs.is_empty()
        {
            let _ = self.trash.queue.send(blobs);
        }
    }
}
