//! Gives the space of old log records back.
//!
//! Always the oldest segment goes first. What is still needed of it is appended
//! to the log again, just like something new. Once that is on disk and the
//! index will not ask for the old segment any more, it is deleted.
//!
//! Records of deletions never need to be kept: whatever they delete is older,
//! so it is gone from the log before they are. As this starts when half of the
//! log is of no use, no more is written again than is freed.

use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::index::{self, Index};
use crate::locks::KeyLocks;
use crate::log::{Commit, Log};
use crate::record::Op;
use crate::recover::{Replayed, read_segment};
use crate::{Error, segment};

const INTERVAL: Duration = Duration::from_millis(500);
/// How much is moved at once, before others get their turn.
const STEP: u32 = 1 << 20;
/// Segments beyond those needed that the log always may have.
const SLACK: u64 = 3;

pub(crate) struct CleanConfig {
    pub log_dir: PathBuf,
    pub segment_size: u32,
    /// Less free space than this makes cleaning urgent.
    pub low_space: u64,
}

/// Dropping it ends the cleaning.
pub(crate) struct Cleaner {
    /// Is never sent anything. Dropping it is the signal.
    stop: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

struct Cleaning {
    config: CleanConfig,
    log: Arc<Log>,
    index: Arc<Index>,
    locks: Arc<KeyLocks>,
    /// All segments before this one are gone.
    oldest: Arc<AtomicU32>,
    stopped: Receiver<()>,
}

enum Stop {
    Asked,
    Failed(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Stop::Failed(e)
    }
}

impl From<std::io::Error> for Stop {
    fn from(e: std::io::Error) -> Self {
        Stop::Failed(e.into())
    }
}

impl Cleaner {
    pub fn start(
        config: CleanConfig,
        log: Arc<Log>,
        index: Arc<Index>,
        locks: Arc<KeyLocks>,
        oldest: Arc<AtomicU32>,
    ) -> std::io::Result<Cleaner> {
        let (stop, stopped) = channel();
        let cleaning = Cleaning {
            config,
            log,
            index,
            locks,
            oldest,
            stopped,
        };
        let thread = std::thread::Builder::new()
            .name("clean".into())
            .spawn(move || {
                let mut failed = 0;
                while let Err(Stop::Failed(e)) = cleaning.run() {
                    if matches!(e, Error::Corrupt { .. }) {
                        eprintln!("afs: the log is not cleaned any more: {e}");
                        return;
                    }
                    // Such as a full disk. What was done so far stays right.
                    if failed % 600 == 0 {
                        eprintln!("afs: cannot clean the log, trying again: {e}");
                    }
                    failed += 1;
                }
            })?;
        Ok(Cleaner {
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for Cleaner {
    fn drop(&mut self) {
        self.stop = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Need {
    None,
    Some,
    Urgent,
}

impl Cleaning {
    fn run(&self) -> Result<(), Stop> {
        loop {
            self.pause(INTERVAL)?;
            while self.need()? > Need::None {
                self.clean_oldest()?;
            }
        }
    }

    fn pause(&self, time: Duration) -> Result<(), Stop> {
        match self.stopped.recv_timeout(time) {
            Err(RecvTimeoutError::Timeout) => Ok(()),
            _ => Err(Stop::Asked),
        }
    }

    fn need(&self) -> Result<Need, Error> {
        let oldest = self.oldest.load(Ordering::Relaxed);
        let position = self.index.position()?;
        if position.is_none_or(|p| p.end.segment <= oldest) {
            return Ok(Need::None);
        }
        let size = u64::from(self.config.segment_size);
        let used = u64::from(self.log.current_segment() + 1 - oldest) * size;
        let live = self.index.live_bytes();
        let fs = rustix::fs::statvfs(&self.config.log_dir).map_err(std::io::Error::from)?;
        let low = fs.f_bavail * fs.f_frsize < self.config.low_space;
        let far_behind = used > 3 * live + 4 * SLACK * size;
        let worth_it = used > live + live / 8 + SLACK * size;
        Ok(if far_behind || (low && worth_it) {
            Need::Urgent
        } else if used > 2 * live + SLACK * size {
            Need::Some
        } else {
            Need::None
        })
    }

    fn clean_oldest(&self) -> Result<(), Stop> {
        let number = self.oldest.load(Ordering::Relaxed);
        let path = segment::path(&self.config.log_dir, number);
        let file = File::open(&path)?;
        let mut last: Option<Commit> = None;
        let mut moved = 0;
        let mut begin = Instant::now();
        let mut stop = None;
        let read = read_segment(&self.config.log_dir, number, |record| {
            if stop.is_some() {
                return Ok(());
            }
            let len = record.place.len;
            let Some(commit) = self.move_record(&file, record)? else {
                return Ok(());
            };
            last = Some(commit);
            moved += len;
            if moved >= STEP {
                if let Some(commit) = last.take() {
                    commit.wait_blocking();
                }
                // Leaves most of the time to others, if there is any.
                let factor = if self.need()? == Need::Urgent { 0 } else { 3 };
                stop = self.pause(begin.elapsed() * factor).err();
                moved = 0;
                begin = Instant::now();
            }
            Ok(())
        });
        read?;
        if let Some(stop) = stop {
            return Err(stop);
        }
        if let Some(commit) = last {
            commit.wait_blocking();
        }
        // What was moved, and what replaced the rest, must be on disk first,
        // even if writes do not wait for that. It is all in the index, so no
        // later than where that ends, and full segments are synced already.
        if let Some(position) = self.index.position()? {
            let newest = segment::path(&self.config.log_dir, position.end.segment);
            File::open(newest)?.sync_data()?;
        }
        // After a crash, the index must neither refer to this segment nor want
        // to read the log from there.
        self.index.flush()?;
        fs::remove_file(path)?;
        segment::sync_dir(&self.config.log_dir)?;
        self.oldest.store(number + 1, Ordering::Release);
        Ok(())
    }

    /// Appends a record again, unless nothing refers to it.
    fn move_record(&self, file: &File, record: Replayed) -> Result<Option<Commit>, Error> {
        let Replayed { place, mut op, .. } = record;
        let key = index::key_of(&op);
        let is_live = || Ok::<_, Error>(self.index.place(&key)? == Some(place));
        if op.value().is_none() || !is_live()? {
            return Ok(None);
        }
        let locks = &self.locks;
        let guards = match &op {
            Op::CreateBucket { name, .. } => (locks.lock_blocking(name.as_bytes(), true), None),
            Op::CreateUpload { id, .. } => {
                (locks.lock_blocking(&index::upload_lock(*id), true), None)
            }
            Op::Part { upload, .. } => {
                let upload = locks.lock_blocking(&index::upload_lock(*upload), false);
                (upload, Some(locks.lock_blocking(&key, true)))
            }
            _ => (locks.lock_blocking(&key, true), None),
        };
        if !is_live()? {
            return Ok(None);
        }
        let mut inline = Vec::new();
        if let Op::Put { meta, upload, .. } = &mut op {
            // All that is left of the upload is older.
            *upload = None;
            if meta.blobs.is_empty() {
                inline.resize(meta.size as usize, 0);
                file.read_exact_at(&mut inline, u64::from(place.offset + place.data_at))?;
            }
        }
        let replaced = self.index.replaced_by(&op)?;
        debug_assert!(replaced.blobs.is_empty());
        let after = move || drop(guards);
        Ok(Some(self.log.append(|_| op, &inline, &replaced, after)))
    }
}
