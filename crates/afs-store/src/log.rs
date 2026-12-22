//! The writing side of a log.
//!
//! Workers put records into the group that is being collected. A thread of the
//! log writes whole groups, so all that arrives while one sync is under way
//! shares the next. A second thread gets new segments ready in advance.

use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use event_listener::{Event, Listener};
use rocksdb::WriteBatch;

use crate::Error;
use crate::index::Replaced;
use crate::index::{self, Index};
use crate::record::{Op, Place, encode};
use crate::recover::{Applied, LogEnd, Position};
use crate::segment::{self, DATA_START};

#[derive(Clone)]
pub(crate) struct LogConfig {
    pub dir: PathBuf,
    pub segment_size: u32,
    pub sync: bool,
}

/// Appends records and keeps the index in step with them. Dropping it waits
/// until all records are written.
pub(crate) struct Log {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

struct Shared {
    config: LogConfig,
    index: Arc<Index>,
    next_seq: Arc<AtomicU64>,
    state: Mutex<State>,
    /// There is a group to write, or the log is closed.
    work: Condvar,
    /// The writer has nothing left to do.
    idle: Condvar,
    /// The writer waits for a segment, which thus must do as it is.
    hurry: AtomicBool,
    writes: AtomicU64,
}

struct State {
    queue: VecDeque<Group>,
    writing: bool,
    closed: bool,
    /// Where the next record goes.
    next: Position,
    generation: u32,
    /// The generation of the next segment, if it was ordered already.
    ordered: Option<u32>,
    orders: Sender<(u32, u32)>,
}

/// Records written and synced together, all in one segment.
struct Group {
    start: Position,
    generation: u32,
    bytes: Vec<u8>,
    batch: WriteBatch,
    /// By how much this changes the bytes of the log that are needed.
    live: i64,
    last_seq: u64,
    /// The space that the last record takes.
    last_len: u32,
    after: Vec<Box<dyn FnOnce() + Send>>,
    done: Arc<Done>,
}

#[derive(Default)]
struct Done {
    set: AtomicBool,
    event: Event,
}

/// Resolves once a record is on disk and in the index.
pub(crate) struct Commit(Arc<Done>);

impl Commit {
    /// Like `wait`, for threads that may block.
    pub fn wait_blocking(self) {
        while !self.0.set.load(Ordering::Acquire) {
            let listener = self.0.event.listen();
            if self.0.set.load(Ordering::Acquire) {
                break;
            }
            listener.wait();
        }
    }

    pub async fn wait(self) {
        while !self.0.set.load(Ordering::Acquire) {
            let listener = self.0.event.listen();
            if self.0.set.load(Ordering::Acquire) {
                break;
            }
            listener.await;
        }
    }
}

impl Log {
    /// Goes on after `end`, or begins a new log.
    pub fn open(
        config: LogConfig,
        end: Option<LogEnd>,
        index: Arc<Index>,
        next_seq: Arc<AtomicU64>,
    ) -> io::Result<Log> {
        let (orders, ordered) = channel();
        let (ready, spares) = channel();
        let mut file = None;
        let (next, generation) = match end {
            Some(end) => {
                let path = segment::path(&config.dir, end.position.segment);
                file = Some(File::options().write(true).open(path)?);
                (end.position, end.generation)
            }
            None => {
                let first = Position {
                    segment: 0,
                    offset: DATA_START,
                };
                let generation = segment::new_generation();
                let _ = orders.send((first.segment, generation));
                (first, generation)
            }
        };
        let writer = Writer {
            segment: next.segment,
            file,
            spares,
        };
        let shared = Arc::new(Shared {
            index,
            next_seq,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                writing: false,
                closed: false,
                next,
                generation,
                ordered: None,
                orders,
            }),
            work: Condvar::new(),
            idle: Condvar::new(),
            hurry: AtomicBool::new(false),
            writes: AtomicU64::new(0),
            config,
        });
        let start = |name: &str, f: Box<dyn FnOnce(Arc<Shared>) + Send>| {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name(name.to_owned())
                .spawn(move || f(shared))
        };
        let threads = vec![
            start("log", Box::new(move |shared| writer.run(&shared)))?,
            start(
                "spare",
                Box::new(move |shared| shared.prepare_segments(&ordered, &ready)),
            )?,
        ];
        Ok(Log { shared, threads })
    }

    /// Queues a record. `op` receives its number. `after` runs once the index
    /// has the change, even if nobody waits for the commit any more: locks
    /// belong in there.
    pub fn append(
        &self,
        op: impl FnOnce(u64) -> Op,
        inline: &[u8],
        replaced: &Replaced,
        after: impl FnOnce() + Send + 'static,
    ) -> Commit {
        let config = &self.shared.config;
        let mut state = self.shared.state();
        let state = &mut *state;
        let seq = self.shared.next_seq.fetch_add(1, Ordering::Relaxed);
        let op = op(seq);
        if state.queue.is_empty() {
            state
                .queue
                .push_back(Group::new(state.next, state.generation));
        }
        let mut data_at = 0;
        // A second round is needed when the record does not fit the segment.
        for _ in 0..2 {
            let group = state.queue.back_mut().expect("a group was added");
            let before = group.bytes.len();
            data_at = encode(
                &mut group.bytes,
                group.generation,
                seq,
                if config.sync { group.start.offset } else { 0 },
                &op,
                inline,
            );
            let end = group.start.offset as usize + group.bytes.len();
            if end <= config.segment_size as usize {
                break;
            }
            group.bytes.truncate(before);
            if group.bytes.is_empty() {
                state.queue.pop_back();
            }
            state.generation = state.order_next();
            state.ordered = None;
            state.next = Position {
                segment: state.next.segment + 1,
                offset: DATA_START,
            };
            state
                .queue
                .push_back(Group::new(state.next, state.generation));
        }
        let group = state.queue.back_mut().expect("a group was added");
        assert!(!group.bytes.is_empty(), "a record is larger than a segment");
        let end = group.start.offset + group.bytes.len() as u32;
        let place = Place {
            segment: state.next.segment,
            offset: state.next.offset,
            len: end - state.next.offset,
            data_at,
        };
        group.live += index::apply(&mut group.batch, &op, place, replaced);
        group.after.push(Box::new(after));
        group.last_seq = seq;
        group.last_len = place.len;
        let commit = Commit(group.done.clone());
        state.next.offset = end;
        // Early enough, but not before it is likely to be needed.
        if end > config.segment_size / 2 {
            state.order_next();
        }
        if !state.writing {
            self.shared.work.notify_one();
        }
        commit
    }

    /// Waits until all that was appended is in the index.
    pub fn drain(&self) {
        let mut state = self.shared.state();
        while state.writing || !state.queue.is_empty() {
            let woken = self.shared.idle.wait(state);
            state = woken.unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// The segment that the next record goes to, most likely.
    pub fn current_segment(&self) -> u32 {
        self.shared.state().next.segment
    }

    #[cfg(test)]
    pub fn writes(&self) -> u64 {
        self.shared.writes.load(Ordering::Relaxed)
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        let mut state = self.shared.state();
        state.closed = true;
        // The thread that prepares segments stops when nobody can order any.
        state.orders = channel().0;
        drop(state);
        self.shared.hurry.store(true, Ordering::Relaxed);
        self.shared.work.notify_all();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

impl State {
    /// Has the next segment made, unless that was done. Returns its generation.
    fn order_next(&mut self) -> u32 {
        *self.ordered.get_or_insert_with(|| {
            let generation = segment::new_generation();
            let _ = self.orders.send((self.next.segment + 1, generation));
            generation
        })
    }
}

impl Group {
    fn new(start: Position, generation: u32) -> Self {
        Group {
            start,
            generation,
            bytes: Vec::new(),
            batch: WriteBatch::default(),
            live: 0,
            last_seq: 0,
            last_len: 0,
            after: Vec::new(),
            done: Arc::default(),
        }
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next group, or `None` once the log is closed and all is written.
    fn next_group(&self) -> Option<Group> {
        let mut state = self.state();
        loop {
            state.writing = false;
            if let Some(group) = state.queue.pop_front() {
                state.writing = true;
                return Some(group);
            }
            self.idle.notify_all();
            if state.closed {
                return None;
            }
            let woken = self.work.wait(state);
            state = woken.unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn prepare_segments(&self, orders: &Receiver<(u32, u32)>, ready: &Sender<File>) {
        let LogConfig {
            dir, segment_size, ..
        } = &self.config;
        for (number, generation) in orders {
            let mut failed = 0;
            let file = loop {
                match segment::prepare(dir, number, generation, *segment_size, &self.hurry) {
                    Ok(file) => break file,
                    // Most likely the disk is full, which may pass. Writes wait
                    // for it, and nothing is lost.
                    Err(e) => {
                        if failed % 600 == 0 {
                            eprintln!("afs: cannot make a log segment, trying again: {e}");
                        }
                        failed += 1;
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            };
            if ready.send(file).is_err() {
                return;
            }
        }
    }
}

struct Writer {
    segment: u32,
    /// The current segment. The first one ever may not be there yet.
    file: Option<File>,
    spares: Receiver<File>,
}

impl Writer {
    fn run(mut self, shared: &Shared) {
        while let Some(group) = shared.next_group() {
            if let Err(e) = self.write(shared, group) {
                // After a failed sync the kernel may have dropped the data and
                // the next sync would succeed. Nothing can be trusted then.
                eprintln!("afs: cannot write the log, stopping: {e}");
                std::process::exit(1);
            }
        }
    }

    fn write(&mut self, shared: &Shared, group: Group) -> Result<(), Error> {
        let config = &shared.config;
        let end = Position {
            segment: group.start.segment,
            offset: group.start.offset + group.bytes.len() as u32,
        };
        if self.segment != group.start.segment || self.file.is_none() {
            // Recovery relies on all segments but the last being whole, so
            // this sync is needed even without `sync`.
            if let Some(full) = &self.file {
                full.sync_data()?;
            }
            shared.hurry.store(true, Ordering::Relaxed);
            let spare = self.spares.recv().map_err(|_| {
                Error::Io(io::Error::other("the thread that makes segments is gone"))
            })?;
            shared.hurry.store(false, Ordering::Relaxed);
            segment::name(&config.dir, group.start.segment)?;
            self.file = Some(spare);
            self.segment = group.start.segment;
        }
        let file = self.file.as_ref().expect("opened above");
        file.write_all_at(&group.bytes, group.start.offset.into())?;
        if config.sync {
            file.sync_data()?;
        }
        shared.writes.fetch_add(1, Ordering::Relaxed);

        let last = Applied {
            end,
            seq: group.last_seq,
            len: group.last_len,
        };
        shared.index.advance(group.batch, last, group.live)?;
        shared.index.checkpoint_after(group.bytes.len() as u64)?;
        for f in group.after {
            f();
        }
        group.done.set.store(true, Ordering::Release);
        group.done.event.notify(usize::MAX);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::put;
    use crate::recover::replay;

    const SIZE: u32 = 64 * 1024;

    fn log(dir: &std::path::Path, end: Option<LogEnd>) -> Log {
        let config = LogConfig {
            dir: dir.join("log"),
            segment_size: SIZE,
            sync: true,
        };
        std::fs::create_dir_all(&config.dir).unwrap();
        let index = Arc::new(Index::open(&dir.join("meta"), 1 << 20).unwrap());
        Log::open(config, end, index, Arc::new(AtomicU64::new(1))).unwrap()
    }

    fn append(log: &Log) -> Commit {
        let data = [b'x'; 1000];
        log.append(
            |n| put(&n.to_le_bytes(), 1000),
            &data,
            &Replaced::default(),
            || {},
        )
    }

    #[test]
    fn commits_share_syncs_and_survive() {
        let dir = tempfile::tempdir().unwrap();
        let log = log(dir.path(), None);
        for _ in 0..4 {
            let commits: Vec<_> = (0..64).map(|_| append(&log)).collect();
            afs_io::block_on(async {
                for c in commits {
                    c.wait().await;
                }
            });
        }
        // 256 records of about 1.1 KB fill 64 KiB segments about 4 times.
        assert!(log.writes() <= 16, "{} writes", log.writes());
        let index = log.shared.index.clone();
        drop(log);
        let mut seen = vec![];
        let end = replay(&dir.path().join("log"), None, SIZE, |r| {
            seen.push(r.seq);
            Ok(())
        })
        .unwrap();
        assert!(seen.iter().copied().eq(1..=256));
        let end = end.unwrap().position;
        assert!(end.segment >= 4);
        assert_eq!(index.position().unwrap().unwrap().end, end);
        let mut names = std::fs::read_dir(dir.path().join("log")).unwrap();
        assert!(names.all(|n| n.unwrap().path().extension().unwrap() == "seg"));
    }

    #[test]
    fn closing_writes_what_nobody_waits_for() {
        let dir = tempfile::tempdir().unwrap();
        let log = log(dir.path(), None);
        for _ in 0..200 {
            append(&log);
        }
        log.drain();
        let seq = |log: &Log| log.shared.index.position().unwrap().unwrap().seq;
        assert_eq!(seq(&log), 200);
        append(&log);
        let index = log.shared.index.clone();
        drop(log);
        assert_eq!(index.position().unwrap().unwrap().seq, 201);
    }
}
