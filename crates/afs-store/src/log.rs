//! The writing side of one worker's log.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use afs_io::{AsyncWriteAtExt, BufResult, File, OpenOptions, spawn};
use event_listener::Event;
use rocksdb::WriteBatch;

use crate::blocking;
use crate::index::{self, Index};
use crate::record::{Location, ObjectMeta, Op, encode};
use crate::recover::{Applied, Position, StreamEnd};
use crate::segment::{self, DATA_START};

pub(crate) struct LogConfig {
    pub dir: PathBuf,
    pub stream: u16,
    pub segment_size: u32,
    pub sync: bool,
}

/// Appends records and keeps the index in step with them. Everything that is
/// appended while a write is on its way to the disk goes out together in the
/// next one, so many commits share a single sync.
pub(crate) struct Log(Rc<Inner>);

struct Inner {
    config: LogConfig,
    index: Arc<Index>,
    next_seq: Arc<AtomicU64>,
    state: RefCell<State>,
    /// The segment that was there before. All others are made by us.
    found: Option<u32>,
    work: Event,
    writes: Cell<u64>,
}

struct State {
    queue: VecDeque<Group>,
    /// Where the next record goes.
    next: Position,
    generation: u32,
}

/// Records written and synced together, all in one segment.
struct Group {
    start: Position,
    generation: u32,
    bytes: Vec<u8>,
    batch: WriteBatch,
    last_seq: u64,
    /// The space that the last record takes.
    last_len: u32,
    after: Vec<Box<dyn FnOnce()>>,
    done: Rc<Done>,
}

#[derive(Default)]
struct Done {
    set: Cell<bool>,
    event: Event,
}

/// Resolves once a record is on disk and in the index.
pub(crate) struct Commit(Rc<Done>);

impl Commit {
    pub async fn wait(self) {
        while !self.0.set.get() {
            self.0.event.listen().await;
        }
    }
}

impl Log {
    /// Goes on after `end`, or begins a new stream.
    pub fn open(
        config: LogConfig,
        end: Option<StreamEnd>,
        index: Arc<Index>,
        next_seq: Arc<AtomicU64>,
    ) -> Log {
        let next = end.map_or(
            Position {
                segment: 0,
                offset: DATA_START,
            },
            |e| e.position,
        );
        let inner = Rc::new(Inner {
            config,
            index,
            next_seq,
            state: RefCell::new(State {
                queue: VecDeque::new(),
                next,
                generation: end.map_or_else(segment::new_generation, |e| e.generation),
            }),
            found: end.map(|e| e.position.segment),
            work: Event::new(),
            writes: Cell::new(0),
        });
        spawn(inner.clone().write_groups()).detach();
        Log(inner)
    }

    /// Queues a record. `op` receives its number. `old` is the object that it
    /// replaces or deletes. `after` runs once the index has the change, even if
    /// nobody waits for the commit any more: locks belong in there.
    pub fn append(
        &self,
        op: impl FnOnce(u64) -> Op,
        inline: &[u8],
        old: Option<&ObjectMeta>,
        after: impl FnOnce() + 'static,
    ) -> Commit {
        let mut state = self.0.state.borrow_mut();
        let state = &mut *state;
        let seq = self.0.next_seq.fetch_add(1, Ordering::Relaxed);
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
                if self.0.config.sync {
                    group.start.offset
                } else {
                    0
                },
                &op,
                inline,
            );
            let end = group.start.offset as usize + group.bytes.len();
            if end <= self.0.config.segment_size as usize {
                break;
            }
            group.bytes.truncate(before);
            state.next = Position {
                segment: state.next.segment + 1,
                offset: DATA_START,
            };
            state.generation = segment::new_generation();
            if group.bytes.is_empty() {
                state.queue.pop_back();
            }
            state
                .queue
                .push_back(Group::new(state.next, state.generation));
        }
        let group = state.queue.back_mut().expect("a group was added");
        assert!(!group.bytes.is_empty(), "a record is larger than a segment");
        let location = Location {
            stream: self.0.config.stream,
            segment: state.next.segment,
            offset: state.next.offset + data_at,
        };
        index::apply(&mut group.batch, &op, location, old);
        group.after.push(Box::new(after));
        group.last_seq = seq;
        let end = group.start.offset + group.bytes.len() as u32;
        group.last_len = end - state.next.offset;
        state.next.offset = end;
        self.0.work.notify(1);
        Commit(group.done.clone())
    }

    #[cfg(test)]
    fn writes(&self) -> u64 {
        self.0.writes.get()
    }
}

impl Group {
    fn new(start: Position, generation: u32) -> Self {
        Group {
            start,
            generation,
            bytes: Vec::new(),
            batch: WriteBatch::default(),
            last_seq: 0,
            last_len: 0,
            after: Vec::new(),
            done: Rc::default(),
        }
    }
}

impl Inner {
    async fn write_groups(self: Rc<Self>) {
        let mut open: Option<(u32, File)> = None;
        loop {
            let group = self.state.borrow_mut().queue.pop_front();
            let Some(group) = group else {
                self.work.listen().await;
                continue;
            };
            if let Err(e) = self.write(group, &mut open).await {
                // After a failed sync the kernel may have dropped the data and
                // the next sync would succeed. Nothing can be trusted then.
                eprintln!("afs: cannot write the log, stopping: {e}");
                std::process::exit(1);
            }
        }
    }

    async fn write(
        &self,
        group: Group,
        open: &mut Option<(u32, File)>,
    ) -> Result<(), crate::Error> {
        let Group {
            start,
            generation,
            bytes,
            mut batch,
            last_seq,
            last_len,
            after,
            done,
        } = group;
        let end = Position {
            segment: start.segment,
            offset: start.offset + bytes.len() as u32,
        };
        let len = bytes.len() as u64;
        let file = match open {
            Some((n, file)) if *n == start.segment => file,
            _ => {
                // Recovery relies on all segments but the last being whole,
                // so this one is needed even without `sync`.
                if let Some((_, full)) = open {
                    full.sync_data().await?;
                }
                let file = self.open_segment(start.segment, generation).await?;
                &mut open.insert((start.segment, file)).1
            }
        };
        let BufResult(written, _) = file.write_all_at(bytes, start.offset.into()).await;
        written?;
        if self.config.sync {
            file.sync_data().await?;
        }
        self.writes.set(self.writes.get() + 1);

        let last = Applied {
            end,
            seq: last_seq,
            len: last_len,
        };
        index::set_position(&mut batch, self.config.stream, last);
        self.index.write(batch)?;
        self.index.checkpoint_after(len)?;
        for f in after {
            f();
        }
        done.set.set(true);
        done.event.notify(usize::MAX);
        Ok(())
    }

    async fn open_segment(&self, number: u32, generation: u32) -> std::io::Result<File> {
        let LogConfig {
            dir,
            stream,
            segment_size,
            ..
        } = &self.config;
        let path = segment::path(dir, *stream, number);
        if self.found != Some(number) {
            // Fails if there is one: nothing may ever be written over.
            let (dir, stream, size) = (dir.clone(), *stream, *segment_size);
            blocking(move || segment::create(&dir, stream, number, generation, size)).await?;
        }
        OpenOptions::new().write(true).open(path).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::put;
    use crate::recover::replay;
    use std::collections::BTreeMap;

    const SIZE: u32 = 64 * 1024;

    fn log(dir: &std::path::Path, end: Option<StreamEnd>) -> Log {
        let config = LogConfig {
            dir: dir.join("log"),
            stream: 2,
            segment_size: SIZE,
            sync: true,
        };
        std::fs::create_dir_all(&config.dir).unwrap();
        let index = Arc::new(Index::open(&dir.join("meta"), 1 << 20).unwrap());
        Log::open(config, end, index, Arc::new(AtomicU64::new(1)))
    }

    #[test]
    fn commits_share_syncs_and_survive() {
        let dir = tempfile::tempdir().unwrap();
        let log = afs_io::block_on(async {
            let log = log(dir.path(), None);
            for _ in 0..4 {
                let commits: Vec<_> = (0..64)
                    .map(|_| {
                        let data = [b'x'; 1000];
                        log.append(|n| put(&n.to_le_bytes(), 1000), &data, None, || {})
                    })
                    .collect();
                for c in commits {
                    c.wait().await;
                }
            }
            log
        });
        // 256 records of about 1.1 KB fill 64 KiB segments about 4 times.
        assert!(log.writes() <= 16, "{} writes", log.writes());
        let mut seen = vec![];
        let ends = replay(&dir.path().join("log"), &BTreeMap::new(), SIZE, |r| {
            seen.push(r.seq);
            Ok(())
        })
        .unwrap();
        assert!(seen.iter().copied().eq(1..=256));
        assert!(ends[&2].position.segment >= 4);
        assert_eq!(log.0.index.positions().unwrap()[&2].end, ends[&2].position);
    }
}
