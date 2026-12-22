//! Reads the log back after a stop, clean or not.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use rustix::fs::{SeekFrom, seek};
use rustix::io::Errno;

use crate::Error;
use crate::record::{ALIGN, HEADER, Location, MAGIC, Op, decode, peek_len};
use crate::segment::{self, DATA_START};

/// The end of a record in one stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Position {
    pub segment: u32,
    pub offset: u32,
}

/// The last record of a stream that the index has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Applied {
    pub end: Position,
    pub seq: u64,
    /// The space it takes in the log.
    pub len: u32,
}

/// Where a stream goes on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamEnd {
    pub position: Position,
    /// Of the segment in there.
    pub generation: u32,
}

/// A record found in the log.
pub(crate) struct Replayed {
    pub seq: u64,
    pub op: Op,
    pub data: Location,
    pub end: Position,
    pub len: u32,
}

/// Hands every record after the `from` positions to `apply`, over all streams
/// in the order of their numbers. Returns where each stream ends. Leftovers of
/// writes that never finished are cut off, so that the streams can go on, and
/// everything handed out is on disk when this returns.
pub(crate) fn replay(
    log_dir: &Path,
    from: &BTreeMap<u16, Applied>,
    segment_size: u32,
    mut apply: impl FnMut(Replayed) -> Result<(), Error>,
) -> Result<BTreeMap<u16, StreamEnd>, Error> {
    segment::delete_spares(log_dir)?;
    let mut segments: BTreeMap<u16, Vec<u32>> = BTreeMap::new();
    for (stream, n) in segment::list(log_dir)? {
        segments.entry(stream).or_default().push(n);
    }
    if from.keys().any(|stream| !segments.contains_key(stream)) {
        return Err(log_too_short());
    }

    let mut readers = Vec::new();
    let mut heads = BinaryHeap::new();
    for (stream, numbers) in segments {
        let mut reader = StreamReader::new(log_dir, stream, numbers, from.get(&stream).copied());
        if let Some(record) = reader.next()? {
            heads.push(Reverse(Head(record, readers.len())));
        }
        readers.push(reader);
    }
    while let Some(Reverse(Head(record, i))) = heads.pop() {
        apply(record)?;
        if let Some(record) = readers[i].next()? {
            heads.push(Reverse(Head(record, i)));
        }
    }

    let mut ends = BTreeMap::new();
    for reader in readers {
        if let Some(broken) = &reader.unfinished_segment {
            std::fs::remove_file(broken)?;
            segment::sync_dir(log_dir)?;
        }
        let Some(position) = reader.end else {
            continue;
        };
        let path = segment::path(log_dir, reader.stream, position.segment);
        if reader.dirty {
            segment::cut(&path, position.offset, segment_size)?;
        } else {
            // A process that was killed may have written records and not
            // synced them. We could read them, but a power failure could still
            // take them back, after the index and deletions relied on them.
            File::open(&path)?.sync_data()?;
        }
        let end = StreamEnd {
            position,
            generation: reader.generation,
        };
        ends.insert(reader.stream, end);
    }
    Ok(ends)
}

/// The log and the index are not from the same moment.
fn log_too_short() -> Error {
    Error::Index("it has records that are missing from the log".into())
}

/// Orders the next records of the streams by their number.
struct Head(Replayed, usize);

impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.0.seq == other.0.seq
    }
}
impl Eq for Head {}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Head {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.seq.cmp(&other.0.seq)
    }
}

struct StreamReader {
    log_dir: PathBuf,
    stream: u16,
    /// Segments not opened yet, the next one last.
    todo: Vec<u32>,
    from: Option<Applied>,
    current: Option<SegmentReader>,
    last_seq: u64,
    generation: u32,
    /// Results, valid once `next` has returned `None`.
    end: Option<Position>,
    dirty: bool,
    unfinished_segment: Option<PathBuf>,
}

impl StreamReader {
    fn new(log_dir: &Path, stream: u16, mut todo: Vec<u32>, from: Option<Applied>) -> Self {
        todo.retain(|&n| from.is_none_or(|p| n >= p.end.segment));
        todo.reverse();
        StreamReader {
            log_dir: log_dir.to_owned(),
            stream,
            todo,
            from,
            current: None,
            last_seq: from.map_or(0, |p| p.seq),
            generation: 0,
            end: None,
            dirty: false,
            unfinished_segment: None,
        }
    }

    fn corrupt(&self, segment: u32, offset: u32) -> Error {
        Error::Corrupt {
            file: segment::path(&self.log_dir, self.stream, segment),
            offset: offset.into(),
        }
    }

    fn next(&mut self) -> Result<Option<Replayed>, Error> {
        loop {
            if self.current.is_none() && !self.open_next()? {
                return Ok(None);
            }
            let Some(reader) = &mut self.current else {
                return Ok(None);
            };
            let (segment, start) = (reader.number, reader.offset);
            let is_last = self.todo.is_empty();
            if let Some((record, len)) = reader.record_at(start)? {
                if record.seq <= self.last_seq {
                    return Err(self.corrupt(segment, start));
                }
                reader.offset = start + len.next_multiple_of(ALIGN) as u32;
                let len = reader.offset - start;
                let end = Position {
                    segment,
                    offset: reader.offset,
                };
                self.last_seq = record.seq;
                self.end = Some(end);
                return Ok(Some(Replayed {
                    seq: record.seq,
                    op: record.op,
                    data: Location {
                        stream: self.stream,
                        segment,
                        offset: start + record.data_at,
                    },
                    end,
                    len,
                }));
            }
            if reader.has_data_from(start)? {
                // A segment is only left once all of it is safely on disk.
                if !is_last || reader.was_synced_past(start)? {
                    return Err(self.corrupt(segment, start));
                }
                self.dirty = true;
            }
            self.current = None;
            if is_last {
                return Ok(None);
            }
        }
    }

    /// Returns `false` when there are no more segments.
    fn open_next(&mut self) -> Result<bool, Error> {
        let Some(number) = self.todo.pop() else {
            if self.from.is_some() && self.end.is_none() {
                return Err(log_too_short());
            }
            return Ok(false);
        };
        let expected = match (self.end, self.from) {
            (Some(end), _) => Some(end.segment + 1),
            (None, Some(from)) => Some(from.end.segment),
            (None, None) => None,
        };
        if let Some(n) = expected
            && n != number
        {
            if self.end.is_none() {
                return Err(log_too_short());
            }
            return Err(self.corrupt(n, 0));
        }
        let path = segment::path(&self.log_dir, self.stream, number);
        let file = File::open(&path)?;
        let Some(generation) = segment::read_generation(&file, self.stream, number)? else {
            // Creating the next segment was cut short: it never held a record.
            let resumes_here = self.from.is_some_and(|p| p.end.segment == number);
            if self.todo.is_empty() && !resumes_here {
                self.unfinished_segment = Some(path);
                return Ok(false);
            }
            return Err(self.corrupt(number, 0));
        };
        let offset = match self.from {
            Some(p) if p.end.segment == number => p.end.offset,
            _ => DATA_START,
        };
        self.end = Some(Position {
            segment: number,
            offset,
        });
        self.generation = generation;
        let mut reader = SegmentReader {
            len: file.metadata()?.len(),
            file,
            number,
            generation,
            offset,
            window: Vec::new(),
            window_at: 0,
        };
        if let Some(applied) = self.from.filter(|p| p.end.segment == number) {
            let start = offset.checked_sub(applied.len).ok_or_else(log_too_short)?;
            let last = reader.record_at(start)?;
            if last.is_none_or(|(record, _)| record.seq != applied.seq) {
                return Err(log_too_short());
            }
        }
        self.current = Some(reader);
        Ok(true)
    }
}

struct SegmentReader {
    file: File,
    len: u64,
    number: u32,
    generation: u32,
    offset: u32,
    window: Vec<u8>,
    window_at: u64,
}

const WINDOW: u64 = 1 << 20;

impl SegmentReader {
    /// The bytes at `offset`, fewer than `len` only at the end of the file.
    fn bytes(&mut self, offset: u64, len: usize) -> Result<&[u8], Error> {
        let end = (offset + len as u64).min(self.len);
        let window_end = self.window_at + self.window.len() as u64;
        if offset < self.window_at || end > window_end {
            let size = (end.saturating_sub(offset)).max(WINDOW.min(self.len - offset));
            self.window.resize(size as usize, 0);
            self.file.read_exact_at(&mut self.window, offset)?;
            self.window_at = offset;
        }
        let from = (offset - self.window_at) as usize;
        Ok(&self.window[from..from + end.saturating_sub(offset) as usize])
    }

    fn record_at(&mut self, at: u32) -> Result<Option<(crate::record::Record, usize)>, Error> {
        let generation = self.generation;
        if u64::from(at) >= self.len {
            return Ok(None);
        }
        let header = self.bytes(at.into(), HEADER)?;
        let Some(len) = peek_len(header, generation) else {
            return Ok(None);
        };
        // A damaged length must not make us read gigabytes.
        if u64::from(at) + len as u64 > self.len {
            return Ok(None);
        }
        let record = decode(self.bytes(at.into(), len)?);
        Ok(record.map(|r| (r, len)))
    }

    /// Finds data after `at`. Space never written to is skipped quickly.
    fn next_data(&mut self, at: u64) -> Result<Option<u64>, Error> {
        let mut at = at;
        while at < self.len {
            at = match seek(&self.file, SeekFrom::Data(at)) {
                Ok(found) => found.max(at),
                Err(Errno::NXIO) => return Ok(None),
                Err(e) => return Err(Error::Io(e.into())),
            };
            let bytes = self.bytes(at, WINDOW as usize)?;
            match bytes.iter().position(|&b| b != 0) {
                Some(i) => return Ok(Some(at + i as u64)),
                None => at += bytes.len() as u64,
            }
        }
        Ok(None)
    }

    fn has_data_from(&mut self, at: u32) -> Result<bool, Error> {
        Ok(self.next_data(at.into())?.is_some())
    }

    /// Whether a later record proves that the log was once on disk past `at`.
    /// Then the damage at `at` is not just a write that never finished.
    fn was_synced_past(&mut self, at: u32) -> Result<bool, Error> {
        let mut pos = u64::from(at) + ALIGN as u64;
        while let Some(found) = self.next_data(pos)? {
            pos = found - found % ALIGN as u64;
            if self.bytes(pos, MAGIC.len())? == MAGIC
                && let Some((record, _)) = self.record_at(pos as u32)?
                && record.synced > at
            {
                return Ok(true);
            }
            pos += ALIGN as u64;
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::encode;
    use crate::record::tests::put;
    use std::fs::OpenOptions;

    const SIZE: u32 = 64 * 1024;

    /// Writes groups of records, each group as one synced write would.
    struct Writer {
        dir: tempfile::TempDir,
        ends: Vec<u32>,
    }

    impl Writer {
        fn new() -> Self {
            Writer {
                dir: tempfile::tempdir().unwrap(),
                ends: vec![],
            }
        }

        fn segment(&mut self, stream: u16, number: u32, groups: &[&[u64]]) {
            let hurry = std::sync::atomic::AtomicBool::new(true);
            segment::prepare(self.dir.path(), stream, number, 1, SIZE, &hurry).unwrap();
            segment::name(self.dir.path(), stream, number).unwrap();
            let mut bytes = vec![0; DATA_START as usize];
            self.ends.clear();
            for group in groups {
                let synced = bytes.len() as u32;
                for &seq in *group {
                    let key = format!("key-{seq}");
                    let data = vec![b'd'; 10 + seq as usize];
                    let op = put(key.as_bytes(), data.len() as u64);
                    encode(&mut bytes, 1, seq, synced, &op, &data);
                    self.ends.push(bytes.len() as u32);
                }
            }
            self.write(stream, number, DATA_START, &bytes[DATA_START as usize..]);
        }

        fn write(&self, stream: u16, number: u32, at: u32, bytes: &[u8]) {
            let path = segment::path(self.dir.path(), stream, number);
            let file = OpenOptions::new().write(true).open(path).unwrap();
            file.write_all_at(bytes, at.into()).unwrap();
        }

        fn flip(&self, number: u32, at: u32) {
            let path = segment::path(self.dir.path(), 0, number);
            let mut byte = [0];
            let file = File::open(path).unwrap();
            file.read_exact_at(&mut byte, at.into()).unwrap();
            self.write(0, number, at, &[byte[0] ^ 1]);
        }

        fn replay_from(&self, from: &[(u16, Applied)]) -> Result<Vec<u64>, Error> {
            let mut seqs = vec![];
            let from = from.iter().copied().collect();
            replay(self.dir.path(), &from, SIZE, |r| {
                let path = segment::path(self.dir.path(), r.data.stream, r.data.segment);
                let mut data = vec![0; 10 + r.seq as usize];
                let file = File::open(path)?;
                file.read_exact_at(&mut data, r.data.offset.into())?;
                assert!(data.iter().all(|&b| b == b'd'));
                seqs.push(r.seq);
                Ok(())
            })?;
            Ok(seqs)
        }

        fn replay(&self) -> Result<Vec<u64>, Error> {
            self.replay_from(&[])
        }
    }

    #[test]
    fn merges_streams_by_number() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1, 4], &[5]]);
        w.segment(0, 1, &[&[9]]);
        w.segment(1, 0, &[&[2, 3, 10]]);
        w.segment(7, 0, &[]);
        assert_eq!(w.replay().unwrap(), [1, 2, 3, 4, 5, 9, 10]);
    }

    #[test]
    fn resumes_after_a_position() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1, 2, 3]]);
        let after_two = Applied {
            end: Position {
                segment: 0,
                offset: w.ends[1],
            },
            seq: 2,
            len: w.ends[1] - w.ends[0],
        };
        w.segment(0, 1, &[&[4]]);
        assert_eq!(w.replay_from(&[(0, after_two)]).unwrap(), [3, 4]);
    }

    #[test]
    fn survives_a_last_record_cut_at_any_byte() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1], &[2], &[3]]);
        let path = segment::path(w.dir.path(), 0, 0);
        let whole = std::fs::read(&path).unwrap();
        let (start, end) = (w.ends[1] as usize, w.ends[2] as usize);
        for cut in start..end - ALIGN {
            let mut torn = whole.clone();
            torn[cut..end].fill(0);
            std::fs::write(&path, &torn).unwrap();
            assert_eq!(w.replay().unwrap(), [1, 2], "cut at {cut}");
            // Cleaned up, so the next record can go where the torn one was.
            let cleaned = std::fs::read(&path).unwrap();
            assert_eq!(cleaned.len(), SIZE as usize);
            assert!(cleaned[start..].iter().all(|&b| b == 0));
        }
    }

    #[test]
    fn torn_group_with_a_later_part_on_disk_is_cut() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1], &[2, 3]]);
        // The disk wrote the end of the group and not its beginning.
        w.flip(0, w.ends[0] + 40);
        assert_eq!(w.replay().unwrap(), [1]);
    }

    #[test]
    fn damage_to_synced_data_stops_recovery() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1], &[2], &[3]]);
        for at in [DATA_START, DATA_START + 14, w.ends[0] + 40] {
            w.flip(0, at);
            let start = if at < w.ends[0] {
                DATA_START
            } else {
                w.ends[0]
            };
            match w.replay() {
                Err(Error::Corrupt { offset, .. }) => assert_eq!(offset, u64::from(start)),
                other => panic!("{other:?}"),
            }
            w.flip(0, at);
        }
        w.segment(0, 1, &[&[4]]);
        w.segment(0, 3, &[&[5]]);
        assert!(matches!(w.replay(), Err(Error::Corrupt { .. })));
    }

    #[test]
    fn damage_before_a_later_segment_stops_recovery() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1]]);
        let end = w.ends[0];
        w.segment(0, 1, &[&[2]]);
        assert_eq!(w.replay().unwrap(), [1, 2]);
        w.flip(0, end - 20);
        assert!(matches!(w.replay(), Err(Error::Corrupt { .. })));
    }

    #[test]
    fn unfinished_new_segment_is_removed() {
        let mut w = Writer::new();
        w.segment(0, 0, &[&[1]]);
        let path = segment::path(w.dir.path(), 0, 1);
        for contents in [vec![], vec![0; SIZE as usize]] {
            std::fs::write(&path, contents).unwrap();
            assert_eq!(w.replay().unwrap(), [1]);
            assert!(!path.exists());
        }
    }
}
