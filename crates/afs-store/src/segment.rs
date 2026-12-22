//! Log files. Each worker appends to its own stream of numbered segments.

use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use afs_hash::crc32c;
use rustix::fs::{FallocateFlags, fallocate};

use crate::record::{Reader, put_u32};

/// Records begin after this many bytes.
pub(crate) const DATA_START: u32 = 64;
const MAGIC: u64 = u64::from_le_bytes(*b"AFSSEG1\0");

pub(crate) fn path(log_dir: &Path, stream: u16, segment: u32) -> PathBuf {
    log_dir.join(format!("{stream:04}-{segment:08}.seg"))
}

/// All segments, sorted by stream, then by number.
pub(crate) fn list(log_dir: &Path) -> io::Result<Vec<(u16, u32)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(log_dir)? {
        let name = entry?.file_name();
        let parsed = name
            .to_str()
            .and_then(|n| n.strip_suffix(".seg")?.split_once('-'))
            .and_then(|(s, n)| Some((s.parse().ok()?, n.parse().ok()?)));
        found.extend(parsed);
    }
    found.sort_unstable();
    Ok(found)
}

fn header(stream: u16, segment: u32, generation: u32) -> Vec<u8> {
    let mut h = MAGIC.to_le_bytes().to_vec();
    put_u32(&mut h, stream.into());
    put_u32(&mut h, segment);
    put_u32(&mut h, generation);
    let crc = crc32c(&h);
    put_u32(&mut h, crc);
    h
}

/// Creates a segment at its full size, durably.
pub(crate) fn create(
    log_dir: &Path,
    stream: u16,
    segment: u32,
    generation: u32,
    size: u32,
) -> io::Result<()> {
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path(log_dir, stream, segment))?;
    fallocate(&file, FallocateFlags::empty(), 0, size.into())?;
    file.write_all_at(&header(stream, segment, generation), 0)?;
    file.sync_all()?;
    sync_dir(log_dir)
}

/// Every segment gets a random generation, which all of its records repeat.
/// Content that happens to look like a record, or is made to, is thus not
/// taken for one when a torn write is examined.
pub(crate) fn new_generation() -> u32 {
    RandomState::new().hash_one(0) as u32
}

/// The generation in the header, or `None` if the header is damaged.
pub(crate) fn read_generation(file: &File, stream: u16, segment: u32) -> io::Result<Option<u32>> {
    let mut bytes = [0; 24];
    if file.metadata()?.len() < DATA_START.into() {
        return Ok(None);
    }
    file.read_exact_at(&mut bytes, 0)?;
    let generation = Reader(&bytes[16..20]).u32().unwrap_or(0);
    Ok((bytes[..] == header(stream, segment, generation)).then_some(generation))
}

/// Drops everything from `end` on, and makes the space ready for use again.
pub(crate) fn cut(path: &Path, end: u32, size: u32) -> io::Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(end.into())?;
    fallocate(&file, FallocateFlags::empty(), 0, size.into())?;
    file.sync_all()
}

pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}
