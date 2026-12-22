//! Log files. Each log is a stream of numbered segments.

use std::fs::{self, File, OpenOptions};
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use afs_hash::crc32c;
use rustix::fs::{CWD, FallocateFlags, RenameFlags, fallocate, renameat_with};

use crate::record::{Reader, put_u32};

/// Records begin after this many bytes.
pub(crate) const DATA_START: u32 = 64;
const SPARE: &str = "next";
const ZEROS: usize = 1 << 20;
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

/// Segments in preparation, which hold nothing yet, have another name.
fn spare_path(log_dir: &Path, stream: u16, segment: u32) -> PathBuf {
    path(log_dir, stream, segment).with_extension(SPARE)
}

/// Makes a segment durably, but for its name. Its space is written once now,
/// as that makes later syncs twice as fast: the file system then has nothing
/// of its own to write. `hurry` cuts this short.
pub(crate) fn prepare(
    log_dir: &Path,
    stream: u16,
    segment: u32,
    generation: u32,
    size: u32,
    hurry: &AtomicBool,
) -> io::Result<File> {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(spare_path(log_dir, stream, segment))?;
    fallocate(&file, FallocateFlags::empty(), 0, size.into())?;
    file.write_all_at(&header(stream, segment, generation), 0)?;
    let zeros = vec![0; ZEROS];
    let mut at = u64::from(DATA_START);
    while at < size.into() && !hurry.load(Ordering::Relaxed) {
        let n = zeros.len().min((u64::from(size) - at) as usize);
        file.write_all_at(&zeros[..n], at)?;
        // Bit by bit, so that the syncs of others do not have to wait long.
        file.sync_data()?;
        at += n as u64;
    }
    file.sync_all()?;
    Ok(file)
}

/// Gives a prepared segment its name, durably. Never replaces a segment.
pub(crate) fn name(log_dir: &Path, stream: u16, segment: u32) -> io::Result<()> {
    renameat_with(
        CWD,
        spare_path(log_dir, stream, segment),
        CWD,
        path(log_dir, stream, segment),
        RenameFlags::NOREPLACE,
    )?;
    sync_dir(log_dir)
}

/// Deletes segments that were being prepared when the server stopped.
pub(crate) fn delete_spares(log_dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(log_dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == SPARE) {
            fs::remove_file(path)?;
        }
    }
    Ok(())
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
