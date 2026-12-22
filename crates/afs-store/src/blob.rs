//! Files for objects too large for the log.

use std::fs;
use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use afs_io::{File, OpenOptions};
use rustix::fs::{AtFlags, CWD, FallocateFlags, OFlags, fallocate, linkat};

use crate::Error;
use crate::segment::sync_dir;

const NUMBER_BITS: u32 = 48;
/// Blobs whose numbers differ only in the low bits share a directory.
const DIR_BITS: u32 = 14;

pub(crate) fn id(stream: u16, number: u64) -> u64 {
    u64::from(stream) << NUMBER_BITS | number & ((1 << NUMBER_BITS) - 1)
}

pub(crate) fn number(id: u64) -> u64 {
    id & ((1 << NUMBER_BITS) - 1)
}

fn stream_dir(root: &Path, stream: u16) -> PathBuf {
    root.join(format!("{stream:04}"))
}

fn dir(root: &Path, id: u64) -> PathBuf {
    stream_dir(root, (id >> NUMBER_BITS) as u16).join(format!("{:09x}", number(id) >> DIR_BITS))
}

pub(crate) fn path(root: &Path, id: u64) -> PathBuf {
    dir(root, id).join(format!("{id:016x}"))
}

/// Makes a file without a name. If we crash, or the upload is given up, the
/// kernel frees it.
pub(crate) async fn create(root: &Path, stream: u16, size: u64) -> io::Result<File> {
    let dir = stream_dir(root, stream);
    fs::create_dir_all(&dir)?;
    let file = OpenOptions::new()
        .write(true)
        .custom_flags(OFlags::TMPFILE.bits() as i32)
        .mode(0o600)
        .open(&dir)
        .await?;
    // All space at once, so that the file is not scattered over the disk.
    fallocate(file.as_fd(), FallocateFlags::empty(), 0, size)?;
    Ok(file)
}

/// Fails if the file system cannot hold blobs.
pub(crate) fn check_support(root: &Path) -> Result<(), Error> {
    fs::OpenOptions::new()
        .write(true)
        .custom_flags(OFlags::TMPFILE.bits() as i32)
        .open(root)
        .and_then(|f| Ok(fallocate(f, FallocateFlags::empty(), 0, 4096)?))
        .map_err(|e| {
            Error::Format(format!(
                "its file system lacks O_TMPFILE or fallocate, use ext4 or XFS ({e})"
            ))
        })
}

/// Blobs with the same value here share a directory.
pub(crate) fn dir_number(id: u64) -> u64 {
    id >> DIR_BITS
}

/// Gives a complete blob its name, durably if `sync` is set. `new_dir` says
/// that the caller has not yet published to this directory with success. When
/// this fails, the name is as it was before, even if something else has it.
pub(crate) fn publish(
    root: &Path,
    file: BorrowedFd<'_>,
    id: u64,
    new_dir: bool,
    sync: bool,
) -> io::Result<()> {
    if new_dir {
        create_dir(root, id, sync)?;
    }
    let unnamed = format!("/proc/self/fd/{}", file.as_raw_fd());
    let path = path(root, id);
    linkat(CWD, unnamed, CWD, &path, AtFlags::SYMLINK_FOLLOW)?;
    if sync {
        sync_dir(&dir(root, id)).inspect_err(|_| {
            let _ = fs::remove_file(path);
        })?;
    }
    Ok(())
}

fn create_dir(root: &Path, id: u64, sync: bool) -> io::Result<()> {
    let dir = dir(root, id);
    fs::create_dir_all(&dir)?;
    if let Some(stream_dir) = dir.parent().filter(|_| sync) {
        sync_dir(stream_dir)?;
        sync_dir(root)?;
    }
    Ok(())
}

/// Gives each blob a second ID, as from the first of a pair to the second.
/// Blobs never change, so there is no need for a second copy of the content.
/// All names are as they were before if this fails.
pub(crate) fn link(root: &Path, ids: &[(u64, u64)], sync: bool) -> io::Result<()> {
    let mut done = 0;
    let result = link_all(root, ids, sync, &mut done);
    if result.is_err() {
        for (_, new) in &ids[..done] {
            let _ = delete(root, *new);
        }
    }
    result
}

fn link_all(root: &Path, ids: &[(u64, u64)], sync: bool, done: &mut usize) -> io::Result<()> {
    let mut dirs: Vec<u64> = ids.iter().map(|(_, new)| *new).collect();
    dirs.dedup_by_key(|id| dir_number(*id));
    for id in &dirs {
        create_dir(root, *id, sync)?;
    }
    for (old, new) in ids {
        let (old, new) = (path(root, *old), path(root, *new));
        match fs::hard_link(&old, &new) {
            // A file can only have so many names.
            Err(e) if e.kind() == io::ErrorKind::TooManyLinks => {
                let mut to = fs::File::create_new(&new)?;
                *done += 1;
                io::copy(&mut fs::File::open(&old)?, &mut to)?;
                if sync {
                    to.sync_data()?;
                }
            }
            result => {
                result?;
                *done += 1;
            }
        }
    }
    for id in dirs.iter().filter(|_| sync) {
        sync_dir(&dir(root, *id))?;
    }
    Ok(())
}

/// Deletes a blob. One that is gone already is fine.
pub(crate) fn delete(root: &Path, id: u64) -> io::Result<()> {
    match fs::remove_file(path(root, id)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The blobs named last in each stream. A crash between naming a blob and
/// committing it can only have left one of these behind.
pub(crate) fn newest(root: &Path) -> io::Result<Vec<u64>> {
    let mut ids = Vec::new();
    for stream in subdirs(root)? {
        for dir in subdirs(&stream)?.iter().rev().take(2) {
            for entry in fs::read_dir(dir)? {
                let name = entry?.file_name();
                let id = name.to_str().and_then(|n| u64::from_str_radix(n, 16).ok());
                ids.extend(id);
            }
        }
    }
    Ok(ids)
}

fn subdirs(dir: &Path) -> io::Result<Vec<PathBuf>> {
    let entries = fs::read_dir(dir)?.map(|e| e.map(|e| e.path()));
    let mut dirs = entries.collect::<io::Result<Vec<_>>>()?;
    dirs.retain(|p| p.is_dir());
    dirs.sort_unstable();
    Ok(dirs)
}
