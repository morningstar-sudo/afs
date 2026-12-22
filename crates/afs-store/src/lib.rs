//! Durable storage of buckets and objects on one disk.
#![forbid(unsafe_code)]

mod blob;
mod clean;
#[cfg(fuzzing)]
pub mod fuzz;
mod index;
mod locks;
mod log;
mod multipart;
mod record;
mod recover;
mod segment;
mod store;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_clean;
#[cfg(test)]
mod tests_multipart;
mod trash;

use std::fmt;
use std::io;
use std::path::PathBuf;

pub use index::{ListPage, ListQuery};
pub use multipart::NewPart;
pub use record::{Checksum, ChecksumKind, ETag, ObjectMeta, PartMeta, UploadMeta};
pub use store::{Bucket, NewMeta, Object, Options, Piece, Store, StoreWorker, Upload};

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    /// The index is damaged or refuses to work. `afs rebuild-index` helps.
    Index(String),
    /// Data that was safely on disk before is damaged now.
    Corrupt {
        file: PathBuf,
        offset: u64,
    },
    /// Another process uses the same directory.
    Locked,
    /// The directory was written by another version.
    Format(String),
    /// Too little disk space left to take new objects.
    Full,
    BucketExists,
    BucketNotEmpty,
    NoSuchBucket,
    /// It never began, or it was completed or aborted.
    NoSuchUpload,
    /// The condition given to a write was not met.
    ConditionFailed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "{e}"),
            Error::Index(e) => write!(f, "index error: {e} (try `afs rebuild-index`)"),
            Error::Corrupt { file, offset } => {
                write!(f, "{} is damaged at offset {offset}", file.display())
            }
            Error::Locked => f.write_str("the data directory is in use by another process"),
            Error::Format(e) => write!(f, "cannot use the data directory: {e}"),
            Error::Full => f.write_str("the disk is full"),
            Error::BucketExists => f.write_str("the bucket exists"),
            Error::BucketNotEmpty => f.write_str("the bucket is not empty"),
            Error::NoSuchBucket => f.write_str("no such bucket"),
            Error::NoSuchUpload => f.write_str("no such upload"),
            Error::ConditionFailed => f.write_str("the condition was not met"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<rocksdb::Error> for Error {
    fn from(e: rocksdb::Error) -> Self {
        Error::Index(e.into_string())
    }
}

/// Runs `f` where it may block.
async fn blocking<T: Send + 'static, E: Send + 'static>(
    f: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, E> {
    match afs_io::spawn_blocking(f).await {
        Ok(result) => result,
        Err(_) => panic!("a blocking task panicked"),
    }
}
