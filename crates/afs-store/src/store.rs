//! Buckets and objects, on top of the log, the index and the blobs.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use afs_io::{AsyncReadAtExt, AsyncWriteAtExt, BufResult, File, IntoInner, IoBuf, sleep, spawn};
use arc_swap::ArcSwap;
use rocksdb::WriteBatch;

use crate::clean::{CleanConfig, Cleaner};
use crate::index::{self, Index, ListPage, ListQuery, Replaced};
use crate::locks::KeyLocks;
use crate::log::{Commit, Log, LogConfig};
use crate::record::{BlobRef, BucketMeta, Checksum, ETag, Entry, ObjectMeta, Op, Value};
use crate::recover::{LogEnd, replay};
use crate::trash::{Pin, Trash, TrashThread};
use crate::{Error, blob, blocking, segment};

/// Objects up to this size live in the log.
const INLINE_MAX: u64 = 128 * 1024;
const FORMAT: &str = "afs 2\n";
/// Kept free besides two segments of the log, so that deleting always
/// works.
const RESERVE: u64 = 256 << 20;
/// Numbers skipped on start. Those used before a crash but never written to
/// the log are thus not used twice.
const SEQ_GAP: u64 = 1 << 20;
const MAX_OPEN_SEGMENTS: usize = 256;

#[derive(Debug, Clone)]
pub struct Options {
    pub dir: PathBuf,
    pub workers: usize,
    /// Wait until the disk has the data before a write counts as done.
    pub sync: bool,
    /// Bytes of memory for the cache of the index.
    pub meta_cache: usize,
    pub segment_size: u32,
    /// Give the space of old log records back. Only tests do without.
    pub clean: bool,
}

impl Options {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Options {
            dir: dir.into(),
            workers: 1,
            sync: true,
            meta_cache: 512 << 20,
            segment_size: 256 << 20,
            clean: true,
        }
    }
}

type Buckets = BTreeMap<String, Arc<Bucket>>;

pub struct Store {
    options: Options,
    index: Arc<Index>,
    next_seq: Arc<AtomicU64>,
    end: Option<LogEnd>,
    /// The first blob number each worker may use.
    first_blob: u64,
    buckets: Arc<ArcSwap<Buckets>>,
    locks: Arc<KeyLocks>,
    /// Which workers were handed out. Two of the same would use the same
    /// numbers for blobs.
    taken: Vec<AtomicBool>,
    trash: Trash,
    /// All log segments before this one are gone.
    oldest: Arc<AtomicU32>,
    /// These three must end in this order. The index is rebuilt without them.
    cleaner: Option<Cleaner>,
    log: Option<Arc<Log>>,
    trash_thread: TrashThread,
    /// Locked as long as the store is open.
    _lock: fs::File,
}

#[derive(Debug)]
pub struct Bucket {
    pub(crate) id: u64,
    pub name: String,
    pub created_ms: u64,
    /// Writes between their check of the bucket and the index. Negative once
    /// the bucket is being deleted.
    writers: AtomicI64,
}

/// Lets writes into a bucket again when a deletion does not go through.
struct Closing(Option<Arc<Bucket>>);

impl Drop for Closing {
    fn drop(&mut self) {
        if let Some(bucket) = &self.0 {
            bucket.writers.store(0, Ordering::Release);
        }
    }
}

pub(crate) struct Writing(Arc<Bucket>);

impl Writing {
    /// Returns `None` while the bucket is being deleted, and ever after.
    fn begin(bucket: &Arc<Bucket>) -> Option<Writing> {
        let more = |n| (n >= 0).then_some(n + 1);
        let writers = &bucket.writers;
        let result = writers.try_update(Ordering::AcqRel, Ordering::Acquire, more);
        result.is_ok().then(|| Writing(bucket.clone()))
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        self.0.writers.fetch_sub(1, Ordering::AcqRel);
    }
}

fn lock_dir(dir: &Path) -> Result<fs::File, Error> {
    fs::create_dir_all(dir)?;
    let lock = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("lock"))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(fs::TryLockError::WouldBlock) => Err(Error::Locked),
        Err(fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

fn remove_dir(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

fn check_format(dir: &Path) -> Result<(), Error> {
    let path = dir.join("format");
    match fs::read_to_string(&path) {
        Ok(found) if found == FORMAT => return Ok(()),
        Ok(found) => return Err(Error::Format(format!("unknown format {found:?}"))),
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
        Err(_) => {}
    }
    if dir.join("log").exists() {
        return Err(Error::Format("the file `format` is missing".into()));
    }
    let new = dir.join("format.new");
    fs::write(&new, FORMAT)?;
    fs::File::open(&new)?.sync_all()?;
    fs::rename(new, path)?;
    Ok(segment::sync_dir(dir)?)
}

impl Store {
    /// Opens the store in a directory, which is made if missing, and brings
    /// the index up to date with the log.
    pub fn open(options: Options) -> Result<Arc<Store>, Error> {
        let lock = lock_dir(&options.dir)?;
        let mut store = Self::open_locked(options, lock, "meta")?;
        let config = LogConfig {
            dir: store.options.dir.join("log"),
            segment_size: store.options.segment_size,
            sync: store.options.sync,
        };
        let (index, next_seq) = (store.index.clone(), store.next_seq.clone());
        let log = Arc::new(Log::open(config, store.end, index, next_seq)?);
        store.log = Some(log.clone());
        if store.options.clean {
            let config = CleanConfig {
                log_dir: store.options.dir.join("log"),
                segment_size: store.options.segment_size,
                low_space: 2 * store.reserve(),
            };
            let (index, locks) = (store.index.clone(), store.locks.clone());
            let cleaner = Cleaner::start(config, log, index, locks, store.oldest.clone())?;
            store.cleaner = Some(cleaner);
        }
        Ok(Arc::new(store))
    }

    /// Makes the index anew from the log. Returns the number of buckets.
    pub fn rebuild_index(options: Options) -> Result<usize, Error> {
        let lock = lock_dir(&options.dir)?;
        check_format(&options.dir)?;
        let [old, new, live] = ["meta.old", "meta.new", "meta"].map(|name| options.dir.join(name));
        remove_dir(&old)?;
        remove_dir(&new)?;
        // The index in use stays until the new one is complete, as the log may
        // turn out to be damaged.
        let store = Self::open_locked(options, lock, "meta.new")?;
        store.close()?;
        let buckets = store.buckets.load().len();
        let Store {
            index,
            options,
            trash_thread,
            _lock,
            ..
        } = store;
        drop(trash_thread);
        drop(index);
        // If this stops half way, the next start makes a new index.
        if live.exists() {
            fs::rename(&live, &old)?;
        }
        fs::rename(&new, &live)?;
        segment::sync_dir(&options.dir)?;
        remove_dir(&old)?;
        Ok(buckets)
    }

    fn open_locked(options: Options, lock: fs::File, meta: &str) -> Result<Store, Error> {
        let dir = &options.dir;
        check_format(dir)?;
        let (log_dir, blob_dir) = (dir.join("log"), dir.join("blob"));
        fs::create_dir_all(&log_dir)?;
        fs::create_dir_all(&blob_dir)?;
        segment::sync_dir(dir)?;
        blob::check_support(&blob_dir)?;

        let index = Index::open(&dir.join(meta), options.meta_cache)?;
        let from = index.position()?;
        let mut last_seq = from.map_or(0, |p| p.seq);
        let mut replayed = false;
        let end = replay(&log_dir, from, options.segment_size, |r| {
            let replaced = index.replaced_by(&r.op)?;
            let mut batch = WriteBatch::default();
            let live = index::apply(&mut batch, &r.op, r.place, &replaced);
            last_seq = r.seq;
            replayed = true;
            index.advance(batch, r.applied(), live)
        })?;
        if replayed {
            index.flush()?;
        }

        for id in index.dead_blobs()? {
            blob::delete(&blob_dir, id)?;
            index.blob_deleted(id)?;
        }
        let next_seq = last_seq + SEQ_GAP;
        // Copies take a number for each blob, but only one record.
        let mut first_blob = next_seq.max(index.last_blob_number()? + 1);
        for id in blob::newest(&blob_dir)? {
            first_blob = first_blob.max(blob::number(id) + 1);
            if !index.is_live_blob(id)? {
                blob::delete(&blob_dir, id)?;
            }
        }

        let buckets = index.buckets()?.into_iter().map(|(name, meta)| {
            let bucket = Bucket {
                id: meta.id,
                name: name.clone(),
                created_ms: meta.created_ms,
                writers: AtomicI64::new(0),
            };
            (name, Arc::new(bucket))
        });
        let buckets = buckets.collect();
        let index = Arc::new(index);
        let oldest = segment::list(&log_dir)?.first().copied().unwrap_or(0);
        let (trash, trash_thread) = Trash::new(blob_dir, index.clone())?;
        Ok(Store {
            buckets: Arc::new(ArcSwap::from_pointee(buckets)),
            trash,
            trash_thread,
            oldest: Arc::new(AtomicU32::new(oldest)),
            cleaner: None,
            log: None,
            index,
            next_seq: Arc::new(AtomicU64::new(next_seq)),
            end,
            first_blob,
            locks: Arc::new(KeyLocks::new()),
            taken: (0..options.workers)
                .map(|_| AtomicBool::new(false))
                .collect(),
            _lock: lock,
            options,
        })
    }

    /// Writes the index out, so that the next start is quick. The workers must
    /// have stopped.
    pub fn close(&self) -> Result<(), Error> {
        if let Some(log) = &self.log {
            log.drain();
        }
        self.index.flush()
    }

    /// The part of the store that one worker thread uses. Call this once for
    /// each index below `Options::workers`, inside the runtime of the worker.
    /// Panics on a second call.
    pub fn worker(self: &Arc<Self>, index: usize) -> Rc<StoreWorker> {
        let taken = self.taken[index].swap(true, Ordering::Relaxed);
        assert!(!taken, "worker {index} was started twice");
        let worker = Rc::new(StoreWorker {
            number: index as u16,
            next_blob: Cell::new(self.first_blob),
            published_dir: Cell::new(None),
            segments: RefCell::default(),
            blob_dir: self.options.dir.join("blob"),
            store: self.clone(),
        });
        let weak = Rc::downgrade(&worker);
        spawn(async move {
            while let Some(worker) = weak.upgrade() {
                worker.forget_old_segments();
                drop(worker);
                sleep(Duration::from_secs(1)).await;
            }
        })
        .detach();
        worker
    }

    /// Free space that new objects may not take.
    fn reserve(&self) -> u64 {
        2 * u64::from(self.options.segment_size) + RESERVE
    }

    #[cfg(test)]
    pub fn stop_cleaning(self: &mut Arc<Self>) {
        Arc::get_mut(self).unwrap().cleaner = None;
    }

    #[cfg(test)]
    pub fn index_dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.index.dump()
    }

    #[cfg(test)]
    pub fn log_writes(&self) -> u64 {
        self.log.as_ref().unwrap().writes()
    }
}

fn change_buckets(all: &ArcSwap<Buckets>, change: impl Fn(&mut Buckets)) {
    all.rcu(|old| {
        let mut new = Buckets::clone(old);
        change(&mut new);
        new
    });
}

pub struct StoreWorker {
    store: Arc<Store>,
    /// Sets the blobs of this worker apart from those of others.
    number: u16,
    blob_dir: PathBuf,
    next_blob: Cell<u64>,
    /// The blob directory that is known to be on disk.
    published_dir: Cell<Option<u64>>,
    /// Log segments open for reading.
    segments: RefCell<HashMap<u32, Rc<File>>>,
}

/// What the caller decides about a new object.
#[derive(Debug, Clone)]
pub struct NewMeta {
    pub modified_ms: u64,
    pub etag: ETag,
    pub checksum: Option<Checksum>,
    pub headers: Vec<(String, String)>,
    /// As in `ObjectMeta`, for a copy. Else empty.
    pub parts: Vec<u64>,
}

/// Content on its way in. Dropping it leaves nothing behind.
pub struct Upload {
    size: u64,
    written: u64,
    content: Incoming,
}

enum Incoming {
    Inline(Vec<u8>),
    Blob(File),
    /// A copy, which has names already.
    Linked(Published),
}

impl Upload {
    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    /// Adds content, and gives the buffer back for reuse.
    pub async fn write(&mut self, chunk: Vec<u8>) -> Result<Vec<u8>, Error> {
        let at = self.written;
        self.written += chunk.len() as u64;
        assert!(self.written <= self.size, "more content than announced");
        match &mut self.content {
            Incoming::Inline(bytes) => {
                bytes.extend_from_slice(&chunk);
                Ok(chunk)
            }
            Incoming::Blob(file) => {
                let BufResult(result, chunk) = file.write_all_at(chunk, at).await;
                result.map_err(full_or_io)?;
                Ok(chunk)
            }
            Incoming::Linked(_) => panic!("a copy has its content"),
        }
    }
}

fn full_or_io(e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => Error::Full,
        _ => Error::Io(e),
    }
}

/// Blobs with names that nothing refers to yet. Dropping this deletes them,
/// unless `keep` was called.
pub(crate) struct Published {
    trash: Trash,
    blobs: Vec<BlobRef>,
    kept: bool,
}

impl Published {
    pub fn refs(&self) -> Vec<BlobRef> {
        self.blobs.clone()
    }

    pub fn keep(&mut self) {
        self.kept = true;
    }

    /// Passes on how it went to give these blobs their names. If that failed,
    /// the names may belong to others, and nothing must be deleted. Call this
    /// right where it is known, as the request may be gone by then.
    fn made_by(mut self, result: io::Result<()>) -> io::Result<Self> {
        self.kept = result.is_err();
        result.map(|()| self)
    }
}

impl Drop for Published {
    fn drop(&mut self) {
        if !self.kept {
            let ids = self.blobs.iter().map(|b| b.id).collect();
            self.trash.delete(vec![ids]);
        }
    }
}

/// An object found by `get`, ready to be read. It stays readable when it is
/// replaced or deleted.
pub struct Object {
    pub meta: ObjectMeta,
    content: Content,
}

enum Content {
    /// In a single file, from an offset on.
    File(Rc<File>, u64),
    Blobs {
        dir: PathBuf,
        /// Where each blob ends in the object.
        ends: Vec<u64>,
        /// The one that was used last.
        open: RefCell<Option<(usize, Rc<File>)>>,
        _pin: Pin,
    },
    Empty,
}

/// A stretch of an object that is in one file.
pub struct Piece {
    pub file: Rc<File>,
    pub offset: u64,
    pub len: u64,
}

impl Object {
    /// The content from `at` on, as far as it is in one file. The caller asks
    /// for nothing past the end.
    pub async fn piece(&self, at: u64) -> Result<Piece, Error> {
        let (dir, ends, open) = match &self.content {
            Content::File(file, offset) => {
                return Ok(Piece {
                    file: file.clone(),
                    offset: offset + at,
                    len: self.meta.size - at,
                });
            }
            Content::Blobs {
                dir, ends, open, ..
            } => (dir, ends, open),
            Content::Empty => panic!("an empty object has no pieces"),
        };
        let n = ends.partition_point(|end| *end <= at);
        let begin = if n == 0 { 0 } else { ends[n - 1] };
        let file = open.borrow().as_ref().filter(|o| o.0 == n).cloned();
        let file = match file {
            Some((_, file)) => file,
            None => {
                let path = blob::path(dir, self.meta.blobs[n].id);
                let file = Rc::new(File::open(path).await?);
                open.replace(Some((n, file.clone())));
                file
            }
        };
        Ok(Piece {
            file,
            offset: at - begin,
            len: ends[n] - at,
        })
    }

    /// Appends `len` bytes of the content, from `at` on, to `buf`. The caller
    /// asks for no more than there is.
    pub async fn read(&self, at: u64, len: usize, mut buf: Vec<u8>) -> Result<Vec<u8>, Error> {
        buf.reserve(len);
        let mut done = 0;
        while done < len {
            let piece = self.piece(at + done as u64).await?;
            let n = piece.len.min((len - done) as u64) as usize;
            let begin = buf.len();
            let part = buf.slice(begin..begin + n);
            let BufResult(result, part) = piece.file.read_exact_at(part, piece.offset).await;
            result?;
            buf = part.into_inner();
            done += n;
        }
        Ok(buf)
    }
}

impl StoreWorker {
    #[cfg(test)]
    pub fn close_for_test(&self) {
        self.store.close().unwrap();
    }

    #[cfg(test)]
    pub fn next_blob(&self) -> &Cell<u64> {
        &self.next_blob
    }

    pub fn bucket(&self, name: &str) -> Option<Arc<Bucket>> {
        self.store.buckets.load().get(name).cloned()
    }

    /// All buckets by name.
    pub fn buckets(&self) -> Vec<Arc<Bucket>> {
        self.store.buckets.load().values().cloned().collect()
    }

    pub async fn create_bucket(&self, name: &str, created_ms: u64) -> Result<(), Error> {
        let guard = self.store.locks.lock(name.as_bytes()).await;
        if self.bucket(name).is_some() {
            return Err(Error::BucketExists);
        }
        let id = Arc::new(AtomicU64::new(0));
        let op = |seq| {
            id.store(seq, Ordering::Relaxed);
            Op::CreateBucket {
                name: name.to_owned(),
                meta: BucketMeta {
                    id: seq,
                    created_ms,
                },
            }
        };
        let (buckets, name, id) = (self.store.buckets.clone(), name.to_owned(), id.clone());
        let after = move || {
            let bucket = Arc::new(Bucket {
                id: id.load(Ordering::Relaxed),
                name,
                created_ms,
                writers: AtomicI64::new(0),
            });
            change_buckets(&buckets, |all| {
                all.insert(bucket.name.clone(), bucket.clone());
            });
            drop(guard);
        };
        let commit = self.log().append(op, &[], &Replaced::default(), after);
        commit.wait().await;
        Ok(())
    }

    pub async fn delete_bucket(&self, name: &str) -> Result<(), Error> {
        let guard = self.store.locks.lock(name.as_bytes()).await;
        let bucket = self.bucket(name).ok_or(Error::NoSuchBucket)?;
        // Usually this settles it, without getting in the way of writes.
        let (index, id) = (self.store.index.clone(), bucket.id);
        if !blocking(move || index.is_empty_bucket(id)).await? {
            return Err(Error::BucketNotEmpty);
        }
        let mut tries = 0;
        while bucket
            .writers
            .compare_exchange(0, i64::MIN, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            // Writes take a few milliseconds at most. When there are always
            // new ones, the bucket is in use.
            tries += 1;
            if tries > 200 {
                return Err(Error::BucketNotEmpty);
            }
            sleep(Duration::from_millis(1)).await;
        }
        let mut closing = Closing(Some(bucket.clone()));
        let (index, id) = (self.store.index.clone(), bucket.id);
        if !blocking(move || index.is_empty_bucket(id)).await? {
            return Err(Error::BucketNotEmpty);
        }
        // New ones cannot begin any more.
        let first = ListQuery {
            max_keys: 1000,
            ..ListQuery::default()
        };
        loop {
            let uploads = self.list_uploads(&bucket, first.clone()).await?.objects;
            if uploads.is_empty() {
                break;
            }
            for (key, _) in uploads {
                let Some((key, id)) = key.split_last_chunk() else {
                    continue;
                };
                let id = u64::from_be_bytes(*id);
                match self.abort_upload(&bucket, key, id).await {
                    Ok(()) | Err(Error::NoSuchUpload) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        let op = Op::DeleteBucket {
            name: name.to_owned(),
        };
        let index = self.store.index.clone();
        let (op, replaced) = blocking(move || {
            let replaced = index.replaced_by(&op)?;
            Ok::<_, Error>((op, replaced))
        })
        .await?;
        closing.0 = None;
        let buckets = self.store.buckets.clone();
        let after = move || {
            change_buckets(&buckets, |all| {
                all.remove(&bucket.name);
            });
            drop(guard);
        };
        self.log()
            .append(|_| op, &[], &replaced, after)
            .wait()
            .await;
        Ok(())
    }

    /// Keeps the bucket from being deleted. Waits while that is being tried.
    pub(crate) async fn begin_write(&self, bucket: &Arc<Bucket>) -> Result<Writing, Error> {
        loop {
            if let Some(writing) = Writing::begin(bucket) {
                return Ok(writing);
            }
            let current = self.bucket(&bucket.name);
            if current.is_none_or(|now| now.id != bucket.id) {
                return Err(Error::NoSuchBucket);
            }
            sleep(Duration::from_millis(1)).await;
        }
    }

    fn check_space(&self, size: u64) -> Result<(), Error> {
        let fs = rustix::fs::statvfs(&self.blob_dir).map_err(io::Error::from)?;
        // A tiny disk still has to be of some use.
        let reserve = self.store.reserve().min(fs.f_blocks * fs.f_frsize / 10);
        if fs.f_bavail * fs.f_frsize < size.saturating_add(reserve) {
            return Err(Error::Full);
        }
        Ok(())
    }

    /// Prepares for an object of `size` bytes.
    pub async fn upload(&self, size: u64) -> Result<Upload, Error> {
        if size > INLINE_MAX.min(u64::from(self.store.options.segment_size) / 4) {
            return self.upload_part(size).await;
        }
        self.check_space(size)?;
        Ok(Upload {
            size,
            written: 0,
            content: Incoming::Inline(Vec::with_capacity(size as usize)),
        })
    }

    /// Prepares for a part of `size` bytes.
    pub async fn upload_part(&self, size: u64) -> Result<Upload, Error> {
        self.check_space(size)?;
        let content = if size == 0 {
            Incoming::Inline(Vec::new())
        } else {
            let file = blob::create(&self.blob_dir, self.number, size).await;
            Incoming::Blob(file.map_err(full_or_io)?)
        };
        Ok(Upload {
            size,
            written: 0,
            content,
        })
    }

    /// Content for a new object or part, the same as that of another object.
    pub async fn copy(&self, source: &Object) -> Result<Upload, Error> {
        let size = source.meta.size;
        self.check_space(0)?;
        let content = if source.meta.blobs.is_empty() {
            Incoming::Inline(source.read(0, size as usize, Vec::new()).await?)
        } else {
            let new = source.meta.blobs.iter().map(|b| BlobRef {
                id: self.new_blob(),
                size: b.size,
            });
            let published = self.published(new.collect());
            let old = source.meta.blobs.iter();
            let ids = old.zip(&published.blobs).map(|(old, new)| (old.id, new.id));
            let ids: Vec<_> = ids.collect();
            let (dir, sync) = (self.blob_dir.clone(), self.store.options.sync);
            let linked = blocking(move || published.made_by(blob::link(&dir, &ids, sync)));
            Incoming::Linked(linked.await.map_err(full_or_io)?)
        };
        Ok(Upload {
            size,
            written: size,
            content,
        })
    }

    fn new_blob(&self) -> u64 {
        let number = self.next_blob.replace(self.next_blob.get() + 1);
        blob::id(self.number, number)
    }

    fn published(&self, blobs: Vec<BlobRef>) -> Published {
        Published {
            trash: self.store.trash.clone(),
            blobs,
            kept: false,
        }
    }

    async fn publish(&self, file: &File, size: u64) -> Result<Published, Error> {
        let id = self.new_blob();
        let published = self.published(vec![BlobRef { id, size }]);
        let dir = Some(blob::dir_number(id));
        let new_dir = self.published_dir.get() != dir;
        let sync = self.store.options.sync;
        if sync {
            file.sync_data().await.map_err(full_or_io)?;
        }
        // Our own descriptor, which stays open even if the caller goes away.
        let fd = file.as_fd().try_clone_to_owned()?;
        let root = self.blob_dir.clone();
        let named = blocking(move || {
            published.made_by(blob::publish(&root, fd.as_fd(), id, new_dir, sync))
        });
        let published = named.await.map_err(full_or_io)?;
        self.published_dir.set(dir);
        Ok(published)
    }

    /// Puts content that is complete into blobs, however small it is.
    pub(crate) async fn publish_all(&self, upload: Upload) -> Result<Published, Error> {
        assert_eq!(upload.written, upload.size, "the upload is not complete");
        match upload.content {
            Incoming::Inline(bytes) if bytes.is_empty() => Ok(self.published(Vec::new())),
            Incoming::Inline(bytes) => {
                let mut blob = self.upload_part(upload.size).await?;
                blob.write(bytes).await?;
                let Incoming::Blob(file) = blob.content else {
                    unreachable!("it is not empty");
                };
                self.publish(&file, upload.size).await
            }
            Incoming::Blob(file) => self.publish(&file, upload.size).await,
            Incoming::Linked(published) => Ok(published),
        }
    }

    pub(crate) fn log(&self) -> &Log {
        let log = self.store.log.as_ref();
        log.expect("only a rebuild has no log, and it has no workers")
    }

    pub(crate) fn index(&self) -> &Arc<Index> {
        &self.store.index
    }

    pub(crate) fn locks(&self) -> &Arc<KeyLocks> {
        &self.store.locks
    }

    /// Queues a record. Once the index has it, what it replaced is deleted and
    /// the guards are released, whether or not anybody still waits.
    pub(crate) fn append(
        &self,
        op: Op,
        inline: &[u8],
        mut replaced: Replaced,
        guards: impl Send + 'static,
    ) -> Commit {
        let (trash, blobs) = (
            self.store.trash.clone(),
            std::mem::take(&mut replaced.blobs),
        );
        replaced.blobs = blobs.clone();
        let after = move || {
            trash.delete(blobs);
            drop(guards);
        };
        self.log().append(|_| op, inline, &replaced, after)
    }

    /// Makes an upload the object at `key`, if `check` agrees with what is
    /// there now. No other write to the key can come in between.
    pub async fn commit(
        &self,
        bucket: &Arc<Bucket>,
        key: &[u8],
        upload: Upload,
        meta: NewMeta,
        check: impl FnOnce(Option<&ObjectMeta>) -> bool,
    ) -> Result<ObjectMeta, Error> {
        let size = upload.size;
        let (inline, mut published) = match upload.content {
            Incoming::Inline(bytes) => {
                assert_eq!(bytes.len() as u64, size, "the upload is not complete");
                (bytes, self.published(Vec::new()))
            }
            _ => (Vec::new(), self.publish_all(upload).await?),
        };
        let meta = ObjectMeta {
            size,
            modified_ms: meta.modified_ms,
            etag: meta.etag,
            checksum: meta.checksum,
            headers: meta.headers,
            parts: meta.parts,
            blobs: published.refs(),
        };

        let object_key = index::object_key(bucket.id, key);
        let guard = self.store.locks.lock(&object_key).await;
        let writing = self.begin_write(bucket).await?;
        let old = self.lookup::<ObjectMeta>(&object_key).await?;
        if !check(old.as_ref().map(|e| &e.value)) {
            return Err(Error::ConditionFailed);
        }
        let mut replaced = Replaced::default();
        if let Some(old) = &old {
            replaced.object(old, &meta.blobs);
        }
        // From here to the return of `append` there is no await, so nothing
        // can stop us half way.
        published.keep();
        let op = Op::Put {
            bucket: bucket.id,
            key: key.to_vec(),
            meta: meta.clone(),
            upload: None,
        };
        let commit = self.append(op, &inline, replaced, (writing, guard));
        commit.wait().await;
        Ok(meta)
    }

    /// Deletes an object. Returns whether there was one.
    pub async fn delete(
        &self,
        bucket: &Arc<Bucket>,
        key: &[u8],
        check: impl FnOnce(Option<&ObjectMeta>) -> bool,
    ) -> Result<bool, Error> {
        let object_key = index::object_key(bucket.id, key);
        let guard = self.store.locks.lock(&object_key).await;
        let writing = self.begin_write(bucket).await?;
        let old = self.lookup::<ObjectMeta>(&object_key).await?;
        if !check(old.as_ref().map(|e| &e.value)) {
            return Err(Error::ConditionFailed);
        }
        let Some(old) = old else {
            return Ok(false);
        };
        let mut replaced = Replaced::default();
        replaced.object(&old, &[]);
        let op = Op::Delete {
            bucket: bucket.id,
            key: key.to_vec(),
        };
        let commit = self.append(op, &[], replaced, (writing, guard));
        commit.wait().await;
        Ok(true)
    }

    pub(crate) async fn lookup<T: Value + Send + 'static>(
        &self,
        key: &[u8],
    ) -> Result<Option<Entry<T>>, Error> {
        if let Some(found) = self.store.index.get_cached(key)? {
            return Ok(found);
        }
        let (index, key) = (self.store.index.clone(), key.to_vec());
        blocking(move || index.get(&key)).await
    }

    /// Only what is stored about an object.
    pub async fn head(&self, bucket: &Bucket, key: &[u8]) -> Result<Option<ObjectMeta>, Error> {
        let entry = self.lookup(&index::object_key(bucket.id, key)).await?;
        Ok(entry.map(|e| e.value))
    }

    pub async fn get(&self, bucket: &Bucket, key: &[u8]) -> Result<Option<Object>, Error> {
        self.open(bucket, key, false).await
    }

    /// Like `get`, for an object that is to be copied.
    pub async fn get_source(&self, bucket: &Bucket, key: &[u8]) -> Result<Option<Object>, Error> {
        self.open(bucket, key, true).await
    }

    /// `pin` keeps the names of blobs, too, and not only their content.
    async fn open(&self, bucket: &Bucket, key: &[u8], pin: bool) -> Result<Option<Object>, Error> {
        let object_key = index::object_key(bucket.id, key);
        let mut gone = None;
        loop {
            let Some(entry) = self.lookup::<ObjectMeta>(&object_key).await? else {
                return Ok(None);
            };
            let Entry { place, value: meta } = entry;
            let file = match &meta.blobs[..] {
                [] if meta.size == 0 => {
                    let content = Content::Empty;
                    return Ok(Some(Object { meta, content }));
                }
                [] => self.segment(place.segment).await,
                [blob] if !pin => {
                    let path = blob::path(&self.blob_dir, blob.id);
                    File::open(path).await.map(Rc::new)
                }
                [first, ..] => {
                    let pin = self.store.trash.pin(first.id);
                    let now = self.lookup::<ObjectMeta>(&object_key).await?;
                    if now.is_none_or(|now| now.value.blobs != meta.blobs) {
                        continue;
                    }
                    let mut end = 0;
                    let ends = meta.blobs.iter().map(|b| {
                        end += b.size;
                        end
                    });
                    let content = Content::Blobs {
                        dir: self.blob_dir.clone(),
                        ends: ends.collect(),
                        open: RefCell::default(),
                        _pin: pin,
                    };
                    return Ok(Some(Object { meta, content }));
                }
            };
            match file {
                Ok(file) => {
                    let inline = meta.blobs.is_empty();
                    let offset = if inline {
                        place.offset + place.data_at
                    } else {
                        0
                    };
                    let content = Content::File(file, offset.into());
                    return Ok(Some(Object { meta, content }));
                }
                // Replaced or moved since we looked it up, so look again. If
                // the same is missing twice, it is really lost.
                Err(e) if e.kind() == io::ErrorKind::NotFound && gone != Some(place) => {
                    gone = Some(place);
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Closes segments that were deleted, as their space is only free then.
    fn forget_old_segments(&self) {
        let oldest = self.store.oldest.load(Ordering::Acquire);
        self.segments.borrow_mut().retain(|n, _| *n >= oldest);
    }

    async fn segment(&self, number: u32) -> io::Result<Rc<File>> {
        if let Some(file) = self.segments.borrow().get(&number) {
            return Ok(file.clone());
        }
        let path = segment::path(&self.store.options.dir.join("log"), number);
        let file = Rc::new(File::open(path).await?);
        let mut segments = self.segments.borrow_mut();
        if segments.len() >= MAX_OPEN_SEGMENTS {
            segments.clear();
        }
        segments.insert(number, file.clone());
        Ok(file)
    }

    pub async fn list(&self, bucket: &Bucket, query: ListQuery) -> Result<ListPage, Error> {
        let (index, id) = (self.store.index.clone(), bucket.id);
        blocking(move || index.list(id, &query)).await
    }
}
