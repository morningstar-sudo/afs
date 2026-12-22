//! Buckets and objects, on top of the log, the index and the blobs.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Weak};
use std::time::Duration;

use afs_io::{AsyncReadAtExt, AsyncWriteAtExt, BufResult, File, IntoInner, IoBuf, sleep};
use arc_swap::ArcSwap;
use rocksdb::WriteBatch;

use crate::index::{self, Index, ListPage, ListQuery};
use crate::locks::KeyLocks;
use crate::log::{Log, LogConfig};
use crate::record::{BlobRef, Checksum, ETag, Entry, ObjectMeta, Op};
use crate::recover::{Applied, StreamEnd, replay};
use crate::{Error, blob, blocking, segment};

/// Objects up to this size live in the log.
const INLINE_MAX: u64 = 128 * 1024;
const FORMAT: &str = "afs 1\n";
/// Kept free besides two segments for each log, so that deleting always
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
    /// Logs shared by the workers. Few are best: more writes share a sync.
    pub logs: usize,
    /// Wait until the disk has the data before a write counts as done.
    pub sync: bool,
    /// Bytes of memory for the cache of the index.
    pub meta_cache: usize,
    pub segment_size: u32,
}

impl Options {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Options {
            dir: dir.into(),
            workers: 1,
            logs: 1,
            sync: true,
            meta_cache: 512 << 20,
            segment_size: 256 << 20,
        }
    }
}

type Buckets = BTreeMap<String, Arc<Bucket>>;

pub struct Store {
    options: Options,
    index: Arc<Index>,
    next_seq: Arc<AtomicU64>,
    ends: BTreeMap<u16, StreamEnd>,
    /// The first blob number each worker may use.
    first_blob: u64,
    buckets: Arc<ArcSwap<Buckets>>,
    locks: Arc<KeyLocks>,
    /// Which workers were handed out. Two of the same would use the same
    /// numbers for blobs.
    taken: Vec<AtomicBool>,
    trash: Trash,
    /// Empty while the index is rebuilt. Must end before the lock does.
    logs: Vec<Log>,
    /// Locked as long as the store is open.
    _lock: fs::File,
}

#[derive(Debug)]
pub struct Bucket {
    id: u64,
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

struct Writing(Arc<Bucket>);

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
        for stream in 0..store.options.logs as u16 {
            let config = LogConfig {
                dir: store.options.dir.join("log"),
                stream,
                segment_size: store.options.segment_size,
                sync: store.options.sync,
            };
            let end = store.ends.get(&stream).copied();
            let log = Log::open(config, end, store.index.clone(), store.next_seq.clone())?;
            store.logs.push(log);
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
            _lock,
            ..
        } = store;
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
        let from = index.positions()?;
        let mut last_seq = from.values().map(|p| p.seq).max().unwrap_or(0);
        let mut replayed = false;
        let ends = replay(&log_dir, &from, options.segment_size, |r| {
            let old = match &r.op {
                Op::Put { bucket, key, .. } | Op::Delete { bucket, key } => {
                    index.get(&index::object_key(*bucket, key))?
                }
                _ => None,
            };
            let mut batch = WriteBatch::default();
            index::apply(&mut batch, &r.op, r.data, old.as_ref().map(|e| &e.meta));
            let last = Applied {
                end: r.end,
                seq: r.seq,
                len: r.len,
            };
            index::set_position(&mut batch, r.data.stream, last);
            last_seq = last_seq.max(r.seq);
            replayed = true;
            index.write(batch)
        })?;
        if replayed {
            index.flush()?;
        }

        for id in index.dead_blobs()? {
            blob::delete(&blob_dir, id)?;
            index.blob_deleted(id)?;
        }
        let next_seq = last_seq + SEQ_GAP;
        let mut first_blob = next_seq;
        for id in blob::newest(&blob_dir)? {
            first_blob = first_blob.max(blob::number(id) + 1);
            if !index.is_live_blob(id)? {
                blob::delete(&blob_dir, id)?;
            }
        }

        let buckets = index.buckets()?.into_iter().map(|(name, (id, created))| {
            let bucket = Bucket {
                id,
                name: name.clone(),
                created_ms: created,
                writers: AtomicI64::new(0),
            };
            (name, Arc::new(bucket))
        });
        let buckets = buckets.collect();
        let index = Arc::new(index);
        Ok(Store {
            buckets: Arc::new(ArcSwap::from_pointee(buckets)),
            trash: Trash::new(blob_dir, Arc::downgrade(&index))?,
            logs: Vec::new(),
            index,
            next_seq: Arc::new(AtomicU64::new(next_seq)),
            ends,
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
        for log in &self.logs {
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
        Rc::new(StoreWorker {
            number: index as u16,
            log: index % self.logs.len(),
            next_blob: Cell::new(self.first_blob),
            published_dir: Cell::new(None),
            segments: RefCell::default(),
            blob_dir: self.options.dir.join("blob"),
            store: self.clone(),
        })
    }

    #[cfg(test)]
    pub fn log_writes(&self) -> u64 {
        self.logs.iter().map(Log::writes).sum()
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
    /// Which of the logs this worker uses.
    log: usize,
    blob_dir: PathBuf,
    next_blob: Cell<u64>,
    /// The blob directory that is known to be on disk.
    published_dir: Cell<Option<u64>>,
    /// Log segments open for reading.
    segments: RefCell<HashMap<(u16, u32), Rc<File>>>,
}

/// What the caller decides about a new object.
#[derive(Debug, Clone)]
pub struct NewMeta {
    pub modified_ms: u64,
    pub etag: ETag,
    pub checksum: Option<Checksum>,
    pub headers: Vec<(String, String)>,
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
}

impl Upload {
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
        }
    }
}

fn full_or_io(e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => Error::Full,
        _ => Error::Io(e),
    }
}

/// A named blob that no object refers to yet.
struct Published {
    trash: Trash,
    id: u64,
    keep: bool,
}

impl Drop for Published {
    fn drop(&mut self) {
        if !self.keep {
            self.trash.delete(vec![self.id]);
        }
    }
}

/// Deletes blobs in the background, one by one, so that they do not get in the
/// way of everything else. What is not done in time is done at the next start.
#[derive(Clone)]
struct Trash(Sender<Vec<u64>>);

impl Trash {
    fn new(dir: PathBuf, index: Weak<Index>) -> io::Result<Trash> {
        let (sender, receiver) = channel::<Vec<u64>>();
        let run = move || {
            for id in receiver.into_iter().flatten() {
                let Some(index) = index.upgrade() else {
                    return;
                };
                let deleted = blob::delete(&dir, id).map_err(Error::from);
                if let Err(e) = deleted.and_then(|()| index.blob_deleted(id)) {
                    eprintln!("afs: cannot delete a file: {e}");
                }
            }
        };
        std::thread::Builder::new()
            .name("trash".into())
            .spawn(run)?;
        Ok(Trash(sender))
    }

    fn delete(&self, blobs: Vec<u64>) {
        if !blobs.is_empty() {
            let _ = self.0.send(blobs);
        }
    }
}

/// An object found by `get`, ready to be read. It stays readable when it is
/// replaced or deleted.
pub struct Object {
    pub meta: ObjectMeta,
    file: Option<Rc<File>>,
    offset: u64,
}

impl Object {
    /// Appends `len` bytes of the content, from `at` on, to `buf`. The caller
    /// asks for no more than there is.
    pub async fn read(&self, at: u64, len: usize, mut buf: Vec<u8>) -> Result<Vec<u8>, Error> {
        let Some(file) = self.file.as_ref().filter(|_| len > 0) else {
            return Ok(buf);
        };
        buf.reserve(len);
        let begin = buf.len();
        let part = buf.slice(begin..begin + len);
        let BufResult(result, part) = file.read_exact_at(part, self.offset + at).await;
        result?;
        Ok(part.into_inner())
    }

    /// The file with the content, and where it begins there.
    pub fn file(&self) -> Option<(&File, u64)> {
        self.file.as_deref().map(|f| (f, self.offset))
    }
}

impl StoreWorker {
    #[cfg(test)]
    pub fn close_for_test(&self) {
        self.store.close().unwrap();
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
                id: seq,
                name: name.to_owned(),
                created_ms,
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
        self.log().append(op, &[], None, after).wait().await;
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
        closing.0 = None;
        let op = |_| Op::DeleteBucket {
            name: name.to_owned(),
        };
        let buckets = self.store.buckets.clone();
        let after = move || {
            change_buckets(&buckets, |all| {
                all.remove(&bucket.name);
            });
            drop(guard);
        };
        self.log().append(op, &[], None, after).wait().await;
        Ok(())
    }

    /// Keeps the bucket from being deleted. Waits while that is being tried.
    async fn begin_write(&self, bucket: &Arc<Bucket>) -> Result<Writing, Error> {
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

    /// Prepares for an object of `size` bytes.
    pub async fn upload(&self, size: u64) -> Result<Upload, Error> {
        let options = &self.store.options;
        let fs = rustix::fs::statvfs(&self.blob_dir).map_err(io::Error::from)?;
        let reserve = 2 * options.logs as u64 * u64::from(options.segment_size) + RESERVE;
        // A tiny disk still has to be of some use.
        let reserve = reserve.min(fs.f_blocks * fs.f_frsize / 10);
        if fs.f_bavail * fs.f_frsize < size.saturating_add(reserve) {
            return Err(Error::Full);
        }
        let content = if size <= INLINE_MAX.min(u64::from(options.segment_size) / 4) {
            Incoming::Inline(Vec::with_capacity(size as usize))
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

    async fn publish(&self, file: &File) -> Result<Published, Error> {
        let number = self.next_blob.replace(self.next_blob.get() + 1);
        let id = blob::id(self.number, number);
        let published = Published {
            trash: self.store.trash.clone(),
            id,
            keep: false,
        };
        let dir = Some(blob::dir_number(id));
        let new_dir = self.published_dir.get() != dir;
        blob::publish(&self.blob_dir, file, id, new_dir, self.store.options.sync)
            .await
            .map_err(full_or_io)?;
        self.published_dir.set(dir);
        Ok(published)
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
        assert_eq!(upload.written, upload.size, "the upload is not complete");
        let size = upload.size;
        let (inline, mut published) = match upload.content {
            Incoming::Inline(bytes) => (bytes, None),
            Incoming::Blob(file) => (Vec::new(), Some(self.publish(&file).await?)),
        };
        let meta = ObjectMeta {
            size,
            modified_ms: meta.modified_ms,
            etag: meta.etag,
            checksum: meta.checksum,
            headers: meta.headers,
            blobs: published
                .iter()
                .map(|b| BlobRef { id: b.id, size })
                .collect(),
        };

        let object_key = index::object_key(bucket.id, key);
        let guard = self.store.locks.lock(&object_key).await;
        let writing = self.begin_write(bucket).await?;
        let old = self.lookup(&object_key).await?.map(|e| e.meta);
        if !check(old.as_ref()) {
            return Err(Error::ConditionFailed);
        }
        // From here to the return of `append` there is no await, so nothing
        // can stop us half way.
        if let Some(blob) = &mut published {
            blob.keep = true;
        }
        let op = |_| Op::Put {
            bucket: bucket.id,
            key: key.to_vec(),
            meta: meta.clone(),
        };
        let clean_up = self.delete_blobs_of(old.as_ref());
        let after = move || {
            clean_up();
            drop((writing, guard));
        };
        let commit = self.log().append(op, &inline, old.as_ref(), after);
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
        let old = self.lookup(&object_key).await?.map(|e| e.meta);
        if !check(old.as_ref()) {
            return Err(Error::ConditionFailed);
        }
        if old.is_none() {
            return Ok(false);
        }
        let op = |_| Op::Delete {
            bucket: bucket.id,
            key: key.to_vec(),
        };
        let clean_up = self.delete_blobs_of(old.as_ref());
        let after = move || {
            clean_up();
            drop((writing, guard));
        };
        let commit = self.log().append(op, &[], old.as_ref(), after);
        commit.wait().await;
        Ok(true)
    }

    /// Deletes the files of a replaced object, once called.
    fn delete_blobs_of(&self, old: Option<&ObjectMeta>) -> impl FnOnce() + Send + 'static {
        let ids: Vec<u64> = old.iter().flat_map(|o| &o.blobs).map(|b| b.id).collect();
        let trash = self.store.trash.clone();
        move || trash.delete(ids)
    }

    fn log(&self) -> &Log {
        &self.store.logs[self.log]
    }

    async fn lookup(&self, object_key: &[u8]) -> Result<Option<Entry>, Error> {
        if let Some(found) = self.store.index.get_cached(object_key)? {
            return Ok(found);
        }
        let (index, key) = (self.store.index.clone(), object_key.to_vec());
        blocking(move || index.get(&key)).await
    }

    /// Only what is stored about an object.
    pub async fn head(&self, bucket: &Bucket, key: &[u8]) -> Result<Option<ObjectMeta>, Error> {
        let entry = self.lookup(&index::object_key(bucket.id, key)).await?;
        Ok(entry.map(|e| e.meta))
    }

    pub async fn get(&self, bucket: &Bucket, key: &[u8]) -> Result<Option<Object>, Error> {
        let object_key = index::object_key(bucket.id, key);
        let mut gone = None;
        loop {
            let Some(Entry { data, meta }) = self.lookup(&object_key).await? else {
                return Ok(None);
            };
            let (file, offset) = match meta.blobs.first() {
                None if meta.size == 0 => (None, 0),
                None => {
                    let file = self.segment(data.stream, data.segment).await?;
                    (Some(file), data.offset.into())
                }
                Some(blob) => match File::open(blob::path(&self.blob_dir, blob.id)).await {
                    Ok(file) => (Some(Rc::new(file)), 0),
                    // Replaced since we looked it up, so look again. The same
                    // blob missing twice is really lost.
                    Err(e) if e.kind() == io::ErrorKind::NotFound && gone != Some(blob.id) => {
                        gone = Some(blob.id);
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                },
            };
            return Ok(Some(Object { meta, file, offset }));
        }
    }

    async fn segment(&self, stream: u16, number: u32) -> Result<Rc<File>, Error> {
        if let Some(file) = self.segments.borrow().get(&(stream, number)) {
            return Ok(file.clone());
        }
        let path = segment::path(&self.store.options.dir.join("log"), stream, number);
        let file = Rc::new(File::open(path).await?);
        let mut segments = self.segments.borrow_mut();
        if segments.len() >= MAX_OPEN_SEGMENTS {
            segments.clear();
        }
        segments.insert((stream, number), file.clone());
        Ok(file)
    }

    pub async fn list(&self, bucket: &Bucket, query: ListQuery) -> Result<ListPage, Error> {
        let (index, id) = (self.store.index.clone(), bucket.id);
        blocking(move || index.list(id, &query)).await
    }
}
