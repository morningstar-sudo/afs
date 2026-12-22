//! The index: one RocksDB for everything. All of its keys are made here.
//!
//! ```text
//! 00                                      how far the index follows the log
//! 01 <bucket name>                        a bucket
//! 02 <bucket id u64> <key>                an object
//! 03 <blob id u64>                        a blob to be deleted
//! 04 <blob id u64>                        a blob in use
//! 05 <bucket id u64> <key> <upload u64>   a multipart upload
//! 06 <upload u64> <number u16>            a part of one
//! ```
//!
//! Numbers in keys are big-endian, so that they sort. RocksDB writes no log of
//! its own: each batch carries the log position it belongs to, so whatever
//! RocksDB still has after a crash also says where to go on reading the log.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use rocksdb::{
    BlockBasedOptions, Cache, DB, DBCompressionType, ErrorKind, FlushOptions, Options, ReadOptions,
    ReadTier, WriteBatch, WriteOptions,
};

use crate::record::{
    BlobRef, BucketMeta, Entry, ObjectMeta, Op, PartMeta, Place, Reader, UploadMeta, Value,
    encode_entry, put_u32, put_u64,
};
use crate::recover::{Applied, Position};
use crate::{Error, blob};

const POSITION: u8 = 0;
const BUCKET: u8 = 1;
const OBJECT: u8 = 2;
const DEAD_BLOB: u8 = 3;
const LIVE_BLOB: u8 = 4;
const UPLOAD: u8 = 5;
const PART: u8 = 6;

/// After this much log, the index is flushed, to keep recovery short.
const CHECKPOINT_BYTES: u64 = 1 << 30;

pub(crate) struct Index {
    db: DB,
    log_bytes: AtomicU64,
    /// Bytes of the log in records that entries refer to.
    live: AtomicI64,
}

fn tagged(tag: u8, rest: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + rest.len());
    k.push(tag);
    k.extend_from_slice(rest);
    k
}

/// The only place that makes the key of an object. The bucket has a fixed
/// length, so keys of two buckets can never be mixed up.
pub(crate) fn object_key(bucket: u64, key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(9 + key.len());
    k.push(OBJECT);
    k.extend_from_slice(&bucket.to_be_bytes());
    k.extend_from_slice(key);
    k
}

pub(crate) fn bucket_key(name: &str) -> Vec<u8> {
    tagged(BUCKET, name.as_bytes())
}

pub(crate) fn upload_key(bucket: u64, key: &[u8], id: u64) -> Vec<u8> {
    let mut k = object_key(bucket, key);
    k[0] = UPLOAD;
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// What to lock for an upload.
pub(crate) fn upload_lock(id: u64) -> Vec<u8> {
    tagged(UPLOAD, &id.to_be_bytes())
}

pub(crate) fn part_key(upload: u64, number: u16) -> Vec<u8> {
    let mut k = tagged(PART, &upload.to_be_bytes());
    k.extend_from_slice(&number.to_be_bytes());
    k
}

/// What a record takes out of the index. Found out before the record is
/// written, under the locks that keep it true.
#[derive(Debug, Default)]
pub(crate) struct Replaced {
    /// Entries that go, besides the one that the record itself is about.
    keys: Vec<Vec<u8>>,
    /// Records in the log that nothing refers to any more.
    bytes: i64,
    /// Blobs that are no longer used, together with those that belonged to the
    /// same object, in order.
    pub blobs: Vec<Vec<u64>>,
}

impl Replaced {
    /// `now` is what the record stores: blobs in there stay in use.
    fn add(&mut self, place: Place, old: &[BlobRef], now: &[BlobRef]) {
        self.bytes += i64::from(place.len);
        let gone = old.iter().filter(|b| now.iter().all(|n| n.id != b.id));
        let gone: Vec<u64> = gone.map(|b| b.id).collect();
        if !gone.is_empty() {
            self.blobs.push(gone);
        }
    }

    pub fn object(&mut self, old: &Entry<ObjectMeta>, now: &[BlobRef]) {
        self.add(old.place, &old.value.blobs, now);
    }
}

/// The entry that a record sets or removes.
pub(crate) fn key_of(op: &Op) -> Vec<u8> {
    match op {
        Op::CreateBucket { name, .. } | Op::DeleteBucket { name } => bucket_key(name),
        Op::Put { bucket, key, .. } | Op::Delete { bucket, key } => object_key(*bucket, key),
        Op::CreateUpload {
            bucket, key, id, ..
        }
        | Op::AbortUpload { bucket, key, id } => upload_key(*bucket, key, *id),
        Op::Part { upload, number, .. } => part_key(*upload, *number),
    }
}

/// Adds what a log record means for the index. Returns by how much the bytes
/// of the log that are in use change.
pub(crate) fn apply(batch: &mut WriteBatch, op: &Op, place: Place, replaced: &Replaced) -> i64 {
    let key = key_of(op);
    for key in &replaced.keys {
        batch.delete(key);
    }
    for blob in replaced.blobs.iter().flatten() {
        batch.delete(tagged(LIVE_BLOB, &blob.to_be_bytes()));
        batch.put(tagged(DEAD_BLOB, &blob.to_be_bytes()), []);
    }
    let Some(value) = op.value() else {
        batch.delete(key);
        return -replaced.bytes;
    };
    batch.put(key, encode_entry(place, value));
    let blobs = match op {
        Op::Put { meta, .. } => &meta.blobs[..],
        Op::Part { meta, .. } => &meta.blobs,
        _ => &[],
    };
    for blob in blobs {
        batch.put(tagged(LIVE_BLOB, &blob.id.to_be_bytes()), []);
        // Should an ID ever be used again, its past must not count.
        batch.delete(tagged(DEAD_BLOB, &blob.id.to_be_bytes()));
    }
    i64::from(place.len) - replaced.bytes
}

impl Index {
    pub fn open(path: &Path, cache_bytes: usize) -> Result<Index, Error> {
        let mut table = BlockBasedOptions::default();
        table.set_block_cache(&Cache::new_lru_cache(cache_bytes));
        table.set_bloom_filter(10.0, false);
        table.set_cache_index_and_filter_blocks(true);
        table.set_pin_l0_filter_and_index_blocks_in_cache(true);
        table.set_block_size(4096);
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_block_based_table_factory(&table);
        options.set_write_buffer_size(64 << 20);
        options.set_max_background_jobs(4);
        options.set_level_compaction_dynamic_level_bytes(true);
        options.set_compression_type(DBCompressionType::Lz4);
        options.set_max_open_files(-1);
        options.set_keep_log_file_num(5);
        let index = Index {
            db: DB::open(&options, path)?,
            log_bytes: AtomicU64::new(0),
            live: AtomicI64::new(0),
        };
        if let Some((_, live)) = index.read_position()? {
            index.live.store(live, Ordering::Relaxed);
        }
        Ok(index)
    }

    /// Writes what the log says up to `last`. There is only one caller at any
    /// time.
    pub fn advance(&self, mut batch: WriteBatch, last: Applied, live: i64) -> Result<(), Error> {
        let live = self.live.load(Ordering::Relaxed) + live;
        let mut v = Vec::with_capacity(28);
        put_u32(&mut v, last.end.segment);
        put_u32(&mut v, last.end.offset);
        put_u64(&mut v, last.seq);
        put_u32(&mut v, last.len);
        put_u64(&mut v, live as u64);
        batch.put([POSITION], v);
        self.write(batch)?;
        self.live.store(live, Ordering::Relaxed);
        Ok(())
    }

    /// Bytes of the log in records that are still needed.
    pub fn live_bytes(&self) -> u64 {
        self.live.load(Ordering::Relaxed).max(0) as u64
    }

    /// All that is stored, except for how far it follows the log. Checks the
    /// count of live bytes on the way.
    #[cfg(test)]
    pub fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut live = 0;
        let mut entries = Vec::new();
        for item in self.db.iterator(rocksdb::IteratorMode::Start) {
            let (key, value) = item.unwrap();
            if [BUCKET, OBJECT, UPLOAD, PART].contains(&key[0]) {
                live += u64::from(Reader(&value[8..]).u32().unwrap());
            }
            if key[0] != POSITION {
                entries.push((key.into(), value.into()));
            }
        }
        assert_eq!(self.live_bytes(), live);
        entries
    }

    fn write(&self, batch: WriteBatch) -> Result<(), Error> {
        let mut options = WriteOptions::default();
        options.disable_wal(true);
        Ok(self.db.write_opt(batch, &options)?)
    }

    pub fn flush(&self) -> Result<(), Error> {
        Ok(self.db.flush()?)
    }

    /// Counts log bytes, and starts a flush in the background once in a while.
    pub fn checkpoint_after(&self, bytes: u64) -> Result<(), Error> {
        if self.log_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes >= CHECKPOINT_BYTES {
            self.log_bytes.store(0, Ordering::Relaxed);
            let mut options = FlushOptions::default();
            options.set_wait(false);
            self.db.flush_opt(&options)?;
        }
        Ok(())
    }

    /// The last record in the index.
    pub fn position(&self) -> Result<Option<Applied>, Error> {
        Ok(self.read_position()?.map(|(last, _)| last))
    }

    fn read_position(&self) -> Result<Option<(Applied, i64)>, Error> {
        let Some(value) = self.db.get_pinned([POSITION])? else {
            return Ok(None);
        };
        let mut r = Reader(&value);
        let mut read = || {
            let last = Applied {
                end: Position {
                    segment: r.u32()?,
                    offset: r.u32()?,
                },
                seq: r.u64()?,
                len: r.u32()?,
            };
            Some((last, r.u64()? as i64))
        };
        let read = read().ok_or(Error::Index("the position cannot be read".into()))?;
        Ok(Some(read))
    }

    /// All buckets by name.
    pub fn buckets(&self) -> Result<BTreeMap<String, BucketMeta>, Error> {
        self.scan(&[BUCKET], |key, value| {
            let bucket = Entry::<BucketMeta>::decode(value).ok()?;
            Some((String::from_utf8(key.to_vec()).ok()?, bucket.value))
        })
    }

    /// The parts of an upload, in order.
    pub fn parts(&self, upload: u64) -> Result<Vec<(u16, Entry<PartMeta>)>, Error> {
        self.scan(&tagged(PART, &upload.to_be_bytes()), |key, value| {
            let number = u16::from_be_bytes(key.try_into().ok()?);
            Some((number, Entry::decode(value).ok()?))
        })
    }

    /// Finds out what a record replaces.
    pub fn replaced_by(&self, op: &Op) -> Result<Replaced, Error> {
        let mut replaced = Replaced::default();
        match op {
            Op::CreateBucket { name, .. } | Op::DeleteBucket { name } => {
                if let Some(old) = self.get::<BucketMeta>(&bucket_key(name))? {
                    replaced.add(old.place, &[], &[]);
                }
            }
            Op::Put {
                bucket,
                key,
                meta,
                upload,
            } => {
                if let Some(old) = self.get(&object_key(*bucket, key))? {
                    replaced.object(&old, &meta.blobs);
                }
                if let Some(id) = upload {
                    self.end_upload(&mut replaced, *bucket, key, *id, &meta.blobs)?;
                }
            }
            Op::Delete { bucket, key } => {
                if let Some(old) = self.get(&object_key(*bucket, key))? {
                    replaced.object(&old, &[]);
                }
            }
            Op::CreateUpload {
                bucket, key, id, ..
            } => {
                if let Some(old) = self.get::<UploadMeta>(&upload_key(*bucket, key, *id))? {
                    replaced.add(old.place, &[], &[]);
                }
            }
            Op::Part {
                upload,
                number,
                meta,
            } => {
                if let Some(old) = self.get::<PartMeta>(&part_key(*upload, *number))? {
                    replaced.add(old.place, &old.value.blobs, &meta.blobs);
                }
            }
            Op::AbortUpload { bucket, key, id } => {
                self.end_upload(&mut replaced, *bucket, key, *id, &[])?;
            }
        }
        Ok(replaced)
    }

    fn end_upload(
        &self,
        replaced: &mut Replaced,
        bucket: u64,
        key: &[u8],
        id: u64,
        now: &[BlobRef],
    ) -> Result<(), Error> {
        let upload_key = upload_key(bucket, key, id);
        if let Some(old) = self.get::<UploadMeta>(&upload_key)? {
            replaced.add(old.place, &[], &[]);
        }
        replaced.keys.push(upload_key);
        let kept: HashSet<u64> = now.iter().map(|b| b.id).collect();
        for (number, mut part) in self.parts(id)? {
            part.value.blobs.retain(|b| !kept.contains(&b.id));
            replaced.add(part.place, &part.value.blobs, &[]);
            replaced.keys.push(part_key(id, number));
        }
        Ok(())
    }

    pub fn dead_blobs(&self) -> Result<Vec<u64>, Error> {
        self.scan(&[DEAD_BLOB], |key, _| {
            Some(u64::from_be_bytes(key.try_into().ok()?))
        })
    }

    pub fn is_live_blob(&self, id: u64) -> Result<bool, Error> {
        let key = tagged(LIVE_BLOB, &id.to_be_bytes());
        Ok(self.db.get_pinned(key)?.is_some())
    }

    /// The highest number of all blobs in use, whatever their stream.
    pub fn last_blob_number(&self) -> Result<u64, Error> {
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound([LIVE_BLOB]);
        options.set_iterate_upper_bound(after_prefix(&[LIVE_BLOB]));
        let mut it = self.db.raw_iterator_opt(options);
        let mut highest = 0;
        it.seek_to_last();
        while let Some(key) = it.key() {
            let id = key[1..].try_into().map_err(|_| unreadable())?;
            let id = u64::from_be_bytes(id);
            highest = highest.max(blob::number(id));
            // To the last one of the stream before.
            let first_of_stream = id - blob::number(id);
            let Some(before) = first_of_stream.checked_sub(1) else {
                break;
            };
            it.seek_for_prev(tagged(LIVE_BLOB, &before.to_be_bytes()));
        }
        it.status()?;
        Ok(highest)
    }

    /// Forgets a blob whose file is gone.
    pub fn blob_deleted(&self, id: u64) -> Result<(), Error> {
        let mut batch = WriteBatch::default();
        batch.delete(tagged(DEAD_BLOB, &id.to_be_bytes()));
        self.write(batch)
    }

    fn scan<T, C: FromIterator<T>>(
        &self,
        prefix: &[u8],
        read: impl Fn(&[u8], &[u8]) -> Option<T>,
    ) -> Result<C, Error> {
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound(prefix);
        options.set_iterate_upper_bound(after_prefix(prefix));
        let mut it = self.db.raw_iterator_opt(options);
        it.seek_to_first();
        let items = std::iter::from_fn(|| {
            let (key, value) = it.item()?;
            let item = read(&key[prefix.len()..], value);
            it.next();
            Some(item)
        });
        let items: Option<C> = items.collect();
        it.status()?;
        items.ok_or(Error::Index("an entry cannot be read".into()))
    }

    /// Looks an entry up. May read from the disk.
    pub fn get<T: Value>(&self, key: &[u8]) -> Result<Option<Entry<T>>, Error> {
        let value = self.db.get_pinned(key)?;
        value.map(|v| Entry::decode(&v)).transpose()
    }

    /// Which record an entry is from, whatever it is.
    pub fn place(&self, key: &[u8]) -> Result<Option<Place>, Error> {
        let value = self.db.get_pinned(key)?;
        value
            .map(|v| Place::decode(&mut Reader(&v)).ok_or_else(unreadable))
            .transpose()
    }

    /// Looks an entry up in memory only. `None` when that is not enough.
    pub fn get_cached<T: Value>(&self, key: &[u8]) -> Result<Option<Option<Entry<T>>>, Error> {
        let mut options = ReadOptions::default();
        options.set_read_tier(ReadTier::BlockCache);
        match self.db.get_pinned_opt(key, &options) {
            Ok(value) => Ok(Some(value.map(|v| Entry::decode(&v)).transpose()?)),
            Err(e) if e.kind() == ErrorKind::Incomplete => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn is_empty_bucket(&self, bucket: u64) -> Result<bool, Error> {
        let page = self.list(
            bucket,
            &ListQuery {
                max_keys: 1,
                ..ListQuery::default()
            },
        )?;
        Ok(page.objects.is_empty())
    }

    /// Lists the objects in a part of a bucket. Reads from the disk.
    pub fn list(&self, bucket: u64, q: &ListQuery) -> Result<ListPage, Error> {
        self.list_entries(OBJECT, bucket, q)
    }

    /// Lists multipart uploads. The keys of the result have the ID of the
    /// upload appended, and so may `after`.
    pub fn list_uploads(&self, bucket: u64, q: &ListQuery) -> Result<ListPage<UploadMeta>, Error> {
        self.list_entries(UPLOAD, bucket, q)
    }

    fn list_entries<T: Value>(
        &self,
        tag: u8,
        bucket: u64,
        q: &ListQuery,
    ) -> Result<ListPage<T>, Error> {
        let object_key = |bucket: u64, key: &[u8]| {
            let mut k = object_key(bucket, key);
            k[0] = tag;
            k
        };
        // Is not part of the key that was given to the upload.
        let id_len = if tag == UPLOAD { 8 } else { 0 };
        let mut page = ListPage::default();
        if q.max_keys == 0 {
            return Ok(page);
        }
        let base = object_key(bucket, b"");
        let lower = object_key(bucket, &q.prefix);
        let mut options = ReadOptions::default();
        options.set_iterate_upper_bound(after_prefix(&lower));
        options.set_iterate_lower_bound(lower.clone());
        let mut it = self.db.raw_iterator_opt(options);

        // The common prefix that a key falls under, if any.
        let rolled_up = |key: &[u8]| -> Option<usize> {
            if q.delimiter.is_empty() {
                return None;
            }
            let rest = key.get(q.prefix.len()..key.len() - id_len)?;
            let at = rest
                .windows(q.delimiter.len())
                .position(|w| w == q.delimiter)?;
            Some(q.prefix.len() + at + q.delimiter.len())
        };
        // Whether this is itself a common prefix that was listed.
        let ends_group = |after: &[u8]| {
            let with_id = [after, &[0; 8][..id_len]].concat();
            rolled_up(&with_id) == Some(after.len())
        };
        match &q.after {
            // Everything under a common prefix was covered by listing it.
            Some(after) if after.starts_with(&q.prefix) && ends_group(after) => {
                it.seek(after_prefix(&object_key(bucket, after)));
            }
            Some(after) if *after >= q.prefix => {
                let mut next = object_key(bucket, after);
                next.push(0);
                it.seek(next);
            }
            _ => it.seek(&lower),
        }

        let mut last = Vec::new();
        while let Some((full_key, value)) = it.item() {
            let key = &full_key[base.len()..];
            if page.objects.len() + page.prefixes.len() == q.max_keys {
                page.next = Some(last);
                break;
            }
            match rolled_up(key) {
                Some(n) => {
                    last = key[..n].to_vec();
                    page.prefixes.push(last.clone());
                    // Skips all other keys under this prefix in one step.
                    it.seek(after_prefix(&object_key(bucket, &last)));
                }
                None => {
                    last = key.to_vec();
                    page.objects
                        .push((last.clone(), Entry::decode(value)?.value));
                    it.next();
                }
            }
        }
        it.status()?;
        Ok(page)
    }
}

fn unreadable() -> Error {
    Error::Index("an entry cannot be read".into())
}

/// The smallest key above all keys with this prefix. The prefix begins with a
/// tag below 0xff, so there always is one.
fn after_prefix(prefix: &[u8]) -> Vec<u8> {
    let mut next = prefix.to_vec();
    while next.pop_if(|b| *b == 0xff).is_some() {}
    if let Some(b) = next.last_mut() {
        *b += 1;
    }
    next
}

#[derive(Debug, Clone, Default)]
pub struct ListQuery {
    pub prefix: Vec<u8>,
    /// Empty for none.
    pub delimiter: Vec<u8>,
    /// List only what comes after this key or common prefix.
    pub after: Option<Vec<u8>>,
    pub max_keys: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ListPage<T = ObjectMeta> {
    pub objects: Vec<(Vec<u8>, T)>,
    pub prefixes: Vec<Vec<u8>>,
    /// Set when there is more: pass it as `after` to go on.
    pub next: Option<Vec<u8>>,
}

impl<T> Default for ListPage<T> {
    fn default() -> Self {
        ListPage {
            objects: Vec::new(),
            prefixes: Vec::new(),
            next: None,
        }
    }
}
