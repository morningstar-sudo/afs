//! The index: one RocksDB for everything. All of its keys are made here.
//!
//! ```text
//! 00 <stream u16>             how far the index has followed a log stream
//! 01 <bucket name>            a bucket
//! 02 <bucket id u64> <key>    an object
//! 03 <blob id u64>            a blob that is no longer used, to be deleted
//! 04 <blob id u64>            a blob in use
//! ```
//!
//! Numbers in keys are big-endian, so that they sort. RocksDB writes no log of
//! its own: each batch carries the log position it belongs to, so whatever
//! RocksDB still has after a crash also says where to go on reading the log.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use rocksdb::{
    BlockBasedOptions, Cache, DB, DBCompressionType, ErrorKind, FlushOptions, Options, ReadOptions,
    ReadTier, WriteBatch, WriteOptions,
};

use crate::Error;
use crate::record::{Entry, Location, ObjectMeta, Op, Reader, put_u32, put_u64};
use crate::recover::{Applied, Position};

const POSITION: u8 = 0;
const BUCKET: u8 = 1;
const OBJECT: u8 = 2;
const DEAD_BLOB: u8 = 3;
const LIVE_BLOB: u8 = 4;

/// After this much log, the index is flushed, to keep recovery short.
const CHECKPOINT_BYTES: u64 = 1 << 30;

pub(crate) struct Index {
    db: DB,
    log_bytes: AtomicU64,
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

pub(crate) fn set_position(batch: &mut WriteBatch, stream: u16, last: Applied) {
    let mut v = Vec::with_capacity(20);
    put_u32(&mut v, last.end.segment);
    put_u32(&mut v, last.end.offset);
    put_u64(&mut v, last.seq);
    put_u32(&mut v, last.len);
    batch.put(tagged(POSITION, &stream.to_be_bytes()), v);
}

/// Adds what a log record means for the index. `old` is the object that a
/// `Put` or `Delete` replaces.
pub(crate) fn apply(batch: &mut WriteBatch, op: &Op, data: Location, old: Option<&ObjectMeta>) {
    match op {
        Op::CreateBucket {
            id,
            name,
            created_ms,
        } => {
            let mut v = Vec::with_capacity(16);
            put_u64(&mut v, *id);
            put_u64(&mut v, *created_ms);
            batch.put(tagged(BUCKET, name.as_bytes()), v);
        }
        Op::DeleteBucket { name } => batch.delete(tagged(BUCKET, name.as_bytes())),
        Op::Put { bucket, key, meta } => {
            let entry = Entry {
                data,
                meta: meta.clone(),
            };
            batch.put(object_key(*bucket, key), entry.encode());
            for blob in &meta.blobs {
                batch.put(tagged(LIVE_BLOB, &blob.id.to_be_bytes()), []);
                // Should an ID ever be used again, its past must not count.
                batch.delete(tagged(DEAD_BLOB, &blob.id.to_be_bytes()));
            }
        }
        Op::Delete { bucket, key } => batch.delete(object_key(*bucket, key)),
    }
    for blob in old.iter().flat_map(|o| &o.blobs) {
        batch.delete(tagged(LIVE_BLOB, &blob.id.to_be_bytes()));
        batch.put(tagged(DEAD_BLOB, &blob.id.to_be_bytes()), []);
    }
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
        Ok(Index {
            db: DB::open(&options, path)?,
            log_bytes: AtomicU64::new(0),
        })
    }

    pub fn write(&self, batch: WriteBatch) -> Result<(), Error> {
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

    /// Per stream, the last record in the index.
    pub fn positions(&self) -> Result<BTreeMap<u16, Applied>, Error> {
        self.scan(POSITION, |key, value| {
            let mut r = Reader(value);
            Some((
                u16::from_be_bytes(key.try_into().ok()?),
                Applied {
                    end: Position {
                        segment: r.u32()?,
                        offset: r.u32()?,
                    },
                    seq: r.u64()?,
                    len: r.u32()?,
                },
            ))
        })
    }

    /// All buckets: name, ID and creation time.
    pub fn buckets(&self) -> Result<BTreeMap<String, (u64, u64)>, Error> {
        self.scan(BUCKET, |key, value| {
            let mut r = Reader(value);
            Some((String::from_utf8(key.to_vec()).ok()?, (r.u64()?, r.u64()?)))
        })
    }

    pub fn dead_blobs(&self) -> Result<Vec<u64>, Error> {
        self.scan(DEAD_BLOB, |key, _| {
            Some(u64::from_be_bytes(key.try_into().ok()?))
        })
    }

    pub fn is_live_blob(&self, id: u64) -> Result<bool, Error> {
        let key = tagged(LIVE_BLOB, &id.to_be_bytes());
        Ok(self.db.get_pinned(key)?.is_some())
    }

    /// Forgets a blob whose file is gone.
    pub fn blob_deleted(&self, id: u64) -> Result<(), Error> {
        let mut batch = WriteBatch::default();
        batch.delete(tagged(DEAD_BLOB, &id.to_be_bytes()));
        self.write(batch)
    }

    fn scan<T, C: FromIterator<T>>(
        &self,
        tag: u8,
        read: impl Fn(&[u8], &[u8]) -> Option<T>,
    ) -> Result<C, Error> {
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound([tag]);
        options.set_iterate_upper_bound([tag + 1]);
        let mut it = self.db.raw_iterator_opt(options);
        it.seek_to_first();
        let items = std::iter::from_fn(|| {
            let (key, value) = it.item()?;
            let item = read(&key[1..], value);
            it.next();
            Some(item)
        });
        let items: Option<C> = items.collect();
        it.status()?;
        items.ok_or(Error::Index("an entry cannot be read".into()))
    }

    /// Looks an object up. May read from the disk.
    pub fn get(&self, object_key: &[u8]) -> Result<Option<Entry>, Error> {
        let value = self.db.get_pinned(object_key)?;
        value.map(|v| Entry::decode(&v)).transpose()
    }

    /// Looks an object up in memory only. `None` when that is not enough.
    pub fn get_cached(&self, object_key: &[u8]) -> Result<Option<Option<Entry>>, Error> {
        let mut options = ReadOptions::default();
        options.set_read_tier(ReadTier::BlockCache);
        match self.db.get_pinned_opt(object_key, &options) {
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

    /// Lists part of a bucket. Reads from the disk.
    pub fn list(&self, bucket: u64, q: &ListQuery) -> Result<ListPage, Error> {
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
            let rest = key.get(q.prefix.len()..)?;
            let at = rest
                .windows(q.delimiter.len())
                .position(|w| w == q.delimiter)?;
            Some(q.prefix.len() + at + q.delimiter.len())
        };
        match &q.after {
            // Everything under a common prefix was covered by listing it.
            Some(after)
                if after.starts_with(&q.prefix) && rolled_up(after) == Some(after.len()) =>
            {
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
                        .push((last.clone(), Entry::decode(value)?.meta));
                    it.next();
                }
            }
        }
        it.status()?;
        Ok(page)
    }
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

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ListPage {
    pub objects: Vec<(Vec<u8>, ObjectMeta)>,
    pub prefixes: Vec<Vec<u8>>,
    /// Set when there is more: pass it as `after` to go on.
    pub next: Option<Vec<u8>>,
}
