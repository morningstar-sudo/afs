//! How things are written in the log and in the index. All integers are
//! little-endian.
//!
//! ```text
//! record: magic "AFSR" | version u8 | kind u8 | reserved u16 | generation u32
//!         | length u32 | seq u64 | synced u32 | reserved u32
//!         | content | CRC-32C u32 | zeros up to a multiple of 8
//! ```
//!
//! `length` runs from the magic to the CRC, both included. `synced` is how
//! much of the segment was safely on disk before this record was written.

use afs_hash::crc32c;

use crate::Error;

pub(crate) const MAGIC: [u8; 4] = *b"AFSR";
const VERSION: u8 = 2;
pub(crate) const HEADER: usize = 32;
const TRAILER: usize = 4;
pub(crate) const ALIGN: usize = 8;

/// Everything stored about an object besides its key and content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    pub modified_ms: u64,
    pub etag: ETag,
    pub checksum: Option<Checksum>,
    /// Response headers and `x-amz-meta-*`, in lower case.
    pub headers: Vec<(String, String)>,
    /// The sizes of the parts of a multipart upload, or empty.
    pub parts: Vec<u64>,
    /// Where the content is, one after the other. If there are none, it
    /// follows the record in the log.
    pub(crate) blobs: Vec<BlobRef>,
}

/// One part of an unfinished multipart upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartMeta {
    pub size: u64,
    pub modified_ms: u64,
    pub etag: ETag,
    pub checksum: Option<Checksum>,
    pub(crate) blobs: Vec<BlobRef>,
}

/// What was said when a multipart upload began.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadMeta {
    pub created_ms: u64,
    /// For the object, as in `ObjectMeta`.
    pub headers: Vec<(String, String)>,
    pub checksum: Option<ChecksumKind>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChecksumKind {
    pub algorithm: u8,
    /// Over the content of the object, and not over the checksums of its parts.
    pub full_object: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BucketMeta {
    pub id: u64,
    pub created_ms: u64,
}

/// 16 bytes, shown as hex. `parts` > 0 adds `-<parts>`, as for multipart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ETag {
    pub hash: [u8; 16],
    pub parts: u32,
}

impl std::fmt::Display for ETag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for b in self.hash {
            write!(f, "{b:02x}")?;
        }
        match self.parts {
            0 => Ok(()),
            n => write!(f, "-{n}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checksum {
    /// Chosen by the caller, who also gives it its meaning.
    pub algorithm: u8,
    pub value: Vec<u8>,
    /// If not 0, `value` is over the checksums of so many parts.
    pub parts: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlobRef {
    pub id: u64,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Op {
    CreateBucket {
        name: String,
        meta: BucketMeta,
    },
    DeleteBucket {
        name: String,
    },
    Put {
        bucket: u64,
        key: Vec<u8>,
        meta: ObjectMeta,
        /// The multipart upload that this completes.
        upload: Option<u64>,
    },
    Delete {
        bucket: u64,
        key: Vec<u8>,
    },
    CreateUpload {
        bucket: u64,
        key: Vec<u8>,
        id: u64,
        meta: UploadMeta,
    },
    Part {
        upload: u64,
        number: u16,
        meta: PartMeta,
    },
    AbortUpload {
        bucket: u64,
        key: Vec<u8>,
        id: u64,
    },
}

impl Op {
    /// What the index stores for it, if it adds something.
    pub fn value(&self) -> Option<&dyn Value> {
        match self {
            Op::CreateBucket { meta, .. } => Some(meta),
            Op::Put { meta, .. } => Some(meta),
            Op::CreateUpload { meta, .. } => Some(meta),
            Op::Part { meta, .. } => Some(meta),
            Op::DeleteBucket { .. } | Op::Delete { .. } | Op::AbortUpload { .. } => None,
        }
    }
}

/// A record read back. Inline data stays in the file.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub seq: u64,
    pub synced: u32,
    pub op: Op,
    /// Where the inline data of a `Put` begins, from the start of the record.
    pub data_at: u32,
}

/// Appends a record to `out`, and returns where its inline data begins,
/// counted from the start of the record.
pub(crate) fn encode(
    out: &mut Vec<u8>,
    generation: u32,
    seq: u64,
    synced: u32,
    op: &Op,
    inline: &[u8],
) -> u32 {
    let start = out.len();
    let kind = match op {
        Op::CreateBucket { .. } => 1,
        Op::DeleteBucket { .. } => 2,
        Op::Put { .. } => 3,
        Op::Delete { .. } => 4,
        Op::CreateUpload { .. } => 5,
        Op::Part { .. } => 6,
        Op::AbortUpload { .. } => 7,
    };
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&[VERSION, kind, 0, 0]);
    put_u32(out, generation);
    put_u32(out, 0); // the length, filled in below
    put_u64(out, seq);
    put_u32(out, synced);
    put_u32(out, 0);
    match op {
        Op::CreateBucket { name, .. } | Op::DeleteBucket { name } => {
            put_bytes(out, name.as_bytes());
        }
        Op::Put {
            bucket,
            key,
            upload,
            ..
        } => {
            put_u64(out, *bucket);
            put_bytes(out, key);
            put_u64(out, upload.unwrap_or(0));
        }
        Op::Delete { bucket, key } => {
            put_u64(out, *bucket);
            put_bytes(out, key);
        }
        Op::CreateUpload {
            bucket, key, id, ..
        }
        | Op::AbortUpload { bucket, key, id } => {
            put_u64(out, *bucket);
            put_bytes(out, key);
            put_u64(out, *id);
        }
        Op::Part { upload, number, .. } => {
            put_u64(out, *upload);
            put_u32(out, (*number).into());
        }
    }
    if let Some(value) = op.value() {
        value.encode(out);
    }
    let data_at = out.len() - start;
    out.extend_from_slice(inline);
    let len = out.len() - start + TRAILER;
    out[start + 12..start + 16].copy_from_slice(&(len as u32).to_le_bytes());
    let crc = crc32c(&out[start..]);
    put_u32(out, crc);
    out.resize(start + len.next_multiple_of(ALIGN), 0);
    data_at as u32
}

/// The length of the record that begins with `header`, if one does.
pub(crate) fn peek_len(header: &[u8], generation: u32) -> Option<usize> {
    let mut r = Reader(header.get(..HEADER)?);
    if r.take(4)? != MAGIC || r.take(1)? != [VERSION] {
        return None;
    }
    r.take(3)?;
    let same_generation = r.u32()? == generation;
    let len = r.u32()? as usize;
    (same_generation && len >= HEADER + TRAILER).then_some(len)
}

/// Decodes a whole record, `peek_len` bytes long. `None` if it is damaged.
pub(crate) fn decode(record: &[u8]) -> Option<Record> {
    let (body, crc) = record.split_at_checked(record.len().checked_sub(TRAILER)?)?;
    if crc32c(body).to_le_bytes() != crc {
        return None;
    }
    let kind = *body.get(5)?;
    let mut r = Reader(body.get(16..)?);
    let (seq, synced, _) = (r.u64()?, r.u32()?, r.u32()?);
    let r = &mut r;
    let op = match kind {
        1 => Op::CreateBucket {
            name: r.string()?,
            meta: BucketMeta::decode(r)?,
        },
        2 => Op::DeleteBucket { name: r.string()? },
        3 => Op::Put {
            bucket: r.u64()?,
            key: r.bytes()?.to_vec(),
            upload: Some(r.u64()?).filter(|&id| id != 0),
            meta: ObjectMeta::decode(r)?,
        },
        4 => Op::Delete {
            bucket: r.u64()?,
            key: r.bytes()?.to_vec(),
        },
        5 => Op::CreateUpload {
            bucket: r.u64()?,
            key: r.bytes()?.to_vec(),
            id: r.u64()?,
            meta: UploadMeta::decode(r)?,
        },
        6 => Op::Part {
            upload: r.u64()?,
            number: r.u32()?.try_into().ok()?,
            meta: PartMeta::decode(r)?,
        },
        7 => Op::AbortUpload {
            bucket: r.u64()?,
            key: r.bytes()?.to_vec(),
            id: r.u64()?,
        },
        _ => return None,
    };
    Some(Record {
        seq,
        synced,
        op,
        data_at: (body.len() - r.0.len()) as u32,
    })
}

/// Something the index stores, written the same way as in the log.
pub(crate) trait Value {
    fn encode(&self, out: &mut Vec<u8>);
    fn decode(r: &mut Reader<'_>) -> Option<Self>
    where
        Self: Sized;
}

impl Value for BucketMeta {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.id);
        put_u64(out, self.created_ms);
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        Some(BucketMeta {
            id: r.u64()?,
            created_ms: r.u64()?,
        })
    }
}

impl Value for ObjectMeta {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.size);
        put_u64(out, self.modified_ms);
        self.etag.encode(out);
        self.checksum.encode(out);
        self.headers.encode(out);
        put_u32(out, self.parts.len() as u32);
        for size in &self.parts {
            put_u64(out, *size);
        }
        self.blobs.encode(out);
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        Some(ObjectMeta {
            size: r.u64()?,
            modified_ms: r.u64()?,
            etag: ETag::decode(r)?,
            checksum: Option::decode(r)?,
            headers: Vec::decode(r)?,
            parts: (0..r.u32()?).map(|_| r.u64()).collect::<Option<_>>()?,
            blobs: Vec::decode(r)?,
        })
    }
}

impl Value for PartMeta {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.size);
        put_u64(out, self.modified_ms);
        self.etag.encode(out);
        self.checksum.encode(out);
        self.blobs.encode(out);
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        Some(PartMeta {
            size: r.u64()?,
            modified_ms: r.u64()?,
            etag: ETag::decode(r)?,
            checksum: Option::decode(r)?,
            blobs: Vec::decode(r)?,
        })
    }
}

impl Value for UploadMeta {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u64(out, self.created_ms);
        self.headers.encode(out);
        out.extend_from_slice(&match self.checksum {
            None => [0, 0, 0],
            Some(c) => [1, c.algorithm, c.full_object.into()],
        });
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        Some(UploadMeta {
            created_ms: r.u64()?,
            headers: Vec::decode(r)?,
            checksum: match *r.take(3)? {
                [0, ..] => None,
                [_, algorithm, full] => Some(ChecksumKind {
                    algorithm,
                    full_object: full != 0,
                }),
                _ => return None,
            },
        })
    }
}

impl Value for ETag {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.hash);
        put_u32(out, self.parts);
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        Some(ETag {
            hash: r.take(16)?.try_into().ok()?,
            parts: r.u32()?,
        })
    }
}

impl Value for Option<Checksum> {
    fn encode(&self, out: &mut Vec<u8>) {
        let Some(c) = self else {
            return out.push(0);
        };
        out.extend_from_slice(&[1, c.algorithm]);
        put_bytes(out, &c.value);
        put_u32(out, c.parts);
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        Some(match r.take(1)? {
            [0] => None,
            _ => Some(Checksum {
                algorithm: r.take(1)?[0],
                value: r.bytes()?.to_vec(),
                parts: r.u32()?,
            }),
        })
    }
}

impl Value for Vec<(String, String)> {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.len() as u32);
        for (name, value) in self {
            put_bytes(out, name.as_bytes());
            put_bytes(out, value.as_bytes());
        }
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        let pairs = 0..r.u32()?;
        pairs.map(|_| Some((r.string()?, r.string()?))).collect()
    }
}

impl Value for Vec<BlobRef> {
    fn encode(&self, out: &mut Vec<u8>) {
        put_u32(out, self.len() as u32);
        for blob in self {
            put_u64(out, blob.id);
            put_u64(out, blob.size);
        }
    }

    fn decode(r: &mut Reader<'_>) -> Option<Self> {
        let blobs = 0..r.u32()?;
        let read = |_| {
            Some(BlobRef {
                id: r.u64()?,
                size: r.u64()?,
            })
        };
        blobs.map(read).collect()
    }
}

/// Where a record is in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Place {
    pub segment: u32,
    pub offset: u32,
    /// The space it takes there.
    pub len: u32,
    /// Where its inline data begins, from its start.
    pub data_at: u32,
}

impl Place {
    pub fn decode(r: &mut Reader<'_>) -> Option<Place> {
        Some(Place {
            segment: r.u32()?,
            offset: r.u32()?,
            len: r.u32()?,
            data_at: r.u32()?,
        })
    }
}

/// What the index stores under a key: a value, and the record it is from. A
/// record is needed for as long as the index refers to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry<T> {
    pub place: Place,
    pub value: T,
}

pub(crate) fn encode_entry(place: Place, value: &dyn Value) -> Vec<u8> {
    let mut out = Vec::with_capacity(160);
    for n in [place.segment, place.offset, place.len, place.data_at] {
        put_u32(&mut out, n);
    }
    value.encode(&mut out);
    out
}

impl<T: Value> Entry<T> {
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let mut r = Reader(bytes);
        let mut read = || {
            Some(Entry {
                place: Place::decode(&mut r)?,
                value: T::decode(&mut r)?,
            })
        };
        read().ok_or(Error::Index("an entry cannot be read".into()))
    }
}

pub(crate) fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    put_u32(out, b.len() as u32);
    out.extend_from_slice(b);
}

/// Reads from the front, and never past the end.
pub(crate) struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, tail) = self.0.split_at_checked(n)?;
        self.0 = tail;
        Some(head)
    }

    pub fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    pub fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn bytes(&mut self) -> Option<&'a [u8]> {
        let n = self.u32()?;
        self.take(n as usize)
    }

    fn string(&mut self) -> Option<String> {
        String::from_utf8(self.bytes()?.to_vec()).ok()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub fn meta(size: u64) -> ObjectMeta {
        ObjectMeta {
            size,
            modified_ms: 1_700_000_000_123,
            etag: ETag {
                hash: [7; 16],
                parts: 0,
            },
            checksum: Some(Checksum {
                algorithm: 3,
                value: vec![1, 2, 3, 4],
                parts: 0,
            }),
            headers: vec![("content-type".into(), "text/plain; é".into())],
            parts: vec![],
            blobs: vec![],
        }
    }

    pub fn put(key: &[u8], size: u64) -> Op {
        Op::Put {
            bucket: 9,
            key: key.to_vec(),
            meta: meta(size),
            upload: None,
        }
    }

    fn samples() -> Vec<(Op, &'static [u8])> {
        let mut with_blobs = meta(300);
        with_blobs.checksum = None;
        with_blobs.parts = vec![100, 200];
        with_blobs.blobs = vec![BlobRef { id: 1, size: 100 }, BlobRef { id: 2, size: 200 }];
        vec![
            (
                Op::CreateBucket {
                    name: "photos".into(),
                    meta: BucketMeta {
                        id: 5,
                        created_ms: 77,
                    },
                },
                b"",
            ),
            (
                Op::DeleteBucket {
                    name: "photos".into(),
                },
                b"",
            ),
            (put(b"k\xff/\x00", 5), b"hello"),
            (
                Op::Put {
                    bucket: u64::MAX,
                    key: vec![],
                    meta: with_blobs.clone(),
                    upload: Some(12),
                },
                b"",
            ),
            (
                Op::Delete {
                    bucket: 1,
                    key: b"gone".to_vec(),
                },
                b"",
            ),
            (
                Op::CreateUpload {
                    bucket: 1,
                    key: b"big".to_vec(),
                    id: 12,
                    meta: UploadMeta {
                        created_ms: 6,
                        headers: with_blobs.headers.clone(),
                        checksum: Some(ChecksumKind {
                            algorithm: 2,
                            full_object: true,
                        }),
                    },
                },
                b"",
            ),
            (
                Op::Part {
                    upload: 12,
                    number: 10_000,
                    meta: PartMeta {
                        size: 300,
                        modified_ms: 8,
                        etag: with_blobs.etag,
                        checksum: meta(1).checksum,
                        blobs: with_blobs.blobs,
                    },
                },
                b"",
            ),
            (
                Op::AbortUpload {
                    bucket: 1,
                    key: b"big".to_vec(),
                    id: 12,
                },
                b"",
            ),
        ]
    }

    #[test]
    fn round_trip() {
        for (op, inline) in samples() {
            let mut out = vec![0xee; 8]; // records may follow other bytes
            let data_at = encode(&mut out, 4, 42, 64, &op, inline);
            let rec = &out[8..];
            assert_eq!(rec.len() % ALIGN, 0);
            let len = peek_len(rec, 4).unwrap();
            assert!(len <= rec.len() && rec.len() - len < ALIGN);
            assert_eq!(peek_len(rec, 5), None);
            let got = decode(&rec[..len]).unwrap();
            assert_eq!((got.seq, got.synced, got.data_at), (42, 64, data_at));
            assert_eq!(got.op, op);
            assert!(rec[data_at as usize..].starts_with(inline));
        }
    }

    #[test]
    fn any_changed_byte_is_noticed() {
        for (op, inline) in samples() {
            let mut out = Vec::new();
            encode(&mut out, 1, 42, 0, &op, inline);
            let len = peek_len(&out, 1).unwrap();
            for i in 0..len {
                let mut bad = out.clone();
                bad[i] ^= 0x10;
                let ok = peek_len(&bad, 1)
                    .and_then(|n| bad.get(..n))
                    .and_then(decode);
                assert_eq!(ok, None, "byte {i} of {op:?}");
            }
        }
    }

    #[test]
    fn entry_round_trip() {
        let entry = Entry {
            place: Place {
                segment: 9,
                offset: 1000,
                len: 200,
                data_at: 90,
            },
            value: meta(12),
        };
        let bytes = encode_entry(entry.place, &entry.value);
        assert_eq!(Entry::decode(&bytes).unwrap(), entry);
        for n in 0..bytes.len() {
            assert!(Entry::<ObjectMeta>::decode(&bytes[..n]).is_err());
        }
    }
}
