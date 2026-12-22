//! How things are written in the log and in the index. All integers are
//! little-endian.
//!
//! ```text
//! record: magic "AFSR" | version u8 | kind u8 | shard u16 | generation u32
//!         | length u32 | seq u64 | synced u32 | reserved u32
//!         | content | CRC-32C u32 | zeros up to a multiple of 8
//! ```
//!
//! `length` runs from the magic to the CRC, both included. `synced` is how
//! much of the segment was safely on disk before this record was written.

use afs_hash::crc32c;

use crate::Error;

pub(crate) const MAGIC: [u8; 4] = *b"AFSR";
const VERSION: u8 = 1;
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
    pub(crate) blobs: Vec<BlobRef>,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlobRef {
    pub id: u64,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Op {
    CreateBucket {
        id: u64,
        name: String,
        created_ms: u64,
    },
    DeleteBucket {
        name: String,
    },
    Put {
        bucket: u64,
        key: Vec<u8>,
        meta: ObjectMeta,
    },
    Delete {
        bucket: u64,
        key: Vec<u8>,
    },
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
    };
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&[VERSION, kind, 0, 0]);
    put_u32(out, generation);
    put_u32(out, 0); // the length, filled in below
    put_u64(out, seq);
    put_u32(out, synced);
    put_u32(out, 0);
    match op {
        Op::CreateBucket {
            id,
            name,
            created_ms,
        } => {
            put_u64(out, *id);
            put_u64(out, *created_ms);
            put_bytes(out, name.as_bytes());
        }
        Op::DeleteBucket { name } => put_bytes(out, name.as_bytes()),
        Op::Put { bucket, key, meta } => {
            put_u64(out, *bucket);
            put_bytes(out, key);
            encode_meta(out, meta);
        }
        Op::Delete { bucket, key } => {
            put_u64(out, *bucket);
            put_bytes(out, key);
        }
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
    let op = match kind {
        1 => {
            let (id, created_ms) = (r.u64()?, r.u64()?);
            Op::CreateBucket {
                id,
                created_ms,
                name: r.string()?,
            }
        }
        2 => Op::DeleteBucket { name: r.string()? },
        3 => Op::Put {
            bucket: r.u64()?,
            key: r.bytes()?.to_vec(),
            meta: decode_meta(&mut r)?,
        },
        4 => Op::Delete {
            bucket: r.u64()?,
            key: r.bytes()?.to_vec(),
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

fn encode_meta(out: &mut Vec<u8>, meta: &ObjectMeta) {
    put_u64(out, meta.size);
    put_u64(out, meta.modified_ms);
    out.extend_from_slice(&meta.etag.hash);
    put_u32(out, meta.etag.parts);
    match &meta.checksum {
        None => out.push(0),
        Some(c) => {
            out.push(1);
            out.push(c.algorithm);
            put_bytes(out, &c.value);
        }
    }
    put_u32(out, meta.headers.len() as u32);
    for (name, value) in &meta.headers {
        put_bytes(out, name.as_bytes());
        put_bytes(out, value.as_bytes());
    }
    put_u32(out, meta.blobs.len() as u32);
    for blob in &meta.blobs {
        put_u64(out, blob.id);
        put_u64(out, blob.size);
    }
}

fn decode_meta(r: &mut Reader<'_>) -> Option<ObjectMeta> {
    Some(ObjectMeta {
        size: r.u64()?,
        modified_ms: r.u64()?,
        etag: ETag {
            hash: r.take(16)?.try_into().ok()?,
            parts: r.u32()?,
        },
        checksum: match r.take(1)? {
            [0] => None,
            _ => Some(Checksum {
                algorithm: r.take(1)?[0],
                value: r.bytes()?.to_vec(),
            }),
        },
        headers: (0..r.u32()?)
            .map(|_| Some((r.string()?, r.string()?)))
            .collect::<Option<_>>()?,
        blobs: (0..r.u32()?)
            .map(|_| {
                Some(BlobRef {
                    id: r.u64()?,
                    size: r.u64()?,
                })
            })
            .collect::<Option<_>>()?,
    })
}

/// The place of a byte in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Location {
    pub stream: u16,
    pub segment: u32,
    pub offset: u32,
}

/// What the index stores for one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    /// Of the inline data. Means nothing when there are blobs.
    pub data: Location,
    pub meta: ObjectMeta,
}

impl Entry {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(128);
        out.extend_from_slice(&self.data.stream.to_le_bytes());
        put_u32(&mut out, self.data.segment);
        put_u32(&mut out, self.data.offset);
        encode_meta(&mut out, &self.meta);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Entry, Error> {
        let mut r = Reader(bytes);
        let mut read = || {
            Some(Entry {
                data: Location {
                    stream: u16::from_le_bytes(r.take(2)?.try_into().ok()?),
                    segment: r.u32()?,
                    offset: r.u32()?,
                },
                meta: decode_meta(&mut r)?,
            })
        };
        read().ok_or(Error::Index("an object entry cannot be read".into()))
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
            }),
            headers: vec![("content-type".into(), "text/plain; é".into())],
            blobs: vec![],
        }
    }

    pub fn put(key: &[u8], size: u64) -> Op {
        Op::Put {
            bucket: 9,
            key: key.to_vec(),
            meta: meta(size),
        }
    }

    fn samples() -> Vec<(Op, &'static [u8])> {
        let mut with_blobs = meta(300);
        with_blobs.checksum = None;
        with_blobs.blobs = vec![BlobRef { id: 1, size: 100 }, BlobRef { id: 2, size: 200 }];
        vec![
            (
                Op::CreateBucket {
                    id: 5,
                    name: "photos".into(),
                    created_ms: 77,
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
                    meta: with_blobs,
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
            data: Location {
                stream: 3,
                segment: 9,
                offset: 1000,
            },
            meta: meta(12),
        };
        let bytes = entry.encode();
        assert_eq!(Entry::decode(&bytes).unwrap(), entry);
        for n in 0..bytes.len() {
            assert!(Entry::decode(&bytes[..n]).is_err());
        }
    }
}
