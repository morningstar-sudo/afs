//! Entry points for the fuzz targets.

use crate::record::*;

/// Decodes `data` as the body of a record whose checksum is right, and as each
/// kind of index entry. Whatever can be read must survive being written.
pub fn record(data: &[u8]) {
    let mut bytes = data.to_vec();
    bytes.extend_from_slice(&afs_hash::crc32c(data).to_le_bytes());
    if let Some(record) = decode(&bytes) {
        let mut again = Vec::new();
        encode(&mut again, 1, record.seq, record.synced, &record.op, b"");
        let len = peek_len(&again, 1).expect("we wrote it");
        let again = decode(&again[..len]).expect("we wrote it");
        assert_eq!(
            (again.seq, again.synced, again.op),
            (record.seq, record.synced, record.op)
        );
    }
    entry::<BucketMeta>(data);
    entry::<ObjectMeta>(data);
    entry::<PartMeta>(data);
    entry::<UploadMeta>(data);
}

fn entry<T: Value>(data: &[u8]) {
    if let Ok(entry) = Entry::<T>::decode(data) {
        let again = encode_entry(entry.place, &entry.value);
        let same = Entry::<T>::decode(&again).expect("we wrote it");
        assert_eq!(encode_entry(same.place, &same.value), again);
    }
}

/// An object of this size, without its content.
pub fn object(size: u64) -> ObjectMeta {
    ObjectMeta {
        size,
        modified_ms: 0,
        etag: ETag {
            hash: [0; 16],
            parts: 0,
        },
        checksum: None,
        headers: Vec::new(),
        parts: Vec::new(),
        blobs: Vec::new(),
    }
}
