//! Multipart uploads.
//!
//! Locks are always taken in this order: the upload, then the part or the
//! object. Parts share the lock of their upload, all else needs it alone.
//! `begin_write` comes before the lock of the upload: who deletes a bucket
//! holds off new writes, and then needs that lock to abort its uploads.

use std::sync::Arc;

use crate::index::{self, ListPage, ListQuery};
use crate::record::{Checksum, ETag, Entry, ObjectMeta, Op, PartMeta, UploadMeta};
use crate::store::{Bucket, NewMeta, StoreWorker, Upload};
use crate::{Error, blocking};

/// What the caller decides about a new part.
#[derive(Debug, Clone)]
pub struct NewPart {
    pub modified_ms: u64,
    pub etag: ETag,
    pub checksum: Option<Checksum>,
}

impl StoreWorker {
    /// Begins a multipart upload and returns its ID.
    pub async fn create_upload(
        &self,
        bucket: &Arc<Bucket>,
        key: &[u8],
        meta: UploadMeta,
    ) -> Result<u64, Error> {
        let writing = self.begin_write(bucket).await?;
        let mut id = 0;
        let op = |seq| {
            id = seq;
            Op::CreateUpload {
                bucket: bucket.id,
                key: key.to_vec(),
                id,
                meta,
            }
        };
        let after = move || drop(writing);
        let commit = self.log().append(op, &[], &Default::default(), after);
        commit.wait().await;
        Ok(id)
    }

    pub async fn find_upload(
        &self,
        bucket: &Bucket,
        key: &[u8],
        id: u64,
    ) -> Result<UploadMeta, Error> {
        let key = index::upload_key(bucket.id, key, id);
        let found: Option<Entry<UploadMeta>> = self.lookup(&key).await?;
        found.map(|e| e.value).ok_or(Error::NoSuchUpload)
    }

    /// Makes content a part, in place of an earlier part of that number.
    pub async fn commit_part(
        &self,
        bucket: &Arc<Bucket>,
        key: &[u8],
        id: u64,
        number: u16,
        content: Upload,
        part: NewPart,
    ) -> Result<(), Error> {
        let size = content.size();
        let mut blobs = self.publish_all(content).await?;
        let meta = PartMeta {
            size,
            modified_ms: part.modified_ms,
            etag: part.etag,
            checksum: part.checksum,
            blobs: blobs.refs(),
        };
        let part_key = index::part_key(id, number);
        let writing = self.begin_write(bucket).await?;
        let locks = self.locks();
        let upload_guard = locks.lock_shared(&index::upload_lock(id)).await;
        let guard = locks.lock(&part_key).await;
        self.find_upload(bucket, key, id).await?;
        let op = Op::Part {
            upload: id,
            number,
            meta,
        };
        blobs.keep();
        self.write(op, (writing, guard, upload_guard)).await
    }

    /// The parts uploaded so far, by number.
    pub async fn parts(&self, id: u64) -> Result<Vec<(u16, PartMeta)>, Error> {
        let index = self.index().clone();
        let parts = blocking(move || index.parts(id)).await?;
        Ok(parts.into_iter().map(|(n, e)| (n, e.value)).collect())
    }

    /// Makes an object of the parts that `decide` picks from all there are.
    /// `check` is as in `commit`.
    pub async fn complete_upload<E: From<Error>>(
        &self,
        bucket: &Arc<Bucket>,
        key: &[u8],
        id: u64,
        decide: impl FnOnce(&UploadMeta, &[(u16, PartMeta)]) -> Result<(NewMeta, Vec<u16>), E>,
        check: impl FnOnce(Option<&ObjectMeta>) -> bool,
    ) -> Result<ObjectMeta, E> {
        let writing = self.begin_write(bucket).await?;
        let upload_guard = self.locks().lock(&index::upload_lock(id)).await;
        let upload = self.find_upload(bucket, key, id).await?;
        let parts = self.parts(id).await?;
        let (new, numbers) = decide(&upload, &parts)?;
        let chosen = numbers.iter().map(|n| {
            let at = parts.binary_search_by_key(n, |(number, _)| *number);
            &parts[at.expect("only parts that exist can be picked")].1
        });
        let chosen: Vec<&PartMeta> = chosen.collect();
        let meta = ObjectMeta {
            size: chosen.iter().map(|p| p.size).sum(),
            modified_ms: new.modified_ms,
            etag: new.etag,
            checksum: new.checksum,
            headers: new.headers,
            parts: chosen.iter().map(|p| p.size).collect(),
            blobs: chosen.iter().flat_map(|p| &p.blobs).copied().collect(),
        };

        let object_key = index::object_key(bucket.id, key);
        let guard = self.locks().lock(&object_key).await;
        let old = self.lookup::<ObjectMeta>(&object_key).await?;
        if !check(old.as_ref().map(|e| &e.value)) {
            return Err(Error::ConditionFailed.into());
        }
        let op = Op::Put {
            bucket: bucket.id,
            key: key.to_vec(),
            meta: meta.clone(),
            upload: Some(id),
        };
        self.write(op, (writing, guard, upload_guard)).await?;
        Ok(meta)
    }

    /// Gives an upload up, and deletes its parts.
    pub async fn abort_upload(&self, bucket: &Bucket, key: &[u8], id: u64) -> Result<(), Error> {
        let guard = self.locks().lock(&index::upload_lock(id)).await;
        self.find_upload(bucket, key, id).await?;
        let op = Op::AbortUpload {
            bucket: bucket.id,
            key: key.to_vec(),
            id,
        };
        self.write(op, guard).await
    }

    /// Lists uploads by key, then by ID. In keys of the result, and in `after`
    /// if it is not a common prefix, the ID follows as 8 bytes in big-endian.
    pub async fn list_uploads(
        &self,
        bucket: &Bucket,
        query: ListQuery,
    ) -> Result<ListPage<UploadMeta>, Error> {
        let (index, id) = (self.index().clone(), bucket.id);
        blocking(move || index.list_uploads(id, &query)).await
    }

    /// Writes a record that may replace much, while `guards` are held.
    async fn write(&self, op: Op, guards: impl Send + 'static) -> Result<(), Error> {
        let index = self.index().clone();
        let (op, replaced) = blocking(move || {
            let replaced = index.replaced_by(&op)?;
            Ok::<_, Error>((op, replaced))
        })
        .await?;
        self.append(op, &[], replaced, guards).wait().await;
        Ok(())
    }
}
