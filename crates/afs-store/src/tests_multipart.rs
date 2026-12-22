use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::tests::*;
use crate::*;

fn upload_meta() -> UploadMeta {
    UploadMeta {
        created_ms: 7,
        headers: vec![("content-type".into(), "big/file".into())],
        checksum: Some(ChecksumKind {
            algorithm: 1,
            full_object: false,
        }),
    }
}

async fn begin(w: &StoreWorker, bucket: &str, key: &[u8]) -> u64 {
    let bucket = w.bucket(bucket).unwrap();
    w.create_upload(&bucket, key, upload_meta()).await.unwrap()
}

async fn part(
    w: &StoreWorker,
    bucket: &str,
    key: &[u8],
    id: u64,
    number: u16,
    data: &[u8],
) -> Result<(), Error> {
    let bucket = w.bucket(bucket).ok_or(Error::NoSuchBucket)?;
    let mut content = w.upload_part(data.len() as u64).await?;
    for chunk in data.chunks(100_000) {
        content.write(chunk.to_vec()).await?;
    }
    let new = NewPart {
        modified_ms: 8,
        etag: new_meta(data.first().copied().unwrap_or(0)).etag,
        checksum: None,
    };
    w.commit_part(&bucket, key, id, number, content, new).await
}

async fn complete(
    w: &StoreWorker,
    bucket: &str,
    key: &[u8],
    id: u64,
    numbers: &[u16],
) -> Result<ObjectMeta, Error> {
    let bucket = w.bucket(bucket).unwrap();
    let decide = |upload: &UploadMeta, parts: &[(u16, PartMeta)]| {
        assert_eq!(*upload, upload_meta());
        let there = |n: &u16| parts.iter().any(|(number, _)| number == n);
        if !numbers.iter().all(there) {
            return Err(Error::ConditionFailed);
        }
        Ok((new_meta(9), numbers.to_vec()))
    };
    w.complete_upload(&bucket, key, id, decide, |_| true).await
}

#[test]
fn parts_become_one_object() {
    let dir = tempfile::tempdir().unwrap();
    let options = options(dir.path());
    let parts: [&[u8]; 5] = [
        &content(300_000, 1),
        &content(200_001, 2),
        &content(77, 3),
        &content(150_000, 4),
        b"",
    ];
    let id = with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        put(&w, "b", b"k", &content(400_000, 9)).await;
        let id = begin(&w, "b", b"k").await;
        for (n, data) in parts.iter().enumerate() {
            part(&w, "b", b"k", id, n as u16 + 1, b"replaced")
                .await
                .unwrap();
            part(&w, "b", b"k", id, n as u16 + 1, data).await.unwrap();
        }
        assert!(matches!(
            part(&w, "b", b"other", id, 1, b"x").await,
            Err(Error::NoSuchUpload)
        ));
        id
    });
    check_rebuild(&options);
    let expected = [parts[0], parts[1], parts[2], parts[4]].concat();
    with_store(dir.path(), async |w| {
        let sizes: Vec<_> = w.parts(id).await.unwrap();
        let sizes: Vec<_> = sizes.iter().map(|(n, p)| (*n, p.size)).collect();
        assert_eq!(
            sizes,
            [(1, 300_000), (2, 200_001), (3, 77), (4, 150_000), (5, 0)]
        );
        let failed = complete(&w, "b", b"k", id, &[1, 6]).await;
        assert!(matches!(failed, Err(Error::ConditionFailed)));
        let meta = complete(&w, "b", b"k", id, &[1, 2, 3, 5]).await.unwrap();
        assert_eq!(meta.parts, [300_000, 200_001, 77, 0]);
        assert_eq!(get(&w, "b", b"k").await.unwrap(), expected);
        let again = complete(&w, "b", b"k", id, &[1]).await;
        assert!(matches!(again, Err(Error::NoSuchUpload)));
        // Neither the part that was left out nor the old object remain.
        wait_for_blob_files(dir.path(), 3).await;

        let bucket = w.bucket("b").unwrap();
        let object = w.get(&bucket, b"k").await.unwrap().unwrap();
        for (at, len) in [(0, 10), (299_990, 20), (500_000, 78), (299_999, 200_003)] {
            let got = object.read(at as u64, len, vec![1]).await.unwrap();
            assert_eq!(got[1..], expected[at..at + len]);
        }
        let piece = object.piece(300_001).await.unwrap();
        assert_eq!((piece.offset, piece.len), (1, 200_000));
    });
    check_rebuild(&options);
    with_store(dir.path(), async |w| {
        assert_eq!(get(&w, "b", b"k").await.unwrap(), expected);
        assert!(delete(&w, "b", b"k").await);
        wait_for_blob_files(dir.path(), 0).await;
    });
}

#[test]
fn aborted_uploads_leave_nothing() {
    let dir = tempfile::tempdir().unwrap();
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        let bucket = w.bucket("b").unwrap();
        let id = begin(&w, "b", b"k").await;
        part(&w, "b", b"k", id, 1, &content(9000, 1)).await.unwrap();
        w.abort_upload(&bucket, b"k", id).await.unwrap();
        let again = w.abort_upload(&bucket, b"k", id).await;
        assert!(matches!(again, Err(Error::NoSuchUpload)));
        assert!(matches!(
            part(&w, "b", b"k", id, 2, b"x").await,
            Err(Error::NoSuchUpload)
        ));
        wait_for_blob_files(dir.path(), 0).await;

        // Uploads do not keep a bucket alive.
        for key in [b"x", b"y"] {
            let id = begin(&w, "b", key).await;
            part(&w, "b", key, id, 1, b"data").await.unwrap();
        }
        w.delete_bucket("b").await.unwrap();
        wait_for_blob_files(dir.path(), 0).await;
        assert!(matches!(
            w.create_upload(&bucket, b"k", upload_meta()).await,
            Err(Error::NoSuchBucket)
        ));
    });
    check_rebuild(&options(dir.path()));
}

#[test]
fn uploads_are_listed_by_key_and_id() {
    let dir = tempfile::tempdir().unwrap();
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        w.create_bucket("c", 1).await.unwrap();
        begin(&w, "c", b"a").await;
        let mut expected = vec![];
        for key in [&b"a"[..], b"d/1", b"d/2", b"a", b"z/"] {
            let id = begin(&w, "b", key).await;
            expected.push([key, &id.to_be_bytes()].concat());
        }
        expected.sort();
        let bucket = w.bucket("b").unwrap();
        for max_keys in 1..7 {
            let mut query = ListQuery {
                max_keys,
                ..ListQuery::default()
            };
            let mut found = vec![];
            loop {
                let page = w.list_uploads(&bucket, query.clone()).await.unwrap();
                found.extend(page.objects.into_iter().map(|(key, _)| key));
                query.after = page.next;
                if query.after.is_none() {
                    break;
                }
            }
            assert_eq!(found, expected);

            let mut query = ListQuery {
                max_keys,
                delimiter: b"/".to_vec(),
                ..ListQuery::default()
            };
            let (mut uploads, mut prefixes) = (0, vec![]);
            loop {
                let page = w.list_uploads(&bucket, query.clone()).await.unwrap();
                uploads += page.objects.len();
                prefixes.extend(page.prefixes);
                query.after = page.next;
                if query.after.is_none() {
                    break;
                }
            }
            assert_eq!(
                (uploads, prefixes),
                (2, vec![b"d/".to_vec(), b"z/".to_vec()])
            );
        }
    });
}

/// Of a multipart object, only one file is open at a time.
#[test]
fn large_objects_stay_readable_when_replaced() {
    let dir = tempfile::tempdir().unwrap();
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        let bucket = w.bucket("b").unwrap();
        let id = begin(&w, "b", b"k").await;
        let data = [content(5000, 1), content(6000, 2)];
        for (n, data) in data.iter().enumerate() {
            part(&w, "b", b"k", id, n as u16 + 1, data).await.unwrap();
        }
        complete(&w, "b", b"k", id, &[1, 2]).await.unwrap();
        let first = w.get(&bucket, b"k").await.unwrap().unwrap();
        let second = w.get(&bucket, b"k").await.unwrap().unwrap();
        first.read(0, 10, vec![]).await.unwrap();
        delete(&w, "b", b"k").await;
        afs_io::sleep(Duration::from_millis(50)).await;
        assert_eq!(read(&first).await, data.concat());
        drop(first);
        afs_io::sleep(Duration::from_millis(50)).await;
        assert_eq!(read(&second).await, data.concat());
        drop(second);
        wait_for_blob_files(dir.path(), 0).await;
    });
}

#[test]
fn copies_do_not_depend_on_their_source() {
    let dir = tempfile::tempdir().unwrap();
    let data = [content(200_000, 1), content(10, 2), vec![]];
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        let bucket = w.bucket("b").unwrap();
        for (n, data) in data.iter().enumerate() {
            put(&w, "b", &[n as u8], data).await;
            let source = w.get_source(&bucket, &[n as u8]).await.unwrap().unwrap();
            // The source goes away while it is being copied.
            delete(&w, "b", &[n as u8]).await;
            let copy = w.copy(&source).await.unwrap();
            let kept = w.copy(&source).await.unwrap();
            drop(w.copy(&source).await.unwrap());
            drop(source);
            w.commit(&bucket, &[n as u8, 1], copy, new_meta(1), |_| true)
                .await
                .unwrap();
            let id = begin(&w, "b", b"parts").await;
            let new = NewPart {
                modified_ms: 1,
                etag: new_meta(1).etag,
                checksum: None,
            };
            w.commit_part(&bucket, b"parts", id, 1, kept, new)
                .await
                .unwrap();
            complete(&w, "b", b"parts", id, &[1]).await.unwrap();
            assert_eq!(get(&w, "b", b"parts").await.unwrap(), *data);
            delete(&w, "b", b"parts").await;
        }
        wait_for_blob_files(dir.path(), 1).await;
    });
    check_rebuild(&options(dir.path()));
    with_store(dir.path(), async |w| {
        for (n, data) in data.iter().enumerate() {
            assert_eq!(get(&w, "b", &[n as u8, 1]).await.unwrap(), *data);
        }
    });
}

#[test]
fn racing_parts_completions_and_aborts() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        workers: 4,
        ..options(dir.path())
    };
    let store = Store::open(options.clone()).unwrap();
    let ids: Vec<u64> = afs_io::block_on(async {
        // Worker 0 is needed below.
        let w = Store::worker(&store, 4 - 1);
        w.create_bucket("b", 1).await.unwrap();
        let mut ids = vec![];
        for _ in 0..40 {
            ids.push(begin(&w, "b", b"k").await);
        }
        ids
    });
    drop(store);
    let store = Store::open(options.clone()).unwrap();
    let completed = AtomicUsize::new(0);
    on_four_workers(&store, async |w, i| {
        let bucket = w.bucket("b").unwrap();
        for (n, &id) in ids.iter().enumerate() {
            let number = i as u16 % 2 + 1;
            let data = content(3000 + i, n as u8);
            let _ = part(&w, "b", b"k", id, number, &data).await;
            if i == 3 && n % 3 == 0 {
                let _ = w.abort_upload(&bucket, b"k", id).await;
            }
            let write = complete(&w, "b", b"k", id, &[1, 2]);
            if n % 5 == i {
                // The client leaves.
                let at = std::time::Instant::now() + Duration::from_micros(300);
                let _ = afs_io::timeout_at(at, write).await;
            } else if write.await.is_ok() {
                completed.fetch_add(1, Ordering::Relaxed);
            }
            if let Some(data) = get(&w, "b", b"k").await {
                assert!((6000..6010).contains(&data.len()));
            }
        }
    });
    let completed = completed.into_inner();
    assert!((1..=ids.len()).contains(&completed), "{completed}");
    drop::<Arc<Store>>(store);
    check_rebuild(&options);
}

#[test]
fn blob_numbers_of_the_living_are_not_used_again() {
    let dir = tempfile::tempdir().unwrap();
    let high = 50_000_000;
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        // Copies use up blob numbers faster than records are written.
        w.next_blob().set(high);
        put(&w, "b", b"kept", &content(200_000, 1)).await;
        // Each one in a directory of its own, of which nothing remains.
        for n in 1..=3 {
            w.next_blob().set(high + n * 100_000);
            put(&w, "b", b"gone", &content(200_000, 2)).await;
        }
        delete(&w, "b", b"gone").await;
        wait_for_blob_files(dir.path(), 1).await;
    });
    with_store(dir.path(), async |w| {
        assert!(w.next_blob().get() > high);
    });
}

#[test]
fn what_has_a_name_already_is_not_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let data = content(200_000, 1);
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        let bucket = w.bucket("b").unwrap();
        let taken = w.next_blob().get();
        put(&w, "b", b"kept", &data).await;
        let id = begin(&w, "b", b"source").await;
        for number in [1, 2] {
            part(&w, "b", b"source", id, number, &data).await.unwrap();
        }
        complete(&w, "b", b"source", id, &[1, 2]).await.unwrap();

        w.next_blob().set(taken);
        let mut content = w.upload(200_000).await.unwrap();
        for chunk in data.chunks(100_000) {
            content.write(chunk.to_vec()).await.unwrap();
        }
        let failed = w.commit(&bucket, b"new", content, new_meta(1), |_| true);
        assert!(failed.await.is_err());
        // Of this one, the first blob has a free number.
        w.next_blob().set(taken - 1);
        let source = w.get_source(&bucket, b"source").await.unwrap().unwrap();
        assert!(w.copy(&source).await.is_err());
        drop(source);
        afs_io::sleep(Duration::from_millis(100)).await;
        assert_eq!(blob_files(dir.path()), 3);
    });
    with_store(dir.path(), async |w| {
        assert_eq!(get(&w, "b", b"kept").await.unwrap(), data);
    });
}

#[test]
fn buckets_deleted_during_a_completion_do_not_hang() {
    let dir = tempfile::tempdir().unwrap();
    with_store(dir.path(), async |w| {
        for n in 0..300u64 {
            w.create_bucket("b", 1).await.unwrap();
            let id = begin(&w, "b", b"k").await;
            part(&w, "b", b"k", id, 1, b"x").await.unwrap();
            // One of them begins a little later.
            let wait = async |time| {
                let begin = std::time::Instant::now();
                while begin.elapsed() < Duration::from_micros(time) {
                    afs_io::sleep(Duration::ZERO).await;
                }
            };
            let write = async {
                wait(n % 100 * 3).await;
                match n % 3 {
                    0 => part(&w, "b", b"k", id, 1, b"y").await.is_ok_and(|()| false),
                    _ => complete(&w, "b", b"k", id, &[1]).await.is_ok(),
                }
            };
            let delete_it = async {
                wait(n / 100 * 40).await;
                w.delete_bucket("b").await
            };
            let both = futures_util::future::join(write, delete_it);
            let limit = std::time::Instant::now() + Duration::from_secs(5);
            let (completed, deleted) = afs_io::timeout_at(limit, both).await.expect("it hangs");
            match deleted {
                Ok(()) => assert!(!completed),
                Err(e) => {
                    assert!(matches!(e, Error::BucketNotEmpty), "{e}");
                    delete(&w, "b", b"k").await;
                    w.delete_bucket("b").await.unwrap();
                }
            }
        }
    });
}
