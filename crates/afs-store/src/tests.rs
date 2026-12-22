use std::collections::BTreeMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::*;

fn options(dir: &Path) -> Options {
    Options {
        meta_cache: 8 << 20,
        segment_size: 1 << 20,
        ..Options::new(dir)
    }
}

fn new_meta(tag: u8) -> NewMeta {
    NewMeta {
        modified_ms: 5,
        etag: ETag {
            hash: [tag; 16],
            parts: 0,
        },
        checksum: None,
        headers: vec![("content-type".into(), "a/b".into())],
    }
}

fn content(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| (i * 7 + i / 251) as u8 ^ seed).collect()
}

/// Runs `f` with one worker of a store that is not closed afterwards.
fn with_store<T>(dir: &Path, f: impl AsyncFnOnce(Rc<StoreWorker>) -> T) -> T {
    let store = Store::open(options(dir)).unwrap();
    afs_io::block_on(async { f(store.worker(0)).await })
}

async fn put_if(
    w: &StoreWorker,
    bucket: &str,
    key: &[u8],
    data: &[u8],
    check: impl FnOnce(Option<&ObjectMeta>) -> bool,
) -> Result<ObjectMeta, Error> {
    let bucket = w.bucket(bucket).ok_or(Error::NoSuchBucket)?;
    let mut up = w.upload(data.len() as u64).await?;
    for chunk in data.chunks(100_000) {
        up.write(chunk.to_vec()).await?;
    }
    let tag = data.first().copied().unwrap_or(0);
    w.commit(&bucket, key, up, new_meta(tag), check).await
}

async fn put(w: &StoreWorker, bucket: &str, key: &[u8], data: &[u8]) {
    put_if(w, bucket, key, data, |_| true).await.unwrap();
}

async fn read(object: &Object) -> Vec<u8> {
    object
        .read(0, object.meta.size as usize, vec![])
        .await
        .unwrap()
}

async fn get(w: &StoreWorker, bucket: &str, key: &[u8]) -> Option<Vec<u8>> {
    let bucket = w.bucket(bucket).unwrap();
    let object = w.get(&bucket, key).await.unwrap()?;
    Some(read(&object).await)
}

async fn delete(w: &StoreWorker, bucket: &str, key: &[u8]) -> bool {
    let bucket = w.bucket(bucket).unwrap();
    w.delete(&bucket, key, |_| true).await.unwrap()
}

fn blob_files(dir: &Path) -> usize {
    fn count(dir: &Path) -> usize {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .map(|p| if p.is_dir() { count(&p) } else { 1 })
            .sum()
    }
    count(&dir.join("blob"))
}

async fn wait_for_blob_files(dir: &Path, n: usize) {
    for _ in 0..500 {
        if blob_files(dir) == n {
            return;
        }
        afs_io::sleep(std::time::Duration::from_millis(5)).await;
    }
    panic!("{} blob files, not {n}", blob_files(dir));
}

const SIZES: [usize; 5] = [0, 1, 131_072, 131_073, 1 << 20];

async fn check_sizes(w: &StoreWorker) {
    for size in SIZES {
        let key = size.to_string();
        assert_eq!(
            get(w, "b", key.as_bytes()).await,
            Some(content(size, 2)),
            "{size}"
        );
    }
    assert_eq!(get(w, "b", b"deleted").await, None);
    assert!(w.bucket("gone").is_none());
    let buckets: Vec<_> = w.buckets().iter().map(|b| b.name.clone()).collect();
    assert_eq!(buckets, ["b"]);
}

#[test]
fn objects_survive_overwrites_restarts_and_rebuilds() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    with_store(dir, async |w| {
        w.create_bucket("b", 1).await.unwrap();
        w.create_bucket("gone", 1).await.unwrap();
        w.delete_bucket("gone").await.unwrap();
        for seed in [1, 2] {
            for size in SIZES {
                put(&w, "b", size.to_string().as_bytes(), &content(size, seed)).await;
            }
        }
        put(&w, "b", b"deleted", &content(200_000, 1)).await;
        assert!(delete(&w, "b", b"deleted").await);
        assert!(!delete(&w, "b", b"deleted").await);
        check_sizes(&w).await;
        let bucket = w.bucket("b").unwrap();
        let object = w.get(&bucket, b"1048576").await.unwrap().unwrap();
        let part = object.read(1000, 50, b"ab".to_vec()).await.unwrap();
        assert_eq!(part, [b"ab", &content(1 << 20, 2)[1000..1050]].concat());
        assert_eq!(object.meta.headers, new_meta(0).headers);
        assert!(matches!(
            w.create_bucket("b", 1).await,
            Err(Error::BucketExists)
        ));
    });
    // Opened again without a close, then after a close, then with a new index.
    with_store(dir, async |w| check_sizes(&w).await);
    Store::open(options(dir)).unwrap().close().unwrap();
    with_store(dir, async |w| check_sizes(&w).await);
    assert_eq!(Store::rebuild_index(options(dir)).unwrap(), 1);
    with_store(dir, async |w| {
        check_sizes(&w).await;
        put(&w, "b", b"new", b"x").await;
    });
    with_store(dir, async |w| check_sizes(&w).await);
    assert_eq!(blob_files(dir), 2);
}

#[test]
fn directory_is_guarded() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(options(dir.path())).unwrap();
    assert!(matches!(
        Store::open(options(dir.path())),
        Err(Error::Locked)
    ));
    drop(store);
    std::fs::write(dir.path().join("format"), "afs 2\n").unwrap();
    assert!(matches!(
        Store::open(options(dir.path())),
        Err(Error::Format(_))
    ));
}

/// A listing done the slow and obvious way.
fn model_list(keys: &BTreeMap<Vec<u8>, usize>, q: &ListQuery) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let mut items: Vec<(Vec<u8>, bool)> = vec![];
    for key in keys.keys().filter(|k| k.starts_with(&q.prefix)) {
        let rest = &key[q.prefix.len()..];
        let cut = (!q.delimiter.is_empty())
            .then(|| {
                rest.windows(q.delimiter.len())
                    .position(|w| w == q.delimiter)
            })
            .flatten();
        let item = match cut {
            Some(i) => (key[..q.prefix.len() + i + q.delimiter.len()].to_vec(), true),
            None => (key.clone(), false),
        };
        if q.after.as_ref().is_none_or(|a| match item.1 {
            true => key > a && item.0 != *a,
            false => key > a,
        }) && items.last() != Some(&item)
        {
            items.push(item);
        }
    }
    let of = |kind| {
        let some = items.iter().filter(move |i| i.1 == kind);
        some.map(|i| i.0.clone()).collect::<Vec<_>>()
    };
    (of(false), of(true))
}

#[test]
fn listing_matches_a_simple_model() {
    let dir = tempfile::tempdir().unwrap();
    with_store(dir.path(), async |w| {
        // Two buckets made one after the other have neighbouring IDs.
        w.create_bucket("one", 1).await.unwrap();
        w.create_bucket("two", 1).await.unwrap();
        put(&w, "two", b"", b"other").await;
        put(&w, "two", b"a/other", b"other").await;
        let mut seed = 12345u32;
        let mut random = |n: u32| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12345);
            (seed >> 16) % n
        };
        let mut keys = BTreeMap::new();
        for _ in 0..400 {
            let len = random(7);
            let key: Vec<u8> = (0..len)
                .map(|_| b"ab//\xff\x00"[random(6) as usize])
                .collect();
            put(&w, "one", &key, b"x").await;
            keys.insert(key, 1);
        }
        put(&w, "one", &[0xff; 900], b"x").await;
        keys.insert(vec![0xff; 900], 1);

        let bucket = w.bucket("one").unwrap();
        for prefix in [&b""[..], b"a", b"a/", b"\xff", b"/", b"zz"] {
            for delimiter in [&b""[..], b"/", b"//", b"a"] {
                for after in [None, Some(&b""[..]), Some(b"a/"), Some(b"b"), Some(b"\xff")] {
                    for max_keys in [1, 3, 1000] {
                        let mut q = ListQuery {
                            prefix: prefix.to_vec(),
                            delimiter: delimiter.to_vec(),
                            after: after.map(<[u8]>::to_vec),
                            max_keys,
                        };
                        let expected = model_list(&keys, &q);
                        let (mut objects, mut prefixes) = (vec![], vec![]);
                        let what = format!("{q:?}");
                        loop {
                            let page = w.list(&bucket, q.clone()).await.unwrap();
                            assert!(page.objects.len() + page.prefixes.len() <= max_keys);
                            objects.extend(page.objects.into_iter().map(|o| o.0));
                            prefixes.extend(page.prefixes);
                            match page.next {
                                Some(next) => q.after = Some(next),
                                None => break,
                            }
                        }
                        assert_eq!((objects, prefixes), expected, "{what}");
                    }
                }
            }
        }
        let none = w.list(&bucket, ListQuery::default()).await.unwrap();
        assert_eq!(none, ListPage::default());
    });
}

/// Runs `f` on four workers at once, each on a thread of its own.
fn on_four_workers(store: &Arc<Store>, f: impl AsyncFn(Rc<StoreWorker>, usize) + Sync) {
    std::thread::scope(|s| {
        for i in 0..4 {
            let f = &f;
            s.spawn(move || afs_io::block_on(async { f(store.worker(i), i).await }));
        }
    });
}

#[test]
fn only_one_conditional_write_wins() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(Options {
        workers: 4,
        ..options(dir.path())
    })
    .unwrap();
    let wins = AtomicUsize::new(0);
    on_four_workers(&store, async |w, i| {
        let _ = w.create_bucket("b", 1).await;
        let tries = (0..25).map(|n| {
            let (w, wins) = (w.clone(), &wins);
            async move {
                // Some with blobs, which the losers must not leave behind.
                let data = content(if n % 5 == 0 { 140_000 } else { 100 }, i as u8);
                match put_if(&w, "b", b"k", &data, |old| old.is_none()).await {
                    Ok(_) => wins.fetch_add(1, Ordering::Relaxed),
                    Err(Error::ConditionFailed) => 0,
                    Err(e) => panic!("{e}"),
                };
            }
        });
        futures_util::future::join_all(tries).await;
        // Let deletions in the background finish.
        afs_io::sleep(std::time::Duration::from_millis(200)).await;
    });
    assert_eq!(wins.into_inner(), 1);
    assert!(blob_files(dir.path()) <= 1);
}

/// Streams must agree with the index on which write to a key came last.
#[test]
fn replay_agrees_with_racing_writes() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        workers: 4,
        ..options(dir.path())
    };
    let store = Store::open(options.clone()).unwrap();
    on_four_workers(&store, async |w, i| {
        let _ = w.create_bucket("b", 1).await;
        for n in 0..150u8 {
            // Clients that leave before their write is done.
            for _ in 0..3 {
                let (key, data) = ([n], format!("{i}-{n}"));
                let write = put_if(&w, "b", &key, data.as_bytes(), |_| true);
                let _ = afs_io::timeout_at(std::time::Instant::now(), write).await;
            }
            if n % 7 == i as u8 {
                delete(&w, "b", &[n]).await;
            }
            put(&w, "b", format!("own-{i}").as_bytes(), b"x").await;
        }
    });
    let all = |store: &Arc<Store>| {
        afs_io::block_on(async {
            let w = store.worker(0);
            let mut found = vec![];
            for n in 0..150 {
                found.push(get(&w, "b", &[n]).await);
            }
            found
        })
    };
    drop(store);
    let store = Store::open(options.clone()).unwrap();
    let before = all(&store);
    drop(store);
    Store::rebuild_index(options.clone()).unwrap();
    assert_eq!(all(&Store::open(options).unwrap()), before);
}

#[test]
fn bucket_with_objects_cannot_be_deleted() {
    let dir = tempfile::tempdir().unwrap();
    with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        put(&w, "b", b"k", b"x").await;
        assert!(matches!(
            w.delete_bucket("b").await,
            Err(Error::BucketNotEmpty)
        ));
        put(&w, "b", b"k", b"still writable").await;
        delete(&w, "b", b"k").await;
        let old = w.bucket("b").unwrap();
        w.delete_bucket("b").await.unwrap();
        assert!(matches!(
            w.delete_bucket("b").await,
            Err(Error::NoSuchBucket)
        ));
        // An upload that began before the deletion must not come back later.
        let up = w.upload(0).await.unwrap();
        let late = w.commit(&old, b"k", up, new_meta(0), |_| true).await;
        assert!(matches!(late, Err(Error::NoSuchBucket)));
        w.create_bucket("b", 2).await.unwrap();
        assert_eq!(get(&w, "b", b"k").await, None);
    });
}

#[test]
fn unused_blobs_are_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let orphan = with_store(dir.path(), async |w| {
        w.create_bucket("b", 1).await.unwrap();
        let mut up = w.upload(300_000).await.unwrap();
        up.write(vec![1; 1000]).await.unwrap();
        drop(up);
        assert_eq!(blob_files(dir.path()), 0);

        let old = content(300_000, 1);
        put(&w, "b", b"k", &old).await;
        let bucket = w.bucket("b").unwrap();
        let reader = w.get(&bucket, b"k").await.unwrap().unwrap();
        put(&w, "b", b"k", b"small").await;
        wait_for_blob_files(dir.path(), 0).await;
        assert_eq!(read(&reader).await, old);
        assert_eq!(get(&w, "b", b"k").await.unwrap(), b"small");

        put(&w, "b", b"big", &old).await;
        // As if a crash came between naming a blob and committing it.
        let id = blob::id(0, u64::from(u32::MAX));
        let orphan = blob::path(&dir.path().join("blob"), id);
        std::fs::create_dir_all(orphan.parent().unwrap()).unwrap();
        std::fs::write(&orphan, b"x").unwrap();
        orphan
    });
    with_store(dir.path(), async |w| {
        assert!(!orphan.exists());
        assert_eq!(get(&w, "b", b"big").await.unwrap(), content(300_000, 1));
    });
}
