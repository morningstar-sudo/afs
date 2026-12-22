use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::tests::*;
use crate::*;

fn segments(options: &Options) -> Vec<u32> {
    segment::list(&options.dir.join("log")).unwrap()
}

/// Waits until the log takes no more than twice what is in use, and a bit.
async fn wait_until_clean(options: &Options, live: u64) {
    let most = 2 * live / u64::from(options.segment_size) + 5;
    for _ in 0..1000 {
        if segments(options).len() as u64 <= most {
            return;
        }
        afs_io::sleep(Duration::from_millis(10)).await;
    }
    panic!("{} segments, not {most}", segments(options).len());
}

fn cleaning(dir: &std::path::Path) -> Options {
    Options {
        workers: 4,
        clean: true,
        ..options(dir)
    }
}

#[test]
fn space_of_old_records_is_used_again() {
    let dir = tempfile::tempdir().unwrap();
    let options = cleaning(dir.path());
    let mut store = Store::open(options.clone()).unwrap();
    let done = AtomicBool::new(false);
    on_four_workers(&store, async |w, i| {
        let _ = w.create_bucket("b", 1).await;
        if i == 3 {
            // Reads what is being moved all the time.
            let begin = std::time::Instant::now();
            while !done.load(Ordering::Relaxed) {
                assert!(begin.elapsed() < Duration::from_secs(60));
                for n in 0..3u8 {
                    if let Some(data) = get(&w, "b", &[n, 0]).await {
                        assert_eq!(data, content(100_000, n));
                    }
                }
                afs_io::sleep(Duration::from_millis(1)).await;
            }
            return;
        }
        let i = i as u8;
        // Written once: these must move out of the oldest segment every time.
        for n in 0..10 {
            put(&w, "b", &[i, n], &content(100_000, i ^ n)).await;
        }
        // And never seen again.
        for n in 0..50 {
            put(&w, "b", &[i, n, 1], &content(3000, n)).await;
            delete(&w, "b", &[i, n, 1]).await;
        }
        let (mut small, mut random) = (HashMap::new(), u64::from(i));
        for round in 0..200 {
            put(&w, "b", &[i, 100], &content(100_000, round)).await;
            // Now and then, one of these is being moved at the same time.
            let writes = (0..20).map(|n| {
                random = random.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
                let key = [i, 200, n, (random >> 60) as u8];
                let old = small.insert(key, round);
                let w = &w;
                async move {
                    let old = old.map(|seed| content(500, seed));
                    assert!(get(w, "b", &key).await == old, "an old write came back");
                    put(w, "b", &key, &content(500, round)).await;
                }
            });
            futures_util::future::join_all(writes).await;
            if round == 50 {
                w.close_for_test();
            }
        }
        if i == 0 {
            wait_until_clean(&options, 3_500_000).await;
            done.store(true, Ordering::Relaxed);
        }
    });
    assert!(segments(&options)[0] > 20, "{:?}", segments(&options));
    // What a power failure would leave: the index is not written out.
    store.stop_cleaning();
    let crashed = tempfile::tempdir().unwrap();
    let copied = std::process::Command::new("cp")
        .arg("-r")
        .arg(dir.path().join("."))
        .arg(crashed.path())
        .status();
    assert!(copied.unwrap().success());
    check_rebuild(&Options {
        dir: crashed.path().into(),
        ..options.clone()
    });
    drop(store);
    check_rebuild(&options);
    with_store(dir.path(), async |w| {
        for i in 0..3u8 {
            for n in 0..10 {
                let found = get(&w, "b", &[i, n]).await;
                assert!(found == Some(content(100_000, i ^ n)), "{i} {n}");
            }
            for n in 0..50 {
                assert!(get(&w, "b", &[i, n, 1]).await.is_none());
            }
            assert!(get(&w, "b", &[i, 100]).await == Some(content(100_000, 199)));
        }
    });
}

#[test]
fn buckets_uploads_and_blobs_outlive_their_first_records() {
    let dir = tempfile::tempdir().unwrap();
    let options = cleaning(dir.path());
    let big = content(300_000, 5);
    let store = Store::open(options.clone()).unwrap();
    let id = afs_io::block_on(async {
        let w = store.worker(0);
        for name in ["b", "empty", "gone"] {
            w.create_bucket(name, 77).await.unwrap();
        }
        w.delete_bucket("gone").await.unwrap();
        let bucket = w.bucket("b").unwrap();
        put(&w, "b", b"big", &big).await;
        let meta = UploadMeta {
            created_ms: 3,
            headers: vec![],
            checksum: None,
        };
        let id = w.create_upload(&bucket, b"up", meta.clone()).await.unwrap();
        let aborted = w.create_upload(&bucket, b"no", meta).await.unwrap();
        for (id, key) in [(id, b"up"), (aborted, b"no")] {
            let mut content = w.upload_part(4).await.unwrap();
            content.write(b"part".to_vec()).await.unwrap();
            let new = NewPart {
                modified_ms: 1,
                etag: new_meta(1).etag,
                checksum: None,
            };
            w.commit_part(&bucket, key, id, 3, content, new)
                .await
                .unwrap();
        }
        w.abort_upload(&bucket, b"no", aborted).await.unwrap();
        for round in 0..150 {
            put(&w, "b", b"filler", &content(100_000, round)).await;
        }
        wait_until_clean(&options, 100_000).await;
        id
    });
    assert!(segments(&options)[0] > 0);
    drop(store);
    check_rebuild(&options);
    with_store(dir.path(), async |w| {
        let names: Vec<_> = w.buckets().iter().map(|b| b.name.clone()).collect();
        assert_eq!(names, ["b", "empty"]);
        assert_eq!(w.bucket("empty").unwrap().created_ms, 77);
        assert_eq!(get(&w, "b", b"big").await.unwrap(), big);
        let bucket = w.bucket("b").unwrap();
        assert_eq!(
            w.find_upload(&bucket, b"up", id).await.unwrap().created_ms,
            3
        );
        let parts = w.parts(id).await.unwrap();
        assert_eq!((parts.len(), parts[0].0, parts[0].1.size), (1, 3, 4));
        assert_eq!(
            w.list_uploads(
                &bucket,
                ListQuery {
                    max_keys: 10,
                    ..ListQuery::default()
                }
            )
            .await
            .unwrap()
            .objects
            .len(),
            1
        );
    });
}

#[test]
fn a_damaged_segment_is_not_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        clean: false,
        ..cleaning(dir.path())
    };
    let store = Store::open(options.clone()).unwrap();
    afs_io::block_on(async {
        let w = store.worker(0);
        w.create_bucket("b", 1).await.unwrap();
        put(&w, "b", b"k", &content(5000, 1)).await;
        for round in 0..100 {
            put(&w, "b", b"filler", &content(100_000, round)).await;
        }
    });
    store.close().unwrap();
    drop(store);
    let path = segment::path(&dir.path().join("log"), 0);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[3000] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let store = Store::open(Options {
        clean: true,
        ..options.clone()
    })
    .unwrap();
    std::thread::sleep(Duration::from_millis(1500));
    drop(store);
    assert_eq!(segments(&options)[0], 0);
}

#[test]
fn cleaning_goes_on_after_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        clean: false,
        ..cleaning(dir.path())
    };
    let store = Store::open(options.clone()).unwrap();
    afs_io::block_on(async {
        let w = store.worker(0);
        w.create_bucket("b", 1).await.unwrap();
        for round in 0..100 {
            put(&w, "b", b"filler", &content(100_000, round)).await;
        }
    });
    store.close().unwrap();
    drop(store);
    let options = Options {
        clean: true,
        ..options
    };
    let store = Store::open(options.clone()).unwrap();
    let path = segment::path(&dir.path().join("log"), 0);
    let away = dir.path().join("away");
    // Before the first round of cleaning.
    std::fs::rename(&path, &away).unwrap();
    std::thread::sleep(Duration::from_millis(1500));
    std::fs::rename(&away, &path).unwrap();
    afs_io::block_on(wait_until_clean(&options, 100_000));
    drop(store);
}
