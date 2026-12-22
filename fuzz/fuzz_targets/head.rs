//! Request heads: a head ends at the same place no matter what follows, and is
//! not taken for complete before. The signature check gets each one, too.
#![no_main]

use std::sync::LazyLock;

use afs_auth::Verifier;
use afs_http::parse_head;
use libfuzzer_sys::fuzz_target;

static VERIFIER: LazyLock<Verifier> =
    LazyLock::new(|| Verifier::new("key".into(), "secret".into(), "us-east-1".into()));

fuzz_target!(|data: &[u8]| {
    let Ok(Some((head, len))) = parse_head(data) else {
        return;
    };
    assert!(len <= data.len());
    let (again, same_len) = parse_head(&data[..len]).unwrap().unwrap();
    assert_eq!(len, same_len);
    assert!(again.headers().eq(head.headers()));
    assert!(!matches!(parse_head(&data[..len - 1]), Ok(Some(_))));
    let _ = VERIFIER.verify(&head, 1_700_000_000);
    afs_s3::fuzz::request(&head);
});
