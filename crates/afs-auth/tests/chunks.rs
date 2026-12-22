//! The chunked upload example of the AWS SigV4 documentation. The trailer
//! signature comes from the Python code that reproduces the documented ones.

use afs_auth::{AuthContext, ChunkVerifier, Payload};
use afs_hash::{sha256, unhex};

const SEED: &str = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9";
const KEY: &str = "dbb893acc010964918f1fd433add87c70e8b0db6be30c1fbeafefa5ec6ba8378";
const CHUNKS: [(usize, &str); 3] = [
    (
        65536,
        "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648",
    ),
    (
        1024,
        "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497",
    ),
    (
        0,
        "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9",
    ),
];
const TRAILER: &str = "838d1eeafd0ec086f3e98ef47cfb73e3cf6fea3c489e22a61089fa643e8b4b61";

fn hash(s: &str) -> [u8; 32] {
    unhex(s.as_bytes()).unwrap()
}

fn verifier() -> ChunkVerifier {
    ChunkVerifier::new(&AuthContext {
        payload: Payload::StreamingSigned,
        signature: hash(SEED),
        signing_key: hash(KEY),
        amz_date: "20130524T000000Z".into(),
        scope: "20130524/us-east-1/s3/aws4_request".into(),
    })
}

fn body(len: usize) -> [u8; 32] {
    sha256(&vec![b'a'; len])
}

#[test]
fn aws_example() {
    let mut v = verifier();
    for (len, sig) in CHUNKS {
        assert!(v.chunk(&body(len), &hash(sig)), "{len}");
    }
    assert!(v.trailer(b"x-amz-checksum-crc32c:sOO8/Q==\n", &hash(TRAILER)));
}

#[test]
fn refuses_changes_and_reordering() {
    assert!(!verifier().chunk(&body(65535), &hash(CHUNKS[0].1)));
    assert!(!verifier().chunk(&body(1024), &hash(CHUNKS[1].1)));
    let mut wrong = hash(CHUNKS[0].1);
    wrong[31] ^= 1;
    assert!(!verifier().chunk(&body(65536), &wrong));
    let mut v = verifier();
    assert!(v.chunk(&body(65536), &hash(CHUNKS[0].1)));
    assert!(!v.trailer(b"x-amz-checksum-crc32c:sOO8/Q==\n", &hash(TRAILER)));
}
