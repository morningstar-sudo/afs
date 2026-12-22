//! Percent encoding: everything survives a round trip.
#![no_main]

use afs_http::{percent_decode, query_pairs, uri_encode};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    for keep_slash in [false, true] {
        let mut encoded = String::new();
        uri_encode(data, keep_slash, &mut encoded);
        assert!(encoded.is_ascii());
        assert_eq!(percent_decode(&encoded).as_deref(), Some(data));
    }
    if let Ok(text) = str::from_utf8(data) {
        let _ = percent_decode(text);
        for (name, value) in query_pairs(text) {
            assert!(name.len() + value.len() <= text.len());
        }
    }
});
