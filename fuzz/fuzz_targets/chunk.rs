//! Chunked bodies: what they mean does not depend on how they arrive.
#![no_main]

use afs_http::{ChunkDecoder, ChunkEvent};
use libfuzzer_sys::fuzz_target;

#[derive(Debug, Default, PartialEq)]
struct Found {
    data: Vec<u8>,
    others: Vec<String>,
    failed: bool,
}

/// Decodes input that arrives in pieces of `size` bytes.
fn decode(input: &[u8], size: usize) -> Found {
    let mut decoder = ChunkDecoder::new();
    let mut found = Found::default();
    let (mut at, mut arrived) = (0, 0);
    loop {
        let Ok((used, event)) = decoder.step(&input[at..arrived]) else {
            found.failed = true;
            return found;
        };
        at += used;
        assert!(at <= arrived);
        match event {
            ChunkEvent::NeedMore if arrived == input.len() => return found,
            ChunkEvent::NeedMore => arrived = input.len().min(arrived + size),
            ChunkEvent::Data(data) => {
                assert!(!data.is_empty());
                found.data.extend_from_slice(data);
            }
            ChunkEvent::End { .. } => {
                found.others.push(format!("{event:?} at {at}"));
                return found;
            }
            ChunkEvent::Chunk { .. } => found.others.push(format!("{event:?} at {at}")),
        }
    }
}

fuzz_target!(|data: &[u8]| {
    let Some((size, input)) = data.split_first() else {
        return;
    };
    let whole = decode(input, input.len().max(1));
    assert_eq!(whole, decode(input, 1));
    assert_eq!(whole, decode(input, usize::from(*size).max(1)));
});
