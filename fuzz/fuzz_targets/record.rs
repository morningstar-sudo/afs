//! Log records and index entries.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| afs_store::fuzz::record(data));
