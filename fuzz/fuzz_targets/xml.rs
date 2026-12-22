//! XML of clients, and that ours can be read back.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| afs_s3::fuzz::xml(data));
