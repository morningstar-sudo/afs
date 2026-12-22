use crc_fast::{CrcAlgorithm, Digest as CrcDigest};
use sha2::Digest;

macro_rules! digest {
    ($(#[$doc:meta])* $name:ident, $inner:ty, $len:literal) => {
        $(#[$doc])*
        #[derive(Clone, Default)]
        pub struct $name($inner);

        impl $name {
            pub fn new() -> Self {
                Self::default()
            }

            pub fn update(&mut self, data: &[u8]) {
                self.0.update(data);
            }

            pub fn finish(self) -> [u8; $len] {
                self.0.finalize().into()
            }
        }
    };
}

digest!(Sha256, sha2::Sha256, 32);
digest!(
    /// For S3 checksums only.
    Sha1,
    sha1::Sha1,
    20
);
digest!(
    /// For ETags and `Content-MD5` only.
    Md5,
    md5::Md5,
    16
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrcKind {
    Crc32,
    Crc32c,
    Crc64Nvme,
}

pub struct Crc {
    digest: CrcDigest,
    len: usize,
}

impl Crc {
    pub fn new(kind: CrcKind) -> Self {
        let (algorithm, len) = match kind {
            CrcKind::Crc32 => (CrcAlgorithm::Crc32IsoHdlc, 4),
            CrcKind::Crc32c => (CrcAlgorithm::Crc32Iscsi, 4),
            CrcKind::Crc64Nvme => (CrcAlgorithm::Crc64Nvme, 8),
        };
        Crc {
            digest: CrcDigest::new(algorithm),
            len,
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        self.digest.update(data);
    }

    /// Big-endian, the order S3 encodes checksums in.
    pub fn finish(self) -> Vec<u8> {
        self.digest.finalize().to_be_bytes()[8 - self.len..].to_vec()
    }
}

/// CRC-32C of one buffer.
pub fn crc32c(data: &[u8]) -> u32 {
    crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, data) as u32
}
