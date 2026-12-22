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

impl CrcKind {
    /// The algorithm, and the size of its results.
    fn parameters(self) -> (CrcAlgorithm, usize) {
        match self {
            CrcKind::Crc32 => (CrcAlgorithm::Crc32IsoHdlc, 4),
            CrcKind::Crc32c => (CrcAlgorithm::Crc32Iscsi, 4),
            CrcKind::Crc64Nvme => (CrcAlgorithm::Crc64Nvme, 8),
        }
    }
}

/// The CRC of two pieces of data in a row, from the CRC of each and the length
/// of the second. `None` if one of them has the wrong size.
pub fn crc_combine(kind: CrcKind, first: &[u8], second: &[u8], second_len: u64) -> Option<Vec<u8>> {
    let (algorithm, len) = kind.parameters();
    let number = |crc: &[u8]| {
        let mut bytes = [0; 8];
        bytes[8 - len..].copy_from_slice(crc);
        u64::from_be_bytes(bytes)
    };
    if first.len() != len || second.len() != len {
        return None;
    }
    let (first, second) = (number(first), number(second));
    let whole = crc_fast::checksum_combine(algorithm, first, second, second_len);
    Some(whole.to_be_bytes()[8 - len..].to_vec())
}

pub struct Crc {
    digest: CrcDigest,
    len: usize,
}

impl Crc {
    pub fn new(kind: CrcKind) -> Self {
        let (algorithm, len) = kind.parameters();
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combined_crcs() {
        let data: Vec<u8> = (0..1000u32).map(|i| (i * i) as u8).collect();
        for kind in [CrcKind::Crc32, CrcKind::Crc32c, CrcKind::Crc64Nvme] {
            let crc = |data: &[u8]| {
                let mut crc = Crc::new(kind);
                crc.update(data);
                crc.finish()
            };
            for at in [0, 1, 500, 1000] {
                let (a, b) = data.split_at(at);
                let whole = crc_combine(kind, &crc(a), &crc(b), b.len() as u64);
                assert_eq!(whole, Some(crc(&data)), "{kind:?} at {at}");
            }
            assert_eq!(crc_combine(kind, &[0; 3], &crc(&data), 1000), None);
        }
    }
}
