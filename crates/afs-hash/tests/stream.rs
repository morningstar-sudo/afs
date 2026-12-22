use afs_hash::{Crc, CrcKind, Md5, Sha1, Sha256};

fn hex(b: &[u8]) -> String {
    b.iter().map(|b| format!("{b:02x}")).collect()
}

fn crc(kind: CrcKind, parts: &[&[u8]]) -> String {
    let mut c = Crc::new(kind);
    parts.iter().for_each(|p| c.update(p));
    hex(&c.finish())
}

#[test]
fn crc_check_values() {
    for (kind, want) in [
        (CrcKind::Crc32, "cbf43926"),
        (CrcKind::Crc32c, "e3069283"),
        (CrcKind::Crc64Nvme, "ae8b14860a799888"),
    ] {
        assert_eq!(crc(kind, &[b"123456789"]), want);
        for i in 0..9 {
            let (a, b) = b"123456789".split_at(i);
            assert_eq!(crc(kind, &[a, b]), want);
        }
    }
    assert_eq!(afs_hash::crc32c(b"123456789"), 0xe3069283);
}

#[test]
fn digests_do_not_depend_on_splits() {
    for i in 0..=3 {
        let (a, b) = b"abc".split_at(i);
        let (mut md5, mut sha1, mut sha256) = (Md5::new(), Sha1::new(), Sha256::new());
        for part in [a, b] {
            md5.update(part);
            sha1.update(part);
            sha256.update(part);
        }
        assert_eq!(hex(&md5.finish()), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            hex(&sha1.finish()),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(sha256.finish(), afs_hash::sha256(b"abc"));
    }
}
