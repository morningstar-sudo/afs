//! Entry points for the fuzz targets.

use afs_http::Head;

use crate::request::Request;
use crate::xml::{self, Xml};
use crate::{bucket, conditions, multipart};

/// Takes a request apart, and looks at which part of an object it wants.
pub fn request(head: &Head<'_>) {
    let _ = Request::new(head, Some("example.com"), 0);
    let Ok(req) = Request::new(head, None, 0) else {
        return;
    };
    for size in [0, 1, 1000, u64::MAX] {
        let meta = afs_store::fuzz::object(size);
        if let Ok(Some((start, len))) = conditions::range(&req, &meta) {
            assert!(start.checked_add(len).is_some_and(|end| end <= size));
        }
        let _ = conditions::check_read(&req, &meta);
    }
}

/// Reads documents that clients send, and one of ours with this text in it.
pub fn xml(data: &[u8]) {
    let _ = bucket::parse_delete(data);
    let _ = multipart::parse_complete(data);
    let Ok(text) = str::from_utf8(data) else {
        return;
    };
    // Readers refuse these, however they are written.
    let text = text.replace(['\0', '\u{fffe}', '\u{ffff}'], "");
    let mut ours = Xml::new("Root");
    ours.element("Text", &text);
    let mut found = None;
    xml::read(ours.finish().as_bytes(), "Root", |path, text| {
        assert_eq!(path, ["Text"]);
        found = Some(text);
        Some(())
    })
    .expect("we wrote it");
    assert_eq!(found, Some(text));
}
