pub(crate) const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
const OWNER: &str = "afs";

pub(crate) fn element(out: &mut String, name: &str, text: &str) {
    out.push('<');
    out.push_str(name);
    out.push('>');
    for c in text.chars() {
        match c {
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            _ => out.push(c),
        }
    }
    out.push_str("</");
    out.push_str(name);
    out.push('>');
}

/// There is no storage yet, so there are never any buckets.
pub(crate) fn list_buckets() -> Vec<u8> {
    let mut out = String::from(DECLARATION);
    out.push_str(
        "<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner>",
    );
    element(&mut out, "ID", OWNER);
    element(&mut out, "DisplayName", OWNER);
    out.push_str("</Owner><Buckets></Buckets></ListAllMyBucketsResult>");
    out.into_bytes()
}
