use std::fmt::Write;

use afs_store::Checksum;
use quick_xml::events::Event;

use crate::checksum;

pub(crate) const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
const NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
const OWNER: &str = "afs";
/// Nothing that we read is nested deeper.
const MAX_DEPTH: usize = 8;

/// A document in the S3 namespace, written front to back.
pub(crate) struct Xml {
    out: String,
    root: &'static str,
}

impl Xml {
    pub fn new(root: &'static str) -> Self {
        let mut out = String::with_capacity(512);
        out.extend([DECLARATION, "<", root, " xmlns=\"", NAMESPACE, "\">"]);
        Xml { out, root }
    }

    pub fn finish(mut self) -> String {
        self.close(self.root);
        self.out
    }

    pub fn open(&mut self, name: &str) {
        self.out.extend(["<", name, ">"]);
    }

    pub fn close(&mut self, name: &str) {
        self.out.extend(["</", name, ">"]);
    }

    pub fn text(&mut self, text: &str) {
        escape(&mut self.out, text);
    }

    pub fn element(&mut self, name: &str, text: &str) {
        element(&mut self.out, name, text);
    }

    /// The value goes with parts and objects, its type only with objects.
    pub fn checksum(&mut self, checksum: Option<&Checksum>, with_type: bool) {
        let Some(c) = checksum else {
            return;
        };
        let name = format!("Checksum{}", checksum::name(c.algorithm));
        self.element(&name, &checksum::to_text(c));
        if with_type {
            self.element("ChecksumType", checksum::type_name(c));
        }
    }

    pub fn owner(&mut self, name: &str) {
        self.open(name);
        self.element("ID", OWNER);
        self.element("DisplayName", OWNER);
        self.close(name);
    }

    /// A time like `2013-05-24T00:00:00.000Z`.
    pub fn time(&mut self, name: &str, ms: u64) {
        self.open(name);
        let (days, ms) = (ms / 86_400_000, ms % 86_400_000);
        let (year, month, day) = civil(days);
        let (h, m, s) = (ms / 3_600_000, ms / 60_000 % 60, ms / 1000 % 60);
        let ms = ms % 1000;
        // Writing to a String cannot fail.
        let _ = write!(
            self.out,
            "{year:04}-{month:02}-{day:02}T{h:02}:{m:02}:{s:02}.{ms:03}Z"
        );
        self.close(name);
    }
}

pub(crate) fn element(out: &mut String, name: &str, text: &str) {
    out.extend(["<", name, ">"]);
    escape(out, text);
    out.extend(["</", name, ">"]);
}

fn escape(out: &mut String, text: &str) {
    for c in text.chars() {
        match c {
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '&' => out.push_str("&amp;"),
            // Parsers turn a bare one into a line feed. The others are not
            // allowed in XML 1.0 at all, but S3 writes them like this too.
            '\0'..='\x08' | '\x0b'..='\x1f' | '\u{fffe}' | '\u{ffff}' => {
                let _ = write!(out, "&#x{:X};", u32::from(c));
            }
            _ => out.push(c),
        }
    }
}

/// Reads a document whose root has the given name. `each` gets every element at
/// its end: the names from below the root down to it, and the text in it. The
/// result is `None` if the document is damaged, or if `each` says so.
pub(crate) fn read(
    xml: &[u8],
    root: &str,
    mut each: impl FnMut(&[&str], String) -> Option<()>,
) -> Option<()> {
    let mut reader = quick_xml::Reader::from_str(str::from_utf8(xml).ok()?);
    let mut path: Vec<String> = Vec::new();
    let mut text = String::new();
    let mut done = false;
    loop {
        match reader.read_event().ok()? {
            Event::Start(tag) => {
                path.push(tag.local_name().as_ref().to_owned());
                text.clear();
                if done || (path.len() == 1 && path[0] != root) || path.len() > MAX_DEPTH {
                    return None;
                }
            }
            Event::Empty(tag) => {
                let name = tag.local_name();
                let mut names: Vec<&str> = path.iter().map(String::as_str).collect();
                names.push(name.as_ref());
                if names.len() == 1 {
                    return None;
                }
                each(&names[1..], String::new())?;
                text.clear();
            }
            Event::Text(t) => text.push_str(&t),
            Event::CData(t) => text.push_str(&t),
            Event::GeneralRef(r) => match r.resolve_char_ref().ok()? {
                Some(c) => text.push(c),
                None => text.push_str(quick_xml::escape::resolve_predefined_entity(&r)?),
            },
            Event::End(_) => {
                let names: Vec<&str> = path.iter().map(String::as_str).collect();
                match &names[..] {
                    [_] => done = true,
                    [_, names @ ..] => each(names, std::mem::take(&mut text))?,
                    [] => return None,
                }
                path.pop();
                text.clear();
            }
            Event::Eof => break,
            Event::DocType(_) => return None,
            _ => {}
        }
    }
    (done && path.is_empty()).then_some(())
}

/// Year, month and day of a day counted from 1970-01-01. This is
/// `civil_from_days` from Howard Hinnant's date algorithms.
fn civil(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + u64::from(month <= 2), month, day)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times() {
        for (ms, want) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (951_782_400_000, "2000-02-29T00:00:00.000Z"),
            (1_369_353_600_123, "2013-05-24T00:00:00.123Z"),
            (4_107_542_399_999, "2100-02-28T23:59:59.999Z"),
            (4_107_542_400_000, "2100-03-01T00:00:00.000Z"),
        ] {
            let mut xml = Xml::new("R");
            xml.time("T", ms);
            assert!(xml.finish().contains(&format!("<T>{want}</T>")), "{want}");
        }
    }

    #[test]
    fn escaping() {
        let mut out = String::new();
        element(&mut out, "K", "a<&>\r\u{1}é");
        assert_eq!(out, "<K>a&lt;&amp;&gt;&#xD;&#x1;é</K>");
    }
}
