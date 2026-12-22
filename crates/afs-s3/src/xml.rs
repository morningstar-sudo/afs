use std::fmt::Write;

pub(crate) const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
const NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
const OWNER: &str = "afs";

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
