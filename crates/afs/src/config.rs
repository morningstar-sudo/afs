//! Server configuration, read from `AFS_*` environment variables.

use std::fmt;
use std::net::SocketAddr;

use afs_io::IoMode;
use afs_s3::ETagMode;
use std::path::PathBuf;

pub struct Config {
    pub access_key: String,
    pub secret_key: String,
    pub addr: SocketAddr,
    pub region: String,
    pub workers: usize,
    pub io: IoMode,
    pub data: PathBuf,
    /// Bytes of memory for the cache of the index.
    pub meta_cache: usize,
    /// Bytes in each file of the log.
    pub segment_size: u32,
    /// Wait for the disk before a write counts as done.
    pub sync: bool,
    pub etag: ETagMode,
    pub domain: Option<String>,
}

/// Leaves the secret out, so that logging a config can never leak it.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("access_key", &self.access_key)
            .field("secret_key", &"<hidden>")
            .field("addr", &self.addr)
            .field("region", &self.region)
            .field("workers", &self.workers)
            .field("io", &self.io)
            .field("data", &self.data)
            .field("meta_cache", &self.meta_cache)
            .field("segment_size", &self.segment_size)
            .field("sync", &self.sync)
            .field("etag", &self.etag)
            .field("domain", &self.domain)
            .finish()
    }
}

#[derive(Debug)]
pub struct ConfigError {
    pub var: &'static str,
    pub reason: String,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.var, self.reason)
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> {
        let required = |var| {
            get(var).filter(|v| !v.is_empty()).ok_or(ConfigError {
                var,
                reason: "must be set and not empty".into(),
            })
        };
        // An empty value means "use the default", as compose files often pass one.
        let optional = |var: &str| get(var).filter(|v| !v.is_empty());

        Ok(Config {
            access_key: required("AFS_ACCESS_KEY")?,
            secret_key: required("AFS_SECRET_KEY")?,
            addr: parse_addr(optional("AFS_ADDR"))?,
            region: optional("AFS_REGION").unwrap_or_else(|| "us-east-1".into()),
            workers: match optional("AFS_WORKERS") {
                None => std::thread::available_parallelism().map_or(1, |n| n.get()),
                Some(v) => match v.parse() {
                    Ok(n @ 1..=1024) => n,
                    _ => return Err(invalid("AFS_WORKERS", &v, "a number from 1 to 1024")),
                },
            },
            io: match optional("AFS_IO").as_deref() {
                None | Some("auto") => IoMode::Auto,
                Some("uring") => IoMode::Uring,
                Some("epoll") => IoMode::Epoll,
                Some(v) => return Err(invalid("AFS_IO", v, "auto, uring or epoll")),
            },
            data: optional("AFS_DATA")
                .unwrap_or_else(|| "/data".into())
                .into(),
            meta_cache: match optional("AFS_META_CACHE") {
                None => 512 << 20,
                Some(v) => parse_size(&v)
                    .ok_or_else(|| invalid("AFS_META_CACHE", &v, "a size like 512MiB or 2GiB"))?,
            },
            segment_size: match optional("AFS_SEGMENT_SIZE") {
                None => 256 << 20,
                Some(v) => parse_size(&v)
                    .filter(|n| (1 << 20..=1 << 30).contains(n))
                    .and_then(|n| n.try_into().ok())
                    .ok_or_else(|| invalid("AFS_SEGMENT_SIZE", &v, "a size from 1MiB to 1GiB"))?,
            },
            sync: match optional("AFS_SYNC").as_deref() {
                None | Some("always") => true,
                Some("none") => false,
                Some(v) => return Err(invalid("AFS_SYNC", v, "always or none")),
            },
            etag: match optional("AFS_ETAG").as_deref() {
                None | Some("md5") => ETagMode::Md5,
                Some("fast") => ETagMode::Fast,
                Some(v) => return Err(invalid("AFS_ETAG", v, "md5 or fast")),
            },
            domain: optional("AFS_DOMAIN").map(|d| d.to_ascii_lowercase()),
        })
    }
}

pub fn parse_addr(value: Option<String>) -> Result<SocketAddr, ConfigError> {
    let v = value.unwrap_or_else(|| "0.0.0.0:9000".into());
    v.parse()
        .map_err(|_| invalid("AFS_ADDR", &v, "an address like 0.0.0.0:9000"))
}

fn parse_size(value: &str) -> Option<usize> {
    let digits = value.trim_end_matches(|c: char| !c.is_ascii_digit());
    let unit = match value[digits.len()..].trim() {
        "" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        _ => return None,
    };
    digits.parse::<usize>().ok()?.checked_mul(unit)
}

fn invalid(var: &'static str, value: &str, want: &str) -> ConfigError {
    ConfigError {
        var,
        reason: format!("{value:?} is not valid, expected {want}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const KEYS: [(&str, &str); 2] = [
        ("AFS_ACCESS_KEY", "afsadmin"),
        ("AFS_SECRET_KEY", "afssecret123"),
    ];

    fn cfg(vars: &[(&str, &str)]) -> Result<Config, ConfigError> {
        let m: HashMap<_, _> = vars.iter().copied().collect();
        Config::from_lookup(|k| m.get(k).map(|v| v.to_string()))
    }

    #[test]
    fn defaults() {
        let c = cfg(&KEYS).unwrap();
        assert_eq!(c.addr, "0.0.0.0:9000".parse().unwrap());
        assert_eq!(c.region, "us-east-1");
        assert_eq!(
            c.workers,
            std::thread::available_parallelism().unwrap().get()
        );
        assert!(matches!(c.io, IoMode::Auto));
        assert_eq!(c.data, PathBuf::from("/data"));
        assert_eq!(c.meta_cache, 512 << 20);
        assert_eq!(c.segment_size, 256 << 20);
        assert!(c.sync && c.etag == ETagMode::Md5 && c.domain.is_none());
    }

    #[test]
    fn sizes() {
        for (text, size) in [("4096", 4096), ("3KiB", 3072), ("2 GiB", 2 << 30)] {
            let c = cfg(&[KEYS[0], KEYS[1], ("AFS_META_CACHE", text)]).unwrap();
            assert_eq!(c.meta_cache, size);
        }
    }

    #[test]
    fn missing_or_empty_keys_are_errors() {
        assert_eq!(cfg(&KEYS[..1]).unwrap_err().var, "AFS_SECRET_KEY");
        assert_eq!(
            cfg(&[("AFS_ACCESS_KEY", ""), KEYS[1]]).unwrap_err().var,
            "AFS_ACCESS_KEY"
        );
    }

    #[test]
    fn bad_values_name_the_variable() {
        for (k, v) in [
            ("AFS_ADDR", "nope"),
            ("AFS_WORKERS", "0"),
            ("AFS_WORKERS", "x"),
            ("AFS_IO", "kqueue"),
            ("AFS_META_CACHE", "12 parsecs"),
            ("AFS_META_CACHE", "MiB"),
            ("AFS_SEGMENT_SIZE", "1000KiB"),
            ("AFS_SEGMENT_SIZE", "2GiB"),
            ("AFS_SYNC", "maybe"),
            ("AFS_ETAG", "sha1"),
        ] {
            assert_eq!(cfg(&[KEYS[0], KEYS[1], (k, v)]).unwrap_err().var, k);
        }
    }

    #[test]
    fn debug_output_hides_secret() {
        assert!(!format!("{:?}", cfg(&KEYS).unwrap()).contains("afssecret123"));
    }
}
