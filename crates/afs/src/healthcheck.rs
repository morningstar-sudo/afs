//! `afs healthcheck`, for images that have no shell or curl.

use std::error::Error;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::time::Duration;

use crate::config::parse_addr;

const TIMEOUT: Duration = Duration::from_secs(2);

/// Succeeds when the server refuses an anonymous request the way it should.
pub fn run(get: impl Fn(&str) -> Option<String>) -> Result<(), Box<dyn Error>> {
    let addr = loopback(parse_addr(get("AFS_ADDR").filter(|v| !v.is_empty()))?);
    let mut stream = TcpStream::connect_timeout(&addr, TIMEOUT)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    stream.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut status = [0; 12];
    stream.read_exact(&mut status)?;
    if status != *b"HTTP/1.1 403" {
        return Err(format!("unexpected answer {:?}", String::from_utf8_lossy(&status)).into());
    }
    Ok(())
}

/// A server listening on every address is reached through loopback.
fn loopback(mut addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        addr.set_ip(match addr.ip() {
            IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
            IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
        });
    }
    addr
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    fn check_against(answer: &'static [u8]) -> Result<(), Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        // The unspecified address must be turned into loopback.
        let addr = format!("0.0.0.0:{}", listener.local_addr().unwrap().port());
        let server = std::thread::spawn(move || {
            let (mut c, _) = listener.accept().unwrap();
            let _ = c.read(&mut [0; 1024]);
            c.write_all(answer).unwrap();
        });
        let result = run(|_| Some(addr.clone()));
        server.join().unwrap();
        result
    }

    #[test]
    fn judges_the_answer() {
        assert!(check_against(b"HTTP/1.1 403 Forbidden\r\n\r\n").is_ok());
        assert!(check_against(b"HTTP/1.1 503 Service Unavailable\r\n\r\n").is_err());
        assert!(check_against(b"").is_err());
    }

    #[test]
    fn fails_when_nothing_listens() {
        assert!(run(|_| Some("127.0.0.1:1".into())).is_err());
    }
}
