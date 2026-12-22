use std::io;

use compio::driver::DriverType;
use compio::fs::File;
use compio::fs::pipe::{Receiver, Sender, anonymous, splice};
use compio::net::TcpStream;
use compio::runtime::Runtime;
use rustix::pipe::{fcntl_getpipe_size, fcntl_setpipe_size};

const SIZE: usize = 1 << 20;

/// Sends files to clients without copying them through our own memory: the
/// kernel moves the pages from the file into a pipe, and on to the socket.
pub struct FilePipe {
    rx: Receiver,
    tx: Sender,
    size: usize,
}

impl FilePipe {
    /// Returns `None` on epoll, which cannot wait for files.
    pub async fn new() -> io::Result<Option<FilePipe>> {
        if Runtime::with_current(|r| r.driver_type()) != DriverType::IoUring {
            return Ok(None);
        }
        let (rx, tx) = anonymous().await?;
        // Refused once we have many large pipes. A small one is slower, and
        // works as well.
        let _ = fcntl_setpipe_size(&tx, SIZE);
        let size = fcntl_getpipe_size(&tx)?;
        Ok(Some(FilePipe { rx, tx, size }))
    }

    /// Sends a piece of at most `max` bytes that begins at `at`, and returns
    /// its size. After an error the pipe may not be used again.
    pub async fn send(
        &mut self,
        file: &File,
        at: u64,
        max: u64,
        to: &TcpStream,
    ) -> io::Result<usize> {
        let max = usize::try_from(max).unwrap_or(usize::MAX).min(self.size);
        let n = splice(file, &self.tx, max).offset_in(at as i64).await?;
        let mut left = n;
        while left > 0 {
            match splice(&self.rx, to, left).await? {
                0 => return Err(io::ErrorKind::WriteZero.into()),
                sent => left -= sent,
            }
        }
        match n {
            0 => Err(io::ErrorKind::UnexpectedEof.into()),
            n => Ok(n),
        }
    }
}
