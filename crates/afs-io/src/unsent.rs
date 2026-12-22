use std::ffi::c_int;
use std::io;
use std::os::fd::AsFd;

use rustix::ioctl::{Getter, ioctl};

/// `SIOCOUTQ`
const OUTPUT_QUEUE: rustix::ioctl::Opcode = 0x5411;

#[allow(unsafe_code)] // rustix has no safe call for this
/// How many bytes the kernel still holds for the other side of a TCP
/// connection, sent or not, as long as they are not acknowledged.
pub fn unsent_bytes(socket: impl AsFd) -> io::Result<usize> {
    // SAFETY: this request writes one `int` and does nothing else.
    let bytes: c_int = unsafe { ioctl(socket, Getter::<OUTPUT_QUEUE, c_int>::new())? };
    Ok(bytes.max(0) as usize)
}
