//! HTTP/1.1 parsing and writing. Works on bytes only and does no I/O.
#![forbid(unsafe_code)]

mod chunked;
mod head;
mod response;
mod uri;

pub use chunked::{ChunkDecoder, ChunkEvent};
pub use head::{BodyLen, Head, MAX_HEAD, ParseError, parse_head};
pub use response::write_head;
pub use uri::{percent_decode, query_pairs, uri_encode};
