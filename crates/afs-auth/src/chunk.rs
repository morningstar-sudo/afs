use afs_hash::{EMPTY_SHA256, ct_eq, hex, hmac_sha256, sha256};

use crate::AuthContext;

/// Checks the signatures of an `aws-chunked` body. Each one covers the one
/// before it, so chunks cannot be changed, dropped or reordered.
pub struct ChunkVerifier {
    key: [u8; 32],
    /// Date and scope, the part all chunks have in common.
    context: String,
    previous: [u8; 32],
}

impl ChunkVerifier {
    pub fn new(auth: &AuthContext) -> Self {
        ChunkVerifier {
            key: auth.signing_key,
            context: format!("{}\n{}\n", auth.amz_date, auth.scope),
            previous: auth.signature,
        }
    }

    /// Checks the next chunk, given the SHA-256 of its data.
    pub fn chunk(&mut self, data: &[u8; 32], signature: &[u8; 32]) -> bool {
        self.check(
            "AWS4-HMAC-SHA256-PAYLOAD\n",
            &[&EMPTY_SHA256, data],
            signature,
        )
    }

    /// Checks the trailers, written as `name:value\n` each.
    pub fn trailer(&mut self, canonical: &[u8], signature: &[u8; 32]) -> bool {
        self.check(
            "AWS4-HMAC-SHA256-TRAILER\n",
            &[&sha256(canonical)],
            signature,
        )
    }

    fn check(&mut self, kind: &str, hashes: &[&[u8; 32]], signature: &[u8; 32]) -> bool {
        let mut text = Vec::with_capacity(320);
        text.extend_from_slice(kind.as_bytes());
        text.extend_from_slice(self.context.as_bytes());
        text.extend_from_slice(&hex(&self.previous));
        for hash in hashes {
            text.push(b'\n');
            text.extend_from_slice(&hex(hash));
        }
        self.previous = hmac_sha256(&self.key, &text);
        ct_eq(&self.previous, signature)
    }
}
