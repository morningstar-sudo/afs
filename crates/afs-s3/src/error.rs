use afs_auth::AuthError;

use crate::xml;

/// An error as S3 clients see it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct S3Error {
    pub status: u16,
    pub code: &'static str,
    pub message: &'static str,
}

macro_rules! errors {
    ($($name:ident = $status:literal $code:literal $message:literal;)*) => {
        impl S3Error {
            $(pub const $name: S3Error = S3Error { status: $status, code: $code, message: $message };)*
        }
    };
}

errors! {
    ACCESS_DENIED = 403 "AccessDenied" "Access Denied";
    EXPIRED = 403 "AccessDenied" "Request has expired";
    UNSIGNED_HEADER = 403 "AccessDenied" "There were headers present in the request which were not signed";
    UNKNOWN_KEY = 403 "InvalidAccessKeyId" "The AWS access key ID you provided does not exist in our records.";
    SIGNATURE_MISMATCH = 403 "SignatureDoesNotMatch" "The request signature we calculated does not match the signature you provided. Check your key and signing method.";
    SKEWED = 403 "RequestTimeTooSkewed" "The difference between the request time and the server's time is too large.";
    HEADER_MALFORMED = 400 "AuthorizationHeaderMalformed" "The authorization header is malformed.";
    QUERY_MALFORMED = 400 "AuthorizationQueryParametersError" "The query-string authentication parameters are not valid.";
    SIGV2 = 400 "InvalidRequest" "Please use AWS4-HMAC-SHA256 to sign requests.";
    BAD_CONTENT_SHA256 = 400 "InvalidRequest" "x-amz-content-sha256 must be UNSIGNED-PAYLOAD, a STREAMING value, or a valid SHA-256 value.";
    CONTENT_SHA256_MISMATCH = 400 "XAmzContentSHA256Mismatch" "The provided 'x-amz-content-sha256' header does not match what was computed.";
    NO_SUCH_BUCKET = 404 "NoSuchBucket" "The specified bucket does not exist";
    METHOD_NOT_ALLOWED = 405 "MethodNotAllowed" "The specified method is not allowed against this resource.";
    NOT_IMPLEMENTED = 501 "NotImplemented" "This functionality is not implemented.";
    MALFORMED_HTTP = 400 "BadRequest" "The request is not valid HTTP.";
    HEAD_TOO_LARGE = 431 "RequestHeaderSectionTooLarge" "The request header section is too large.";
    BODY_TOO_LARGE = 413 "EntityTooLarge" "The request body is too large.";
    SLOW_DOWN = 503 "SlowDown" "Please reduce your request rate.";
}

impl From<AuthError> for S3Error {
    fn from(e: AuthError) -> Self {
        match e {
            AuthError::Missing => S3Error::ACCESS_DENIED,
            AuthError::Expired => S3Error::EXPIRED,
            AuthError::UnsignedHeader => S3Error::UNSIGNED_HEADER,
            AuthError::UnknownKey => S3Error::UNKNOWN_KEY,
            AuthError::Mismatch => S3Error::SIGNATURE_MISMATCH,
            AuthError::Skewed => S3Error::SKEWED,
            AuthError::MalformedHeader => S3Error::HEADER_MALFORMED,
            AuthError::MalformedQuery => S3Error::QUERY_MALFORMED,
            AuthError::UnsupportedV2 => S3Error::SIGV2,
            AuthError::BadContentSha256 => S3Error::BAD_CONTENT_SHA256,
        }
    }
}

impl S3Error {
    pub fn to_xml(self, resource: &str, request_id: &str) -> Vec<u8> {
        let mut out = String::from(xml::DECLARATION);
        out.push_str("<Error>");
        xml::element(&mut out, "Code", self.code);
        xml::element(&mut out, "Message", self.message);
        xml::element(&mut out, "Resource", resource);
        xml::element(&mut out, "RequestId", request_id);
        out.push_str("</Error>");
        out.into_bytes()
    }
}
