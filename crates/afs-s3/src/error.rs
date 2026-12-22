use afs_auth::AuthError;

use crate::xml;

/// An error as S3 clients see it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct S3Error {
    pub status: u16,
    pub code: &'static str,
    pub message: &'static str,
    /// The size of an object that has no such range.
    pub size: Option<u64>,
}

macro_rules! errors {
    ($($name:ident = $status:literal $code:literal $message:literal;)*) => {
        impl S3Error {
            $(pub const $name: S3Error = S3Error { status: $status, code: $code, message: $message, size: None };)*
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
    NO_SUCH_KEY = 404 "NoSuchKey" "The specified key does not exist.";
    NO_SUCH_VERSION = 404 "NoSuchVersion" "The specified version does not exist.";
    BUCKET_EXISTS = 409 "BucketAlreadyOwnedByYou" "Your previous request to create the named bucket succeeded and you already own it.";
    BUCKET_NOT_EMPTY = 409 "BucketNotEmpty" "The bucket you tried to delete is not empty";
    INVALID_BUCKET_NAME = 400 "InvalidBucketName" "The specified bucket is not valid.";
    INVALID_URI = 400 "InvalidURI" "Couldn't parse the specified URI.";
    INVALID_ARGUMENT = 400 "InvalidArgument" "Invalid Argument";
    INVALID_TOKEN = 400 "InvalidArgument" "The continuation token provided is incorrect";
    INVALID_RANGE = 416 "InvalidRange" "The requested range is not satisfiable";
    INVALID_PART_NUMBER = 416 "InvalidPartNumber" "The requested partnumber is not satisfiable";
    INVALID_PART_NUMBER_ARGUMENT = 400 "InvalidArgument" "Part number must be an integer between 1 and 10000, inclusive";
    RANGE_AND_PART = 400 "InvalidRequest" "Cannot specify both Range header and partNumber query parameter";
    NO_SUCH_UPLOAD = 404 "NoSuchUpload" "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.";
    INVALID_PART = 400 "InvalidPart" "One or more of the specified parts could not be found. The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.";
    INVALID_PART_ORDER = 400 "InvalidPartOrder" "The list of parts was not in ascending order. Parts must be ordered by part number.";
    ENTITY_TOO_SMALL = 400 "EntityTooSmall" "Your proposed upload is smaller than the minimum allowed size";
    INVALID_COPY_SOURCE = 400 "InvalidArgument" "Copy Source must mention the source bucket and key: sourcebucket/sourcekey";
    COPY_TO_ITSELF = 400 "InvalidRequest" "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata.";
    INVALID_DIGEST = 400 "InvalidDigest" "The Content-MD5 or checksum value that you specified is not valid.";
    INVALID_REQUEST_CHECKSUM = 400 "InvalidRequest" "The checksum headers or trailers do not go together, or not with this request.";
    BAD_DIGEST = 400 "BadDigest" "The Content-MD5 or checksum value that you specified did not match what we received.";
    INCOMPLETE_BODY = 400 "IncompleteBody" "The request body is not of the announced length or form.";
    MISSING_CONTENT_LENGTH = 411 "MissingContentLength" "You must provide the Content-Length HTTP header.";
    KEY_TOO_LONG = 400 "KeyTooLongError" "Your key is too long";
    METADATA_TOO_LARGE = 400 "MetadataTooLarge" "Your metadata headers exceed the maximum allowed metadata size";
    MALFORMED_XML = 400 "MalformedXML" "The XML you provided was not well-formed or did not validate against our published schema";
    PRECONDITION_FAILED = 412 "PreconditionFailed" "At least one of the pre-conditions you specified did not hold";
    INTERNAL = 500 "InternalError" "We encountered an internal error. Please try again.";
    DISK_FULL = 507 "InsufficientStorage" "The server has too little free disk space.";
    NO_POLICY = 404 "NoSuchBucketPolicy" "The bucket policy does not exist";
    NO_LIFECYCLE = 404 "NoSuchLifecycleConfiguration" "The lifecycle configuration does not exist";
    NO_CORS = 404 "NoSuchCORSConfiguration" "The CORS configuration does not exist";
    NO_TAGS = 404 "NoSuchTagSet" "The TagSet does not exist";
    NO_ENCRYPTION = 404 "ServerSideEncryptionConfigurationNotFoundError" "The server side encryption configuration was not found";
    NO_WEBSITE = 404 "NoSuchWebsiteConfiguration" "The specified bucket does not have a website configuration";
    NO_ACCESS_BLOCK = 404 "NoSuchPublicAccessBlockConfiguration" "The public access block configuration was not found";
    NO_OBJECT_LOCK = 404 "ObjectLockConfigurationNotFoundError" "Object Lock configuration does not exist for this bucket";
    NO_REPLICATION = 404 "ReplicationConfigurationNotFoundError" "The replication configuration was not found";
    NO_OWNERSHIP = 404 "OwnershipControlsNotFoundError" "The bucket ownership controls were not found";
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

impl From<afs_store::Error> for S3Error {
    fn from(e: afs_store::Error) -> Self {
        use afs_store::Error;
        match e {
            Error::Full => S3Error::DISK_FULL,
            Error::BucketExists => S3Error::BUCKET_EXISTS,
            Error::BucketNotEmpty => S3Error::BUCKET_NOT_EMPTY,
            Error::NoSuchUpload => S3Error::NO_SUCH_UPLOAD,
            Error::NoSuchBucket => S3Error::NO_SUCH_BUCKET,
            Error::ConditionFailed => S3Error::PRECONDITION_FAILED,
            e => {
                eprintln!("afs: storage error: {e}");
                S3Error::INTERNAL
            }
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
