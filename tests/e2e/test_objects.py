import base64
import concurrent.futures
import datetime
import hashlib
import os
import random
import urllib.parse

import pytest
import requests

INLINE_MAX = 128 * 1024
MIB = 1 << 20


def put(s3, bucket, key, data=b"x", **kwargs):
    return s3.put_object(Bucket=bucket, Key=key, Body=data, **kwargs)


def get(s3, bucket, key, **kwargs):
    r = s3.get_object(Bucket=bucket, Key=key, **kwargs)
    return r["Body"].read()


@pytest.mark.parametrize(
    "size", [0, 1, 1000, INLINE_MAX - 1, INLINE_MAX, INLINE_MAX + 1, MIB, 20 * MIB + 7]
)
def test_round_trip(s3, bucket, size):
    data = os.urandom(size)
    etag = f'"{hashlib.md5(data).hexdigest()}"'
    assert put(s3, bucket, "k", data)["ETag"] == etag
    assert get(s3, bucket, "k") == data
    head = s3.head_object(Bucket=bucket, Key="k")
    assert (head["ContentLength"], head["ETag"]) == (size, etag)
    assert head["ContentType"] == "binary/octet-stream"
    age = datetime.datetime.now(datetime.timezone.utc) - head["LastModified"]
    assert abs(age.total_seconds()) < 60


def test_headers_are_kept(s3, bucket, error):
    sent = {
        "CacheControl": "max-age=5",
        "ContentDisposition": 'attachment; filename="a.txt"',
        "ContentEncoding": "gzip",
        "ContentLanguage": "vi",
        "ContentType": "text/plain; charset=utf-8",
        "Metadata": {"one": "1", "two": "a b"},
    }
    put(s3, bucket, "k", **sent)
    for r in [s3.head_object(Bucket=bucket, Key="k"), s3.get_object(Bucket=bucket, Key="k")]:
        assert {name: r[name] for name in sent} == sent
    put(s3, bucket, "full", Metadata={"a": "x" * 2047})
    too_much = {"a": "x" * 2048}
    assert error(
        s3.put_object, Bucket=bucket, Key="k", Metadata=too_much
    ) == (400, "MetadataTooLarge")


@pytest.mark.parametrize("algorithm", ["CRC32", "SHA1", "SHA256"])
@pytest.mark.parametrize("unseekable", [False, True])
def test_checksums(s3, bucket, algorithm, unseekable):
    data = os.urandom(300_000)
    if unseekable:
        # Sent as a trailer after the content.
        sent = s3.put_object(Bucket=bucket, Key="k", Body=data, ChecksumAlgorithm=algorithm)
    else:
        digest = {
            "CRC32": lambda: __import__("zlib").crc32(data).to_bytes(4, "big"),
            "SHA1": hashlib.sha1(data).digest,
            "SHA256": hashlib.sha256(data).digest,
        }[algorithm]()
        value = base64.b64encode(digest).decode()
        sent = put(s3, bucket, "k", data, **{f"Checksum{algorithm}": value})
        assert sent[f"Checksum{algorithm}"] == value
    head = s3.head_object(Bucket=bucket, Key="k", ChecksumMode="ENABLED")
    assert head[f"Checksum{algorithm}"] == sent[f"Checksum{algorithm}"]
    # boto3 compares the content with the checksum.
    assert get(s3, bucket, "k", ChecksumMode="ENABLED") == data


def test_wrong_checksums(s3, bucket, error):
    put(s3, bucket, "k", b"old")
    wrong = base64.b64encode(bytes(16)).decode()
    bad = (400, "BadDigest")
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"new", ContentMD5=wrong) == bad
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"new", ChecksumCRC32="AAAAAA==") == bad
    assert get(s3, bucket, "k") == b"old"


def test_conditional_writes(s3, bucket, error):
    failed = (412, "PreconditionFailed")
    first = put(s3, bucket, "k", b"one", IfNoneMatch="*")["ETag"]
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"two", IfNoneMatch="*") == failed
    assert error(s3.put_object, Bucket=bucket, Key="k", Body=b"two", IfMatch='"x"') == failed
    assert error(s3.put_object, Bucket=bucket, Key="none", IfMatch=first) == (404, "NoSuchKey")
    put(s3, bucket, "k", b"two", IfMatch=first)
    assert get(s3, bucket, "k") == b"two"


def test_one_of_many_creators_wins(s3, bucket):
    def create(i):
        try:
            put(s3, bucket, "k", b"%d" % i, IfNoneMatch="*")
            return i
        except s3.exceptions.ClientError as e:
            assert e.response["Error"]["Code"] == "PreconditionFailed"

    with concurrent.futures.ThreadPoolExecutor(32) as pool:
        winners = [i for i in pool.map(create, range(100)) if i is not None]
    assert len(winners) == 1
    assert get(s3, bucket, "k") == b"%d" % winners[0]


def test_key_length(s3, bucket, error):
    put(s3, bucket, "k" * 1024)
    assert error(s3.put_object, Bucket=bucket, Key="k" * 1025) == (400, "KeyTooLongError")


@pytest.mark.parametrize("size", [10, 3 * MIB])
def test_ranges(s3, bucket, error, size):
    data = os.urandom(size)
    put(s3, bucket, "k", data)
    for text, part in [
        ("0-0", slice(0, 1)),
        ("-5", slice(-5, None)),
        ("5-", slice(5, None)),
        (f"3-{size * 2}", slice(3, None)),
        (f"-{size * 2}", slice(None)),
    ]:
        r = s3.get_object(Bucket=bucket, Key="k", Range=f"bytes={text}")
        assert r["Body"].read() == data[part], text
        assert r["ResponseMetadata"]["HTTPStatusCode"] == 206
        start = range(size)[part][0]
        end = range(size)[part][-1]
        assert r["ContentRange"] == f"bytes {start}-{end}/{size}"
    for text in [f"{size}-", "-0"]:
        assert error(
            s3.get_object, Bucket=bucket, Key="k", Range=f"bytes={text}"
        ) == (416, "InvalidRange")


def test_conditional_reads(s3, bucket, error):
    etag = put(s3, bucket, "k", b"data")["ETag"]
    now = s3.head_object(Bucket=bucket, Key="k")["LastModified"]
    past = now - datetime.timedelta(hours=1)
    good = [
        {"IfMatch": etag},
        {"IfNoneMatch": '"x"'},
        {"IfModifiedSince": past},
        {"IfUnmodifiedSince": now},
        # The ETag conditions win over the dates.
        {"IfMatch": etag, "IfUnmodifiedSince": past},
        {"IfNoneMatch": '"x"', "IfModifiedSince": now},
    ]
    for conditions in good:
        assert get(s3, bucket, "k", **conditions) == b"data"
    for conditions in [{"IfNoneMatch": etag}, {"IfModifiedSince": now}]:
        assert error(s3.get_object, Bucket=bucket, Key="k", **conditions) == (304, "304")
    for conditions in [{"IfMatch": '"x"'}, {"IfUnmodifiedSince": past}]:
        assert error(
            s3.get_object, Bucket=bucket, Key="k", **conditions
        ) == (412, "PreconditionFailed")


def test_presigned_upload_and_download(s3, bucket):
    where = {"Bucket": bucket, "Key": "a b/é"}
    url = s3.generate_presigned_url("put_object", where, ExpiresIn=60)
    assert requests.put(url, data=b"content", timeout=5).status_code == 200
    params = {
        **where,
        "ResponseContentType": "text/html",
        "ResponseContentDisposition": 'attachment; filename="x"',
    }
    url = s3.generate_presigned_url("get_object", params, ExpiresIn=60)
    r = requests.get(url, timeout=5)
    assert r.content == b"content"
    assert r.headers["content-type"] == "text/html"
    assert r.headers["content-disposition"] == 'attachment; filename="x"'
    params["ResponseContentType"] = "a\r\nx-evil: 1"
    url = s3.generate_presigned_url("get_object", params, ExpiresIn=60)
    r = requests.get(url, timeout=5)
    assert r.status_code == 400 and "x-evil" not in r.headers


def test_download_survives_overwrite(s3, bucket):
    old = os.urandom(30 * MIB)
    put(s3, bucket, "k", old)
    body = s3.get_object(Bucket=bucket, Key="k")["Body"]
    start = body.read(1000)
    put(s3, bucket, "k", b"new")
    assert start + body.read() == old
    assert get(s3, bucket, "k") == b"new"


def test_unsupported_requests_are_refused(s3, bucket, error):
    put(s3, bucket, "k", b"old")
    where = {"Bucket": bucket, "Key": "k"}
    missing = (501, "NotImplemented")
    assert error(s3.put_object_tagging, Tagging={"TagSet": []}, **where) == missing
    assert error(s3.get_object_acl, **where) == missing
    # The AWS CLI asks for them when it copies. There just are none.
    assert s3.get_object_tagging(**where)["TagSet"] == []
    none = {**where, "Key": "none"}
    assert error(s3.get_object_tagging, **none) == (404, "NoSuchKey")
    assert error(s3.put_object, ServerSideEncryption="AES256", **where) == missing
    assert get(s3, bucket, "k") == b"old"


def fill(s3, bucket, keys):
    with concurrent.futures.ThreadPoolExecutor(32) as pool:
        list(pool.map(lambda k: put(s3, bucket, k), keys))


def list_all(s3, bucket, method, **kwargs):
    keys, prefixes = [], []
    for page in s3.get_paginator(method).paginate(Bucket=bucket, **kwargs):
        keys += [o["Key"] for o in page.get("Contents", [])]
        prefixes += [p["Prefix"] for p in page.get("CommonPrefixes", [])]
    return keys, prefixes


@pytest.mark.parametrize("method", ["list_objects", "list_objects_v2"])
def test_listing(s3, bucket, method):
    keys = [f"d{i % 7}/{i:04}" for i in range(2500)] + ["top", "zz/1/2"]
    fill(s3, bucket, keys)
    assert list_all(s3, bucket, method) == (sorted(keys), [])
    dirs = [f"d{i}/" for i in range(7)] + ["zz/"]
    for size in [1, 3, 1000]:
        assert list_all(
            s3, bucket, method, Delimiter="/", PaginationConfig={"PageSize": size}
        ) == (["top"], dirs)
    inside = sorted(k for k in keys if k.startswith("d3/"))
    assert list_all(s3, bucket, method, Prefix="d3/", Delimiter="/") == (inside, [])
    page = getattr(s3, method)(Bucket=bucket, MaxKeys=0)
    assert "Contents" not in page and page["IsTruncated"] is False


ODD_KEYS = ["<&>\"'", "a+b", "a b", "a%2Fb", "é/日本/🎉", "//x", "tab\t", "\x01ctl\r\n", "..", "x/"]


def test_odd_keys(s3, bucket):
    for i, key in enumerate(ODD_KEYS):
        put(s3, bucket, key, b"%d" % i)
    for i, key in enumerate(ODD_KEYS):
        assert get(s3, bucket, key) == b"%d" % i
    listed, _ = list_all(s3, bucket, "list_objects_v2")
    assert listed == sorted(ODD_KEYS, key=lambda k: k.encode())
    # And one by one, so that each is a place to continue from.
    listed, _ = list_all(s3, bucket, "list_objects", PaginationConfig={"PageSize": 1})
    assert listed == sorted(ODD_KEYS, key=lambda k: k.encode())


def test_listing_details(s3, bucket, error):
    fill(s3, bucket, ["a", "b", "c"])
    page = s3.list_objects_v2(Bucket=bucket, StartAfter="a", MaxKeys=1, FetchOwner=True)
    (entry,) = page["Contents"]
    assert (entry["Key"], entry["Size"], entry["StorageClass"]) == ("b", 1, "STANDARD")
    assert entry["ETag"] == f'"{hashlib.md5(b"x").hexdigest()}"'
    assert entry["Owner"]["ID"] and page["KeyCount"] == 1 and page["IsTruncated"]
    token = page["NextContinuationToken"]
    rest = s3.list_objects_v2(Bucket=bucket, ContinuationToken=token)
    assert [o["Key"] for o in rest["Contents"]] == ["c"]
    changed = ("B" if token[0] == "A" else "A") + token[1:]
    assert error(
        s3.list_objects_v2, Bucket=bucket, ContinuationToken=changed
    ) == (400, "InvalidArgument")


def test_delete_objects(s3, bucket, error):
    keys = [f"k{i}" for i in range(999)] + ["<&>\u00e9"]
    fill(s3, bucket, keys)
    objects = [{"Key": k} for k in keys]
    done = s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
    assert [d["Key"] for d in done["Deleted"]] == keys
    assert list_all(s3, bucket, "list_objects_v2") == ([], [])
    quiet = s3.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
    assert "Deleted" not in quiet and "Errors" not in quiet
    too_many = {"Objects": [{"Key": "k"}] * 1001}
    assert error(s3.delete_objects, Bucket=bucket, Delete=too_many) == (400, "MalformedXML")
