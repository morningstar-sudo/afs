import base64
import concurrent.futures
import hashlib
import os
import zlib

import pytest
import requests
from boto3.s3.transfer import TransferConfig

MIB = 1 << 20
PART = 5 * MIB


def b64(data):
    return base64.b64encode(data).decode()


def crc32(data):
    return zlib.crc32(data).to_bytes(4, "big")


def multipart_etag(parts):
    joined = b"".join(hashlib.md5(p).digest() for p in parts)
    return f'"{hashlib.md5(joined).hexdigest()}-{len(parts)}"'


def get(s3, bucket, key, **kwargs):
    return s3.get_object(Bucket=bucket, Key=key, **kwargs)["Body"].read()


def begin(s3, bucket, key="k", **kwargs):
    return s3.create_multipart_upload(Bucket=bucket, Key=key, **kwargs)["UploadId"]


def send(s3, bucket, upload, number, data, key="k", **kwargs):
    r = s3.upload_part(
        Bucket=bucket, Key=key, UploadId=upload, PartNumber=number, Body=data, **kwargs
    )
    checksums = {k: v for k, v in r.items() if k.startswith("Checksum")}
    return {"PartNumber": number, "ETag": r["ETag"], **checksums}


def finish(s3, bucket, upload, parts, key="k", **kwargs):
    return s3.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=upload, MultipartUpload={"Parts": parts}, **kwargs
    )


@pytest.fixture(scope="module")
def data():
    return os.urandom(100 * MIB + 7)


def test_upload_and_download_of_a_large_file(s3, bucket, data, tmp_path):
    path = tmp_path / "file"
    path.write_bytes(data)
    config = TransferConfig(multipart_chunksize=8 * MIB, max_concurrency=10)
    s3.upload_file(str(path), bucket, "k", Config=config)
    head = s3.head_object(Bucket=bucket, Key="k")
    parts = [data[i : i + 8 * MIB] for i in range(0, len(data), 8 * MIB)]
    assert (head["ContentLength"], head["ETag"]) == (len(data), multipart_etag(parts))
    s3.download_file(bucket, "k", str(tmp_path / "back"), Config=config)
    assert (tmp_path / "back").read_bytes() == data
    # In one stream, over the borders of parts.
    assert get(s3, bucket, "k") == data
    for start, end in [(0, 0), (8 * MIB - 3, 8 * MIB + 3), (5 * MIB, 30 * MIB)]:
        part = get(s3, bucket, "k", Range=f"bytes={start}-{end}")
        assert part == data[start : end + 1]


def test_parts_in_any_order_replaced_and_left_out(s3, bucket, data):
    sent = {"ContentType": "a/b", "Metadata": {"x": "y"}, "CacheControl": "no-cache"}
    upload = begin(s3, bucket, **sent)
    chunks = {n: data[n * PART : (n + 1) * PART] for n in range(4)}
    numbers = {0: 2, 1: 5, 2: 7, 3: 10000}
    send(s3, bucket, upload, 5, b"replaced")
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        parts = pool.map(lambda n: send(s3, bucket, upload, numbers[n], chunks[n]), [3, 1, 0, 2])
        parts = sorted(parts, key=lambda p: p["PartNumber"])
    del parts[2]
    r = finish(s3, bucket, upload, parts)
    chosen = [chunks[0], chunks[1], chunks[3]]
    assert r["ETag"] == multipart_etag(chosen)
    assert (r["Bucket"], r["Key"]) == (bucket, "k")
    r = s3.get_object(Bucket=bucket, Key="k")
    assert r["Body"].read() == b"".join(chosen)
    assert {name: r[name] for name in sent} == sent
    # The answer to the first request may have been lost.
    assert finish(s3, bucket, upload, parts)["ETag"] == multipart_etag(chosen)


def test_what_cannot_be_completed(s3, bucket, error):
    upload = begin(s3, bucket, ChecksumAlgorithm="CRC32")
    small = send(s3, bucket, upload, 1, b"small")
    last = send(s3, bucket, upload, 2, b"last")

    def attempt(parts, upload=upload, key="k"):
        return error(finish, s3=s3, bucket=bucket, upload=upload, parts=parts, key=key)

    assert attempt([small, last]) == (400, "EntityTooSmall")
    assert attempt([last, small]) == (400, "InvalidPartOrder")
    assert attempt([last, last]) == (400, "InvalidPartOrder")
    assert attempt([]) == (400, "MalformedXML")
    assert attempt([{**small, "PartNumber": 3}]) == (400, "InvalidPart")
    assert attempt([{**small, "ETag": last["ETag"]}]) == (400, "InvalidPart")
    assert attempt([{**small, "ChecksumCRC32": b64(b"1234")}]) == (400, "InvalidPart")
    assert attempt([small], key="other") == (404, "NoSuchUpload")
    assert attempt([small], upload="nope") == (404, "NoSuchUpload")
    # None of this did any harm.
    finish(s3, bucket, upload, [last])
    assert get(s3, bucket, "k") == b"last"
    assert attempt([small]) == (404, "NoSuchUpload")
    for number in [0, 10001]:
        status, code = error(
            s3.upload_part, Bucket=bucket, Key="k", UploadId=upload, PartNumber=number, Body=b"x"
        )
        assert (status, code) == (400, "InvalidArgument")


def test_abort(s3, bucket, error):
    upload = begin(s3, bucket)
    send(s3, bucket, upload, 1, b"x")
    s3.abort_multipart_upload(Bucket=bucket, Key="k", UploadId=upload)
    gone = (404, "NoSuchUpload")
    kwargs = dict(Bucket=bucket, Key="k", UploadId=upload)
    assert error(s3.abort_multipart_upload, **kwargs) == gone
    assert error(s3.upload_part, PartNumber=1, Body=b"x", **kwargs) == gone
    assert error(s3.list_parts, **kwargs) == gone
    assert error(s3.head_object, Bucket=bucket, Key="k")[0] == 404


def test_conditional_completion(s3, bucket, error):
    s3.put_object(Bucket=bucket, Key="k", Body=b"there")
    upload = begin(s3, bucket)
    parts = [send(s3, bucket, upload, 1, b"new")]
    refused = error(finish, s3=s3, bucket=bucket, upload=upload, parts=parts, IfNoneMatch="*")
    assert refused == (412, "PreconditionFailed")
    s3.delete_object(Bucket=bucket, Key="k")
    finish(s3, bucket, upload, parts, IfNoneMatch="*")
    assert get(s3, bucket, "k") == b"new"


def test_composite_checksums(s3, bucket, data, error):
    chunks = [data[:PART], data[PART : PART + 100]]
    for algorithm, digest in [
        ("CRC32", crc32),
        ("SHA256", lambda d: hashlib.sha256(d).digest()),
        ("SHA1", lambda d: hashlib.sha1(d).digest()),
    ]:
        upload = begin(s3, bucket, ChecksumAlgorithm=algorithm)
        name = f"Checksum{algorithm}"
        parts = [
            send(s3, bucket, upload, n + 1, c, ChecksumAlgorithm=algorithm)
            for n, c in enumerate(chunks)
        ]
        assert [p[name] for p in parts] == [b64(digest(c)) for c in chunks]
        want = b64(digest(b"".join(digest(c) for c in chunks))) + "-2"
        r = finish(s3, bucket, upload, parts)
        assert (r[name], r["ChecksumType"]) == (want, "COMPOSITE")
        head = s3.head_object(Bucket=bucket, Key="k", ChecksumMode="ENABLED")
        assert (head[name], head["ChecksumType"]) == (want, "COMPOSITE")
    listed = s3.list_objects_v2(Bucket=bucket)["Contents"][0]
    assert (listed["ChecksumAlgorithm"], listed["ChecksumType"]) == (["SHA1"], "COMPOSITE")


def test_full_object_checksums(s3, bucket, data, error):
    chunks = [data[:PART], data[PART : PART + 100]]
    whole = b64(crc32(b"".join(chunks)))
    upload = begin(s3, bucket, ChecksumAlgorithm="CRC32", ChecksumType="FULL_OBJECT")
    parts = [
        send(s3, bucket, upload, n + 1, c, ChecksumAlgorithm="CRC32")
        for n, c in enumerate(chunks)
    ]
    wrong = error(
        finish,
        s3=s3,
        bucket=bucket,
        upload=upload,
        parts=parts,
        ChecksumType="FULL_OBJECT",
        ChecksumCRC32=b64(b"1234"),
    )
    assert wrong == (400, "BadDigest")
    r = finish(s3, bucket, upload, parts, ChecksumType="FULL_OBJECT", ChecksumCRC32=whole)
    assert (r["ChecksumCRC32"], r["ChecksumType"]) == (whole, "FULL_OBJECT")
    # The client checks it while it reads.
    assert get(s3, bucket, "k", ChecksumMode="ENABLED") == b"".join(chunks)
    for kwargs in [
        dict(ChecksumAlgorithm="SHA256", ChecksumType="FULL_OBJECT"),
        dict(ChecksumAlgorithm="CRC64NVME", ChecksumType="COMPOSITE"),
    ]:
        refused = error(s3.create_multipart_upload, Bucket=bucket, Key="k", **kwargs)
        assert refused == (400, "InvalidRequest")


def test_uploads_without_an_algorithm(make_client, bucket, data):
    s3 = make_client(request_checksum_calculation="when_required")
    upload = begin(s3, bucket)
    # Checked, although it is not what will be kept.
    parts = [send(s3, bucket, upload, 1, data[:PART], ChecksumAlgorithm="SHA256")]
    parts.append(send(s3, bucket, upload, 2, b"end"))
    parts = [{"PartNumber": p["PartNumber"], "ETag": p["ETag"]} for p in parts]
    r = finish(s3, bucket, upload, parts)
    assert (r["ChecksumType"], len(base64.b64decode(r["ChecksumCRC64NVME"]))) == ("FULL_OBJECT", 8)
    s3.put_object(Bucket=bucket, Key="same", Body=data[:PART] + b"end")
    whole = s3.head_object(Bucket=bucket, Key="same", ChecksumMode="ENABLED")
    assert whole["ChecksumCRC64NVME"] == r["ChecksumCRC64NVME"]


def test_damaged_parts_are_refused(s3, bucket, error):
    upload = begin(s3, bucket)
    refused = error(
        s3.upload_part,
        Bucket=bucket,
        Key="k",
        UploadId=upload,
        PartNumber=1,
        Body=b"data",
        ChecksumCRC32=b64(b"1234"),
    )
    assert refused == (400, "BadDigest")
    assert "Parts" not in s3.list_parts(Bucket=bucket, Key="k", UploadId=upload)


def test_list_parts(s3, bucket):
    upload = begin(s3, bucket, ChecksumAlgorithm="CRC32")
    sent = [send(s3, bucket, upload, n, b"x" * n, ChecksumAlgorithm="CRC32") for n in range(1, 8)]
    pages = s3.get_paginator("list_parts").paginate(
        Bucket=bucket, Key="k", UploadId=upload, PaginationConfig={"PageSize": 3}
    )
    pages = list(pages)
    assert [len(p["Parts"]) for p in pages] == [3, 3, 1]
    found = [p for page in pages for p in page["Parts"]]
    assert [p["Size"] for p in found] == list(range(1, 8))
    assert [{k: p[k] for k in sent[0]} for p in found] == sent
    assert (pages[0]["ChecksumAlgorithm"], pages[0]["ChecksumType"]) == ("CRC32", "COMPOSITE")


def test_list_uploads(s3, bucket):
    keys = ["a", "a", "d/1", "d/2", "a b", "é", "z"]
    uploads = sorted((k, begin(s3, bucket, k)) for k in keys)
    paginator = s3.get_paginator("list_multipart_uploads")

    def listed(size, **kwargs):
        pages = paginator.paginate(
            Bucket=bucket, PaginationConfig={"PageSize": size}, **kwargs
        )
        pages = list(pages)
        found = [(u["Key"], u["UploadId"]) for p in pages for u in p.get("Uploads", [])]
        prefixes = [c["Prefix"] for p in pages for c in p.get("CommonPrefixes", [])]
        return found, prefixes

    for size in [1, 2, 3, 1000]:
        assert listed(size) == (uploads, [])
        found, prefixes = listed(size, Delimiter="/")
        assert found == [u for u in uploads if "/" not in u[0]]
        assert prefixes == ["d/"]
        assert listed(size, Prefix="d/") == ([u for u in uploads if "/" in u[0]], [])
    after = s3.list_multipart_uploads(Bucket=bucket, KeyMarker="a")
    assert [u["Key"] for u in after["Uploads"]] == ["a b", "d/1", "d/2", "z", "é"]
    for key, upload in uploads:
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload)
    assert "Uploads" not in s3.list_multipart_uploads(Bucket=bucket)


def test_bucket_with_open_uploads_can_be_deleted(s3, error):
    s3.create_bucket(Bucket="open-uploads")
    upload = begin(s3, "open-uploads")
    send(s3, "open-uploads", upload, 1, b"x")
    s3.delete_bucket(Bucket="open-uploads")
    assert error(s3.head_bucket, Bucket="open-uploads")[0] == 404


def test_get_by_part_number(s3, bucket, data, error):
    upload = begin(s3, bucket)
    chunks = [data[:PART], data[PART : 2 * PART + 9], b"end"]
    finish(s3, bucket, upload, [send(s3, bucket, upload, n + 1, c) for n, c in enumerate(chunks)])
    total, at = sum(map(len, chunks)), 0
    for n, chunk in enumerate(chunks):
        r = s3.get_object(Bucket=bucket, Key="k", PartNumber=n + 1)
        assert (r["PartsCount"], r["ContentLength"]) == (3, len(chunk))
        assert r["ContentRange"] == f"bytes {at}-{at + len(chunk) - 1}/{total}"
        assert r["Body"].read() == chunk
        at += len(chunk)
    get_part = dict(Bucket=bucket, Key="k")
    assert error(s3.get_object, PartNumber=4, **get_part) == (416, "InvalidPartNumber")
    both = error(s3.get_object, PartNumber=1, Range="bytes=0-1", **get_part)
    assert both == (400, "InvalidRequest")
    s3.put_object(Bucket=bucket, Key="single", Body=b"abc")
    r = s3.get_object(Bucket=bucket, Key="single", PartNumber=1)
    assert r["Body"].read() == b"abc" and "PartsCount" not in r
    s3.put_object(Bucket=bucket, Key="empty", Body=b"")
    assert s3.head_object(Bucket=bucket, Key="empty", PartNumber=1)["ContentLength"] == 0


@pytest.mark.parametrize("size", [0, 1000, 200_000, 6 * MIB])
def test_copies(s3, bucket, data, size):
    sent = {"ContentType": "a/b", "Metadata": {"x": "y"}}
    etag = s3.put_object(Bucket=bucket, Key="d/é +1", Body=data[:size], **sent)["ETag"]
    r = s3.copy_object(Bucket=bucket, Key="copy", CopySource={"Bucket": bucket, "Key": "d/é +1"})
    assert r["CopyObjectResult"]["ETag"] == etag
    s3.delete_object(Bucket=bucket, Key="d/é +1")
    r = s3.get_object(Bucket=bucket, Key="copy", ChecksumMode="ENABLED")
    assert r["Body"].read() == data[:size]
    assert ({name: r[name] for name in sent}, r["ETag"]) == (sent, etag)
    s3.copy_object(
        Bucket=bucket,
        Key="copy",
        CopySource=f"{bucket}/copy",
        MetadataDirective="REPLACE",
        ContentType="c/d",
        ChecksumAlgorithm="SHA256",
    )
    r = s3.head_object(Bucket=bucket, Key="copy", ChecksumMode="ENABLED")
    assert (r["ContentType"], r["Metadata"]) == ("c/d", {})
    assert r["ChecksumSHA256"] == b64(hashlib.sha256(data[:size]).digest())
    assert get(s3, bucket, "copy") == data[:size]


def test_copy_errors(s3, bucket, error):
    etag = s3.put_object(Bucket=bucket, Key="k", Body=b"x")["ETag"]

    def copy(source=f"{bucket}/k", key="new", **kwargs):
        return error(s3.copy_object, Bucket=bucket, Key=key, CopySource=source, **kwargs)

    assert copy(key="k") == (400, "InvalidRequest")
    assert copy(f"{bucket}/none") == (404, "NoSuchKey")
    assert copy("no-such-bucket/k") == (404, "NoSuchBucket")
    assert copy("nothing") == (400, "InvalidArgument")
    assert copy(CopySourceIfNoneMatch=etag) == (412, "PreconditionFailed")
    assert copy(CopySourceIfMatch='"no"') == (412, "PreconditionFailed")
    assert copy(f"{bucket}/k?versionId=v1") == (404, "NoSuchVersion")
    s3.copy_object(Bucket=bucket, Key="new", CopySource=f"{bucket}/k", CopySourceIfMatch=etag)
    assert copy(IfNoneMatch="*") == (412, "PreconditionFailed")


def test_copied_parts(s3, bucket, data, error):
    s3.put_object(Bucket=bucket, Key="source", Body=data[: 6 * MIB])
    s3.put_object(Bucket=bucket, Key="inline", Body=b"small")
    upload = begin(s3, bucket, ChecksumAlgorithm="CRC32")

    def copy(number, source="source", **kwargs):
        r = s3.upload_part_copy(
            Bucket=bucket,
            Key="k",
            UploadId=upload,
            PartNumber=number,
            CopySource=f"{bucket}/{source}",
            **kwargs,
        )["CopyPartResult"]
        return {"PartNumber": number, "ETag": r["ETag"], "ChecksumCRC32": r["ChecksumCRC32"]}

    parts = [copy(1), copy(2, CopySourceRange=f"bytes=5-{PART + 4}"), copy(3, "inline")]
    chunks = [data[: 6 * MIB], data[5 : PART + 5], b"small"]
    assert [p["ETag"] for p in parts] == [f'"{hashlib.md5(c).hexdigest()}"' for c in chunks]
    assert [p["ChecksumCRC32"] for p in parts] == [b64(crc32(c)) for c in chunks]
    for bad in ["bytes=0-99999999", "bytes=5-", "x"]:
        refused = error(
            s3.upload_part_copy,
            Bucket=bucket,
            Key="k",
            UploadId=upload,
            PartNumber=4,
            CopySource=f"{bucket}/source",
            CopySourceRange=bad,
        )
        assert refused[0] in (400, 416), refused
    s3.delete_object(Bucket=bucket, Key="source")
    assert finish(s3, bucket, upload, parts)["ETag"] == multipart_etag(chunks)
    assert get(s3, bucket, "k") == b"".join(chunks)
    # A copy of a multipart object keeps its parts.
    s3.copy_object(Bucket=bucket, Key="copy", CopySource=f"{bucket}/k")
    s3.delete_object(Bucket=bucket, Key="k")
    assert get(s3, bucket, "copy") == b"".join(chunks)
    assert get(s3, bucket, "copy", PartNumber=3) == b"small"


def test_unsatisfiable_range_tells_the_size(s3, bucket):
    s3.put_object(Bucket=bucket, Key="k", Body=b"12345")
    url = s3.generate_presigned_url("get_object", Params={"Bucket": bucket, "Key": "k"})
    r = requests.get(url, headers={"Range": "bytes=5-"})
    assert (r.status_code, r.headers["Content-Range"]) == (416, "bytes */5")
