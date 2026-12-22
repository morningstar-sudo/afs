import pytest
import requests
from botocore.exceptions import ClientError


def error_code(call, **kwargs):
    with pytest.raises(ClientError) as e:
        call(**kwargs)
    return e.value.response["Error"]["Code"]


def test_list_buckets_empty(s3):
    assert s3.list_buckets()["Buckets"] == []


def test_wrong_credentials(make_client):
    assert error_code(make_client(secret="wrong").list_buckets) == "SignatureDoesNotMatch"
    assert error_code(make_client(access="nobody").list_buckets) == "InvalidAccessKeyId"


def test_presigned(s3):
    url = s3.generate_presigned_url("list_buckets", ExpiresIn=60)
    assert requests.get(url, timeout=5).status_code == 200
    tampered = url.replace("X-Amz-Expires=60", "X-Amz-Expires=61")
    assert tampered != url
    assert requests.get(tampered, timeout=5).status_code == 403


@pytest.mark.parametrize("key", ["a b", "a+b", "a%2Fb", "é/ü", "a//b", "../x"])
def test_signature_with_odd_keys(s3, key):
    # A signature we canonicalise differently would be SignatureDoesNotMatch.
    assert error_code(s3.get_object, Bucket="nope", Key=key) == "NoSuchBucket"
