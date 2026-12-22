import pytest
import requests


def test_wrong_credentials(make_client, error):
    assert error(make_client(secret="wrong").list_buckets) == (403, "SignatureDoesNotMatch")
    assert error(make_client(access="nobody").list_buckets) == (403, "InvalidAccessKeyId")


def test_presigned(s3):
    url = s3.generate_presigned_url("list_buckets", ExpiresIn=60)
    assert requests.get(url, timeout=5).status_code == 200
    tampered = url.replace("X-Amz-Expires=60", "X-Amz-Expires=61")
    assert tampered != url
    assert requests.get(tampered, timeout=5).status_code == 403


@pytest.mark.parametrize("key", ["a b", "a+b", "a%2Fb", "é/ü", "a//b", "../x"])
def test_signature_with_odd_keys(s3, error, key):
    # A signature we canonicalise differently would be SignatureDoesNotMatch.
    assert error(s3.get_object, Bucket="nope", Key=key) == (404, "NoSuchBucket")
