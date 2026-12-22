import datetime

import pytest


def test_life_of_a_bucket(s3, error):
    name = "life-of-a-bucket"
    assert error(s3.head_bucket, Bucket=name) == (404, "404")
    s3.create_bucket(Bucket=name)
    assert s3.head_bucket(Bucket=name)["BucketRegion"] == "us-east-1"
    found = {b["Name"]: b["CreationDate"] for b in s3.list_buckets()["Buckets"]}
    age = datetime.datetime.now(datetime.timezone.utc) - found[name]
    assert abs(age.total_seconds()) < 60
    assert error(s3.create_bucket, Bucket=name) == (409, "BucketAlreadyOwnedByYou")
    s3.put_object(Bucket=name, Key="k")
    assert error(s3.delete_bucket, Bucket=name) == (409, "BucketNotEmpty")
    s3.delete_object(Bucket=name, Key="k")
    s3.delete_bucket(Bucket=name)
    assert error(s3.delete_bucket, Bucket=name) == (404, "NoSuchBucket")
    assert name not in [b["Name"] for b in s3.list_buckets()["Buckets"]]


@pytest.mark.parametrize("name", ["ab", "Upper", "under_score", "a..b", "192.168.1.1", "dash-"])
def test_invalid_names(s3, error, name):
    assert error(s3.create_bucket, Bucket=name) == (400, "InvalidBucketName")


def test_configuration(s3, bucket, error):
    assert s3.get_bucket_location(Bucket=bucket)["LocationConstraint"] is None
    assert "Status" not in s3.get_bucket_versioning(Bucket=bucket)
    for call, code in [
        (s3.get_bucket_policy, "NoSuchBucketPolicy"),
        (s3.get_bucket_lifecycle_configuration, "NoSuchLifecycleConfiguration"),
        (s3.get_bucket_cors, "NoSuchCORSConfiguration"),
        (s3.get_bucket_tagging, "NoSuchTagSet"),
        (s3.get_bucket_encryption, "ServerSideEncryptionConfigurationNotFoundError"),
        (s3.get_bucket_website, "NoSuchWebsiteConfiguration"),
    ]:
        assert error(call, Bucket=bucket) == (404, code)
    for call in [s3.get_bucket_acl, s3.list_object_versions, s3.list_multipart_uploads]:
        assert error(call, Bucket=bucket) == (501, "NotImplemented")
