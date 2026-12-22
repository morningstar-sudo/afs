import os
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture(scope="session")
def endpoint():
    return os.environ.get("AFS_E2E_ENDPOINT", "http://127.0.0.1:9000")


@pytest.fixture(scope="session")
def make_client(endpoint):
    def make(access="afsadmin", secret="afssecret123", **config):
        return boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name="us-east-1",
            aws_access_key_id=access,
            aws_secret_access_key=secret,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 1},
                max_pool_connections=64,
                **config,
            ),
        )

    return make


@pytest.fixture(scope="session")
def s3(make_client):
    return make_client()


@pytest.fixture
def bucket(s3):
    """A new bucket, emptied and deleted after the test."""
    name = f"test-{uuid.uuid4().hex}"
    s3.create_bucket(Bucket=name)
    yield name
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=name):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if keys:
            # Quiet, as XML parsers refuse control characters in the answer.
            done = s3.delete_objects(Bucket=name, Delete={"Objects": keys, "Quiet": True})
            assert "Errors" not in done
    s3.delete_bucket(Bucket=name)


@pytest.fixture(scope="session")
def error():
    """Calls something that must fail, and returns its status and code."""

    def call(f, **kwargs):
        with pytest.raises(ClientError) as e:
            f(**kwargs)
        r = e.value.response
        return r["ResponseMetadata"]["HTTPStatusCode"], r["Error"]["Code"]

    return call
