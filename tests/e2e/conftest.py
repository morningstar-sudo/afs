import os

import boto3
import pytest
from botocore.config import Config


@pytest.fixture(scope="session")
def endpoint():
    return os.environ.get("AFS_E2E_ENDPOINT", "http://127.0.0.1:9000")


@pytest.fixture(scope="session")
def make_client(endpoint):
    def make(access="afsadmin", secret="afssecret123"):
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
            ),
        )

    return make


@pytest.fixture(scope="session")
def s3(make_client):
    return make_client()
