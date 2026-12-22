"""Kills the server at random moments and checks that nothing it confirmed is
lost. Usage: crash.py ROUNDS, with COMPOSE holding the compose command."""

import concurrent.futures
import hashlib
import os
import random
import shlex
import subprocess
import sys
import threading
import time

import boto3
from botocore.config import Config

COMPOSE = shlex.split(os.environ["COMPOSE"])
BUCKET = "crash"
CLIENTS = 16
KEYS_PER_CLIENT = 12
SIZES = [0, 10, 5000, 131072, 131073, 700_000]


def compose(*args):
    subprocess.run([*COMPOSE, *args], check=True, capture_output=True)


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["AFS_E2E_ENDPOINT"],
        region_name="us-east-1",
        aws_access_key_id=os.environ["AFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["AFS_SECRET_KEY"],
        config=Config(
            s3={"addressing_style": "path"},
            retries={"total_max_attempts": 1},
            max_pool_connections=CLIENTS,
            connect_timeout=5,
            read_timeout=20,
        ),
    )


def content(tag, size):
    return (hashlib.sha256(tag.encode()).digest() * (size // 32 + 1))[:size]


class Writer:
    """Owns some keys, and knows for each what may be stored there."""

    def __init__(self, number):
        self.random = random.Random(number)
        self.number = number
        self.count = 0
        # Key -> the possible values. Several, if we never got an answer.
        self.possible = {f"{number}/{i}": {None} for i in range(KEYS_PER_CLIENT)}
        self.confirmed = 0

    def run(self, s3, stop):
        while not stop.is_set():
            key = self.random.choice(list(self.possible))
            self.count += 1
            value = None
            if self.random.random() < 0.8:
                value = (f"{self.number}-{self.count}", self.random.choice(SIZES))
            self.possible[key] = self.possible[key] | {value}
            try:
                if value is None:
                    s3.delete_object(Bucket=BUCKET, Key=key)
                else:
                    s3.put_object(Bucket=BUCKET, Key=key, Body=content(*value))
            except Exception:
                if not stop.wait(0.01):
                    continue
                return
            self.possible[key] = {value}
            self.confirmed += 1

    def check(self, s3):
        for key, possible in self.possible.items():
            try:
                found = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            except s3.exceptions.NoSuchKey:
                found = None
            fits = {v for v in possible if (None if v is None else content(*v)) == found}
            assert fits, f"{key}: found {found and len(found)} bytes, expected {possible}"
            self.possible[key] = fits


def check_all(s3, writers):
    with concurrent.futures.ThreadPoolExecutor(CLIENTS) as pool:
        list(pool.map(lambda w: w.check(s3), writers))
    listed = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET):
        listed |= {o["Key"] for o in page.get("Contents", [])}
    expected = {k for w in writers for k, v in w.possible.items() if v != {None}}
    assert listed == expected


def main():
    seed = int(os.environ.get("SEED", time.time()))
    print("seed", seed)
    moment = random.Random(seed)
    s3 = client()
    s3.create_bucket(Bucket=BUCKET)
    writers = [Writer(seed * 100 + i) for i in range(CLIENTS)]
    for round_number in range(int(sys.argv[1])):
        stop = threading.Event()
        threads = [threading.Thread(target=w.run, args=(s3, stop)) for w in writers]
        for t in threads:
            t.start()
        time.sleep(moment.uniform(0.3, 2))
        compose("kill", "-s", "KILL")
        stop.set()
        for t in threads:
            t.join()
        compose("up", "-d", "--no-build", "--wait", "--wait-timeout", "60")
        check_all(s3, writers)
        print(f"round {round_number}: {sum(w.confirmed for w in writers)} confirmed writes")
    compose("stop")
    compose("run", "--rm", "afs", "rebuild-index")
    compose("up", "-d", "--no-build", "--wait", "--wait-timeout", "60")
    check_all(s3, writers)
    print("index rebuilt")


main()
