# AFS

An S3-compatible object storage server in Rust, built for raw read and write
speed: one worker per core, io_uring, and assembly for hot computation.

On the same machine and with the same promises about what is on disk, it did 5
times as many small PUTs per second as MinIO, and 1.7 to 3.2 times as many GETs. How
that was measured, and where AFS does not win: [docs/benchmarks.md](docs/benchmarks.md).

**Status: early development. Do not trust it with your only copy of anything.**
The format of the data on disk may still change. The design is in
[docs/superpowers/specs](docs/superpowers/specs).

What works: buckets, PutObject (all checksum algorithms and signed, unsigned
and streamed bodies, conditional writes), GetObject and HeadObject (ranges,
conditions, presigned URLs), CopyObject, multipart uploads (also from parts of
other objects), DeleteObject(s), ListObjects and ListObjectsV2.

What does not: versioning, tags, ACLs, policies and encryption. Such requests
get `NotImplemented`. Uploads that nobody completes stay until they are aborted.

## Run

Needs Docker on Linux, kernel 6.1 or newer.

```sh
export AFS_ACCESS_KEY=... AFS_SECRET_KEY=...
docker compose -f docker/compose.yaml up --build -d
aws --endpoint-url http://127.0.0.1:9000 s3 ls
```

The log says which I/O backend is in use, `io_uring` or `epoll`. AFS speaks
plain HTTP; put a TLS proxy in front of it on any network you do not trust.

| Variable | Default | |
|---|---|---|
| `AFS_ACCESS_KEY`, `AFS_SECRET_KEY` | none | Required |
| `AFS_ADDR` | `0.0.0.0:9000` | Listen address |
| `AFS_REGION` | `us-east-1` | Region that signatures must name |
| `AFS_WORKERS` | CPUs available | Number of workers |
| `AFS_IO` | `auto` | `auto`, `uring` or `epoll` |
| `AFS_DATA` | `/data` | Data directory, on ext4 or XFS |
| `AFS_META_CACHE` | `512MiB` | Memory for the cache of the index |
| `AFS_SEGMENT_SIZE` | `256MiB` | Size of one log file. The log takes up to a few of them more than the data in it |
| `AFS_SYNC` | `always` | `none` does not wait for the disk: fast, but a power failure can lose or damage recent writes |
| `AFS_ETAG` | `md5` | `fast` makes ETags from a CRC-64 instead, which speeds up single large uploads |
| `AFS_DOMAIN` | none | Also accept `<bucket>.<domain>` as host name |

### How data is stored

Objects up to 128 KiB go into an append-only log, larger ones into files of
their own. A write is confirmed once `fdatasync` has put it on the disk; many
writes share one sync. Space in the log that was used by replaced and deleted
objects is reclaimed in the background. The index is a single LSM tree (RocksDB) for all buckets.
Everything in it is also in the log, so a lost or damaged index can be made anew
while the server is stopped:

```sh
docker compose -f docker/compose.yaml stop
docker compose -f docker/compose.yaml run --rm afs rebuild-index
docker compose -f docker/compose.yaml up -d
```

### io_uring and seccomp

Docker blocks io_uring by default, because kernel bugs in it have been used to
escape containers. `docker/seccomp.json` is Docker's default profile
([moby/profiles](https://github.com/moby/profiles) at `8c7b0d2`) with the three
io_uring calls allowed: **it trades some isolation for speed**. Remove the
`seccomp=` line from `docker/compose.yaml` to keep Docker's default, and AFS
falls back to epoll.

## Develop

```sh
bash scripts/setup-wsl.sh          # Ubuntu 22.04 or WSL: Rust, Docker, Python
export CARGO_TARGET_DIR=~/afs-build
cargo test --workspace
docker build -f docker/Dockerfile -t afs:dev .
PYTHON=~/afs-venv/bin/python bash tests/e2e/run.sh uring    # or epoll
cargo install cargo-fuzz                                    # needs clang
RUSTC_BOOTSTRAP=1 cargo fuzz run head -- -max_total_time=60 # see fuzz/
```
