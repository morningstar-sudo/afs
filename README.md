# AFS

An S3-compatible object storage server in Rust, built for raw read and write
speed: one worker per core, io_uring, and assembly for hot computation.

**Status: early development. It cannot store objects yet.** So far it verifies
AWS Signature V4 (headers and presigned URLs) and answers ListBuckets with an
empty list. The design is in [docs/superpowers/specs](docs/superpowers/specs).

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
~/afs-venv/bin/pytest tests/e2e    # needs a server with the keys in conftest.py
```
