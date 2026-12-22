# Benchmarks

Measured on 2026-12-23 with [warp](https://github.com/minio/warp), each number
the median of three runs of 8 seconds, with the servers taking turns.

**Read these as a comparison, not as what your server will do.** This was a
laptop (Core i5-11400H, 6 cores with 12 threads, 15 GiB of memory) in WSL2 with
kernel 6.18, on a virtual disk with ext4, and warp took its share of the same
processor. Reads came from the page cache.

| Server | Version |
|---|---|
| AFS | `7eda59a`, io_uring, default settings (the endurance test: `780e5c9`) |
| MinIO | `RELEASE.2025-07-23`, image `bitnamilegacy/minio:2025.7.23-debian-12-r5`, one drive |
| RustFS | 1.1.0, image `rustfs/rustfs:latest`, one drive |

All ran in Docker with host networking and the same kind of data directory, and
all three put an object on the disk before they confirm it. We counted the calls
with `strace`: RustFS syncs files and directories, AFS files and, for objects
above 128 KiB, directories, MinIO only files.

## AFS, MinIO and RustFS

| | Connections | AFS | MinIO | RustFS |
|---|---|---|---|---|
| PUT 4 KiB, objects/s | 64 | **13,529** | 2,507 | 1,132 |
| GET 4 KiB, objects/s | 64 | **44,828** | 18,828 | 26,275 |
| PUT 1 MiB, MiB/s | 32 | **514** | 503 | 322 |
| GET 1 MiB, MiB/s | 32 | **11,219** | 3,546 | 2,779 |
| PUT 64 MiB in parts, MiB/s | 4 | **638** | 592 | 489 |
| GET 64 MiB, MiB/s | 4 | **11,080** | 6,550 | 3,104 |

Latency of requests, median / 99th percentile in ms:

| | AFS | MinIO | RustFS |
|---|---|---|---|
| PUT 4 KiB | 3.7 / 12.5 | 17.9 / 68.5 | 48.6 / 117.8 |
| GET 4 KiB | 0.2 / 4.4 | 3.0 / 11.5 | 2.2 / 7.2 |
| PUT 1 MiB | 53 / 280 | 59 / 328 | 83 / 363 |
| GET 1 MiB | 2.1 / 9.7 | 8.2 / 25 | 11 / 23 |
| PUT 64 MiB | 397 / **658** | 426 / **501** | 517 / 577 |
| GET 64 MiB | 23 / 31 | 39 / 47 | 82 / 101 |

Where AFS does not win:

- **Large PUTs are limited by the disk**, which takes 510 to 825 MB/s of random
  data from `dd`. The lead over MinIO there, 2 % at 1 MiB and 8 % at 64 MiB, says
  little about a faster disk.
- **The slowest PUTs of 64 MiB** take longer than those of both others.
- Small PUTs vary with the state of the disk: AFS did between 10,000 and 21,000
  objects/s on different occasions. Compare only numbers from the same table.
- One client that uploads one large object gets no more than the 0.7 GB/s that a
  single MD5 allows, unless `AFS_ETAG=fast` is set or it uploads in parts.

## Other settings of AFS

Measured later, with runs of 6 seconds, so only comparable among themselves.
Not every server in the table above offers these, and `AFS_SYNC=none` is not safe
when the power fails.

| | Default | `AFS_SYNC=none` | `AFS_ETAG=fast` | `AFS_IO=epoll` |
|---|---|---|---|---|
| PUT 4 KiB, objects/s | 10,373 | 26,552 | 10,102 | 10,517 |
| GET 4 KiB, objects/s | 39,968 | 44,071 | 42,943 | 42,239 |
| PUT 1 MiB, MiB/s | 513 | 511 | 485 | 506 |
| GET 1 MiB, MiB/s | 11,188 | 11,653 | 11,735 | 6,003 |
| PUT 64 MiB, MiB/s | 650 | 671 | 668 | 622 |
| GET 64 MiB, MiB/s | 11,239 | 11,592 | 11,596 | 8,665 |

io_uring pays off when large objects are read. Otherwise epoll is as fast here.

## MD5 of many uploads at once

Every S3 object has the MD5 of its content as its ETag. AFS computes up to 16 of
them side by side with AVX-512, or 8 with AVX2:

| Contents at once | 1 | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| Library (`md-5`), GB/s | 0.71 | 0.71 | 0.71 | 0.71 | 0.71 |
| AVX2, GB/s | 0.71 | 1.4 | 2.7 | 5.5 | 5.5 |
| AVX-512, GB/s | 0.87 | 1.7 | 3.5 | 7.0 | 13.7 |

What that does for PUTs, with 2 workers, data in memory and no syncs, so that
the processor is the limit:

| | Before | With it |
|---|---|---|
| 1 MiB, 32 connections | 0.94 GB/s | 2.5 GB/s |
| 64 KiB, 64 connections | 0.75 GB/s | 1.4 GB/s |
| 4 KiB, 64 connections | 33,300/s | 50,200/s |

With 12 workers, and the client on the same machine, it was 12 % at 1 MiB and
nothing at 4 KiB.

## Choices settled by measuring

- **One log for all workers.** PUTs of 4 KiB from 64 connections: 21,900/s with
  one log, 19,200 with 2, 15,400 with 4, and 8,500 with one for each worker.
- **Objects up to 128 KiB go into the log.** With a limit of 32 KiB, PUTs of
  64 KiB drop from 4,900/s to 2,700/s. A limit of 512 KiB gains 7 % for PUTs of
  256 KiB, less than the runs differ.

## Half an hour of overwriting and deleting

60,000 objects (94 % of 4 KiB, 5.5 % of 64 KiB, 0.5 % of 1 MiB), 8 connections
as fast as they can: 45 % PUT, 45 % GET, 10 % DELETE at random, and every byte
that comes back is compared. AFS cleans its log all the while.

In memory (tmpfs), so that AFS is measured and not the disk:

| | First minute | Last minute |
|---|---|---|
| PUT, objects/s | 23,341 | 19,821 (−15 %) |
| PUT, 99th percentile | 0.49 ms | 0.62 ms |
| GET, objects/s | 22,321 | 19,829 (−11 %) |
| Log on the disk | 1.5 GiB | 1.75 GiB |

That was 84 million requests, and 1,102 log files of 256 MiB written, cleaned
and deleted. Nothing was lost or wrong. Most of the drop came at once after 12
minutes; we did not find out whether it was the processor getting warm. Memory
stayed at 640 MB, most of which is the cache of the index (`AFS_META_CACHE`).

**On the laptop's disk the same test falls from 3,000 to about 650 PUTs/s after
4 minutes, and it is the disk that does.** When it happened we froze AFS: a new
and empty AFS was just as slow, and so were plain writes of 16 KiB with
`fdatasync`, at 2.6 ms instead of 0.7 ms and with a 99th percentile of 34 ms
instead of 1.5 ms. Such drives have a fast write cache, which was full after 15
GB. Use a drive made for constant writing if that is what you need.
