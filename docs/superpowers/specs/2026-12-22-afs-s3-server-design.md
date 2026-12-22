# AFS: S3 server hiệu năng cao (Rust + asm), giai đoạn 1

Trạng thái: đã duyệt. Ngày: 2026-12-22. Cập nhật theo số đo của plan 3: 2026-12-23.

**Nguyên tắc ưu tiên:** tốc độ đọc ghi đứng trước, chỉ sau an toàn dữ liệu và tương thích S3. Khi phải chọn, chọn theo số đo.

Mục đánh dấu **[đề xuất]** là lựa chọn của người viết design, chưa được xác nhận riêng.

## 1. Mục đích

Xây một server lưu trữ object tương thích S3, cùng loại với MinIO và RustFS, nhằm đạt **hiệu năng thô cao nhất có thể** khi chạy trong Docker.

Người dùng đã chốt:

- Rust cho phần lớn server, asm cho phần tính toán nóng.
- Metadata nằm trong LSM-tree trên đĩa, không giữ toàn bộ key trong RAM.
- Chạy trên Docker, phát triển và chạy trên WSL.

## 2. Phạm vi giai đoạn 1

**Mục tiêu:** một node, một thư mục dữ liệu, dùng được với `aws s3`, `aws s3api`, `mc` và boto3.

**Không làm ở giai đoạn 1:** TLS, erasure coding, nhiều node, web console, IAM nhiều người dùng, bucket policy, versioning, lifecycle, object lock, mã hóa phía server, quét lỗi bit nền, ARM64, Windows native.

**Coi là thất bại nếu:**

- Mất object đã trả 200 ở chế độ an toàn mặc định, kể cả khi tiến trình bị kill hoặc máy mất điện.
- Request không có chữ ký hợp lệ đọc, ghi được dữ liệu hoặc làm sập server.
- Nhanh nhờ bỏ bớt việc mà đối thủ vẫn làm (bỏ fsync, bỏ kiểm tra chữ ký) rồi đem so sánh như ngang hàng.

### API

| Nhóm | Thao tác |
|---|---|
| Bucket | ListBuckets, CreateBucket, HeadBucket, DeleteBucket, GetBucketLocation |
| Object | PutObject, GetObject, HeadObject, DeleteObject, DeleteObjects, CopyObject |
| Liệt kê | ListObjects, ListObjectsV2 (prefix, delimiter, phân trang, `encoding-type=url`) |
| Multipart | Create, UploadPart, UploadPartCopy, Complete, Abort, ListParts, ListMultipartUploads |
| Truy vấn cấu hình | GetBucketVersioning trả trạng thái chưa bật. Cấu hình khác trả đúng mã lỗi S3 "không tồn tại" tương ứng, hoặc `NotImplemented` |

- GetObject và HeadObject hỗ trợ một `Range` và các header `If-Match`, `If-None-Match`, `If-Modified-Since`, `If-Unmodified-Since`.
- PutObject hỗ trợ `If-None-Match: *` để không ghi đè.
- Hỗ trợ path-style và virtual-hosted-style (khi có `AFS_DOMAIN`).
- Giữ lại `Content-Type`, `Content-Encoding`, `Content-Disposition`, `Content-Language`, `Cache-Control`, `Expires` và `x-amz-meta-*` (tổng metadata người dùng tối đa 2 KiB).

### Xác thực và toàn vẹn

- SigV4 qua header `Authorization` và qua presigned URL. Không hỗ trợ SigV2.
- Các dạng `x-amz-content-sha256`: hash cụ thể, `UNSIGNED-PAYLOAD`, `STREAMING-AWS4-HMAC-SHA256-PAYLOAD`, `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`, `STREAMING-UNSIGNED-PAYLOAD-TRAILER`.
- Checksum: CRC32, CRC32C, CRC64NVME, SHA-1, SHA-256, gửi qua header hoặc trailer. Sai thì từ chối, không lưu object.
- Một cặp khóa gốc, đọc từ biến môi trường. Lệch giờ tối đa 15 phút. So sánh chữ ký trong thời gian hằng định.

## 3. Nền tảng

| Hạng mục | Giá trị |
|---|---|
| Đích | Linux x86-64, kernel tối thiểu 6.1 **[đề xuất]** |
| Ngôn ngữ | Rust stable, edition 2024 |
| Asm | `asm!` cú pháp Intel ngay trong Rust, không cần cài thêm assembler |
| CPU | Chạy trên mọi x86-64-v2. AVX2, SHA-NI, AVX-512, VPCLMULQDQ dò lúc khởi động |
| Máy phát triển | i5-11400H 12 luồng, WSL2 Ubuntu 22.04 kernel 6.18, RAM 15 GiB, ext4 còn khoảng 33 GiB |

- Mã nguồn nằm trên ổ Windows, mở từ WSL qua `/mnt/c`. File build và dữ liệu nằm trên ext4 của WSL (`~/afs-build`, `~/afs-data`), vì `/mnt/c` đi qua 9p và chậm.
- File nguồn dùng LF, ép bằng `.gitattributes`.

## 4. Các hướng đã cân nhắc

| Hướng | Đánh đổi | Kết quả |
|---|---|---|
| Thuần asm + io_uring | Tốn công nhất, lỗi bộ nhớ dễ thành lỗ hổng, ước tính không nhanh hơn đáng kể | Chọn lúc đầu, sau đó loại |
| **Rust + asm cho phần nóng** | Không còn 100% asm; ít rủi ro hơn; dùng được thư viện có sẵn | **Người dùng chọn** |
| DPDK/SPDK | Trần cao nhất; cần đặc quyền, NIC và NVMe riêng; không hợp WSL2 | Loại |

| Metadata | Đánh đổi | Kết quả |
|---|---|---|
| Index trong RAM | Nhanh nhất, số object bị RAM giới hạn | Loại |
| SQLite + file | Đơn giản, chỉ một luồng ghi tại một thời điểm | Loại |
| Một file metadata mỗi object (kiểu MinIO) | Dễ sửa, tốn fsync và liệt kê chậm | Loại |
| **LSM-tree** | Số object bị đĩa giới hạn; tốn thêm I/O gộp file nền | **Người dùng chọn** |

## 5. Kiến trúc

```
        cổng 9000 (SO_REUSEPORT)
     ┌──────────┬──────────┬──────────┐
  worker 0   worker 1   ...        worker N-1     mỗi worker ghim một core
  io_uring   io_uring              io_uring       ring, buffer, connection riêng
  HTTP → SigV4 → S3 → lưu trữ
     └──────────┴────┬─────┴──────────┘
              luồng log (dùng chung)              ghi nối đuôi, gom fdatasync của mọi worker
              RocksDB (metadata, dùng chung)
```

### Các crate

| Crate | Trách nhiệm | Phụ thuộc |
|---|---|---|
| `afs-hash` | Hàm băm và CRC, asm cùng bản Rust đối chiếu, chọn theo CPU | không |
| `afs-io` | Vòng lặp mỗi core, buffer, mạng và file; backend io_uring và epoll chung giao diện | không |
| `afs-http` | Phân tích request, aws-chunked, keep-alive, response | không |
| `afs-auth` | SigV4, presigned, chữ ký từng chunk | `afs-hash` |
| `afs-store` | Log, blob, metadata, khôi phục, dọn rác | `afs-hash`, `afs-io` |
| `afs-s3` | Định tuyến, logic API, XML, mã lỗi | các crate trên |
| `afs` | File chạy: cấu hình, khởi động, tín hiệu, healthcheck | `afs-s3` |

`unsafe` chỉ được phép trong `afs-hash` và `afs-io`. Các crate khác đặt `#![forbid(unsafe_code)]`.

### Phần viết bằng asm

| Hàm | Kỹ thuật |
|---|---|
| MD5 nhiều luồng dữ liệu | 16 làn AVX-512 (13,7 GB/s) hoặc 8 làn AVX2 (5,5 GB/s), so với 0,71 GB/s của thư viện. Mỗi worker gom các connection đang chờ băm vào một lô |

- SHA-256, SHA-1 và CRC dùng thư viện. CRC của thư viện đã đạt khoảng 60 GB/s. MD5 đan xen SHA-256 không làm, vì MD5 nhiều làn đã đưa phần MD5 xuống dưới phần SHA-256.
- Mỗi hàm asm có bản tham chiếu bằng Rust hoặc thư viện, và **chỉ được giữ nếu benchmark nhanh hơn** thư viện tốt nhất hiện có.
- I/O không viết bằng asm: thời gian nằm trong kernel và ổ đĩa.

### Đường GET

1. Tra metadata chỉ trong cache của RocksDB. Nếu không có, chuyển sang nhóm luồng phụ để không chặn worker.
2. Object nhỏ: đọc vào buffer rồi gửi cùng header trong một lần.
3. Object lớn: `splice` từ page cache sang socket, không copy qua user space.

### Đường PUT

1. Nhận vào buffer, tính hash theo từng lát tối đa 256 KiB để không chặn connection khác.
2. Ghi xuống đĩa, kiểm tra kích thước, hash và chữ ký.
3. Commit theo mục 6 rồi mới trả 200.

Mỗi worker có hạn mức buffer và connection cố định. Vượt hạn mức thì trả `503 SlowDown`, không cấp thêm bộ nhớ.

## 6. Lưu trữ

```
/data/
  format                 phiên bản định dạng, ID ổ
  lock                   flock, chặn hai tiến trình cùng dùng
  meta/                  RocksDB
  log/<n>.seg            segment 256 MiB (AFS_SEGMENT_SIZE), ghi nối đuôi
  blob/<xx>/<id>         dữ liệu object lớn hơn 128 KiB, một file mỗi object hoặc part
```

- **Log là nguồn sự thật.** Bản ghi gồm magic, phiên bản, loại, độ dài, mã shard (luôn bằng 0 ở giai đoạn 1, chừa cho nhiều node), số thứ tự toàn cục 64-bit, bucket, key, metadata, dữ liệu nhúng (≤128 KiB) hoặc danh sách ID blob, và CRC32C.
- **Loại bản ghi:** tạo bucket, xóa bucket, put, delete, tạo multipart, part, hoàn tất, hủy.
- **RocksDB** lưu key → metadata và vị trí bản ghi trong log. WAL của nó tắt, vì log đã làm việc đó; nhờ vậy không ghi hai lần. Các column family được flush nguyên tử.
- **Một RocksDB dùng chung cho mọi bucket.** Key có dạng `<mã bucket 8 byte><key object>`, nên key của một bucket nằm liền nhau và có bloom filter theo tiền tố bucket. Không tạo column family theo bucket, vì mỗi cái cần memtable và file riêng. Nếu benchmark cho thấy các bucket làm chậm nhau thì chia thành số shard cố định theo hash.
- **Cách ly giữa các bucket:** mã bucket không bao giờ cấp lại; key RocksDB chỉ được tạo ở một hàm duy nhất; mọi lần quét đặt `iterate_upper_bound`; token phân trang chỉ chứa key, còn mã bucket luôn lấy từ bucket đã kiểm tra quyền. Có test cho các bucket có mã liền kề và token bị sửa.
- **Commit:** ghi blob → `fdatasync` blob → `fsync` thư mục blob → ghi bản ghi log → `fdatasync` log → cập nhật RocksDB → trả lời. Các PUT đang chờ trên mọi worker dùng chung một lần `fdatasync` log. **Chỉ có một log:** trên máy phát triển, PUT 4 KiB ở 64 kết nối đạt 21,9 nghìn/giây với 1 log, 19,2 với 2, 15,4 với 4 và 8,5 với 12, vì nhiều `fdatasync` cùng lúc làm chậm nhau.
- **Ghi đè đồng thời:** kiểm tra điều kiện, ghi log và cập nhật metadata nằm trong một khóa theo key. Số thứ tự do luồng log cấp nên luôn tăng dọc theo log.
- **`If-None-Match: *`:** kiểm tra dưới khóa của key, giữ tới khi commit xong.
- **Multipart hoàn tất:** chỉ ghi danh sách blob của các part, không copy dữ liệu. Part nhỏ hơn hoặc bằng 128 KiB cũng lưu thành blob. ETag theo công thức S3: MD5 của chuỗi MD5 các part, kèm `-<số part>`.
- **Copy:** thêm hard link tới blob, vì blob không bao giờ đổi. Giữ nguyên ETag và kích thước part của bản gốc.
- **Checkpoint:** vị trí log đã áp dụng được ghi cùng mỗi lần cập nhật RocksDB, nên luôn khớp với những gì đã flush.
- **Khôi phục:** đọc lại log từ checkpoint và áp dụng theo số thứ tự; áp dụng lại nhiều lần vẫn ra cùng kết quả. Bản ghi hỏng ở đuôi segment đang ghi dở thì cắt bỏ. Hỏng ở giữa log thì dừng và báo vị trí. Blob không có gì trỏ tới thì xóa.
- **Dựng lại metadata:** `afs rebuild-index` tạo lại `meta/` từ toàn bộ log khi RocksDB hỏng.
- **Dọn rác:** segment cũ nhất được dọn trước: bản ghi còn sống được ghi lại như một thao tác mới ở cuối log, dưới khóa của key; sau đó flush RocksDB rồi mới xóa segment. Vì luôn dọn từ cũ đến mới, bản ghi delete bỏ được mà object không sống lại. Bắt đầu khi log dùng hơn 2 lần phần sống cộng 3 segment, nên khuếch đại ghi có trần. File đang được đọc chỉ xóa khi hết người đọc.
- **Lỗi đĩa:** `fdatasync` lỗi thì tiến trình thoát, vì không còn biết dữ liệu nào đã xuống đĩa. Đĩa gần đầy thì PUT trả lỗi 507 từ một ngưỡng dự trữ, để DELETE, dọn rác và RocksDB vẫn còn chỗ ghi.

### Giữ tốc độ ổn định theo thời gian

Mục tiêu là tốc độ đọc ghi không tụt dần khi dữ liệu bị ghi đè và xóa nhiều. Mọi việc dưới đây tự chạy nền.

- **Chống phân mảnh từ đầu:** blob biết trước kích thước được `fallocate` đủ chỗ trước khi ghi. Segment luôn cấp phát trọn 256 MiB.
- **Tự dồn segment:** đây là bước dọn rác ở trên. Nó nghỉ xen kẽ để nhường request, và chạy hết tốc lực khi log dùng hơn 3 lần phần sống cộng 12 segment hoặc khi đĩa gần đầy.
- **Ghi số 0 từ trước:** một luồng nền ghi đầy số 0 vào segment kế tiếp, nên `fdatasync` không phải cập nhật metadata của ext4 (0,65 ms thay vì 1,42 ms). Đổi lại, log ghi xuống ổ gấp đôi. Cách này thay cho việc tái dùng segment, vì cùng lợi ích mà không cần theo dõi người đang đọc.
- **Xóa blob ở một luồng riêng**, nên không làm request phải chờ.
- **TRIM do máy chủ chạy, không phải AFS:** lệnh TRIM cả ổ (`FITRIM`) cần quyền `CAP_SYS_ADMIN`, trái với việc container bỏ mọi capability. Tài liệu triển khai hướng dẫn bật `fstrim.timer`. Ổ WSL hiện tại đã mount với `discard`, nên tự TRIM khi xóa file.
- **Không dồn lại blob lớn đã ghi:** trên SSD lợi ích nhỏ mà tốn thêm lượt ghi. Chỉ xem lại nếu benchmark dài cho thấy blob phân mảnh nhiều (đo bằng `filefrag`).

**Chi phí cần biết:** RAM chính dành cho cache và bộ lọc của RocksDB, đặt bằng `AFS_META_CACHE`. RocksDB là thư viện C++, nên làm build lâu hơn và image lớn hơn. Đổi lại, nó cho phép đọc chỉ trong cache và tắt WAL, hai điều design này cần.

## 7. Cấu hình

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `AFS_ACCESS_KEY`, `AFS_SECRET_KEY` | không có | Bắt buộc. Thiếu thì không khởi động |
| `AFS_ADDR` | `0.0.0.0:9000` | Địa chỉ lắng nghe |
| `AFS_DATA` | `/data` | Thư mục dữ liệu |
| `AFS_REGION` | `us-east-1` | Region dùng để kiểm tra chữ ký |
| `AFS_WORKERS` | số CPU được cấp | Số worker |
| `AFS_META_CACHE` | `512MiB` | Cache của RocksDB |
| `AFS_SEGMENT_SIZE` | `256MiB` | Kích thước một file log, từ 1 MiB đến 1 GiB |
| `AFS_IO` | `auto` | `auto`, `uring`, `epoll` |
| `AFS_SYNC` | `always` | `always` an toàn; `none` nhanh hơn, có thể mất dữ liệu vừa ghi khi mất điện |
| `AFS_ETAG` | `md5` | `md5` tương thích; `fast` bỏ MD5, ETag có dạng `<32 hex>-1` |
| `AFS_DOMAIN` | trống | Tên miền cho virtual-hosted-style |

`AFS_ETAG=fast` có mặt vì MD5 của một luồng dữ liệu không song song hóa được, nên là nút thắt khi một client PUT file lớn. MD5 nhiều làn chỉ giúp khi có nhiều PUT cùng lúc.

## 8. Docker

- Build nhiều tầng; tầng cuối là image distroless có glibc và libstdc++, không có shell.
- Chạy bằng user không phải root, hệ thống file gốc chỉ đọc, bỏ mọi capability.
- Kèm `seccomp.json`: profile mặc định của Docker cộng `io_uring_setup`, `io_uring_enter`, `io_uring_register`. Docker chặn io_uring mặc định vì từng bị lợi dụng để thoát container, nên bật nó là **đánh đổi bảo mật lấy tốc độ**. Không dùng profile này thì server tự chạy bằng epoll và ghi rõ trong log.
- Compose đặt `memlock` không giới hạn, `nofile` 1048576, volume có tên cho `/data`, và network `host` để bỏ chi phí NAT.
- Dùng gói `docker.io` trong WSL. Docker Desktop không nằm trong phạm vi, vì có báo cáo nó chặn io_uring kể cả khi tắt seccomp.
- `SIGTERM`: ngừng nhận kết nối, chờ request đang chạy tối đa 10 giây, sync log, thoát mã 0.
- Lệnh `afs healthcheck` dùng cho `HEALTHCHECK`.

## 9. An toàn

- Fuzz bằng `cargo-fuzz`: HTTP, URI, chunk, XML, bản ghi log.
- Chạy test của `afs-hash` với buffer đặt sát guard page để bắt asm đọc hoặc ghi quá biên.
- Giới hạn: header 16 KiB, key 1024 byte, XML 8 MiB, một PUT 5 GiB, 10000 part, timeout header 10 giây, kết nối rảnh 60 giây.

## 10. Kiểm thử

| Lớp | Cách làm |
|---|---|
| Asm | So với bản tham chiếu ở mọi độ dài 0-1024 và mọi độ lệch căn chỉnh, thêm dữ liệu ngẫu nhiên lớn, trên từng mức CPU mà máy có |
| SigV4 | Vector mẫu của AWS và đối chiếu với botocore |
| API | pytest + boto3, thêm kịch bản `aws` CLI và `mc`. Chạy trên cả hai backend I/O |
| Độ bền | Kill -9 ngẫu nhiên khi đang ghi, khởi động lại, kiểm tra mọi object đã trả 200. Cắt log tại từng byte của bản ghi cuối. So `rebuild-index` với metadata gốc |
| Bảo mật | Fuzz, chữ ký sai, request thiếu và thừa byte, kết nối nhỏ giọt |

Kill -9 không mô phỏng được mất điện. Thứ tự fsync được kiểm tra riêng bằng `strace`.

## 11. Tiêu chí hiệu năng

Đo bằng `warp`, trên cùng máy, cùng ổ, cùng mức đồng thời, cùng mức an toàn dữ liệu, mỗi kịch bản chạy ba lần và lấy trung vị.

| Kịch bản | Kích thước | Mục tiêu |
|---|---|---|
| GET, PUT nhỏ | 4 KiB | Cao hơn cả MinIO và RustFS về ops/s, p99 không tệ hơn |
| GET, PUT vừa | 1 MiB | Cao hơn cả hai về MB/s |
| GET, PUT lớn | 64 MiB multipart | Cao hơn cả hai về MB/s |

- **Chạy bền [đề xuất]:** nạp đầy 70% dung lượng thử nghiệm, ghi đè và xóa liên tục 30 phút với dọn rác bật. Thông lượng không giảm quá 20% so với lúc mới, p99 không quá gấp đôi.
- Báo cáo riêng cho `AFS_SYNC=none`, `AFS_ETAG=fast` và epoll; không trộn vào bảng so sánh chính.
- Repo MinIO cộng đồng đã được lưu trữ và ngừng phát hành image, nên mốc so sánh là bản cuối, tự build từ nguồn hoặc lấy image của bên thứ ba, ghi rõ phiên bản.
- **Giới hạn:** trên WSL2, ổ là đĩa ảo và máy tạo tải chạy chung CPU với server. Số đo chỉ dùng để so tương đối, không đại diện cho server thật có NVMe và mạng nhanh.

## 12. Chia plan

Mỗi plan tạo ra phần mềm chạy được và được duyệt riêng:

1. **Nền tảng:** workspace, `afs-io`, `afs-http`, `afs-auth`, băm bằng thư viện. Kết quả: ListBuckets rỗng có kiểm tra chữ ký thật, chạy trong Docker trên cả hai backend.
2. **Lưu trữ và object:** `afs-store`, khôi phục, API bucket, object và liệt kê. Kết quả: `aws s3 cp`, `ls`, `rm` chạy được và qua test kill -9.
3. **Hoàn thiện:** multipart, copy, dọn rác, fuzz, benchmark gốc, rồi các hàm asm được chứng minh bằng số đo.

Asm làm cuối vì khi đó đã có server thật và số đo gốc để biết hàm nào đáng viết.

Sau giai đoạn 1, mỗi phần sau có design riêng: erasure coding (cũng dùng asm), nhiều node, IAM và policy, versioning, web console.

## 13. Để người viết plan quyết định

Runtime io_uring dùng thư viện có sẵn (monoio, compio) hay lớp mỏng trên crate `io-uring`, chọn theo tình trạng bảo trì, hỗ trợ `splice` và epoll; cỡ và số lượng buffer; cấu hình RocksDB; chu kỳ checkpoint. Ngưỡng 128 KiB và `splice` phải được xác nhận lại bằng benchmark ở plan 3.
