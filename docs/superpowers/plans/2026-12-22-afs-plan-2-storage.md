# AFS Plan 2: Lưu trữ và object - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** AFS lưu, đọc, liệt kê và xóa object bền vững: `aws s3 cp`, `ls`, `rm` chạy được và không mất object đã trả 200 khi bị kill -9.

**Architecture:** Mỗi worker có một luồng log ghi nối đuôi riêng và gom nhiều commit vào một lần `fdatasync`. Metadata nằm trong một RocksDB dùng chung, WAL tắt; vị trí log đã áp dụng được ghi trong cùng `WriteBatch` với dữ liệu, nên bản RocksDB nào còn lại sau sự cố cũng tự biết phải đọc lại log từ đâu. Body đi theo dòng, không gom hết vào RAM.

**Tech Stack:** Như plan 1, thêm rocksdb 0.25.0, arc-swap 1.9, crc-fast 1.10, md-5, sha1, base64, memchr, rustix.

**Spec:** [2026-12-22-afs-s3-server-design.md](../specs/2026-12-22-afs-s3-server-design.md)

## Global Constraints

- Mọi ràng buộc của plan 1 vẫn áp dụng (unsafe chỉ trong `afs-hash` và `afs-io`, commit không có tên AI, clippy và fmt sạch).
- Object ≤128 KiB nằm trong log; lớn hơn thì thành blob riêng. Segment 256 MiB. Key tối đa 1024 byte. Metadata người dùng tối đa 2 KiB. Một PUT tối đa 5 GiB.
- Thứ tự commit: blob → `fdatasync` blob → `fsync` thư mục blob → bản ghi log → `fdatasync` log → RocksDB → trả lời.
- `fdatasync` lỗi thì tiến trình thoát. Đĩa gần đầy thì PUT trả 507; GET và DELETE vẫn chạy.
- Không có thao tác nào chờ đĩa trên luồng worker, trừ `linkat`, `fallocate` và ghi memtable.

## Các quyết định riêng của plan này

1. **Khóa theo key thay cho so sánh số thứ tự.** Một khóa bất đồng bộ giữ từ lúc cấp số thứ tự tới khi áp dụng xong. Vì vậy với mỗi key, thứ tự áp dụng trùng thứ tự log. Khôi phục chỉ cần trộn các luồng log theo số thứ tự, không cần dấu xóa trong RocksDB. Khóa này cũng làm cho `If-None-Match: *` nguyên tử.
2. **Phân biệt đuôi log dở dang với log hỏng.** Mỗi bản ghi chứa `synced`: vị trí đã `fdatasync` trước khi ghi lô chứa nó. Gặp bản ghi hỏng ở X mà phía sau còn bản ghi hợp lệ có `synced > X` thì dữ liệu đã xác nhận bị hỏng: dừng và báo vị trí. Ngược lại là đuôi dở dang: cắt bỏ.
3. **Blob không tên cho tới khi xong.** Ghi bằng `O_TMPFILE` rồi `linkat`, nên upload dở dang tự biến mất khi sập. Khoảng hở duy nhất là giữa `linkat` và commit log; khởi động sẽ quét hai thư mục blob mới nhất của mỗi luồng để dọn.
4. **ID bucket là số thứ tự của bản ghi tạo ra nó**, nên không bao giờ trùng lại.
5. **Đọc file lớn** bắt đầu bằng đọc vào buffer rồi gửi; `splice` được đo ở Task 7 và chỉ dùng nếu nhanh hơn.

## Review Focus

1. Sập giữa lúc ghi, ở bất kỳ byte nào của bản ghi cuối: khởi động lại được, đủ mọi object đã xác nhận (Task 3, 8).
2. Client ngắt giữa chừng khi PUT, hoặc gửi sai hash: object cũ còn nguyên, không để lại file rác (Task 4, 6).
3. Ghi đè hoặc xóa trong lúc người khác đang tải: người đang tải nhận đủ nội dung cũ, không lẫn (Task 4, 7).
4. Key có ký tự XML, Unicode, `//`, và key nằm sát biên giữa hai bucket: liệt kê đúng, không lọt sang bucket khác (Task 4, 7).
5. Object 0 byte, đúng 128 KiB và 128 KiB + 1; Range ở biên và ngoài biên (Task 6, 7).

## Cấu trúc file

```
crates/afs-hash/src/{lib,stream}.rs     thêm Md5, Sha1, Sha256 dạng dòng, Crc
crates/afs-http/src/chunked.rs          giải mã chunk HTTP và aws-chunked
crates/afs-auth/src/chunk.rs            chữ ký từng chunk và trailer
crates/afs-io/src/lib.rs                khởi tạo theo worker, dò cổng, báo worker chết; re-export file I/O
crates/afs-store/src/lib.rs             Store, StoreWorker, Error
crates/afs-store/src/record.rs          mã hóa bản ghi và metadata
crates/afs-store/src/log.rs             segment, gom commit
crates/afs-store/src/recover.rs         đọc log, trộn luồng, dựng lại
crates/afs-store/src/blob.rs            ghi, đọc, xóa blob
crates/afs-store/src/index.rs           mọi key RocksDB, tra cứu, liệt kê
crates/afs-store/src/locks.rs           khóa theo key
crates/afs-s3/src/{conn,body,lib,bucket,object,list,error,xml,conditions}.rs
tests/e2e/{test_objects,test_buckets,crash}.py
```

---

### Task 1: Băm theo dòng, chunk và chữ ký chunk

**Interfaces (Produces):**
```rust
// afs-hash
pub struct Sha256; pub struct Sha1; pub struct Md5;      // new(), update(&[u8]), finish() -> [u8; N]
pub enum CrcKind { Crc32, Crc32c, Crc64Nvme }
pub struct Crc; impl Crc { fn new(CrcKind); fn update(&[u8]); fn finish(self) -> Vec<u8> }  // big-endian
// afs-http
pub enum ChunkEvent<'a> { NeedMore, Chunk { len: u64, signature: Option<[u8; 32]> }, Data(&'a [u8]),
                          End { trailers: Vec<(String, String)>, signature: Option<[u8; 32]> } }
pub struct ChunkDecoder; impl ChunkDecoder { fn new(); fn step<'a>(&mut self, input: &'a [u8]) -> Result<(usize, ChunkEvent<'a>), ParseError> }
// afs-auth
pub struct ChunkVerifier; impl ChunkVerifier { fn new(&AuthContext);
    fn chunk(&mut self, sha256: &[u8; 32], sig: &[u8; 32]) -> bool; fn trailer(&mut self, canonical: &[u8], sig: &[u8; 32]) -> bool }
```

- [ ] **Step 1:** Test băm: vector chuẩn `"123456789"` (CRC32 `cbf43926`, CRC32C `e3069283`, CRC64NVME `ae8b14860a799888`), MD5 và SHA-1 của `"abc"`, chia dòng ở mọi vị trí cho cùng kết quả.
- [ ] **Step 2:** Test giải mã: ví dụ chunk của AWS; đưa vào từng byte một; trailer; từ chối size hex rỗng, dài quá 16 chữ số, thiếu CRLF, dòng chunk quá 1 KiB, trailer quá 8 KiB.
- [ ] **Step 3:** Test chữ ký chunk bằng ví dụ 66560 byte trong tài liệu AWS (seed `4f232c43…`, các chunk `ad80c730…`, `0055627c…`, `b6c6ea8a…`), kiểm tra lại bằng Python như plan 1. Sai một bit hoặc đổi thứ tự thì từ chối.
- [ ] **Step 4:** Viết code, chạy pass, commit `feat: add streaming hashes and chunked body decoding`.

---

### Task 2: `afs-io` cho lưu trữ

**Interfaces (Produces):** `Server::start(cfg, shutdown, init)` với `init: Fn(usize) -> io::Result<H> + Clone + Send`, `H: Fn(Conn) -> Fut + 'static` tạo trên luồng worker, trong runtime của nó. `Shutdown::wait_blocking()`. Re-export `File`, `OpenOptions`, `AsyncReadAt`, `AsyncWriteAt`, `spawn`, `spawn_blocking`.

- [ ] **Step 1:** Test: `init` chạy đúng một lần mỗi worker và lỗi của nó làm `start` lỗi; server thứ hai trên cùng cổng lỗi `AddrInUse`; worker panic ngoài connection thì `Shutdown` tự kích hoạt và `join` trả `false`.
- [ ] **Step 2:** Viết code. Dò cổng bằng một `bind` không có `SO_REUSEPORT` trước khi chạy worker. Lỗi `accept` ghi log tối đa mỗi 10 giây một dòng.
- [ ] **Step 3:** Pass, commit `feat(io): per-worker state, port check and worker failure detection`.

---

### Task 3: Bản ghi và log

**Interfaces (Produces):**
```rust
pub(crate) enum Op { CreateBucket { id, name, created_ms }, DeleteBucket { id, name }, Put { bucket, key, meta: ObjectMeta, inline: … }, Delete { bucket, key } }
pub(crate) struct Position { segment: u32, offset: u32 }
impl LogWriter { async fn append(&self, op) -> Result<Appended { seq, data_offset, end: Position }, Error> }
pub(crate) fn replay(dir, from: HashMap<stream, Position>, apply: FnMut(seq, stream, Position, Op)) -> Result<ReplayEnd, Error>
```
Bản ghi (little-endian, căn 8 byte): magic `AFSR`, phiên bản u8, loại u8, shard u16 = 0, thế hệ u32, độ dài u32, seq u64, `synced` u32, dự trữ u32, nội dung, CRC32C u32.

- [ ] **Step 1:** Test mã hóa khứ hồi mọi loại bản ghi. Mọi lần lật một byte đều bị phát hiện.
- [ ] **Step 2:** Test khôi phục: cắt log ở **từng byte** của bản ghi cuối thì các bản ghi trước còn đủ; lật byte ở bản ghi đã `synced` thì trả `Corrupt { file, offset }`; hai luồng được trộn đúng thứ tự seq; sang segment mới khi đầy.
- [ ] **Step 3:** Test gom commit: 64 append đồng thời dùng ít hơn 64 lần sync.
- [ ] **Step 4:** Viết code, pass, commit `feat(store): add the append-only log`.

---

### Task 4: Store

**Interfaces (Produces):**
```rust
pub struct Options { pub dir: PathBuf, pub workers: usize, pub sync: bool, pub meta_cache: usize }
impl Store { pub fn open(Options) -> Result<Arc<Store>, Error>; pub fn rebuild_index(dir) -> Result<u64, Error>;
             pub fn worker(self: &Arc<Self>, index: usize) -> io::Result<Rc<StoreWorker>>; pub fn close(&self) -> Result<(), Error> }
impl StoreWorker {
    pub fn bucket(&self, name: &str) -> Option<Arc<Bucket>>;  pub fn buckets(&self) -> Vec<Arc<Bucket>>;
    pub async fn create_bucket(&self, name: &str, now_ms: u64) -> Result<(), Error>;
    pub async fn delete_bucket(&self, name: &str) -> Result<(), Error>;
    pub fn upload(self: &Rc<Self>, size: u64) -> Result<Upload, Error>;       // Error::Full
    pub async fn commit(&self, bucket: &Bucket, key: &[u8], up: Upload, meta: NewMeta, check: impl FnOnce(Option<&ObjectMeta>) -> bool) -> Result<ObjectMeta, Error>;
    pub async fn get(&self, bucket: &Bucket, key: &[u8]) -> Result<Option<Object>, Error>;   // đã mở sẵn file
    pub async fn delete(&self, bucket: &Bucket, key: &[u8]) -> Result<bool, Error>;
    pub async fn list(&self, bucket: &Bucket, q: ListQuery) -> Result<ListPage, Error>;
}
impl Upload { pub async fn write(&mut self, chunk: Vec<u8>) -> Result<Vec<u8>, Error>; }
```
Key RocksDB: `00 pos <stream>`, `01 <tên bucket>`, `02 <id bucket BE><key>`, `03 <id blob>` chờ xóa, `04 <id blob>` đang dùng.

- [ ] **Step 1:** Test: ghi rồi đọc ở 0, 1, 131072, 131073 byte và 1 MiB; ghi đè; xóa; mở lại store vẫn đủ; mở lại khi **không** gọi `close`; `rebuild_index` cho kết quả giống hệt; mở hai lần cùng thư mục thì lỗi `Locked`.
- [ ] **Step 2:** Test: hai bucket có id liền nhau với key `""`, `ff…`, không lọt sang nhau; liệt kê với prefix, delimiter, `start_after`, `max_keys` 0, 1, 1000, đối chiếu với một mô hình `BTreeMap` trên dữ liệu ngẫu nhiên.
- [ ] **Step 3:** Test: 100 lần PUT đồng thời với điều kiện "chưa tồn tại" từ 4 worker chỉ một lần thắng; `delete_bucket` khi còn object thì lỗi; upload bị bỏ dở không để lại blob; ghi đè blob thì file cũ bị xóa, còn `Object` đang mở vẫn đọc được.
- [ ] **Step 4:** Viết code. RocksDB: bloom 10 bit, block cache dùng chung, memtable 64 MiB. `get` thử `ReadTier::BlockCache` trước, chỉ sang `spawn_blocking` khi trả `Incomplete`.
- [ ] **Step 5:** Pass, commit `feat(store): add buckets, objects and listing`.

---

### Task 5: Body theo dòng trong vòng lặp connection

**Interfaces (Produces):**
```rust
pub(crate) struct Body<'a>; impl Body<'_> {
    pub async fn read(&mut self, buf: Vec<u8>) -> Result<Vec<u8>, S3Error>;  // đầy buf hoặc hết body
    pub fn len(&self) -> Option<u64>;  pub fn trailer(&self, name: &str) -> Option<&str>; }
pub(crate) enum Content { Bytes(Vec<u8>), Object { object: Object, start: u64, len: u64 } }
```

- [ ] **Step 1:** Mọi test cũ của `conn.rs` vẫn giữ. Thêm: body lớn chưa đọc hết thì đóng kết nối sau response; request không có chữ ký nhận 403 mà server không đọc body; ngắt giữa body không ảnh hưởng kết nối khác; head tới từng byte chỉ được phân tích một lần.
- [ ] **Step 2:** Viết code. Tìm `\r\n\r\n` tiếp từ chỗ đã quét, xong mới phân tích đúng một lần. Kiểm tra chữ ký trước khi đọc body. `100 Continue` chỉ gửi khi handler bắt đầu đọc body. Đọc body nhường lượt như `take_turn`. Body nhỏ còn sót thì bỏ đi để giữ kết nối, lớn hơn 64 KiB thì đóng.
- [ ] **Step 3:** Pass, commit `feat(s3): stream request bodies after checking the signature`.

---

### Task 6: API bucket và PutObject

- [ ] **Step 1:** Test boto3: tạo, head, xóa bucket; tên không hợp lệ; `BucketAlreadyOwnedByYou`, `BucketNotEmpty`, `NoSuchBucket`; GetBucketLocation, GetBucketVersioning; mã lỗi "không tồn tại" cho policy, lifecycle, cors, tagging, encryption, website.
- [ ] **Step 2:** Test boto3 cho PUT: mọi kích thước ở biên; ETag là MD5; năm loại checksum qua header và trailer; `Content-MD5` sai → `BadDigest`; checksum sai → `BadDigest` và object cũ còn nguyên; `If-None-Match: *` → 412; metadata quá 2 KiB → `MetadataTooLarge`; key 1025 byte → `KeyTooLongError`; ba dạng STREAMING gửi bằng client thô.
- [ ] **Step 3:** Viết code, pass, commit `feat(s3): add bucket operations and PutObject`.

Các tham số query chọn chức năng chưa có (`uploads`, `uploadId`, `acl`, `tagging`…) và `x-amz-copy-source` trả `NotImplemented`, không được hiểu nhầm thành PUT hay GET thường.

---

### Task 7: GetObject, HeadObject, DeleteObject(s), ListObjects

- [ ] **Step 1:** Test boto3: đọc lại đúng từng byte; Range `0-0`, `-5`, `5-`, vượt cuối, ngoài biên → 416; các header điều kiện và thứ tự ưu tiên theo RFC 9110; 304 không có body; header lưu lại đủ; `x-amz-checksum-mode`; các tham số `response-*` của presigned URL; tải file lớn trong khi ghi đè.
- [ ] **Step 2:** Test boto3: ListObjects và V2 với 2500 key, delimiter, phân trang tới hết, key có `<&>`, Unicode, ký tự điều khiển với `encoding-type=url`; token bị sửa → `InvalidArgument`; DeleteObjects 1000 key, `Quiet`, XML hỏng → `MalformedXML`.
- [ ] **Step 3:** Viết code. Đo buffer so với `splice` cho object 64 MiB, giữ cách nhanh hơn.
- [ ] **Step 4:** Pass, commit `feat(s3): add object reads, deletes and listing`.

---

### Task 8: File chạy, Docker và test sập

- [ ] **Step 1:** `AFS_DATA`, `AFS_META_CACHE`, `AFS_SYNC`, `AFS_ETAG`, `AFS_DOMAIN`; lệnh `afs rebuild-index`; volume `/data` trong compose thuộc user nonroot.
- [ ] **Step 2:** `crash.py`: nhiều client PUT, ghi đè, xóa liên tục; `docker kill -s KILL` ở thời điểm ngẫu nhiên; khởi động lại; mọi thao tác đã xác nhận phải còn đúng. Lặp 10 vòng, thêm một vòng `rebuild-index`.
- [ ] **Step 3:** Dùng `strace` xác nhận thứ tự sync của mục Global Constraints.
- [ ] **Step 4:** `aws s3 cp`, `ls`, `rm` bằng AWS CLI thật; CI chạy cả hai backend; cập nhật README; commit `feat: store objects durably in Docker`.

---

## Điều kiện hoàn thành plan 2

- `aws s3 cp`, `ls`, `rm` chạy được với file dưới ngưỡng multipart (8 MB). File lớn hơn cần plan 3.
- Test sập pass 10 vòng; mọi test pass trên cả hai backend ở WSL và GitHub Actions.
- Tám việc chuyển từ plan 1 đã xử lý xong.

## Việc chuyển sang plan 3

1. Tăng tốc PUT nhỏ: thử segment ghi sẵn số 0 hoặc dùng lại segment cũ, để mỗi `fdatasync` không phải cập nhật extent. Đo trên NVMe thật.
2. Tạo sẵn segment kế tiếp. Hiện nó được tạo ngay trong một lần commit, làm tăng độ trễ đuôi.
3. Client tải chậm hơn khoảng 17 KB/s bị ngắt, vì hạn 60 giây tính cho cả 1 MiB trong pipe.
4. Hết đĩa lúc tạo segment thì tiến trình thoát. Chỉ có thể gặp trên đĩa nhỏ.
5. `GET ?partNumber=1` nên trả cả object thay vì 501.
6. Response 416 thiếu `Content-Range: bytes */size`.
7. Upload bị hủy đúng lúc `linkat` có thể để lại một file thừa tới lần khởi động sau.
8. Tự động hóa việc kiểm tra thứ tự sync bằng `strace`.
