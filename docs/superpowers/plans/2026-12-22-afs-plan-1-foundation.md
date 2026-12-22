# AFS Plan 1: Nền tảng - Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Một server S3 chạy trong Docker, trả lời ListBuckets (rỗng) có kiểm tra chữ ký SigV4 thật, trên cả io_uring lẫn epoll.

**Architecture:** Mỗi worker là một luồng ghim một core, có runtime compio và listener `SO_REUSEPORT` riêng. Phân tích HTTP và SigV4 là hàm thuần trên byte, không làm I/O, nên test và fuzz được độc lập. `afs-s3` nối hai phần này trong vòng lặp connection.

**Tech Stack:** Rust 1.100.1 (edition 2024), compio 0.19.2, httparse 1.10.1, sha2 0.11.3, hmac 0.13.0, core_affinity 0.8.3, signal-hook, pytest + boto3 cho test đầu cuối, GitHub Actions.

**Spec:** [2026-12-22-afs-s3-server-design.md](../specs/2026-12-22-afs-s3-server-design.md)

## Global Constraints

- Đích: `x86_64-unknown-linux-gnu`, kernel tối thiểu 6.1. CPU tối thiểu x86-64-v2; không đặt `target-cpu=native`.
- `unsafe` chỉ được phép trong `afs-hash` và `afs-io`. Crate khác đặt `#![forbid(unsafe_code)]`.
- Giới hạn: header 16 KiB, timeout header 10 giây, kết nối rảnh 60 giây, lệch giờ tối đa 15 phút.
- Không SigV2. So sánh chữ ký trong thời gian hằng định. Không bao giờ log secret key hay chữ ký.
- File LF. Build trên ext4: `CARGO_TARGET_DIR=~/afs-build`.
- Commit không chứa tên AI, không có dòng `Co-Authored-By` hay "Generated with".
- Mọi lệnh `cargo` chạy trong WSL Ubuntu-22.04, tại gốc repo. `cargo clippy --workspace --all-targets -- -D warnings` và `cargo fmt --check` phải sạch trước mỗi commit.

**Chọn runtime:** compio, không phải monoio. compio có splice, gửi zero-copy, buffer pool và tự chuyển sang polling khi thiếu io_uring; bản beta mới nhất ra ngày 2026-12-01. Bản ổn định cuối của monoio là 0.2.4, tháng 8/2024.

**Để lại cho plan 2**, vì PutObject là nơi đầu tiên dùng tới: giải mã aws-chunked, chữ ký từng chunk, checksum, virtual-hosted-style, và các biến `AFS_DATA`, `AFS_META_CACHE`, `AFS_SYNC`, `AFS_ETAG`, `AFS_DOMAIN`. Plan này vẫn nhận diện đủ năm dạng `x-amz-content-sha256`.

## Review Focus

1. Request tới từng byte một, hoặc hai request dính trong một gói: kết quả phải như gửi bình thường (Task 7).
2. `Content-Length` trùng lặp, hoặc có cả `Transfer-Encoding`: từ chối 400 và đóng kết nối, để tránh request smuggling (Task 3).
3. Key có dấu cách, `+`, `%2F`, UTF-8: chữ ký vẫn khớp (Task 4).
4. Client ngắt giữa chừng: worker vẫn phục vụ kết nối khác (Task 7).
5. Ngày sai định dạng hoặc ngay sát mốc hết hạn: trả lỗi S3 đúng, không panic (Task 4, 5).

## Cấu trúc file

```
Cargo.toml  rust-toolchain.toml  .gitignore
crates/afs-hash/src/lib.rs        sha256, hmac, hex, so sánh hằng thời gian
crates/afs-http/src/lib.rs        re-export
crates/afs-http/src/head.rs       phân tích request head
crates/afs-http/src/uri.rs        giải mã và mã hóa percent, tách query
crates/afs-http/src/response.rs   ghi response head
crates/afs-auth/src/lib.rs        Verifier, AuthError, kiểu công khai
crates/afs-auth/src/canonical.rs  canonical request, string to sign, signing key
crates/afs-auth/src/date.rs       ngày ISO 8601 cơ bản ↔ epoch
crates/afs-io/src/lib.rs          Server, worker, listener, Shutdown
crates/afs-s3/src/lib.rs          Service: định tuyến
crates/afs-s3/src/error.rs        S3Error và XML lỗi
crates/afs-s3/src/xml.rs          escape, ListBuckets
crates/afs-s3/src/conn.rs         vòng lặp keep-alive
crates/afs/src/{main,config,healthcheck}.rs
docker/{Dockerfile,compose.yaml,seccomp.json}
scripts/setup-wsl.sh
tests/e2e/{requirements.txt,conftest.py,test_foundation.py}
.github/workflows/ci.yml
```

---

### Task 1: Workspace, cấu hình và CI

**Files:**
- Create: `Cargo.toml`, `rust-toolchain.toml`, `.gitignore`, `crates/afs/Cargo.toml`, `crates/afs/src/main.rs`, `crates/afs/src/config.rs`, `scripts/setup-wsl.sh`, `.github/workflows/ci.yml`
- Test: trong `crates/afs/src/config.rs`

**Interfaces:**
- Produces:
  ```rust
  pub enum IoMode { Auto, Uring, Epoll }   // định nghĩa tạm ở config.rs, Task 6 chuyển sang afs-io
  pub struct Config { pub access_key: String, pub secret_key: String, pub addr: SocketAddr,
                      pub region: String, pub workers: usize, pub io: IoMode }
  pub struct ConfigError { pub var: &'static str, pub reason: String }   // Display: "<var>: <reason>"
  impl Config { pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Config, ConfigError> }
  ```

- [ ] **Step 1: Cài công cụ trong WSL.** `scripts/setup-wsl.sh`, chạy lại nhiều lần được: apt `build-essential pkg-config curl python3-venv docker.io docker-compose-v2`; rustup với toolchain trong `rust-toolchain.toml` (`channel = "1.100.1"`, components `rustfmt`, `clippy`); thêm user vào nhóm `docker`; tạo `~/afs-build` và `~/afs-data`.

  Run: `bash scripts/setup-wsl.sh && cargo --version && docker version`
  Expected: `cargo 1.100.1`, docker hiện cả Client và Server.

- [ ] **Step 2: Viết test cấu hình**

```rust
fn cfg(vars: &[(&str, &str)]) -> Result<Config, ConfigError> {
    let m: HashMap<_, _> = vars.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    Config::from_lookup(|k| m.get(k).cloned())
}
const KEYS: [(&str, &str); 2] = [("AFS_ACCESS_KEY", "afsadmin"), ("AFS_SECRET_KEY", "afssecret123")];

#[test] fn defaults() {
    let c = cfg(&KEYS).unwrap();
    assert_eq!(c.addr, "0.0.0.0:9000".parse().unwrap());
    assert_eq!(c.region, "us-east-1");
    assert_eq!(c.workers, std::thread::available_parallelism().unwrap().get());
    assert!(matches!(c.io, IoMode::Auto));
}
#[test] fn missing_or_empty_keys_are_errors() {
    assert_eq!(cfg(&KEYS[..1]).unwrap_err().var, "AFS_SECRET_KEY");
    assert_eq!(cfg(&[("AFS_ACCESS_KEY", ""), KEYS[1]]).unwrap_err().var, "AFS_ACCESS_KEY");
}
#[test] fn bad_values_name_the_variable() {
    for (k, v) in [("AFS_ADDR", "nope"), ("AFS_WORKERS", "0"), ("AFS_WORKERS", "x"), ("AFS_IO", "kqueue")] {
        assert_eq!(cfg(&[KEYS[0], KEYS[1], (k, v)]).unwrap_err().var, k);
    }
}
#[test] fn debug_output_hides_secret() {
    assert!(!format!("{:?}", cfg(&KEYS).unwrap()).contains("afssecret123"));
}
```

- [ ] **Step 3: Chạy test, xác nhận fail.** Run: `cargo test -p afs`. Expected: lỗi biên dịch, thiếu `Config`.
- [ ] **Step 4: Viết `Config::from_lookup`** và `Debug` thủ công che secret. `main` đọc biến môi trường; lỗi thì in `afs: <ConfigError>` ra stderr và thoát mã 1.
- [ ] **Step 5: Chạy test, xác nhận pass.** Run: `cargo test -p afs`. Expected: 4 passed.
- [ ] **Step 6: Viết CI.** `ci.yml` chạy khi push và pull request, trên `ubuntu-24.04`, quyền `contents: read`, job `check`: fmt, clippy, `cargo test --workspace --locked`, có cache cargo. Commit cả `Cargo.lock`.
- [ ] **Step 7: Commit.** `git commit -m "build: add workspace, configuration and CI"`

---

### Task 2: `afs-hash`

**Files:**
- Create: `crates/afs-hash/Cargo.toml`, `crates/afs-hash/src/lib.rs` (kèm test)

**Interfaces:**
- Produces:
  ```rust
  pub fn sha256(data: &[u8]) -> [u8; 32];
  pub fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32];
  pub fn hex(d: &[u8; 32]) -> [u8; 64];                 // chữ thường
  pub fn unhex(s: &[u8]) -> Option<[u8; 32]>;           // chỉ nhận đúng 64 ký tự 0-9a-f
  pub fn ct_eq(a: &[u8; 32], b: &[u8; 32]) -> bool;     // dùng crate subtle
  pub const EMPTY_SHA256: [u8; 32];
  ```

- [ ] **Step 1: Viết test**

```rust
#[test] fn sha256_vectors() {
    assert_eq!(&hex(&sha256(b"abc")), b"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    assert_eq!(&hex(&EMPTY_SHA256), b"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    assert_eq!(sha256(b""), EMPTY_SHA256);
}
#[test] fn hmac_rfc4231_case2() {
    assert_eq!(&hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
        b"5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
}
#[test] fn unhex_is_strict() {
    let d = sha256(b"abc");
    assert_eq!(unhex(&hex(&d)), Some(d));
    assert_eq!(unhex(&hex(&d)[..63]), None);
    assert_eq!(unhex(&[b'A'; 64]), None);
    assert_eq!(unhex(&[b'g'; 64]), None);
}
#[test] fn ct_eq_detects_any_bit() {
    let a = sha256(b"x");
    for i in 0..32 { let mut b = a; b[i] ^= 1; assert!(!ct_eq(&a, &b)); }
    assert!(ct_eq(&a, &a));
}
```

- [ ] **Step 2: Chạy, xác nhận fail.** Run: `cargo test -p afs-hash`
- [ ] **Step 3: Viết các hàm** bằng `sha2`, `hmac`, `subtle`. Không có asm trong plan này.
- [ ] **Step 4: Chạy, xác nhận pass.** Expected: 4 passed.
- [ ] **Step 5: Commit.** `git commit -m "feat(hash): add SHA-256, HMAC and hex helpers"`

---

### Task 3: `afs-http`

**Files:**
- Create: `crates/afs-http/Cargo.toml`, `crates/afs-http/src/{lib,head,uri,response}.rs` (kèm test)

**Interfaces:**
- Produces:
  ```rust
  pub const MAX_HEAD: usize = 16 * 1024;
  pub enum BodyLen { None, Length(u64), Chunked }
  pub enum ParseError { TooLarge, Malformed }
  pub struct Head<'b> { pub method: &'b str, pub path: &'b str, pub query: &'b str,   // thô, chưa giải mã
                        pub body: BodyLen, pub keep_alive: bool, /* headers: private */ }
  impl<'b> Head<'b> {
      pub fn header(&self, name: &str) -> Option<&'b [u8]>;                 // không phân biệt hoa thường
      pub fn headers(&self) -> impl Iterator<Item = (&'b str, &'b [u8])>;
  }
  pub fn parse_head(buf: &[u8]) -> Result<Option<(Head<'_>, usize)>, ParseError>;  // None = cần thêm byte
  pub fn percent_decode(s: &str) -> Option<Vec<u8>>;           // '+' giữ nguyên; '%' hỏng → None
  pub fn uri_encode(bytes: &[u8], keep_slash: bool, out: &mut String); // theo quy tắc AWS, hex hoa
  pub fn query_pairs(q: &str) -> impl Iterator<Item = (&str, &str)>;   // "uploads" → ("uploads", "")
  pub fn write_head(out: &mut Vec<u8>, status: u16, headers: &[(&str, &str)], len: u64, keep_alive: bool);
  ```

- [ ] **Step 1: Viết test**

```rust
const OK: &[u8] = b"GET /b/k?list-type=2&x HTTP/1.1\r\nHost: h\r\nX-Amz-Date: d\r\n\r\n";

#[test] fn parses_head() {
    let (h, n) = parse_head(OK).unwrap().unwrap();
    assert_eq!((h.method, h.path, h.query, n), ("GET", "/b/k", "list-type=2&x", OK.len()));
    assert_eq!(h.header("x-amz-date"), Some(&b"d"[..]));
    assert!(h.keep_alive && matches!(h.body, BodyLen::None));
}
#[test] fn every_prefix_is_incomplete() {
    for i in 0..OK.len() { assert!(matches!(parse_head(&OK[..i]), Ok(None)), "at {i}"); }
}
fn req(extra: &str) -> Vec<u8> { format!("PUT / HTTP/1.1\r\nHost: h\r\n{extra}\r\n").into_bytes() }
#[test] fn rejects_ambiguous_framing() {
    for e in ["Content-Length: 1\r\nContent-Length: 2\r\n", "Content-Length: 1\r\nContent-Length: 1\r\n",
              "Content-Length: 1\r\nTransfer-Encoding: chunked\r\n", "Content-Length: +1\r\n",
              "Content-Length: 99999999999999999999999\r\n", "Transfer-Encoding: gzip\r\n", "Host: other\r\n"] {
        assert!(matches!(parse_head(&req(e)), Err(ParseError::Malformed)), "{e}");
    }
    assert!(matches!(parse_head(b"GET / HTTP/1.1\r\n\r\n"), Err(ParseError::Malformed)));   // thiếu Host
}
#[test] fn connection_header() {
    let r = req("Connection: close\r\n");
    assert!(!parse_head(&r).unwrap().unwrap().0.keep_alive);
    assert!(!parse_head(b"GET / HTTP/1.0\r\nHost: h\r\n\r\n").unwrap().unwrap().0.keep_alive);
}
#[test] fn oversized_head() {
    let mut r = b"GET / HTTP/1.1\r\nHost: h\r\nX: ".to_vec();
    r.resize(MAX_HEAD + 1, b'a');
    assert!(matches!(parse_head(&r), Err(ParseError::TooLarge)));
}
#[test] fn encoding() {
    let mut s = String::new();
    uri_encode("a b+c/é~".as_bytes(), true, &mut s);
    assert_eq!(s, "a%20b%2Bc/%C3%A9~");
    s.clear(); uri_encode(b"a/b", false, &mut s);
    assert_eq!(s, "a%2Fb");
    assert_eq!(percent_decode("a%20b+c").unwrap(), b"a b+c");
    for bad in ["%", "%2", "%zz"] { assert_eq!(percent_decode(bad), None); }
}
#[test] fn response_head() {
    let mut v = Vec::new();
    write_head(&mut v, 404, &[("content-type", "application/xml")], 7, false);
    assert_eq!(v, b"HTTP/1.1 404 Not Found\r\ncontent-type: application/xml\r\ncontent-length: 7\r\nconnection: close\r\n\r\n");
}
```

- [ ] **Step 2: Chạy, xác nhận fail.** Run: `cargo test -p afs-http`
- [ ] **Step 3: Viết code.** Dùng `httparse`, tối đa 100 header; quá số này là `TooLarge`. Chỉ nhận target dạng `/...`. Giá trị `Content-Length` chỉ gồm chữ số và vừa `u64`. `keep_alive: true` thì không ghi header `connection`.
- [ ] **Step 4: Chạy, xác nhận pass.** Expected: 7 passed.
- [ ] **Step 5: Commit.** `git commit -m "feat(http): add request head parser, URI codec and response writer"`

---

### Task 4: SigV4 qua header `Authorization`

**Files:**
- Create: `crates/afs-auth/Cargo.toml`, `crates/afs-auth/src/{lib,canonical,date}.rs`
- Test: `crates/afs-auth/tests/header.rs`

**Interfaces:**
- Consumes: `afs_hash::*`; `afs_http::{Head, percent_decode, uri_encode, query_pairs}`.
- Produces:
  ```rust
  pub struct Verifier { /* private */ }
  impl Verifier {
      pub fn new(access_key: String, secret_key: String, region: String) -> Self;
      pub fn verify(&self, head: &Head<'_>, now: i64) -> Result<AuthContext, AuthError>;  // now: epoch giây
  }
  pub enum Payload { Sha256([u8; 32]), Unsigned, StreamingSigned, StreamingSignedTrailer, StreamingUnsignedTrailer }
  pub struct AuthContext { pub payload: Payload, pub signature: [u8; 32], pub signing_key: [u8; 32],
                           pub amz_date: String, pub scope: String }     // plan 2 dùng để ký từng chunk
  pub enum AuthError { Missing, UnsupportedV2, MalformedHeader, MalformedQuery, UnknownKey,
                       Mismatch, Skewed, Expired, UnsignedHeader, BadContentSha256 }
  pub(crate) fn parse_amz_date(s: &str) -> Option<i64>;   // đúng dạng YYYYMMDDTHHMMSSZ, kiểm tra ngày có thật
  ```

- [ ] **Step 1: Viết test.** Vector `range` và `list` là ví dụ trong tài liệu AWS; `buckets` và `enc` tính bằng cài đặt Python độc lập đã khớp hai ví dụ đó.

```rust
const NOW: i64 = 1369353600;                       // 20130524T000000Z
const E: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const AWS: &str = "examplebucket.s3.amazonaws.com";
const LOCAL: &str = "127.0.0.1:9000";
const SH: &str = "host;x-amz-content-sha256;x-amz-date";

fn verifier() -> Verifier { Verifier::new("AKIAIOSFODNN7EXAMPLE".into(),
    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(), "us-east-1".into()) }
fn req(target: &str, host: &str, signed: &str, extra: &str, sig: &str) -> Vec<u8> {
    format!("GET {target} HTTP/1.1\r\nHost: {host}\r\n{extra}x-amz-content-sha256: {E}\r\nx-amz-date: 20130524T000000Z\r\n\
Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request,SignedHeaders={signed},Signature={sig}\r\n\r\n").into_bytes()
}
fn check(raw: &[u8], now: i64) -> Result<AuthContext, AuthError> {
    verifier().verify(&afs_http::parse_head(raw).unwrap().unwrap().0, now)
}
const RANGE: &str = "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41";
const LIST: &str = "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7";
const BUCKETS: &str = "b7aa7741cd5d68e615f5bfb3f5f98a243d2fe0be0737984c3ca0d4b548bb24aa";
const ENC: &str = "f5ad9835b3ec10bc16692ae5e0d4500b84391fcd87809675dd4c62ed0d00cb70";

#[test] fn accepts_known_vectors() {
    let range_sh = "host;range;x-amz-content-sha256;x-amz-date";
    assert!(check(&req("/test.txt", AWS, range_sh, "Range: bytes=0-9\r\n", RANGE), NOW).is_ok());
    assert!(check(&req("/?max-keys=2&prefix=J", AWS, SH, "", LIST), NOW).is_ok());
    assert!(check(&req("/?prefix=J&max-keys=2", AWS, SH, "", LIST), NOW).is_ok());   // query đảo thứ tự
    assert!(check(&req("/", LOCAL, SH, "", BUCKETS), NOW).is_ok());
}
#[test] fn canonicalises_special_characters() {
    for t in ["/b/a%20b%2Bc/%C3%A9?uploads&prefix=x%2Fy%20z", "/b/a%20b+c/%c3%a9?prefix=x/y%20z&uploads="] {
        assert!(check(&req(t, LOCAL, SH, "", ENC), NOW).is_ok(), "{t}");
    }
}
#[test] fn rejects_tampering() {
    assert!(matches!(check(&req("/x", LOCAL, SH, "", BUCKETS), NOW), Err(AuthError::Mismatch)));
    assert!(matches!(check(&req("/", LOCAL, SH, "", &BUCKETS.replace('b', "c")), NOW), Err(AuthError::Mismatch)));
    assert!(matches!(check(&req("/", LOCAL, SH, "x-amz-acl: public-read\r\n", BUCKETS), NOW), Err(AuthError::UnsignedHeader)));
    assert!(matches!(check(&req("/", LOCAL, "x-amz-content-sha256;x-amz-date", "", BUCKETS), NOW), Err(AuthError::UnsignedHeader)));
}
#[test] fn clock_skew_boundary() {
    let r = req("/", LOCAL, SH, "", BUCKETS);
    for d in [-900, 900] { assert!(check(&r, NOW + d).is_ok()); }
    for d in [-901, 901] { assert!(matches!(check(&r, NOW + d), Err(AuthError::Skewed))); }
}
#[test] fn malformed_input_never_panics() {
    let good = String::from_utf8(req("/", LOCAL, SH, "", BUCKETS)).unwrap();
    for (a, b, want) in [
        ("x-amz-date: 20130524T000000Z", "x-amz-date: 20130230T000000Z", AuthError::MalformedHeader),
        ("x-amz-date: 20130524T000000Z", "x-amz-date: 2013é524T00000Z", AuthError::MalformedHeader),
        ("/20130524/", "/20130525/", AuthError::MalformedHeader),
        ("/us-east-1/", "/eu-west-1/", AuthError::MalformedHeader),
        ("AKIAIOSFODNN7EXAMPLE", "AKIANOBODY", AuthError::UnknownKey),
        ("Signature=b7", "Signature=", AuthError::MalformedHeader),
        ("AWS4-HMAC-SHA256 ", "AWS ", AuthError::UnsupportedV2),
        (E, "abc", AuthError::BadContentSha256),
    ] {
        let got = check(good.replacen(a, b, 1).as_bytes(), NOW).err().unwrap();
        assert_eq!(std::mem::discriminant(&got), std::mem::discriminant(&want), "{b}: {got:?}");
    }
    assert!(matches!(check(b"GET / HTTP/1.1\r\nHost: h\r\n\r\n", NOW), Err(AuthError::Missing)));
}
```

- [ ] **Step 2: Chạy, xác nhận fail.** Run: `cargo test -p afs-auth`
- [ ] **Step 3: Viết code**, theo các quy tắc:
  - Canonical path: giải mã percent rồi mã hóa lại đúng một lần, giữ `/`, không chuẩn hóa `..` hay `//` (khác SigV4 của dịch vụ khác).
  - Query: giải mã rồi mã hóa lại từng tên và giá trị, sắp theo tên rồi giá trị sau mã hóa.
  - Header: tên chữ thường, giá trị bỏ khoảng trắng hai đầu và gộp khoảng trắng liên tiếp; header lặp lại nối bằng dấu phẩy.
  - `SignedHeaders` phải có `host` và mọi header `x-amz-*` có trong request; thiếu là `UnsignedHeader`. Tên trong danh sách mà request không có là `Mismatch`.
  - Thứ tự kiểm tra: cú pháp, access key, scope, lệch giờ, header đã ký, `x-amz-content-sha256`, cuối cùng là chữ ký.
  - Chấp nhận dấu phẩy có hoặc không có dấu cách theo sau trong `Authorization`.
  - Signing key của ngày hiện tại được cache trong `Verifier` để đỡ 4 lần HMAC mỗi request.
- [ ] **Step 4: Chạy, xác nhận pass.** Expected: 5 passed.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): verify SigV4 Authorization headers"`

---

### Task 5: Presigned URL

**Files:**
- Modify: `crates/afs-auth/src/lib.rs`, `crates/afs-auth/src/canonical.rs`
- Test: `crates/afs-auth/tests/presigned.rs`

**Interfaces:**
- Consumes: `Verifier::verify` của Task 4. Chữ ký hàm không đổi; có `X-Amz-Algorithm` trong query thì đi nhánh presigned.

- [ ] **Step 1: Viết test** (vector là ví dụ trong tài liệu AWS; `verifier()` và `NOW` như Task 4)

```rust
const SIG: &str = "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404";
fn url(expires: &str, sig: &str) -> Vec<u8> {
    format!("GET /test.txt?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request\
&X-Amz-Date=20130524T000000Z&X-Amz-Expires={expires}&X-Amz-SignedHeaders=host&X-Amz-Signature={sig} HTTP/1.1\r\n\
Host: examplebucket.s3.amazonaws.com\r\n\r\n").into_bytes()
}
#[test] fn aws_example() {
    assert!(matches!(check(&url("86400", SIG), NOW).unwrap().payload, Payload::Unsigned));
}
#[test] fn expiry_boundary() {
    assert!(check(&url("86400", SIG), NOW + 86400).is_ok());
    assert!(matches!(check(&url("86400", SIG), NOW + 86401), Err(AuthError::Expired)));
    assert!(check(&url("86400", SIG), NOW - 900).is_ok());
    assert!(matches!(check(&url("86400", SIG), NOW - 901), Err(AuthError::Skewed)));
}
#[test] fn bad_expires() {
    for e in ["0", "-1", "604801", "x", "99999999999999999999"] {
        assert!(matches!(check(&url(e, SIG), NOW), Err(AuthError::MalformedQuery)), "{e}");
    }
    assert!(matches!(check(&url("3600", SIG), NOW), Err(AuthError::Mismatch)));
}
#[test] fn header_and_query_together_rejected() {
    let r = String::from_utf8(url("86400", SIG)).unwrap().replace("\r\n\r\n", "\r\nAuthorization: AWS4-HMAC-SHA256 x\r\n\r\n");
    assert!(matches!(check(r.as_bytes(), NOW), Err(AuthError::MalformedQuery)));
}
```

- [ ] **Step 2: Chạy, xác nhận fail.** Run: `cargo test -p afs-auth --test presigned`
- [ ] **Step 3: Viết nhánh presigned.** Canonical query gồm mọi tham số trừ `X-Amz-Signature`. Payload là `UNSIGNED-PAYLOAD`, trừ khi request có header `x-amz-content-sha256`. `X-Amz-Expires` từ 1 đến 604800.
- [ ] **Step 4: Chạy, xác nhận pass.** Run: `cargo test -p afs-auth`. Expected: 5 + 4 passed.
- [ ] **Step 5: Commit.** `git commit -m "feat(auth): verify presigned URLs"`

---

### Task 6: `afs-io`: worker mỗi core

**Files:**
- Create: `crates/afs-io/Cargo.toml` (compio features `runtime, net, time, io-uring, polling`), `crates/afs-io/src/lib.rs`
- Modify: `crates/afs/src/config.rs` (dùng `afs_io::IoMode`)
- Test: `crates/afs-io/tests/server.rs`

**Interfaces:**
- Produces:
  ```rust
  pub use compio::net::TcpStream;
  pub enum IoMode { Auto, Uring, Epoll }
  pub enum Backend { IoUring, Epoll }          // Display: "io_uring" | "epoll"
  pub struct ServerConfig { pub addr: SocketAddr, pub workers: usize, pub io: IoMode, pub max_conns_per_worker: usize }
  pub struct Conn { pub stream: TcpStream, pub over_limit: bool }
  #[derive(Clone)] pub struct Shutdown;         // Shutdown::new(), trigger(), is_triggered(), async wait(&self)
  pub struct Server;
  impl Server {
      pub fn start<F, Fut>(cfg: ServerConfig, shutdown: Shutdown, handler: F) -> io::Result<Server>
          where F: Fn(Conn) -> Fut + Clone + Send + 'static, Fut: Future<Output = ()> + 'static;
      pub fn local_addr(&self) -> SocketAddr;
      pub fn backend(&self) -> Backend;
      pub fn join(self, grace: Duration) -> bool; // gọi sau trigger(); true nếu mọi connection kết thúc kịp
  }
  ```

- [ ] **Step 1: Viết test.** Handler của test đọc rồi gửi trả lại byte nhận được. Mỗi test chạy hai lần, với `IoMode::Uring` và `IoMode::Epoll`:
  - `echoes_on_every_worker`: `workers = 4`, cổng 0, 200 connection đồng thời gửi 64 KiB, nhận lại đúng từng byte.
  - `backend_matches_mode`: `backend()` là `IoUring` hoặc `Epoll` đúng theo chế độ đã chọn.
  - `over_limit_is_flagged`: `workers = 1`, `max_conns_per_worker = 2`, connection thứ ba nhận `over_limit == true`.
  - `shutdown_drains`: connection đang mở hoàn tất được sau `trigger()`, connection mới bị từ chối, `join(5s)` trả `true` trong dưới 5 giây.
  - `shutdown_times_out`: handler không bao giờ xong thì `join(200ms)` trả `false` trong dưới 2 giây.
  - `panic_in_handler_is_contained`: handler panic ở một connection, connection sau trên cùng worker vẫn echo được.
- [ ] **Step 2: Chạy, xác nhận fail.** Run: `cargo test -p afs-io`
- [ ] **Step 3: Viết `Server`.**
  - Mỗi worker: luồng `afs-w<N>`, runtime dựng bằng `RuntimeBuilder` với `thread_affinity` theo `core_affinity::get_core_ids()`; nhiều worker hơn core thì không ghim.
  - Listener đặt `set_reuseaddr`, `set_reuseport`, backlog 1024. Worker đầu bind xong thì các worker sau dùng đúng cổng đó, nên cổng 0 vẫn chạy.
  - Mọi connection đặt `TCP_NODELAY`.
  - `Uring` mà kernel chặn thì `start` trả lỗi. `Auto` để compio tự chọn. `backend()` lấy từ `Runtime::driver_type()`.
  - Lỗi `accept` do hết file descriptor: chờ 50 ms rồi thử lại, không quay vòng tốn CPU.
  - `Shutdown` phải đánh thức được runtime ở luồng khác.
- [ ] **Step 4: Chạy, xác nhận pass.** Expected: 6 test, mỗi test hai backend, đều pass.
- [ ] **Step 5: Commit.** `git commit -m "feat(io): add thread-per-core server on io_uring with epoll fallback"`

---

### Task 7: `afs-s3`: ListBuckets và vòng lặp connection

**Files:**
- Create: `crates/afs-s3/Cargo.toml`, `crates/afs-s3/src/{lib,error,xml,conn}.rs`
- Test: `crates/afs-s3/tests/service.rs`, `crates/afs-s3/tests/conn.rs`

**Interfaces:**
- Consumes: `Verifier`, `AuthError` (Task 4, 5); `parse_head`, `write_head` (Task 3); `Conn`, `Server`, `Shutdown` (Task 6).
- Produces:
  ```rust
  pub struct Response { pub status: u16, pub headers: Vec<(&'static str, String)>, pub body: Vec<u8> }
  pub struct Service;
  impl Service {
      pub fn new(verifier: Verifier) -> Self;
      pub fn handle(&self, head: &Head<'_>, body: &[u8], now: i64) -> Response;
  }
  pub struct Limits { pub header_timeout: Duration, pub idle_timeout: Duration, pub max_body: usize } // 10s, 60s, 64 KiB
  pub async fn serve_conn(svc: Arc<Service>, conn: Conn, shutdown: Shutdown, limits: Limits);
  ```

- [ ] **Step 1: Viết test cho `Service`** (dùng vector `BUCKETS` của Task 4)

| Test | Request | Kết quả |
|---|---|---|
| `list_buckets_empty` | `GET /`, ký đúng | 200, `application/xml`, thân đúng như dưới |
| `anonymous_denied` | `GET /`, không ký | 403 `AccessDenied` |
| `auth_error_codes` | từng `AuthError` | bảng ở Step 3 |
| `unknown_bucket` | `GET`/`HEAD`/`DELETE /nope`, ký đúng | 404 `NoSuchBucket` |
| `unimplemented` | `PUT /b`, ký đúng | 501 `NotImplemented` |
| `body_hash_checked` | body khác hash đã ký | 400 `XAmzContentSHA256Mismatch` |
| `message_is_escaped` | path `/<&>` | XML hợp lệ, `Resource` là `/&lt;&amp;&gt;` |

Thân của ListBuckets:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<ListAllMyBucketsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>afs</ID><DisplayName>afs</DisplayName></Owner><Buckets></Buckets></ListAllMyBucketsResult>
```

- [ ] **Step 2: Chạy, xác nhận fail.** Run: `cargo test -p afs-s3 --test service`
- [ ] **Step 3: Viết `Service`.** XML lỗi gồm `Code`, `Message`, `Resource`, `RequestId`. Mọi response có `x-amz-request-id` (16 ký tự hex, không trùng trong tiến trình), `server: AFS` và `date`.

| AuthError | HTTP | Mã S3 |
|---|---|---|
| Missing, Expired, UnsignedHeader | 403 | `AccessDenied` |
| UnknownKey | 403 | `InvalidAccessKeyId` |
| Mismatch | 403 | `SignatureDoesNotMatch` |
| Skewed | 403 | `RequestTimeTooSkewed` |
| MalformedHeader | 400 | `AuthorizationHeaderMalformed` |
| MalformedQuery | 400 | `AuthorizationQueryParametersError` |
| UnsupportedV2, BadContentSha256 | 400 | `InvalidRequest` |

- [ ] **Step 4: Chạy, xác nhận pass.** Expected: 7 passed.
- [ ] **Step 5: Viết test cho `serve_conn`** qua TCP thật với `Server`, trên cả hai backend. `now` lấy từ đồng hồ hệ thống nên test dùng request không ký và mong 403:
  - `byte_by_byte`: gửi từng byte một, nhận đúng một response 403.
  - `pipelined`: hai request trong một lần ghi, nhận hai response đúng thứ tự.
  - `keep_alive_reuses_connection`: 100 request nối tiếp trên một connection.
  - `head_has_no_body`: `HEAD /` có `content-length` đúng và không có byte thân nào theo sau.
  - `malformed_gets_400_then_close`; `oversized_head_gets_431_then_close`.
  - `chunked_body_gets_501_then_close`; `body_over_limit_gets_413_then_close`.
  - `client_disconnect_midway`: 100 client ngắt sau nửa header; client kế tiếp vẫn nhận response.
  - `slow_header_times_out`: với `header_timeout = 200ms`, nhỏ giọt mỗi 50 ms một byte thì bị đóng trong dưới 1 giây.
  - `idle_times_out`: với `idle_timeout = 200ms`, connection rảnh bị đóng.
  - `over_limit_gets_503`: nhận `503` với mã `SlowDown` rồi đóng.
- [ ] **Step 6: Chạy, xác nhận fail.** Run: `cargo test -p afs-s3 --test conn`
- [ ] **Step 7: Viết `serve_conn`.** Timeout header tính từ byte đầu tiên của request, không tính lại theo từng byte. Head và body gửi trong một lần ghi. Request có `Expect: 100-continue` nhận luôn response cuối rồi đóng kết nối. Khi `Shutdown` kích hoạt: làm xong request đang chạy, trả `connection: close`; connection rảnh đóng ngay.
- [ ] **Step 8: Chạy, xác nhận pass.** Run: `cargo test --workspace`. Expected: tất cả pass.
- [ ] **Step 9: Commit.** `git commit -m "feat(s3): serve authenticated ListBuckets over keep-alive connections"`

---

### Task 8: File chạy, Docker và test đầu cuối

**Files:**
- Modify: `crates/afs/src/main.rs`, `.github/workflows/ci.yml`
- Create: `crates/afs/src/healthcheck.rs`, `docker/Dockerfile`, `docker/compose.yaml`, `docker/seccomp.json`, `.dockerignore`, `tests/e2e/requirements.txt`, `tests/e2e/conftest.py`, `tests/e2e/test_foundation.py`, `README.md`

**Interfaces:**
- Consumes: `Config`, `Server::start`, `serve_conn`.
- Produces: lệnh `afs` và `afs healthcheck`. Khi sẵn sàng, stderr có đúng một dòng: `afs ready addr=<ip:port> workers=<n> backend=<io_uring|epoll>`. Test đầu cuối nhận địa chỉ từ `AFS_E2E_ENDPOINT`; plan 2 dùng tiếp fixture `s3` trong `conftest.py`.

- [ ] **Step 1: Viết test đầu cuối**

```python
def test_list_buckets_empty(s3):
    assert s3.list_buckets()["Buckets"] == []

def test_wrong_secret(make_client):
    with pytest.raises(ClientError) as e:
        make_client(secret="wrong").list_buckets()
    assert e.value.response["Error"]["Code"] == "SignatureDoesNotMatch"

def test_presigned(s3, endpoint):
    url = s3.generate_presigned_url("list_buckets", ExpiresIn=60)
    assert requests.get(url).status_code == 200
    assert requests.get(url.replace("X-Amz-Expires=60", "X-Amz-Expires=61")).status_code == 403

@pytest.mark.parametrize("key", ["a b", "a+b", "a%2Fb", "é/ü", "a//b", "../x"])
def test_signature_with_odd_keys(s3, key):
    with pytest.raises(ClientError) as e:
        s3.get_object(Bucket="nope", Key=key)
    assert e.value.response["Error"]["Code"] == "NoSuchBucket"   # không phải SignatureDoesNotMatch
```

  `make_client(access=…, secret=…)` dùng `signature_version="s3v4"`, path-style, `retries={"max_attempts": 1}`, khóa `afsadmin` / `afssecret123`.

- [ ] **Step 2: Chạy, xác nhận fail.** Run: `AFS_E2E_ENDPOINT=http://127.0.0.1:9000 pytest tests/e2e`. Expected: lỗi kết nối.
- [ ] **Step 3: Viết `main`.** Khối lệnh chính chờ `SIGTERM` hoặc `SIGINT` bằng `signal-hook`, gọi `trigger()` rồi `join(10s)`; thoát 0 nếu kịp, 1 nếu quá hạn. `max_conns_per_worker = 4096`. `afs healthcheck` kết nối tới cổng trong `AFS_ADDR` (`0.0.0.0` đổi thành `127.0.0.1`), gửi `GET /` không ký, thoát 0 khi nhận 403 trong 2 giây, ngược lại thoát 1.
- [ ] **Step 4: Viết Docker.**
  - `Dockerfile`: build bằng `rust:1.100.1-bookworm`, chạy trên `gcr.io/distroless/cc-debian12:nonroot`, có `HEALTHCHECK ["/afs", "healthcheck"]`.
  - `seccomp.json`: bản sao `seccomp/default.json` của repo `moby/profiles`, thêm một mục allow cho `io_uring_setup`, `io_uring_enter`, `io_uring_register`. README ghi commit nguồn và nêu rõ đây là đánh đổi bảo mật.
  - `compose.yaml`: `network_mode: host`, `read_only: true`, `cap_drop: [ALL]`, `security_opt: [no-new-privileges:true, seccomp=seccomp.json]`, ulimit `memlock: -1` và `nofile: 1048576`, `stop_grace_period: 15s`. Khóa bắt buộc lấy từ môi trường: `${AFS_ACCESS_KEY:?}`, `${AFS_SECRET_KEY:?}`. Volume dữ liệu để plan 2 thêm.
- [ ] **Step 5: Chạy container bằng compose rồi chạy test đầu cuối.** Expected: log có `backend=io_uring`; 9 test pass; `docker inspect` báo `healthy`.
- [ ] **Step 6: Chạy lại không có `seccomp.json`.** Expected: log có `backend=epoll`; 9 test pass. Nếu vẫn ra `io_uring` thì bản Docker này không chặn; ghi lại và dùng `AFS_IO=epoll` cho bước này.
- [ ] **Step 7: Kiểm tra dừng sạch.** Run: `docker stop` rồi `docker inspect -f '{{.State.ExitCode}}'`. Expected: `0`, trong dưới 2 giây khi không có request.
- [ ] **Step 8: Thêm job `e2e` vào CI**, ma trận `io: [uring, epoll]`, build image, chạy test đầu cuối trong container, kiểm tra dòng `backend=`. Dùng cache của buildx.
- [ ] **Step 9: Viết `README.md` ngắn:** trạng thái dự án (chưa lưu được object), cách chạy bằng compose, bảng biến môi trường đang có, cách chạy test.
- [ ] **Step 10: Commit, push, xác nhận CI xanh.** `git commit -m "feat: run AFS in Docker with end-to-end tests"`

---

## Điều kiện hoàn thành plan 1

- `aws --endpoint-url http://127.0.0.1:9000 s3 ls` trả về rỗng, thoát mã 0; sai secret thì báo `SignatureDoesNotMatch`.
- Mọi test pass trên cả hai backend, ở WSL và GitHub Actions.
- `grep -rln "unsafe " crates --include=*.rs` chỉ ra file trong `afs-hash` và `afs-io`.

## Việc chuyển sang plan 2

Review cuối tìm ra các điểm sau. Chưa sửa ở plan 1:

1. Kiểm tra chữ ký trước khi đọc body. Hiện mỗi kết nối ẩn danh có thể giữ tới 64 KiB trong tối đa 60 giây.
2. Báo lỗi khi đã có một AFS khác dùng cùng cổng. `SO_REUSEPORT` đang cho cả hai cùng chạy và chia nhau request.
3. Chỉ phân tích mỗi request head một lần (hiện ít nhất ba lần, tốn khoảng 0,6 µs mỗi request).
4. Không phân tích lại từ đầu mỗi khi nhận thêm byte của một head chưa đủ.
5. Ghi log có giới hạn tần suất khi `accept` lỗi, ví dụ khi hết file descriptor.
6. Thoát tiến trình khi một worker chết bất ngờ.
7. Tách bucket và key trên path thô rồi mới giải mã, vì `/b%2Fk` và `/b/k` có cùng chữ ký.
8. Vòng lặp đọc body phải nhường lượt cho kết nối khác, như `Session::take_turn`.
