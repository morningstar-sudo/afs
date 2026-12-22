# AFS plan 3: multipart, copy, dọn rác, fuzz, asm và benchmark

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans. Thực hiện inline, không dừng giữa các task.

**Goal:** Hoàn tất giai đoạn 1 của spec: dùng được với file mọi kích thước, tự thu hồi chỗ trống, và chứng minh tốc độ bằng số đo so với MinIO và RustFS.

**Spec:** `docs/superpowers/specs/2026-12-22-afs-s3-server-design.md`

## Số đo trước khi viết plan (WSL2, ổ ảo ext4)

| Phép đo | Kết quả |
|---|---|
| `fdatasync`, 1 luồng, segment chỉ `fallocate` | 1,42 ms |
| `fdatasync`, 1 luồng, segment đã ghi số 0 | 0,65 ms |
| `fdatasync`, 12 luồng, mỗi luồng một file | 3,1–3,9 ms |
| MD5 / SHA-256 / SHA-1 (thư viện, một luồng) | 0,71 / 1,83 / 1,96 GB/s |
| CRC32, CRC32C, CRC64NVME (thư viện) | 60–62 GB/s |

## Quyết định riêng của plan này

1. **Log chung thay cho mỗi worker một log.** Worker gửi thao tác cho luồng ghi log; luồng này gom mọi thao tác đang chờ của mọi worker vào một lần `fdatasync`. Khi đo, một log nhanh nhất (xem spec, mục 6), nên chỉ có đúng một log và không có biến cấu hình. Luồng ghi log cấp số thứ tự, nên trong một log số luôn tăng.
2. **Segment được ghi số 0 từ trước,** ở luồng nền, nên commit không phải chờ tạo segment. Thay cho việc tái dùng segment trong spec: cùng lợi ích, không cần theo dõi người đang đọc. Giá phải trả: log ghi xuống ổ gấp đôi.
3. **Dọn rác bằng cách ghi lại phần sống như một thao tác mới,** qua đúng đường ghi thường và dưới khóa của key, thay vì giữ số thứ tự cũ như spec. Nhờ vậy khôi phục không cần thêm luật nào.
4. **Copy blob bằng hard link.** Blob không bao giờ đổi, nên copy cả file chỉ là thêm một tên.
5. **Không viết asm cho CRC:** thư viện đã nhanh hơn MD5 khoảng 85 lần.
6. **Định dạng đĩa lên `afs 2`.** Chưa có bản phát hành nào dùng `afs 1`.

## Global Constraints

- Mọi ràng buộc của plan 1 và 2 vẫn áp dụng. Commit không có tên AI.
- Part 1 đến 10000; part không phải cuối tối thiểu 5 MiB; mỗi PUT hoặc part tối đa 5 GiB; XML tối đa 8 MiB.
- Một segment chỉ bị xóa sau khi mọi bản ghi còn cần đã nằm bền ở segment mới **và** index đã flush qua nó.
- Hàm asm chỉ được giữ nếu benchmark nhanh hơn thư viện, và phải qua test đối chiếu mọi độ dài 0–1024.

## Review Focus

1. Sập ở bất kỳ bước nào khi dọn rác, rồi khởi động hoặc `rebuild-index`: đủ object, object đã xóa không sống lại.
2. Complete, Abort và UploadPart chạy đua; Complete gửi lại sau khi mất kết nối.
3. Tải object nhiều part trong lúc bị ghi đè, xóa hoặc dọn rác.
4. Blob dùng chung sau copy: xóa bản gốc không làm hỏng bản sao, và ngược lại.
5. MD5 nhiều làn: độ dài khác nhau trong cùng một lô, client ngắt giữa chừng.

## Task

### Task 1: Log chung
- [x] Test: 64 commit từ 4 luồng dùng ít hơn 64 lần sync; replay đúng; nhiều log.
- [x] Luồng ghi log, chuẩn bị segment nền, hết đĩa khi tạo segment thì thử lại thay vì thoát. Đo PUT 4 KiB với 1, 2, 4, 12 log rồi chọn mặc định.

### Task 2: Định dạng `afs 2` và multipart trong store
- [x] Bản ghi `CreateUpload`, `Part`, `Put` kèm upload, `EndUpload`; index giữ vị trí bản ghi cho mọi mục; đếm byte sống theo segment.
- [x] Object nhiều blob, ghim blob khi đang tải. Test đua Complete/Part/Abort, mở lại, rebuild cho kết quả giống hệt.

### Task 3: API multipart và copy
- [x] Create, UploadPart, Complete (gửi lại được), Abort, ListParts, ListMultipartUploads, CopyObject, UploadPartCopy, `partNumber`. Checksum COMPOSITE và FULL_OBJECT.
- [x] Test boto3 `upload_file` 100 MB, `aws s3 cp` file 100 MB, `mc`.

### Task 4: Dọn rác
- [x] Test: ghi đè nhiều lần thì dung lượng log có trần; xóa rồi dọn rồi rebuild thì object không sống lại; đang đọc segment bị xóa vẫn đúng.
- [x] `crash.py` chạy với segment nhỏ để dọn rác diễn ra trong lúc bị kill.

### Task 5: Việc tồn từ plan 2
- [x] Hạn thời gian theo tiến độ khi tải chậm; 416 có `Content-Range`; kiểm tra thứ tự sync bằng `strace` tự động.

### Task 6: MD5 nhiều làn bằng asm
- [x] AVX2 8 làn, AVX-512 16 làn; test đối chiếu và guard page; gom việc băm của các kết nối trên mỗi worker; giữ nếu PUT đồng thời nhanh hơn.

### Task 7: Fuzz
- [x] Head HTTP, chunk, URI, XML, bản ghi log; mỗi đích chạy sạch ít nhất một phút.

### Task 8: Benchmark và chạy bền
- [x] So với MinIO và RustFS theo mục 11 của spec, ghi vào `docs/benchmarks.md`. Chạy bền 30 phút với dọn rác.

## Điều kiện hoàn thành

- Mọi test qua trên cả hai backend, ở WSL và GitHub Actions; `aws s3 cp` file 100 MB đúng từng byte.
- Test sập 10 vòng với dọn rác bật.
- Có bảng số đo thật, kể cả chỗ AFS thua.
