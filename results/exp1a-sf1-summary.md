# Thí nghiệm 1a: compaction xen kẽ mỗi 20 batch (SF1)

Ngày chạy: 2026-11-20, 09:20–10:21 UTC (lần chạy thứ 2; lần đầu bị hủy ở batch 31 do máy chậm sau khi resume từ Hibernate).

**Thiết lập**
- Giống hệt baseline (`baseline-ingest-sf1-summary.md`): xuất phát từ tag `sf1_clean`, merge-on-read, không partition, không sort; 120 batch × 10.000 dòng, cách nhau 30 giây, tỉ lệ 70/25/5; `local[4]`, 4 GB; đo truy vấn song song 60 phút.
- Khác duy nhất: cứ sau mỗi 20 batch, chính job nạp chạy `rewrite_data_files` (binpack, `target-file-size-bytes` = 32 MB, `delete-file-threshold` = 1, `remove-dangling-deletes` = true) rồi mới nạp tiếp. Chỉ một bên ghi nên không có xung đột commit.
- Kiểm tra môi trường trước khi chạy (bảng sạch, không nạp, 10 vòng): p95 = 0,402 s (nền 0,388 s, chênh 3,6%). Log: `env-check-3.csv`.
- Log: `ingest-exp1a-sf1.csv`, `queries-exp1a-sf1.csv`.

## Kết quả chính

| Chỉ số | Baseline (không bảo trì) | 1a (compaction mỗi 20 batch) | Thay đổi |
|---|---|---|---|
| **Cửa sổ vượt SLA (0,582 s)** | **12/13 (92%)** | **1/13 (8%)** | −11 cửa sổ |
| p95 cả giờ | 0,718 s | 0,528 s | **−26%** |
| p50 cả giờ | 0,356 s | 0,299 s | −16% |
| p95 theo cửa sổ | 0,52 → 0,825 s, tăng dần | 0,504–0,532 s, đứng yên | |
| Số lần đo trong 60 phút | 8.827 | 10.790 | +22% |
| `MERGE` trung bình 20 batch cuối | 7,63 s | 3,64 s | −52% |
| Cuối giờ: data file / delete file | 125 / 123 | 5 / 0 | |

Cửa sổ vượt SLA duy nhất (09:25, p95 0,587 s) rơi vào cuối chu kỳ đầu, ngay trước lần compaction đầu tiên.

## Phía ghi

Bảng xuống cấp và hồi phục theo chu kỳ 20 batch (răng cưa): data file 5 → 25, delete file 0 → khoảng 18–21, rồi compaction đưa về 5 data file và 0 delete file.

| Lần compaction | Sau batch | Thời gian | Kích thước file trung bình sau compaction |
|---|---|---|---|
| 1 | 20 | 9,1 s | 27,6 MB |
| 2 | 40 | 7,5 s | 28,4 MB |
| 3 | 60 | 7,3 s | 29,2 MB |
| 4 | 80 | 6,8 s | 29,2 MB |
| 5 | 100 | 7,3 s | 30,0 MB |
| 6 | 120 | 8,0 s | 30,4 MB |

- 6/6 lần compaction thành công; tổng thời gian bảo trì khoảng 46 s mỗi giờ. 120 batch không có lỗi.
- Mỗi lần compaction tạo 2 snapshot `replace` (viết lại data file, rồi bỏ delete file thừa).
- Thời gian `MERGE` trung bình theo khối 20 batch: baseline 3,89 / 4,82 / 5,55 / 6,19 / 6,94 / 7,63 s; 1a 4,01 / 3,58 / 3,31 / 3,47 / 3,53 / 3,64 s. `MERGE` không chậm dần vì mỗi lần ghi chỉ phải đọc khoảng 5–25 file.

**Khuếch đại ghi (write amplification).** Mỗi lần compaction viết lại **toàn bộ bảng** (25 data file → 5, khoảng 131–144 MB), trong khi 20 batch chỉ mang vào khoảng 200.000 dòng (khoảng 4–5 MB Parquet), tức khoảng 30 lần. Lý do: dòng sửa được lấy mẫu từ toàn bảng, nên cả 5 file lớn ban đầu đều có delete file, và `delete-file-threshold` = 1 buộc viết lại mọi file có delete. Thời gian compaction vì thế tỉ lệ với kích thước bảng chứ không với lượng dữ liệu mới; ở SF10/SF30 sẽ lâu hơn nhiều (cần kiểm tra ở bước 7).

## Phía đọc

p50 theo truy vấn cả giờ: mọi truy vấn nhanh hơn baseline 14–24%; Q4.1 và Q4.2 cải thiện nhiều nhất (−24%, −23%). Trong 1a, p50 10 phút đầu và 10 phút cuối gần như bằng nhau (ví dụ q4.1 0,523 → 0,507 s); ở baseline tăng 4–11%.

| Truy vấn | Baseline p50 | 1a p50 | Thay đổi |
|---|---|---|---|
| q1.1 | 0,302 | 0,251 | −17% |
| q1.2 | 0,294 | 0,243 | −17% |
| q1.3 | 0,289 | 0,238 | −18% |
| q2.1 | 0,362 | 0,304 | −16% |
| q2.2 | 0,346 | 0,296 | −14% |
| q2.3 | 0,337 | 0,289 | −14% |
| q3.1 | 0,391 | 0,334 | −15% |
| q3.2 | 0,347 | 0,291 | −16% |
| q3.3 | 0,325 | 0,275 | −15% |
| q3.4 | 0,311 | 0,257 | −17% |
| q4.1 | 0,657 | 0,501 | −24% |
| q4.2 | 0,660 | 0,506 | −23% |
| q4.3 | 0,408 | 0,337 | −17% |

**Trong một chu kỳ:** p95 của nửa đầu chu kỳ (batch x1–x10, bảng còn gần sạch) = 0,506 s; nửa sau (x11–x20) = 0,531 s. Biên độ răng cưa nhỏ (khoảng 5%) vì bảng chỉ tích tối đa khoảng 20 file nhỏ.

**Đỉnh lúc compaction chạy (điểm mù của p95 theo cửa sổ):**

| Nhóm truy vấn | Số lần đo | p50 | p95 | max |
|---|---|---|---|---|
| Chạy trong lúc compaction (± 2 s) | 177 (1,6%) | 0,373 s | **0,813 s** | 0,957 s |
| Còn lại | 10.613 | 0,299 s | 0,527 s | 1,128 s |

Truy vấn chạy đúng lúc compaction có p95 0,813 s, vượt SLA rõ, do tranh CPU với job compaction. Nhưng chúng chỉ chiếm 1,6% số lần đo (khoảng 8 giây trong mỗi cửa sổ 300 giây), dưới ngưỡng 5% mà p95 nhìn thấy, nên p95 theo cửa sổ không phát hiện được. Nếu SLA tính theo p99, hoặc cửa sổ ngắn hơn (ví dụ 30 giây), các đỉnh này sẽ hiện ra.

## Nhận xét

1. **Compaction mỗi 20 batch gần như loại bỏ vi phạm SLA**: từ 92% xuống 8% cửa sổ, p95 cả giờ giảm 26%, và quan trọng hơn là p95 không còn tăng theo thời gian. Phía ghi cũng được lợi: `MERGE` không chậm dần (−52% ở cuối giờ).
2. **p95 khi có nạp vẫn cao hơn nền khoảng 33%** (0,52 s so với 0,388–0,402 s khi bảng sạch, không nạp): phần này là do tranh CPU với job nạp và compaction không xử lý được. Biên an toàn còn lại so với SLA chỉ khoảng 10%.
3. **Cái giá:** compaction viết lại toàn bộ bảng mỗi lần (khuếch đại ghi khoảng 30 lần) và tạo các đỉnh độ trễ ngắn (p95 0,81 s trong lúc chạy). Hai vấn đề này sẽ lớn dần theo kích thước dữ liệu.
4. Gợi ý cho các thí nghiệm sau: giảm khuếch đại ghi (chỉ viết lại file có nhiều delete, ví dụ `delete-file-threshold` lớn hơn, hoặc `rewrite_position_delete_files` thay cho viết lại data file), và đo khi tăng scale factor.

**Trạng thái bảng sau thí nghiệm:** `lineorder` ở batch 120 (5 data file, 0 delete file, 6.901.173 dòng, 133 snapshot). Cần rollback về `sf1_clean` và `expire_snapshots` trước thí nghiệm 2.
