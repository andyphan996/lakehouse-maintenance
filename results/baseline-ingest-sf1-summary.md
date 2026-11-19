# Baseline: nạp micro-batch 1 giờ, không bảo trì (SF1)

Ngày chạy: 2026-11-19, 14:52–15:53 UTC.

**Thiết lập**
- Bảng `lakehouse.ssb.lineorder`, xuất phát từ tag `sf1_clean` (6.001.173 dòng, 5 data file), merge-on-read, format v2, không partition, không sort.
- Nạp: `spark/jobs/microbatch.py`, 120 batch × 10.000 dòng, cách nhau 30 giây; 70% dòng mới, 25% dòng sửa, 5% dòng đến muộn (trễ 1–365 ngày). `local[4]`, 4 GB. Log: `ingest-baseline-sf1.csv`.
- Đo: `bench/run_queries.py --duration 60`, 3 vòng khởi động, chạy song song với nạp. Log: `queries-baseline-sf1-ingest.csv`.
- Không chạy tác vụ bảo trì nào (không compaction, không expire snapshot).

## Phía ghi

| Chỉ số | Ban đầu | Sau 120 batch |
|---|---|---|
| Data file | 5 | 125 |
| Delete file | 0 | 123 |
| Dòng bị đánh dấu xóa | 0 | 300.000 |
| Dòng còn hiệu lực | 6.001.173 | 6.901.173 |
| Kích thước data file trung bình | 26 MB | 1,4 MB |
| Snapshot | 1 | 121 |
| Thời gian `MERGE` (trung bình 10 batch) | 3,4 s (10 batch đầu) | 7,9 s (10 batch cuối) |

Data file và delete file đều tăng khoảng 1 file mỗi batch. 120 batch không có lỗi.

## Phía đọc

Toàn bộ 60 phút: 8.827 lần đo, 0 lỗi; p50 = 0,356 s, p95 = 0,718 s, max = 1,278 s (so với nền khi bảng đứng yên: p50 = 0,214 s, p95 = 0,388 s).

p95 theo cửa sổ 5 phút (giờ UTC), SLA = 0,776 s:

| Cửa sổ | Số lần đo | p95 |
|---|---|---|
| 14:50 | 335 | 0,522 s |
| 14:55 | 781 | 0,608 s |
| 15:00 | 770 | 0,625 s |
| 15:05 | 783 | 0,619 s |
| 15:10 | 749 | 0,671 s |
| 15:15 | 715 | 0,698 s |
| 15:20 | 707 | 0,753 s |
| 15:25 | 707 | 0,741 s |
| 15:30 | 691 | 0,773 s |
| 15:35 | 665 | **0,825 s (vượt SLA)** |
| 15:40 | 698 | 0,765 s |
| 15:45 | 734 | 0,659 s |
| 15:50 | 492 | 0,628 s |

**Tỉ lệ vi phạm SLA: 1/13 cửa sổ (8%).**

p50 theo truy vấn, 10 phút đầu so với 10 phút cuối: chỉ tăng 4–11% (ví dụ q1.1 0,276 → 0,304 s; q4.2 0,568 → 0,601 s).

## Tách hai tác động: đo bảng đã xuống cấp khi không nạp

Ngay sau baseline (bảng có 125 data file, 123 delete file, không còn job nạp), đo 10 vòng: `degraded-static-sf1.csv`.

| Trạng thái | Có nạp song song | p50 | p95 |
|---|---|---|---|
| Bảng sạch (nền) | Không | 0,214 s | 0,388 s |
| Bảng đã xuống cấp | Không | 0,306 s | **0,569 s** |
| Bảng xuống cấp dần trong 1 giờ | Có | 0,356 s | 0,718 s (cửa sổ 0,52–0,825 s) |

p50 theo truy vấn, bảng sạch so với bảng đã xuống cấp (đều không nạp): mọi truy vấn chậm đi 1,39–1,67 lần; nhóm Q1 (chỉ join `date`) chậm nhất, khoảng 1,66 lần; nhóm Q4 khoảng 1,45–1,50 lần.

## Nhận xét

1. **Bảng xuống cấp là nguyên nhân lớn:** riêng việc có 125 data file nhỏ và 123 delete file (300.000 dòng bị đánh dấu xóa) làm p95 tăng 47% (0,388 → 0,569 s) khi không có tải nào khác. Giả thuyết ban đầu (chậm chủ yếu do tranh CPU) không đúng.
2. **Tranh tài nguyên với job nạp cộng thêm:** cùng giai đoạn cuối, p95 khi có nạp (0,63–0,82 s) cao hơn bảng đã xuống cấp khi không nạp (0,569 s). Ngay cửa sổ đầu, bảng còn gần như sạch nhưng p95 đã là 0,52 s so với 0,39 s.
3. Hai tác động không cộng đơn giản: khi CPU đang bị tranh, phần chậm thêm do bảng xuống cấp bị che bớt, nên p50 theo truy vấn trong lúc nạp chỉ tăng 4–11% giữa đầu và cuối giờ.

## Độ nhạy theo ngưỡng SLA

Tỉ lệ cửa sổ vượt SLA của baseline với các hệ số khác nhau (p95 nền 0,388 s):

| Hệ số | SLA | Cửa sổ vượt |
|---|---|---|
| 1,5× | 0,582 s | 12/13 (92%) |
| 1,7× | 0,660 s | 7/13 (54%) |
| 2× | 0,776 s | 1/13 (8%) |
| 2,5× | 0,970 s | 0/13 (0%) |
