# p95 nền và ngưỡng SLA (SF1, thiết kế ban đầu)

Ngày đo: 2026-11-17. Đo bằng `bench/run_queries.py` (3 vòng khởi động, 10 vòng đo × 13 truy vấn = 130 lần đo mỗi lần chạy), tính bằng `bench/p95.py` (percentile nearest-rank, bỏ vòng khởi động và dòng lỗi).

Thiết kế ban đầu của `lakehouse.ssb.lineorder`: không partition, không sort, thuộc tính mặc định; 5 file Parquet, 131,3 MB; 6.001.173 dòng; 1 snapshot.

**Điểm khôi phục:** tag `sf1_clean` trỏ vào snapshot `5027473246582919570` (trạng thái sạch ở trên). Khôi phục sau mỗi thí nghiệm:

```sql
CALL lakehouse.system.rollback_to_snapshot('lakehouse.ssb.lineorder', 5027473246582919570);
```

Rollback không khôi phục thuộc tính bảng (ví dụ chế độ merge-on-read); đặt lại thuộc tính cho thí nghiệm tiếp theo.

| Lần đo | File | p50 | p95 | max |
|---|---|---|---|---|
| a | `baseline-sf1-a.csv` | 0.214 s | 0.395 s | 0.435 s |
| b | `baseline-sf1-b.csv` | 0.207 s | 0.379 s | 0.511 s |
| c | `baseline-sf1-c.csv` | 0.215 s | 0.388 s | 0.475 s |

**p95 nền** = trung vị của 3 giá trị p95 = **0.388 s**.

**Mức dao động p95** giữa các lần đo = (0.395 − 0.379) / 0.388 ≈ **4%**.

**Ngưỡng SLA** = 1,5 × p95 nền = **0.582 s** (p95 của mỗi cửa sổ 5 phút không được vượt mức này). Hệ số 1,5 (chênh 50%) vẫn lớn hơn rất nhiều so với mức dao động 4%, nên không có báo động giả do dao động ngẫu nhiên.

Ban đầu chọn 2× (0.776 s). Đổi sang 1,5× ngày 2026-11-19 vì mức chịu đựng 2× quá lỏng so với kỳ vọng thực tế cho truy vấn BI tương tác, và với 2× baseline chỉ vi phạm 1/13 cửa sổ nên không phân biệt được các phương pháp tối ưu. Bảng độ nhạy theo hệ số SLA ở `baseline-ingest-sf1-summary.md`.

## Ghi chú về bộ đo

- Bản đầu của bộ đo chỉ có 1 vòng khởi động. Lần chạy đầu tiên sau khi Trino nghỉ cần khoảng 6 vòng mới ổn định (vòng 1 mất 7,4 s so với khoảng 3,4 s lúc ổn định), làm p95 lên 0.635 s và mức dao động giữa các lần đo lên khoảng 54%. Tăng lên 3 vòng khởi động đưa mức dao động về khoảng 4%.
- Các file `baseline-sf1.csv`, `baseline-sf1-run2.csv`, `baseline-sf1-run3.csv` là kết quả của bộ đo cũ (1 vòng khởi động), không dùng để tính p95 nền.
