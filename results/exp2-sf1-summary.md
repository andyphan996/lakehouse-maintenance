# Thí nghiệm 2: partition theo năm + compaction mỗi 20 batch (SF1)

Ngày chạy: 2026-11-24, 03:36–04:37 UTC.

**Thiết lập**
- Bảng `lakehouse.ssb_year.lineorder`: partition `truncate(10000, lo_orderdate)` (một partition mỗi năm, 7 partition × 1 file khoảng 20 MB), lấy từ `ssb.lineorder` tag `sf1_clean`; format v2, merge-on-read, zstd. Điểm khôi phục: tag `sf1_year_clean` (snapshot `3530096456221149181`).
- Nạp và compaction giống hệt 1a (`exp1a-sf1-summary.md`): 120 batch × 10.000 dòng, cách nhau 30 giây, tỉ lệ 70/25/5; compaction xen kẽ mỗi 20 batch (binpack, 32 MB, `delete-file-threshold` = 1, `remove-dangling-deletes` = true). Đo truy vấn song song 60 phút với `--schema ssb_year`.
- So sánh tăng dần: 2 so với 1a cho tác dụng **thêm** của partition khi đã có compaction.
- Kiểm tra môi trường: p95 0,393 s (`env-check-1124-2.csv`). Đã xác nhận qua REST API của Trino rằng bộ đo dùng schema `ssb_year`.
- Log: `ingest-exp2-sf1.csv`, `queries-exp2-sf1.csv`.

**Bất thường ở 9 phút cuối.** Từ batch 105 (04:28:49 UTC), `MERGE` nhảy từ khoảng 4,3 lên 6,4 s rồi tăng dần tới 8,4 s, và p50 của truy vấn nhảy từ khoảng 0,27 lên 0,35–0,39 s (đột ngột, không tăng dần), rồi trở lại 0,27 s ngay khi job nạp kết thúc. Ở cùng vị trí trong các chu kỳ trước (batch 25, 45, …), `MERGE` chỉ khoảng 4,4 s. Không tìm được nguyên nhân chắc chắn: phiên `spark-sql` khác trong container không chạy gì trong lúc đó; Windows ghi một sự kiện Volsnap (shadow copy) lúc 04:34 UTC. Vì vậy bảng dưới đưa cả số liệu cả giờ và số liệu **trước batch 100** (5 chu kỳ đầu, so với cùng giai đoạn của 1a).

## Kết quả chính

| Chỉ số | 1a (không partition) | 2 (partition theo năm) | Thay đổi |
|---|---|---|---|
| p50, trước batch 100 | 0,299 s | 0,267 s | **−11%** |
| p95, trước batch 100 | 0,529 s | 0,570 s | **+8%** |
| p50 cả giờ | 0,299 s | 0,270 s | −10% |
| p95 cả giờ | 0,528 s | 0,611 s | +16% (gồm 9 phút bất thường) |
| Cửa sổ vượt SLA, 10 cửa sổ đầu | 1/10 | 2/10 | |
| Cửa sổ vượt SLA, cả giờ | 1/13 (8%) | 5/13 (38%) | 3 trong 5 cửa sổ vượt rơi vào giai đoạn bất thường |
| Số lần đo trong 60 phút | 10.790 | 11.349 | +5% |
| `MERGE` trung bình theo khối 20 batch | 4,01 / 3,58 / 3,31 / 3,47 / 3,53 / 3,64 s | 5,33 / 4,80 / 4,87 / 4,83 / 4,77 / 6,77 s | khoảng +35% |
| Compaction (6 lần) | 7,7 s trung bình, tối đa 9,1 s | 8,7 s trung bình, tối đa 11,3 s | |

**Kết luận ngắn:** partition làm **phần lớn truy vấn nhanh hơn** (p50 −11%) nhưng **làm đuôi tệ hơn** (p95 +8%) và giảm biên an toàn so với SLA về gần 0. Ở SF1 với luồng nạp chạm mọi partition, thêm partition vào compaction mỗi 20 batch **không cải thiện p95**.

## Phía ghi: bảng xuống cấp nhanh gấp khoảng 6 lần

| Ngay trước compaction (batch x19, trung bình) | 1a | 2 |
|---|---|---|
| Data file | 24 | **140** |
| Delete file | 22 | **100** |
| Kích thước data file trung bình | khoảng 6 MB | khoảng 1 MB |

- Mỗi batch thêm **7 data file** (một file mỗi partition) thay vì 1, vì dòng sửa được lấy mẫu từ toàn bảng nên rơi vào cả 7 năm; delete file cũng được ghi riêng cho từng partition.
- `MERGE` chậm hơn khoảng 35% vì phải ghi vào 7 partition.
- Mỗi lần compaction viết lại 147 data file thành 7 (một file mỗi năm, khoảng 126–139 MB), delete file về 0. 6/6 lần thành công, 120 batch không lỗi. Khuếch đại ghi giống 1a (toàn bộ bảng mỗi lần).

## Phía đọc

**Theo truy vấn (cả giờ):**

| Truy vấn | Đọc bao nhiêu partition | p50 1a → 2 | p95 1a → 2 |
|---|---|---|---|
| q1.1 | 1/7 | 0,251 → 0,192 (−23%) | 0,356 → 0,296 (−17%) |
| q1.2 | 1/7 | 0,243 → 0,181 (−26%) | 0,344 → 0,270 (−22%) |
| q1.3 | 1/7 | 0,238 → 0,177 (−26%) | 0,341 → 0,270 (−21%) |
| q2.1 | 7/7 | 0,304 → 0,278 (−9%) | 0,449 → 0,455 (+1%) |
| q2.2 | 7/7 | 0,296 → 0,272 (−8%) | 0,426 → 0,429 (+1%) |
| q2.3 | 7/7 | 0,289 → 0,270 (−7%) | 0,420 → 0,429 (+2%) |
| q3.1 | 6/7 | 0,334 → 0,312 (−7%) | 0,501 → 0,480 (−4%) |
| q3.2 | 6/7 | 0,291 → 0,273 (−6%) | 0,422 → 0,419 (−1%) |
| q3.3 | 6/7 | 0,275 → 0,258 (−6%) | 0,398 → 0,392 (−2%) |
| q3.4 | 1/7 | 0,257 → 0,216 (−16%) | 0,369 → 0,328 (−11%) |
| q4.1 | 7/7 | 0,501 → 0,562 (**+12%**) | 0,769 → 0,958 (**+25%**) |
| q4.2 | 2/7 (1997, 1998) | 0,506 → 0,510 (+1%) | 0,758 → 0,883 (**+17%**) |
| q4.3 | 2/7 (1997, 1998) | 0,337 → 0,278 (−18%) | 0,506 → 0,454 (−10%) |

- Truy vấn đọc 1 partition (Q1.x, Q3.4) nhanh hơn 16–26%: bỏ qua partition nhờ dynamic filtering có tác dụng thật.
- **5% chậm nhất gần như toàn là Q4.1 và Q4.2** (1a: 91%; thí nghiệm 2: 89%). Chính hai truy vấn này quyết định p95, và chúng chậm đi: Q4.1 đọc cả 7 partition (tới 140 file nhỏ và 100 delete file), Q4.2 đọc 1997–1998, đúng hai partition "nóng" nhận gần hết dòng mới và dòng đến muộn.

**Răng cưa trong chu kỳ (chu kỳ 2–5, trước giai đoạn bất thường):**

| | Nửa đầu chu kỳ (batch x1–x10) | Nửa sau (x11–x20) |
|---|---|---|
| 1a | 0,506 s | 0,531 s (+5%) |
| 2 | 0,504 s | 0,597 s (**+18%**) |

Ngay sau compaction, bảng partition tốt ngang bảng không partition; đến nửa sau chu kỳ, khi đã tích khoảng 70–140 file nhỏ, p95 vượt SLA. Partition làm răng cưa sâu hơn nhiều.

**Lúc compaction chạy:** 193 lần đo (1,7%), p95 0,912 s (1a: 0,813 s). Như ở 1a, quá ít để p95 theo cửa sổ nhìn thấy.

## Nhận xét

1. **Partition không miễn phí.** Nó giúp các truy vấn lọc theo thời gian (p50 −16 đến −26%), nhưng khi luồng nạp chạm mọi partition, nó nhân số file nhỏ và delete file lên khoảng 6 lần giữa hai lần compaction. Các truy vấn quét rộng (Q4.1, Q4.2), vốn quyết định p95, chịu thiệt.
2. **Với partition, chu kỳ compaction 20 batch không còn đủ.** Nửa đầu chu kỳ vẫn dưới SLA; nửa sau thì không. Muốn giữ được lợi ích của partition cần compaction thường xuyên hơn, hoặc giảm số file nhỏ mỗi batch.
3. **Ở SF1, lợi ích bỏ qua partition bị chi phí cố định che phần lớn:** Q1.1 đọc ít hơn 7 lần nhưng chỉ nhanh hơn 23%. Cần kiểm tra lại ở SF10.
4. Giả định của luồng nạp ảnh hưởng mạnh đến kết quả: dòng sửa được lấy mẫu đều trên 7 năm. Trong thực tế, sửa đơn hàng thường tập trung ở dữ liệu gần đây, khi đó chỉ 1–2 partition "nóng" bị chạm và partition sẽ có lợi hơn nhiều. Nên ghi rõ giả định này trong README.

**Trạng thái bảng sau thí nghiệm:** `ssb_year.lineorder` ở batch 120 (7 data file, 0 delete file, 6.901.173 dòng, 133 snapshot). Cần rollback về `sf1_year_clean` và `expire_snapshots` trước thí nghiệm tiếp theo.
