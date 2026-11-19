# Chạy thử 13 truy vấn SSB bằng tay (SF1, thiết kế ban đầu)

Ngày đo: 2026-11-14. Chạy bằng Trino CLI, mỗi truy vấn một lần.

Thiết kế ban đầu của `lakehouse.ssb.lineorder`: không partition, không sort, thuộc tính mặc định; 5 file Parquet, 131,3 MB; 6.001.173 dòng.

| Truy vấn | Số dòng kết quả | Thời gian (s) | Số dòng Trino đọc | Dữ liệu đọc | Splits | Ghi chú |
|---|---|---|---|---|---|---|
| q1.1 | 1 | 0.51 | 6M | 33.3 MiB | 40 | Lọc 1 năm, vẫn đọc toàn bảng. Truy vấn đầu tiên, có thể chịu chi phí khởi động |
| q1.2 | 1 | 0.45 | 6M | 33.3 MiB | 40 | Lọc 1 tháng, vẫn đọc toàn bảng |
| q1.3 | 1 | 0.28 | 6M | 33.3 MiB | 40 | Lọc 1 tuần, vẫn đọc toàn bảng. Lần chạy lại (lần đầu: ~0.33 s phía server) |
| q2.1 | 280 | 0.49 | 6.22M | 51.3 MiB | 112 | Join 3 dimension. Dòng đọc = lineorder 6M + part 200K + supplier 2K + date 2,5K |
| q2.2 | 56 | 0.31 | 6.21M | 51.2 MiB | 112 | Lọc 8 thương hiệu, vẫn đọc toàn bộ 4 bảng |
| q2.3 | 7 | 0.30 | 6.21M | 51.2 MiB | 112 | Lọc 1 thương hiệu, vẫn đọc toàn bộ 4 bảng |
| q3.1 | 150 | 0.60 | 6.04M | 43.5 MiB | 109 | Join customer, supplier, date. Dòng đọc = lineorder 6M + customer 30K + supplier 2K + date 2,5K |
| q3.2 | 600 | 0.32 | 6.04M | 43.6 MiB | 109 | Lọc 1 quốc gia (hẹp hơn q3.1 khoảng 5 lần ở mỗi phía), vẫn đọc toàn bộ |
| q3.3 | 24 | 0.27 | 6.04M | 43.4 MiB | 109 | Lọc 2 thành phố ở mỗi phía, vẫn đọc toàn bộ |
| q3.4 | 3 | 0.33 / 0.25 | 6.04M | 37.2 MiB | 109 | Hai lần chạy: 0.33 s rồi 0.25 s. Lọc 2 thành phố + 1 tháng. Vẫn đọc 6.04M dòng nhưng ít MiB hơn q3.3 (37.2 so với 43.4), chưa rõ nguyên nhân, kiểm tra bằng EXPLAIN ANALYZE |
| q4.1 | 35 | 0.59 | 6.32M | 72.1 MiB | 130 | Join cả 4 dimension. Dòng đọc nhiều hơn dự đoán 6.24M khoảng 80K, chưa rõ vì sao, kiểm tra bằng EXPLAIN ANALYZE |
| q4.2 | 100 | 0.56 | 6.32M | 72.5 MiB | 130 | Thêm lọc 2 năm (1997–1998) nhưng thời gian gần như bằng q4.1 |
| q4.3 | 324 | 0.39 | 6.25M | 71.9 MiB | 130 | Lọc hẹp nhất nhóm Q4. Dòng đọc 6.25M, gần dự đoán 6.24M hơn q4.1/q4.2 |

## Nhận xét

1. **Không bỏ qua được dữ liệu nào.** Cả 13 truy vấn đều quét toàn bộ 6 triệu dòng của `lineorder`, dù có truy vấn chỉ cần dữ liệu một tuần (q1.3) hay một thương hiệu (q2.3). Lọc hẹp hơn không làm giảm lượng dữ liệu đọc, vì bảng chưa partition và chưa sort.
2. **Chỉ có bỏ qua cột.** Trino chỉ đọc 33–72 MiB trên 131 MB, tùy số cột truy vấn cần, nhờ Parquet lưu theo cột.
3. **Thời gian phụ thuộc vào số dòng còn lại sau khi lọc**, không phụ thuộc vào lượng dữ liệu đọc (lúc nào cũng là cả bảng). Truy vấn lọc rộng chậm nhất: q3.1 (0.60 s), q4.1 (0.59 s), q4.2 (0.56 s).
4. **Dao động giữa các lần chạy lớn:** cùng truy vấn q3.4 chạy hai lần được 0.33 s và 0.25 s. Một lần đo không đủ để so sánh các chênh lệch nhỏ.

## Giả thuyết cho bước tối ưu

- Partition hoặc sort `lineorder` theo ngày sẽ giúp nhiều nhất cho các truy vấn lọc theo thời gian: nhóm Q1, q3.4, q4.2, q4.3.
- Nhóm Q2 lọc theo `part` và `supplier`, nên partition theo ngày ít tác dụng; cần thử dynamic filtering kết hợp sort theo khóa join.
- Hai điểm trước đây chưa giải thích được, đã kiểm tra bằng `EXPLAIN ANALYZE` (q4.1 và q4.3):
  - **Số "rows" của CLI** = toàn bộ dòng của 5 bảng (6.235.730) + số dòng dimension còn lại sau khi lọc, vì các dòng này được gửi sang bước quét `lineorder` để join và bị đếm thêm một lần. q4.1: 6.235.730 + 88.647 = 6,32M; q4.3: 6.235.730 + 14.838 = 6,25M.
  - **Số MiB của CLI** là dữ liệu Trino xử lý sau khi giải nén, không phải dữ liệu đọc từ MinIO. Cả q4.1 và q4.3 đều đọc khoảng 69 MB từ MinIO cho `lineorder`, nhưng q4.3 chỉ xử lý 62 MB so với 217 MB của q4.1, nhờ dynamic filter loại sớm dòng không khớp nên Trino không phải giải mã các cột còn lại. Có lẽ đây cũng là lý do q3.4 có ít MiB hơn q3.3.
- **Vì sao q4.3 nhanh hơn q4.1:** điều kiện lọc trên dimension hẹp hơn (supplier còn 76 dòng so với 378, part còn 8.040 so với 79.720, date còn 730 so với 2.557), nên dynamic filter loại 99,99% dòng `lineorder` ngay khi quét (q4.1 chỉ loại 98,49%). Còn khoảng 600 dòng đi qua 4 phép join thay vì khoảng 90.000. Lượng đọc từ MinIO như nhau, khác nhau ở phần xử lý CPU.

Đây là kết quả chạy tay một lần, chỉ để quan sát. Số đo chính thức là p50 và p95 của nhiều vòng, do script ở bước 3 tạo ra.
