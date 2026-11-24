import argparse
import csv
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

COLS = [
    "lo_orderkey", "lo_linenumber", "lo_custkey", "lo_partkey", "lo_suppkey",
    "lo_orderdate", "lo_orderpriority", "lo_shippriority", "lo_quantity",
    "lo_extendedprice", "lo_ordtotalprice", "lo_discount", "lo_revenue",
    "lo_supplycost", "lo_tax", "lo_commitdate", "lo_shipmode",
]
KEYS = ["lo_orderkey", "lo_linenumber"]
SHIPMODES = ["AIR", "FOB", "MAIL", "RAIL", "REG AIR", "SHIP", "TRUCK"]

# Đồng hồ luồng nạp: batch 0 là ngày cuối của dữ liệu gốc, mỗi batch tiến 1 ngày
CLOCK_START = "1998-08-02"


def pick(seed_cols, salt, n):
    """Số nguyên giả ngẫu nhiên trong [0, n), chỉ phụ thuộc vào giá trị của dòng.

    Dùng hash thay cho rand() để kết quả không đổi dù Spark chia partition khác đi.
    """
    return F.pmod(F.hash(*seed_cols, F.lit(salt)), F.lit(n))


def sample_rows(table_df, total, n, seed):
    """Lấy đúng n dòng ngẫu nhiên, có thể tái lập với cùng seed và cùng trạng thái bảng."""
    fraction = min(1.0, n * 1.5 / total)
    while True:
        rows = table_df.sample(fraction=fraction, seed=seed)
        # Sắp theo khóa trước khi limit để luôn chọn ra đúng cùng các dòng
        rows = rows.orderBy(*KEYS).limit(n).cache()
        if rows.count() == n or fraction == 1.0:
            return rows
        rows.unpersist()
        fraction = min(1.0, fraction * 2)


def to_yyyymmdd(date_col):
    return F.date_format(date_col, "yyyyMMdd").cast("int")


def make_batch(spark, table, batch_id, batch_size, ratios):
    r_new, r_upd, _ = ratios
    n_new = round(batch_size * r_new)
    n_upd = round(batch_size * r_upd)
    n_late = batch_size - n_new - n_upd

    lineorder = spark.table(table)
    stats = lineorder.agg(F.count("*").alias("total"), F.max("lo_orderkey").alias("max_key")).first()
    total, max_key = stats["total"], stats["max_key"]

    current = F.date_add(F.lit(CLOCK_START), batch_id)

    # Dòng mới và dòng đến muộn: lấy dòng có sẵn làm mẫu, gán khóa mới lớn hơn mọi khóa hiện có
    templates = sample_rows(lineorder, total, n_new + n_late, seed=batch_id)
    w = Window.orderBy(*KEYS)
    fresh = (templates
             .withColumn("seq", F.row_number().over(w))
             .withColumn("lo_orderkey", F.lit(max_key) + F.col("seq"))
             .withColumn("kind", F.when(F.col("seq") <= n_new, "new").otherwise("late")))

    # Độ trễ: khoảng 2/3 trễ 1-30 ngày, 1/3 trễ 31-365 ngày
    seed_cols = [F.col("lo_orderkey"), F.lit(batch_id)]
    lateness = (F.when(pick(seed_cols, "bucket", 3) < 2, 1 + pick(seed_cols, "short", 30))
                 .otherwise(31 + pick(seed_cols, "medium", 335)))
    order_date = F.when(F.col("kind") == "new", current).otherwise(F.date_sub(current, lateness))
    fresh = (fresh
             .withColumn("order_date", order_date)
             .withColumn("lo_orderdate", to_yyyymmdd(F.col("order_date")))
             .withColumn("lo_commitdate",
                         to_yyyymmdd(F.date_add(F.col("order_date"), 30 + pick(seed_cols, "commit", 61))))
             .select(*COLS, "kind"))

    # Dòng sửa: giữ khóa của dòng có sẵn, đổi chiết khấu và cách giao hàng, tính lại doanh thu
    updates = sample_rows(lineorder, total, n_upd, seed=batch_id + 1_000_000)
    upd_seed = [F.col("lo_orderkey"), F.col("lo_linenumber"), F.lit(batch_id)]
    new_discount = F.pmod(F.col("lo_discount") + 1 + pick(upd_seed, "discount", 10), F.lit(11))
    updates = (updates
               .withColumn("lo_discount", new_discount.cast("int"))
               .withColumn("lo_shipmode", F.element_at(F.array(*[F.lit(m) for m in SHIPMODES]),
                                                       (pick(upd_seed, "ship", len(SHIPMODES)) + 1).cast("int")))
               .withColumn("lo_revenue", (F.col("lo_extendedprice") * (100 - F.col("lo_discount")) / 100).cast("bigint"))
               .withColumn("kind", F.lit("update"))
               .select(*COLS, "kind"))

    return fresh.unionByName(updates)


def merge_batch(spark, table, batch):
    batch.drop("kind").createOrReplaceTempView("batch")
    t0 = time.perf_counter()
    spark.sql(f"""
    MERGE INTO {table} as t
    USING batch as b
    on t.lo_orderkey = b.lo_orderkey
    and t.lo_linenumber = b.lo_linenumber
    when matched then update set * 
    when not matched then insert * 
    """)

    duration = time.perf_counter() - t0
    snapshot_ids = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]

    return duration, snapshot_ids


# compaction
def compact(spark, table, target_mb):
    t0 = time.perf_counter()
    try :
        spark.sql(f"""
            Call lakehouse.system.rewrite_data_files(
                table => '{table}',
                options => map(
                    'target-file-size-bytes', '{int(target_mb * 1024 * 1024)}',      
                    'delete-file-threshold', '1',
                    'remove-dangling-deletes', 'true'
                )
            )

        """).collect()
        status,error  = "ok", ""
    except Exception as e:
        status, error = "error",str(e).splitlines()[0][:300]
    return time.perf_counter() - t0, status, error


# đọc metatdata để check chỉ số sức khoẻ
def table_health(spark, table):
    files = spark.sql(f"""
        SELECT
          sum(CASE WHEN content = 0 THEN 1 ELSE 0 END)                  AS data_files,
          sum(CASE WHEN content = 1 THEN 1 ELSE 0 END)                  AS delete_files,
          sum(CASE WHEN content = 0 THEN record_count ELSE 0 END)       AS data_records,
          sum(CASE WHEN content = 1 THEN record_count ELSE 0 END)       AS deleted_records,
          avg(CASE WHEN content = 0 THEN file_size_in_bytes END) / 1e6  AS avg_data_file_mb
        FROM {table}.files
    """).first()
    snapshots = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"]
    return {**files.asDict(), "snapshots": snapshots}


def dry_run(spark, table, batch_id, batch_size, ratios):
    """Tạo một batch và in các kiểm tra, không ghi gì vào bảng."""
    batch = make_batch(spark, table, batch_id, batch_size, ratios).cache()
    print("rows:", batch.count())
    print("distinct keys:", batch.select(*KEYS).distinct().count())
    existing = batch.join(spark.table(table).select(*KEYS), KEYS, "left_semi").count()
    print("keys already in table (should equal update rows):", existing)
    (batch.groupBy("kind")
          .agg(F.count("*").alias("rows"),
               F.min("lo_orderdate").alias("min_date"),
               F.max("lo_orderdate").alias("max_date"))
          .orderBy("kind")
          .show())


LOG_COLS = [
    "label", "batch_id", "batch_date", "start_ts", "merge_s", "batch_s", "status", "error",
    "snapshot_id", "data_files", "delete_files", "data_records", "deleted_records",
    "avg_data_file_mb", "snapshots","compact_s", "compact_status",
]


def run(spark, args):
    """Nạp liên tục: mỗi vòng tạo một batch, MERGE vào bảng, ghi một dòng log rồi chờ."""
    ratios = tuple(args.ratios)
    log_path = Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    new_file = not log_path.exists()

    # Ghi nối tiếp để có thể chạy tiếp bằng --start-batch nếu bị dừng giữa chừng
    with open(log_path, "a", newline="") as fh:
        writer = csv.writer(fh)
        if new_file:
            writer.writerow(LOG_COLS)

        last = args.start_batch + args.batches - 1
        for batch_id in range(args.start_batch, last + 1):
            t0 = time.monotonic()
            start_ts = datetime.now(timezone.utc).isoformat()
            batch_date = date.fromisoformat(CLOCK_START) + timedelta(days=batch_id)
            try:
                batch = make_batch(spark, args.table, batch_id, args.batch_size, ratios)
                merge_s, snapshot_id = merge_batch(spark, args.table, batch)
                status, error = "ok", ""
            except Exception as e:
                # Ví dụ commit thất bại vì xung đột với job bảo trì: ghi lại rồi chạy tiếp
                merge_s, snapshot_id, status, error = None, None, "error", str(e).splitlines()[0][:300]
            finally:
                # make_batch cache các mẫu; dọn sau mỗi batch để bộ nhớ không tăng dần
                spark.catalog.clearCache()

            compact_s, compact_status = None, ""
            if args.compact_every > 0 and batch_id % args.compact_every == 0:
                compact_s, compact_status, compact_error = compact(spark, table= args.table, target_mb= args.compact_target_mb)
                print(f"compaction {compact_s:.1f}s {compact_status} {compact_error}")

            health = table_health(spark, args.table)
            batch_s = time.monotonic() - t0
            writer.writerow([
                args.label, batch_id, batch_date.isoformat(), start_ts,
                None if merge_s is None else round(merge_s, 3), round(batch_s, 3), status, error,
                snapshot_id, health["data_files"], health["delete_files"], health["data_records"],
                health["deleted_records"], round(health["avg_data_file_mb"] or 0, 3), health["snapshots"],
                None if compact_s is None else round(compact_s, 3), compact_status,
            ])
            fh.flush()
            merge_txt = "-" if merge_s is None else f"{merge_s:.1f}s"
            print(f"batch {batch_id}/{last} {batch_date} merge {merge_txt} {status} | "
                  f"data files {health['data_files']}, delete files {health['delete_files']}, "
                  f"deleted rows {health['deleted_records']}")

            # Giữ nhịp: mỗi batch bắt đầu cách nhau --interval giây (nếu batch chạy lâu hơn thì không chờ)
            if batch_id < last:
                time.sleep(max(0.0, args.interval - (time.monotonic() - t0)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--table", default="lakehouse.ssb.lineorder_test")
    parser.add_argument("--label", default="microbatch")
    parser.add_argument("--batches", type=int, default=120)
    parser.add_argument("--start-batch", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=10000)
    parser.add_argument("--ratios", type=float, nargs=3, default=[0.7, 0.25, 0.05],
                        help="tỉ lệ dòng mới, dòng sửa, dòng đến muộn")
    parser.add_argument("--interval", type=float, default=30, help="số giây giữa hai lần bắt đầu batch")
    parser.add_argument("--log", default="/results/microbatch.csv")
    parser.add_argument("--dry-run", action="store_true",
                        help="chỉ tạo batch --start-batch và in kiểm tra, không ghi vào bảng")

    parser.add_argument("--compact-every", type=int, default= 0 ,
                        help="chạy compaction sau mỗi N batch; 0 = không compaction")
    parser.add_argument("--compact-target-mb", type=int, default= 32)

    args = parser.parse_args()

    spark = SparkSession.builder.appName(f"microbatch-{args.label}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if args.dry_run:
        dry_run(spark, args.table, args.start_batch, args.batch_size, tuple(args.ratios))
    else:
        run(spark, args)

    spark.stop()




