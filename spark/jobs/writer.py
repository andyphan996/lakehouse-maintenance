import sys
from pyspark.sql import SparkSession

name, mode, n = sys.argv[1], sys.argv[2], int(sys.argv[3])
spark = SparkSession.builder.appName(name).getOrCreate()
spark.sparkContext.setLogLevel("OFF")

ok = fail = 0
for i in range(n):
    try:
        if mode == "update":
            spark.sql("UPDATE lakehouse.shop.orders SET amount = amount + 1 WHERE order_id = 1")
        else:
            spark.sql(f"INSERT INTO lakehouse.shop.orders VALUES ({1000 + i}, '{name}', 1.0, DATE'2026-03-01')")
        ok += 1
    except Exception as e:
        fail += 1
        print(f"{name} FAIL {i}: {e}", flush=True)

print(f"{name} DONE ok={ok} fail={fail}", flush=True)
spark.stop()
