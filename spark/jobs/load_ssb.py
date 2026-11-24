import sys
from pyspark.sql import SparkSession

SF = sys.argv[1] if len(sys.argv) > 1 else "10"
SRC = f"/data/ssb/sf{SF}"
SCHEMA = "ssb" if SF == "1" else f"ssb_sf{SF}"

SCHEMAS = {
    "customer": """
        c_custkey INT, c_name STRING, c_address STRING, c_city STRING,
        c_nation STRING, c_region STRING, c_phone STRING, c_mktsegment STRING
    """,
     "supplier": """
        s_suppkey INT, s_name STRING, s_address STRING, s_city STRING,
        s_nation STRING, s_region STRING, s_phone STRING
    """,
     "part": """
        p_partkey INT, p_name STRING, p_mfgr STRING, p_category STRING,
        p_brand1 STRING, p_color STRING, p_type STRING, p_size INT, p_container STRING""",
     "date": """
        d_datekey INT, d_date STRING, d_dayofweek STRING, d_month STRING,
        d_year INT, d_yearmonthnum INT, d_yearmonth STRING, d_daynuminweek INT,
        d_daynuminmonth INT, d_daynuminyear INT, d_monthnuminyear INT,
        d_weeknuminyear INT, d_sellingseason STRING, d_lastdayinweekfl STRING,
        d_lastdayinmonthfl STRING, d_holidayfl STRING, d_weekdayfl STRING
    """,
     "lineorder": """
        lo_orderkey BIGINT, lo_linenumber INT, lo_custkey INT, lo_partkey INT, lo_suppkey INT, lo_orderdate INT, lo_orderpriority STRING, lo_shippriority STRING,
        lo_quantity INT, lo_extendedprice BIGINT, lo_ordtotalprice BIGINT,
        lo_discount INT, lo_revenue BIGINT, lo_supplycost BIGINT, lo_tax INT,
        lo_commitdate INT, lo_shipmode STRING
    """,
}

spark = SparkSession.builder.appName(f"load-ssb-sf{SF}").getOrCreate()
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{SCHEMA}")

for name, schema in SCHEMAS.items():
    df = (spark.read
          .option("sep", "|")
          .schema(schema)
          .csv(f"{SRC}/{name}.tbl"))
    df.writeTo(f"lakehouse.{SCHEMA}.{name}").createOrReplace()
    print(name, spark.table(f"lakehouse.{SCHEMA}.{name}").count())

spark.stop()
