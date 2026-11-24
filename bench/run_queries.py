from pathlib import Path
import trino
import time
import csv
from datetime import datetime, timezone
import argparse

# thêm tham số
parser = argparse.ArgumentParser()
parser.add_argument("--schema",default='ssb')
parser.add_argument("--label", required=True)
parser.add_argument("--rounds", type=int, default=10)
parser.add_argument("--out", required=True)
parser.add_argument("--warmup",type=int , default=3 )
parser.add_argument("--duration", type=float, default=0,
                    help="số phút đo; > 0 thì chạy theo thời gian và bỏ qua --rounds")
args = parser.parse_args()



conn = trino.dbapi.connect(
    host="localhost",
    port=8081,
    user='bench',
    catalog='lakehouse',
    schema= args.schema
)
cur = conn.cursor()
QUERIES_DIR = Path(__file__).parent / "queries"
files = sorted(QUERIES_DIR.glob("q*.sql"))

def run_round(rnd, writer, fh):
    for f in files:
        name = f.stem
        sql = f.read_text()
        start_ts = datetime.now(timezone.utc).isoformat()
        t0 = time.perf_counter()
        try:
            cur.execute(sql)
            rows = cur.fetchall()
            status, error, n_rows = "ok", "", len(rows)
        except Exception as e:
            status, error, n_rows = "error", str(e), 0
        latency = time.perf_counter() - t0
        query_id = cur.query_id

        writer.writerow([args.label, rnd, name, start_ts, round(latency, 4),
                         n_rows, status, error, query_id])
        fh.flush()
        print(f"round {rnd} {name} {latency:.3f}s {n_rows} rows {status}")


Path(args.out).parent.mkdir(parents=True, exist_ok=True)
with open(args.out, "w", newline="") as fh:
    writer = csv.writer(fh)
    writer.writerow(["label", "round", "query", "start_ts", "latency_s",
                     "rows", "status", "error", "trino_query_id"])

    # warm up round
    for rnd in range(1 - args.warmup, 1):
        run_round(rnd, writer, fh)

    if args.duration > 0:
        # Đo theo thời gian chỉ bắt đầu vòng mới khi còn thời gian, vòng đã bắt đầu thì chạy hết
        deadline = time.monotonic() + args.duration * 60
        rnd = 1
        while time.monotonic() < deadline:
            run_round(rnd, writer, fh)
            rnd += 1
    else:
        for rnd in range(1, args.rounds + 1):
            run_round(rnd, writer, fh)