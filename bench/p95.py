import csv, math , sys
import argparse
from collections import defaultdict
from datetime import datetime


sys.stdout.reconfigure(encoding="utf-8")

parser = argparse.ArgumentParser()
parser.add_argument("csv_file")
parser.add_argument("--sla", type=float, default= 0.776)
args = parser.parse_args()


def percentile(values, p):
    s = sorted(values)
    k = math.ceil(p/100 * len(s))   
    return s[k-1]


latencies = []
skipped_warmup = 0 
skipped_error = 0 

with open(args.csv_file, newline="") as fh:
    by_window = defaultdict(list)
    for row in csv.DictReader(fh):
        if int(row["round"]) <= 0 :
            skipped_warmup +=1 
            continue
        if row["status"] != "ok":
            skipped_error += 1
            continue
        latencies.append(float(row["latency_s"]))
        ts = datetime.fromisoformat(row["start_ts"])
        window = ts.replace(minute= ts.minute - ts.minute % 5 , second= 0 , microsecond= 0)
        by_window[window].append(float(row["latency_s"]))


print(f"bỏ {skipped_warmup} dòng khởi động, {skipped_error} dòng lỗi, còn {len(latencies)} lần đo")


print(f"p50 = {percentile(latencies, 50):.3f}s")
print(f"p95 = {percentile(latencies, 95):.3f}s")
print(f"max = {max(latencies):.3f}s")

print()
print(f"p95 theo cửa sổ 5 phút (SLA = {args.sla:.3f}s)")
violations = 0
for window in sorted(by_window):
    values = by_window[window]
    p =  percentile(values,95)                                
    over = p > args.sla
    if over:
        violations += 1
    flag = "  VƯỢT SLA" if over else ""
    print(f"{window:%H:%M}  {len(values):4d} truy vấn  p95 = {p:.3f}s{flag}")

total = len(by_window)
print(f"Số cửa sổ vượt SLA: {violations}/{total} = {violations / total:.0%}")
