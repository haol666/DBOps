#!/usr/bin/env bash
# M2 Parquet 湖冒烟压测：小样本转换 + 真实对比（parquet vs 原始 CSV）
# 用法: bash scripts/smoke-lake.sh [workers_csv] [workers_xlsb]
set -euo pipefail

CSV_WORKERS="${1:-4}"
XLSB_WORKERS="${2:-2}"
BASE="/home/ada88/dbops-stress"
LAKE="$BASE/lake-smoke"
DUCKDB="${DUCKDB_BIN:-/home/ada88/dbops-libs/duckdb/duckdb}"
DBOPS="${DBOPS_BIN:-/home/ada88/dbops-target/release/dbops}"

CSV_GLOB="$BASE/traj_xlsb/开放网大容量数据导出/网约车出租车历史轨迹信息0[1-8].csv"
XLSB_GLOB="$BASE/traj_xlsb/网约车出租车历史轨迹信息10[0-3].xlsb"

rm -rf "$LAKE"; mkdir -p "$LAKE"
echo "=== 样本 ==="
ls -la $CSV_GLOB | awk '{s+=$5; n++} END {printf "CSV: %d 个, %.2f GB\n", n, s/1073741824}'
ls -la $XLSB_GLOB | awk '{s+=$5; n++} END {printf "XLSB: %d 个, %.2f GB\n", n, s/1073741824}'

DBOPS_LISTEN=127.0.0.1:18050 DBOPS_DB="$LAKE/meta.db" DBOPS_DATA_DIR="$LAKE/work" "$DBOPS" > "$LAKE/server.log" 2>&1 &
SRV=$!
trap 'kill $SRV 2>/dev/null || true' EXIT
for i in $(seq 1 30); do sleep 1; curl -s -m 2 127.0.0.1:18050/healthz >/dev/null 2>&1 && break; done

python3 - "$CSV_GLOB" "$XLSB_GLOB" "$LAKE" "$CSV_WORKERS" "$XLSB_WORKERS" <<'PY'
import json, sys, time, urllib.request
csv_glob, xlsb_glob, lake, w_csv, w_xlsb = sys.argv[1:6]
B = 'http://127.0.0.1:18050'

spec = f"""
api_version: dbops/v1
name: smoke-lake
steps:
  - id: traj_csv
    kind: csv_load
    params:
      path: "{csv_glob}"
      encoding: utf-8
      output_dir: {lake}/lake/traj_csv
      workers: {w_csv}
  - id: traj_xlsb
    kind: xlsb_load
    params:
      path: "{xlsb_glob}"
      output_dir: {lake}/lake/traj_xlsb
      workers: {w_xlsb}
"""
req = urllib.request.Request(B + '/api/pipelines', data=json.dumps({'spec_yaml': spec}).encode(),
                             headers={'content-type': 'application/json'}, method='POST')
print('submit:', urllib.request.urlopen(req, timeout=10).read().decode())
run = json.loads(urllib.request.urlopen(urllib.request.Request(
    B + '/api/pipelines/smoke-lake/trigger', data=b'', method='POST'), timeout=10).read())['run_id']
print('run', run)
t0 = time.time()
while True:
    d = json.loads(urllib.request.urlopen(B + f'/api/runs/{run}', timeout=10).read())
    st = d['status']
    if st in ('succeeded', 'failed'):
        print(f"final: {st} in {time.time()-t0:.1f}s, stats={d.get('stats')}")
        break
    time.sleep(2)
logs = json.loads(urllib.request.urlopen(B + f'/api/runs/{run}/logs', timeout=10).read())['items']
for l in logs:
    m = l['message']
    if any(k in m for k in ('done,', 'failed', 'run start')):
        print('LOG', l['ts'][11:19], m[:220])
PY

echo
echo "=== 湖大小 ==="
du -sh "$LAKE/lake"/* 2>/dev/null || true

echo
echo "=== Parquet vs 原始 CSV 查询对比（同一聚合） ==="
echo "-- parquet 扫描 --"
time "$DUCKDB" -noheader -list -c \
  "SELECT count(*) n, count(DISTINCT equipment_num) cars FROM read_parquet('$LAKE/lake/traj_csv/*.parquet');" </dev/null
echo "-- 原始 CSV 扫描 --"
time "$DUCKDB" -noheader -list -c \
  "SELECT count(*) n, count(DISTINCT equipment_num) cars FROM read_csv_auto('$BASE/traj_xlsb/开放网大容量数据导出/网约车出租车历史轨迹信息0[1-8].csv');" </dev/null

echo
echo "=== xlsb 侧日期转换核验（应看到 2025-10-xx 标准时间） ==="
"$DUCKDB" -noheader -list -c \
  "SELECT min(report_time), max(report_time), count(*) FROM read_parquet('$LAKE/lake/traj_xlsb/*.parquet');" </dev/null
