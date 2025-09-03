#!/usr/bin/env bash
set -euo pipefail

# ===== Tools =====
TOOLSDIR=/scratch/benello/bin/tpcds-kit/tools
DSDGEN="$TOOLSDIR/dsdgen"
IDX="$TOOLSDIR/tpcds.idx"
export DSS_CONFIG="$TOOLSDIR"

DUCKDB=/scratch/benello/bin/duckdb
OUT=/nvme28/benello/tpcds_raw_sf3000
mkdir -p "$OUT"

# quick checks
[[ -x "$DSDGEN" ]] || { echo "ERR: dsdgen not found/executable at $DSDGEN"; exit 1; }
[[ -r "$IDX"   ]] || { echo "ERR: tpcds.idx missing at $IDX"; exit 1; }
[[ -x "$DUCKDB" ]] || { echo "ERR: duckdb not found/executable at $DUCKDB"; exit 1; }

# ===== 8 staging dirs (NOT on /nvme28) =====
C1=/nvme30/benello/ss_parts/child1
C2=/nvme4/benello/ss_parts/child2
C3=/nvme7/benello/ss_parts/child3
C4=/nvme9/benello/ss_parts/child4
C5=/nvme8/benello/ss_parts/child5
C6=/nvme25/benello/ss_parts/child6
C7=/nvme19/benello/ss_parts/child7
C8=/nvme24/benello/ss_parts/child8
mkdir -p "$C1" "$C2" "$C3" "$C4" "$C5" "$C6" "$C7" "$C8"

# remove stale .dat to force clean build
rm -f \
  "$C1/store_sales_1_8.dat" \
  "$C2/store_sales_2_8.dat" \
  "$C3/store_sales_3_8.dat" \
  "$C4/store_sales_4_8.dat" \
  "$C5/store_sales_5_8.dat" \
  "$C6/store_sales_6_8.dat" \
  "$C7/store_sales_7_8.dat" \
  "$C8/store_sales_8_8.dat" || true

echo "== (1) dsdgen store_sales at SF=3000 across 8 drives (NOT /nvme28) =="
# launch all 8 dsdgen children in THIS shell; capture PIDs with $!
pids=()
( cd "$TOOLSDIR"
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C1" -DELIMITER '|' -PARALLEL 8 -CHILD 1 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child1.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C2" -DELIMITER '|' -PARALLEL 8 -CHILD 2 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child2.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C3" -DELIMITER '|' -PARALLEL 8 -CHILD 3 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child3.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C4" -DELIMITER '|' -PARALLEL 8 -CHILD 4 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child4.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C5" -DELIMITER '|' -PARALLEL 8 -CHILD 5 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child5.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C6" -DELIMITER '|' -PARALLEL 8 -CHILD 6 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child6.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C7" -DELIMITER '|' -PARALLEL 8 -CHILD 7 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child7.log 2>&1 & pids+=($!)
  "$DSDGEN" -SCALE 3000 -TABLE store_sales -DIR "$C8" -DELIMITER '|' -PARALLEL 8 -CHILD 8 -DISTRIBUTIONS "$IDX" -FORCE Y > dsdgen_child8.log 2>&1 & pids+=($!)
  echo "dsdgen PIDs: ${pids[*]}"
  # watch dsdgen logs (optional; Ctrl-C to stop watching only)
  stdbuf -oL -eL tail -n +1 -f dsdgen_child{1..8}.log | sed -u 's/^/[dsdgen] /' &
  tailpid=$!
  exit_code=0
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then exit_code=1; fi
  done
  kill "$tailpid" >/dev/null 2>&1 || true
  (( exit_code == 0 )) || { echo "❌ dsdgen failed in one or more children"; exit $exit_code; }
)

F1=$C1/store_sales_1_8.dat
F2=$C2/store_sales_2_8.dat
F3=$C3/store_sales_3_8.dat
F4=$C4/store_sales_4_8.dat
F5=$C5/store_sales_5_8.dat
F6=$C6/store_sales_6_8.dat
F7=$C7/store_sales_7_8.dat
F8=$C8/store_sales_8_8.dat

echo "== (2) verify .dat exist =="
ls -lh "$F1" "$F2" "$F3" "$F4" "$F5" "$F6" "$F7" "$F8"

# ===== (3) Export 8 shards -> /nvme28 (NO subshells) =====
# per-shard temp dirs (NOT on /nvme28)
T0=/nvme9/benello/tmp_shard0
T1=/nvme9/benello/tmp_shard1
T2=/nvme4/benello/tmp_shard2
T3=/nvme19/benello/tmp_shard3
T4=/nvme7/benello/tmp_shard4
T5=/nvme30/benello/tmp_shard5
T6=/nvme25/benello/tmp_shard6
T7=/nvme24/benello/tmp_shard7
mkdir -p "$T0" "$T1" "$T2" "$T3" "$T4" "$T5" "$T6" "$T7"

# final outputs on /nvme28 only
P0=${OUT}/store_sales_int_sf3000-shard1.parquet
P1=${OUT}/store_sales_int_sf3000-shard2.parquet
P2=${OUT}/store_sales_int_sf3000-shard3.parquet
P3=${OUT}/store_sales_int_sf3000-shard4.parquet
P4=${OUT}/store_sales_int_sf3000-shard5.parquet
P5=${OUT}/store_sales_int_sf3000-shard6.parquet
P6=${OUT}/store_sales_int_sf3000-shard7.parquet
P7=${OUT}/store_sales_int_sf3000-shard8.parquet
rm -f "$P0" "$P1" "$P2" "$P3" "$P4" "$P5" "$P6" "$P7"

# resource split
THREADS_PER=8
MEM_PER_B=33554432000  # ~31.25 GiB per DuckDB process

# Relaxed CSV reader: 23 columns forced as VARCHAR; we cast only the 10 ints
CSV_OPTS="delim='|', header=false, auto_detect=false, strict_mode=false, null_padding=true,
columns={
  'column0':'VARCHAR','column1':'VARCHAR','column2':'VARCHAR','column3':'VARCHAR','column4':'VARCHAR',
  'column5':'VARCHAR','column6':'VARCHAR','column7':'VARCHAR','column8':'VARCHAR','column9':'VARCHAR',
  'column10':'VARCHAR','column11':'VARCHAR','column12':'VARCHAR','column13':'VARCHAR','column14':'VARCHAR',
  'column15':'VARCHAR','column16':'VARCHAR','column17':'VARCHAR','column18':'VARCHAR','column19':'VARCHAR',
  'column20':'VARCHAR','column21':'VARCHAR','column22':'VARCHAR'
}"

run_export () {
  local IN="$1" TMP="$2" OUTP="$3" LOG="$4"
  "$DUCKDB" :memory: > "$LOG" 2>&1 <<SQL &
PRAGMA enable_progress_bar;
SET threads=${THREADS_PER};
SET memory_limit='${MEM_PER_B}B';
PRAGMA temp_directory='${TMP}';
COPY (
  SELECT
    TRY_CAST(column0  AS INTEGER) AS d,
    TRY_CAST(column1  AS INTEGER) AS t,
    TRY_CAST(column2  AS INTEGER) AS item,
    TRY_CAST(column3  AS INTEGER) AS cust,
    TRY_CAST(column4  AS INTEGER) AS cdemo,
    TRY_CAST(column5  AS INTEGER) AS hdemo,
    TRY_CAST(column6  AS INTEGER) AS addr,
    TRY_CAST(column7  AS INTEGER) AS store,
    TRY_CAST(column8  AS INTEGER) AS promo,
    TRY_CAST(column10 AS INTEGER) AS qty
  FROM read_csv('${IN}', ${CSV_OPTS})
)
TO '${OUTP}'
(FORMAT parquet, COMPRESSION uncompressed, ROW_GROUP_SIZE 1000000, OVERWRITE true);
SQL
  pids+=($!)
}

echo "== (3) Export 8 shards -> ${OUT} =="
pids=()
run_export "$F1" "$T0" "$P0" ss_shard_1.log
run_export "$F2" "$T1" "$P1" ss_shard_2.log
run_export "$F3" "$T2" "$P2" ss_shard_3.log
run_export "$F4" "$T3" "$P3" ss_shard_4.log
run_export "$F5" "$T4" "$P4" ss_shard_5.log
run_export "$F6" "$T5" "$P5" ss_shard_6.log
run_export "$F7" "$T6" "$P6" ss_shard_7.log
run_export "$F8" "$T7" "$P7" ss_shard_8.log

echo "DuckDB PIDs: ${pids[*]}"
# live progress (Ctrl-C cancels only the tail, not the exports)
stdbuf -oL -eL tail -n 1 -f ss_shard_*.log | sed -u 's/^/[duckdb] /' &
tailpid=$!

exit_code=0
for pid in "${pids[@]}"; do
  if ! wait "$pid"; then exit_code=1; fi
done
kill "$tailpid" >/dev/null 2>&1 || true

echo "== (4) Last log tails =="
for i in 1 2 3 4 5 6 7 8; do
  echo "--- shard $i ---"
  tail -n 20 "ss_shard_${i}.log" || true
done

echo "== (5) Outputs =="
ls -lh "$P0" "$P1" "$P2" "$P3" "$P4" "$P5" "$P6" "$P7" || true

echo "== (6) Validate rowcounts =="
"$DUCKDB" :memory: -cmd "
  PRAGMA disable_progress_bar;
  SELECT 'total_rows' AS what, COUNT(*) AS rows
  FROM read_parquet(['$P0','$P1','$P2','$P3','$P4','$P5','$P6','$P7']);
  SELECT 'rows_by_file' AS what, filename, COUNT(*) AS rows
  FROM read_parquet(['$P0','$P1','$P2','$P3','$P4','$P5','$P6','$P7'], filename=true)
  GROUP BY filename ORDER BY filename;
"

exit $exit_code
