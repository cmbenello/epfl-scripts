#!/usr/bin/env bash
set -euo pipefail

DUCKDB_BIN="/scratch/benello/bin/duckdb"
INPUT_PARQUET="/nvme17/benello/tpcds_raw/tpcds1000_parquet/store_sales.parquet"
INPUT_PARQUET="/nvme17/benello/tpcds_raw/tpcds_sf100/store_sales.parquet"
INPUT_PARQUET="/nvme28/benello/tpcds_raw_sf3000/store_sales.parquet"
SORTED_PARQUET_DIR="/nvme7/benello/tpcds_raw/sorted"
SCRIPT_DIR="/scratch/benello/scripts"
OUTPUT_ROOT="/nvme25/benello/data"
TEMP_DIR="/nvme31/benello/duck_tmp"
THREADS=$(nproc)
UNCOMPRESSED_MB=330000.0

OUT_CSV="$SCRIPT_DIR/compression_by_ordering.csv"

# DO NOT call this 'COLUMNS' (bash special var).
SS_COLS=(
  store
  qty
  promo
  hdemo
  d
  t
  item
  cust
  cdemo
  addr
)

declare -A ORDERINGS
ORDERINGS["temporal_first"]="d,t,store,qty,promo,hdemo,item,cust,cdemo,addr"
#ORDERINGS["reverse_balanced"]="addr,cdemo,cust,item,t,d,hdemo,promo,qty,store"
#ORDERINGS["random_seed_2"]="addr,cust,promo,item,t,qty,cdemo,hdemo,store,d"

# --- helpers ---
get_col_bytes() {
  local dir="$1" col="$2"
  local sum=0
  shopt -s nullglob
  for f in "$dir"/store_sales.csv."$col"_0_1*; do
    [[ "$f" == *.metadata.json ]] && continue
    [[ -f "$f" ]] || continue
    local sz; sz=$(stat -c %s "$f")
    sum=$((sum + sz))
  done
  shopt -u nullglob
  echo "$sum"
}
bytes_to_mb() { awk -v b="$1" 'BEGIN{printf "%.3f", b/1024/1024}'; }

# --- header ---
{
  printf "ordering"
  for col in "${SS_COLS[@]}"; do printf ",%s" "$col"; done
  printf ",total_mb,compression_ratio\n"
} > "$OUT_CSV"

mkdir -p "$SORTED_PARQUET_DIR" "$TEMP_DIR"

# --- main loop ---
for name in "${!ORDERINGS[@]}"; do
  cols_csv="${ORDERINGS[$name]}"
  echo "[INFO] ===== Ordering: $name ====="
  echo "[INFO] Sort key: $cols_csv"

  rm -rf "$SORTED_PARQUET_DIR"; mkdir -p "$SORTED_PARQUET_DIR"

  "$DUCKDB_BIN" -batch <<SQL
PRAGMA memory_limit='450GB';
PRAGMA threads=$THREADS;
PRAGMA temp_directory='${TEMP_DIR}';

COPY (
  SELECT * FROM read_parquet('${INPUT_PARQUET}')
  ORDER BY ${cols_csv}
) TO '${SORTED_PARQUET_DIR}/store_sales.parquet'
WITH (FORMAT PARQUET);
SQL

  cd "$SCRIPT_DIR"
  python3 prepare_data_tpcds.py --sf 3000 --input-dir "$SORTED_PARQUET_DIR" --output-dir "$OUTPUT_ROOT/sorted"
  ./partition.sh 3000

  COMP_DIR="${OUTPUT_ROOT}/compressed_tpcds3000_0_1"
  if [[ ! -d "$COMP_DIR" ]]; then
    echo "[ERROR] Missing output dir: $COMP_DIR" >&2
    exit 1
  fi

  row="$name"
  total_bytes=0
  for col in "${SS_COLS[@]}"; do
    b=$(get_col_bytes "$COMP_DIR" "$col")
    if [[ "$b" -eq 0 ]]; then
      echo "[WARN] $name: no matching data files for '$col' in $COMP_DIR" >&2
    fi
    mb=$(bytes_to_mb "$b")
    row+=",$mb"
    total_bytes=$((total_bytes + b))
  done

  total_mb=$(bytes_to_mb "$total_bytes")
  ratio=$(awk -v u="$UNCOMPRESSED_MB" -v c="$total_mb" 'BEGIN{ if (c>0) printf "%.6f", u/c; else print "NaN"}')
  row+=",$total_mb,$ratio"
  echo "$row" >> "$OUT_CSV"

  #rm -rf "$COMP_DIR"
done

echo "[DONE] Results written to $OUT_CSV"
