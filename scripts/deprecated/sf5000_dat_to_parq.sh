#!/usr/bin/env bash
set -euo pipefail

# ======================
# Config
# ======================
DUCKDB_BIN="${DUCKDB_BIN:-/scratch/benello/bin/duckdb}"
DAT_DIR="${DAT_DIR:-/nvme26/benello/tpcds_raw/tpcds5000_dat}"
OUT_ROOT="${OUT_ROOT:-/nvme26/benello/tpcds_raw}"
TMP_DIR="${TMP_DIR:-/nvme28/benello/duck_tmp}"
THREADS="${THREADS:-64}"
MEM_BYTES="${MEM_BYTES:-268435456000}"   # 250 GiB
OUT_PARQ="${OUT_ROOT}/store_sales_int.parquet"
DB_PATH="${DB_PATH:-${TMP_DIR}/ss_load.duckdb}"

mkdir -p "${OUT_ROOT}" "${TMP_DIR}"

# Collect shards
mapfile -t FILES < <(ls -1 "${DAT_DIR}"/store_sales_*_*.dat 2>/dev/null || true)
TOTAL=${#FILES[@]}
if [[ ${TOTAL} -eq 0 ]]; then
  echo "No store_sales shards found under ${DAT_DIR}"
  exit 1
fi

echo "Found ${TOTAL} store_sales shards under ${DAT_DIR}"
echo "DuckDB: ${DUCKDB_BIN} | DB: ${DB_PATH} | Threads: ${THREADS} | Mem: ${MEM_BYTES} B"
echo

# Helper to run DuckDB with consistent pragmas
run_sql() {
  "${DUCKDB_BIN}" -batch "${DB_PATH}" <<SQL
PRAGMA disable_progress_bar;
SET memory_limit='${MEM_BYTES}B';
SET threads=${THREADS};
SET temp_directory='${TMP_DIR}/';
PRAGMA enable_progress_bar;
$1
SQL
}

# 1) Create target table
run_sql "
DROP TABLE IF EXISTS store_sales_int;
CREATE TABLE store_sales_int (
  ss_sold_date_sk    INTEGER,
  ss_sold_time_sk    INTEGER,
  ss_item_sk         INTEGER,
  ss_customer_sk     INTEGER,
  ss_cdemo_sk        INTEGER,
  ss_hdemo_sk        INTEGER,
  ss_addr_sk         INTEGER,
  ss_store_sk        INTEGER,
  ss_promo_sk        INTEGER,
  ss_quantity        INTEGER,
  ss_wholesale_cost  DECIMAL(12,2)
);
"

# 2) Ingest shards
i=0
for f in "${FILES[@]}"; do
  i=$((i+1))
  pct=$(( 100 * i / TOTAL ))
  echo "[$(printf '%3d' "$i")/${TOTAL}] (${pct}%) Loading: $(basename "$f")"

  run_sql "
BEGIN TRANSACTION;

-- Stream file
CREATE OR REPLACE TEMP VIEW raw_lines AS
  SELECT line
  FROM read_csv('${f}',
                header=false,
                auto_detect=false,
                delim=',',                 -- dummy, single col
                quote='', escape='',
                columns={'line':'VARCHAR'},
                sample_size=-1)
  WHERE line <> '';

-- Extract fields
CREATE OR REPLACE TEMP VIEW cols AS
SELECT
  split_part(line, '|',  1) AS c0,
  split_part(line, '|',  2) AS c1,
  split_part(line, '|',  3) AS c2,
  split_part(line, '|',  4) AS c3,
  split_part(line, '|',  5) AS c4,
  split_part(line, '|',  6) AS c5,
  split_part(line, '|',  7) AS c6,
  split_part(line, '|',  8) AS c7,
  split_part(line, '|',  9) AS c8,
  split_part(line, '|', 10) AS c9,   -- ticket (skip)
  split_part(line, '|', 11) AS c10,
  split_part(line, '|', 12) AS c11
FROM raw_lines;

-- Typed rows
CREATE OR REPLACE TEMP VIEW typed AS
SELECT
  TRY_CAST(c0  AS INTEGER)       AS d,
  TRY_CAST(c1  AS INTEGER)       AS t,
  TRY_CAST(c2  AS INTEGER)       AS item,
  TRY_CAST(c3  AS INTEGER)       AS cust,
  TRY_CAST(c4  AS INTEGER)       AS cdemo,
  TRY_CAST(c5  AS INTEGER)       AS hdemo,
  TRY_CAST(c6  AS INTEGER)       AS addr,
  TRY_CAST(c7  AS INTEGER)       AS store,
  TRY_CAST(c8  AS INTEGER)       AS promo,
  TRY_CAST(c10 AS INTEGER)       AS qty,
  TRY_CAST(c11 AS DECIMAL(12,2)) AS wcost
FROM cols;

-- Valid rows
CREATE OR REPLACE TEMP VIEW valid AS
SELECT *
FROM typed
WHERE
  d    IS NOT NULL AND t    IS NOT NULL AND item IS NOT NULL AND
  cust IS NOT NULL AND cdemo IS NOT NULL AND hdemo IS NOT NULL AND
  addr IS NOT NULL AND store IS NOT NULL AND promo IS NOT NULL AND
  qty  IS NOT NULL AND wcost IS NOT NULL
  AND t BETWEEN 0 AND 86400
  AND d BETWEEN 2300000 AND 2600000
  AND item > 0 AND item < 10000000
  AND qty BETWEEN 1 AND 100
  AND wcost >= 0 AND wcost <= 10000;

-- Counts before insert
CREATE OR REPLACE TEMP VIEW counts AS
SELECT
  (SELECT COUNT(*) FROM cols)   AS raw_total,
  (SELECT COUNT(*) FROM typed)  AS typed_total,
  (SELECT COUNT(*) FROM valid)  AS valid_total;

-- Insert
INSERT INTO store_sales_int
SELECT
  d      AS ss_sold_date_sk,
  t      AS ss_sold_time_sk,
  item   AS ss_item_sk,
  cust   AS ss_customer_sk,
  cdemo  AS ss_cdemo_sk,
  hdemo  AS ss_hdemo_sk,
  addr   AS ss_addr_sk,
  store  AS ss_store_sk,
  promo  AS ss_promo_sk,
  qty    AS ss_quantity,
  wcost  AS ss_wholesale_cost
FROM valid;

-- Show stats for this file
SELECT
  raw_total,
  typed_total,
  valid_total,
  valid_total AS inserted,
  (typed_total - valid_total) AS skipped
FROM counts;

-- Running total
SELECT COUNT(*) AS cumulative_rows FROM store_sales_int;

COMMIT;
"
done

# 3) Write Parquet
echo
echo "Writing Parquet to ${OUT_PARQ} ..."
run_sql "
COPY store_sales_int
TO '${OUT_PARQ}'
(FORMAT parquet, COMPRESSION uncompressed, ROW_GROUP_SIZE 1000000);

SELECT COUNT(*) AS rows,
       MIN(ss_sold_date_sk) AS min_date_sk,
       MAX(ss_sold_date_sk) AS max_date_sk
FROM store_sales_int;
"

echo "✅ Done. Wrote: ${OUT_PARQ}"
