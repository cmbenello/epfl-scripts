#!/usr/bin/env bash
set -euo pipefail

DUCKDB=/scratch/benello/bin/duckdb
OUT=/nvme28/benello/tpcds_raw_sf3000
PATTERN="${OUT}/store_sales_int_sf3000-shard*.parquet"
MERGED="${OUT}/store_sales_int_sf3000.parquet"

echo "== Merging ${PATTERN} -> ${MERGED} =="

"$DUCKDB" :memory: <<'SQL'
PRAGMA disable_progress_bar;
SET threads=32;
SET memory_limit='200GB';

-- Merge all shards (glob is handled by DuckDB)
COPY (
  SELECT * FROM read_parquet('/nvme28/benello/tpcds_raw_sf3000/store_sales_int_sf3000-shard*.parquet')
)
TO '/nvme28/benello/tpcds_raw_sf3000/store_sales_int_sf3000.parquet'
(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000, OVERWRITE true);

-- sanity check
SELECT COUNT(*) AS merged_rows
FROM read_parquet('/nvme28/benello/tpcds_raw_sf3000/store_sales_int_sf3000.parquet');
SQL

echo "== Done =="
ls -lh "$MERGED"
