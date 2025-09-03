#!/usr/bin/env bash
set -euo pipefail

# =========================
# Config / Tools / Output
# =========================
TOOLSDIR=/scratch/benello/bin/tpcds-kit/tools
DSDGEN="$TOOLSDIR/dsdgen"
IDX="$TOOLSDIR/tpcds.idx"
export DSS_CONFIG="$TOOLSDIR"

DUCKDB=/scratch/benello/bin/duckdb
OUT=/nvme28/benello/tpcds_raw_sf3000
mkdir -p "$OUT"

# ==========================================================
# Staging (choose biggest free NVMes; avoid /nvme28)
# We stage full-width .dat here, then export INT key only.
# ==========================================================
declare -A STAGE=(
  [customer]=/nvme26/benello/dim_customer              # biggest free space
  [customer_address]=/nvme4/benello/dim_caddr
  [item]=/nvme25/benello/dim_item
  [store]=/nvme7/benello/dim_store
  [promotion]=/nvme3/benello/dim_promo
  [customer_demographics]=/nvme19/benello/dim_cdemo
  [household_demographics]=/nvme27/benello/dim_hdemo
  [date_dim]=/nvme9/benello/dim_date
  [time_dim]=/nvme8/benello/dim_time
)

# =========================
# Temp dirs for DuckDB ops
# =========================
TMP_BIG=/nvme6/benello/tmp_dims_big     # for the large 'customer' export
TMP1=/nvme6/benello/tmp_dims_1
TMP2=/nvme30/benello/tmp_dims_2
TMP3=/nvme9/benello/tmp_dims_3
TMP4=/nvme8/benello/tmp_dims_4
mkdir -p "$TMP_BIG" "$TMP1" "$TMP2" "$TMP3" "$TMP4"

# =========================
# Helpers
# =========================

# gen_one_dat <table> <stage_dir> <logfile>
gen_one_dat () {
  local tbl="$1"; local stage="$2"; local log="$3"
  mkdir -p "$stage"
  echo "== dsdgen ${tbl} -> ${stage}/${tbl}.dat =="
  ( cd "$TOOLSDIR"
    # -FORCE Y ensures overwrite; -DELIMITER '|' for consistency
    "$DSDGEN" -SCALE 3000 -TABLE "$tbl" -DIR "$stage" \
      -DELIMITER '|' -DISTRIBUTIONS "$IDX" -FORCE Y \
      > "$log" 2>&1
  )
}

# export_key_only <table> <stage_dir> <key_name> <tmpdir> <threads> <mem_bytes>
#   Reads only column0 as VARCHAR, casts to INTEGER, writes parquet to OUT/<table>_sk.parquet
export_key_only () {
  local tbl="$1"; local stage="$2"; local key="$3"; local tmp="$4"; local th="$5"; local mem="$6"
  local dat="${stage}/${tbl}.dat"
  local outp="${OUT}/${tbl}_sk.parquet"
  local log="${tbl}_export.log"

  echo "== Export ${tbl} (${key} INT) -> ${outp} =="
  "$DUCKDB" :memory: > "$log" 2>&1 <<SQL
PRAGMA enable_progress_bar;
SET threads=${th};
SET memory_limit='${mem}B';
PRAGMA temp_directory='${tmp}';

COPY (
  SELECT TRY_CAST(column0 AS INTEGER) AS ${key}
  FROM read_csv('${dat}',
                delim='|', header=false,
                auto_detect=false, strict_mode=false, null_padding=true,
                sample_size=-1,
                columns={'column0':'VARCHAR'},
                encoding='latin-1')
)
TO '${outp}'
(FORMAT parquet, COMPRESSION uncompressed, ROW_GROUP_SIZE 1000000, OVERWRITE true);
SQL

  # free staging space once exported
  rm -f "${dat}"
}

# =========================
# Run: biggest first
# =========================

# 1) CUSTOMER (heaviest; use most RAM/threads)
gen_one_dat customer "${STAGE[customer]}" dsdgen_customer.log
export_key_only customer "${STAGE[customer]}" c_customer_sk "$TMP_BIG" 24 200000000000  # ~200 GB

# 2) ITEM (moderate)
gen_one_dat item "${STAGE[item]}" dsdgen_item.log
export_key_only item "${STAGE[item]}" i_item_sk "$TMP1" 16 60000000000               # ~60 GB

# 3) CUSTOMER_ADDRESS
gen_one_dat customer_address "${STAGE[customer_address]}" dsdgen_customer_address.log
export_key_only customer_address "${STAGE[customer_address]}" ca_address_sk "$TMP2" 12 60000000000

# 4) STORE
gen_one_dat store "${STAGE[store]}" dsdgen_store.log
export_key_only store "${STAGE[store]}" s_store_sk "$TMP3" 8 40000000000

# 5) PROMOTION
gen_one_dat promotion "${STAGE[promotion]}" dsdgen_promotion.log
export_key_only promotion "${STAGE[promotion]}" p_promo_sk "$TMP4" 8 40000000000

# 6) CUSTOMER_DEMOGRAPHICS
gen_one_dat customer_demographics "${STAGE[customer_demographics]}" dsdgen_cdemo.log
export_key_only customer_demographics "${STAGE[customer_demographics]}" cd_demo_sk "$TMP1" 8 30000000000

# 7) HOUSEHOLD_DEMOGRAPHICS
gen_one_dat household_demographics "${STAGE[household_demographics]}" dsdgen_hdemo.log
export_key_only household_demographics "${STAGE[household_demographics]}" hd_demo_sk "$TMP2" 8 30000000000

# 8) DATE_DIM (small)
gen_one_dat date_dim "${STAGE[date_dim]}" dsdgen_date_dim.log
export_key_only date_dim "${STAGE[date_dim]}" d_date_sk "$TMP3" 4 20000000000

# 9) TIME_DIM (small)
gen_one_dat time_dim "${STAGE[time_dim]}" dsdgen_time_dim.log
export_key_only time_dim "${STAGE[time_dim]}" t_time_sk "$TMP4" 4 20000000000

echo "== Dimension key Parquet files on ${OUT} =="
ls -lh "${OUT}/"{customer_sk,customer_address_sk,item_sk,store_sk,promotion_sk,customer_demographics_sk,household_demographics_sk,date_dim_sk,time_dim_sk}.parquet

echo "== Quick rowcounts =="
"$DUCKDB" :memory: -cmd "
  PRAGMA disable_progress_bar;
  SELECT 'customer_sk', COUNT(*) FROM read_parquet('${OUT}/customer_sk.parquet');
  SELECT 'item_sk', COUNT(*) FROM read_parquet('${OUT}/item_sk.parquet');
  SELECT 'customer_address_sk', COUNT(*) FROM read_parquet('${OUT}/customer_address_sk.parquet');
  SELECT 'store_sk', COUNT(*) FROM read_parquet('${OUT}/store_sk.parquet');
  SELECT 'promotion_sk', COUNT(*) FROM read_parquet('${OUT}/promotion_sk.parquet');
  SELECT 'customer_demographics_sk', COUNT(*) FROM read_parquet('${OUT}/customer_demographics_sk.parquet');
  SELECT 'household_demographics_sk', COUNT(*) FROM read_parquet('${OUT}/household_demographics_sk.parquet');
  SELECT 'date_dim_sk', COUNT(*) FROM read_parquet('${OUT}/date_dim_sk.parquet');
  SELECT 'time_dim_sk', COUNT(*) FROM read_parquet('${OUT}/time_dim_sk.parquet');
"
