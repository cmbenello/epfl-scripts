# data_conversion/convert_parquet.py

from __future__ import annotations

from pathlib import Path
from typing import List, Dict, Tuple
import duckdb
import json
import numpy as np
import re
from datetime import datetime
import os

CHUNK_ROWS = int(os.environ.get("PROTEUS_CHUNK_ROWS", "250000"))

# ---------------------------
# Type mapping & helpers
# ---------------------------

# Maps (normalized) DuckDB logical type strings -> Proteus types
# We'll normalize DuckDB types to UPPERCASE and collapse spaces.
DUCK_TO_PROTEUS: Dict[str, str] = {
    "BIGINT": "int64",
    "HUGEINT": "int64",          # fallback: cast to int64 with possible truncation
    "UBIGINT": "int64",          # cast
    "LONG": "int64",
    "INT8": "int64",             # alias often used by DuckDB in parquet metadata
    "TINYINT": "int",            # 8-bit -> write as int32
    "SMALLINT": "int",           # 16-bit -> write as int32
    "INTEGER": "int",            # 32-bit
    "INT": "int",
    "UINTEGER": "int",           # cast to int32
    "BOOLEAN": "int",            # Proteus boolean handling via int32
    "DOUBLE": "float",           # write float64
    "FLOAT": "float",            # DuckDB FLOAT is float32; we upcast to float64 for uniformity
    "REAL": "float",
    "TIMESTAMP": "datetime",     # numpy datetime64[us] -> write epoch ms as int64
    "TIMESTAMP_TZ": "datetime",
    "DATE": "date",              # numpy datetime64[us] -> write epoch ms as int64 (date at midnight)
}

_DECIMAL_RE = re.compile(r"^DECIMAL\(\s*\d+\s*,\s*\d+\s*\)$")

CHUNK_ROWS = 100_000_000

def _iter_record_batches(batches_obj):
    """Yield pyarrow.RecordBatch objects from DuckDB's fetch_record_batch result,
    working across versions where it returns either a RecordBatchReader or a list."""
    if batches_obj is None:
        return
    # Newer DuckDB: RecordBatchReader
    read_next = getattr(batches_obj, "read_next_batch", None)
    if callable(read_next):
        while True:
            try:
                rb = read_next()
            except StopIteration:
                break  # end of stream
            if rb is None or rb.num_rows == 0:
                break
            yield rb
        return
    # Older DuckDB: list-like of RecordBatch
    for rb in batches_obj:
        if rb is None or getattr(rb, "num_rows", 0) == 0:
            continue
        yield rb

def normalize_duck_type(t: str) -> str:
    return re.sub(r"\s+", "", t.strip().upper())

def proteus_type_for(duck_type: str) -> str:
    t = normalize_duck_type(duck_type)
    if t in DUCK_TO_PROTEUS:
        return DUCK_TO_PROTEUS[t]
    if _DECIMAL_RE.match(t):
        # Store DECIMAL as float (double) by default
        return "float"
    # Fallback: raise with a clear message
    raise LookupError(f"DuckDB type not supported: {duck_type}")

def _set_ddb(con, name: str, value):
    """Set a DuckDB setting using PRAGMA (newer) or SET (older) syntax."""
    try:
        # works on newer DuckDB
        con.execute(f"PRAGMA {name}='{value}';")
    except duckdb.CatalogException:
        # fallback for older versions
        con.execute(f"SET {name}='{value}';")

def _get_ddb(con, name: str):
    """Read current DuckDB setting value portably."""
    try:
        # newer DuckDB supports PRAGMA <name> to read
        return con.execute(f"PRAGMA {name};").fetchone()[0]
    except duckdb.CatalogException:
        # portable: read from duckdb_settings()
        row = con.execute(
            "SELECT value FROM duckdb_settings() WHERE name = ?;", [name]
        ).fetchone()
        return row[0] if row else None

# ---------------------------
# Converter
# ---------------------------

class ParquetRelationConverter:
    """
    Convert a single relation from a Parquet file into Proteus' expected on-disk format.
    For each requested column, writes a binary file:
        <output_dir>/<schema_name>/<table_name>.csv.<column_name>
    and a catalog JSON:
        <output_dir>/<schema_name>/<table_name>.catalog.json
    """

    def __init__(
        self,
        parquet_root: str | Path,
        schema_name: str,
        table_name: str,
        column_names: List[str],
        output_dir: str | Path = "inputs",
        duckdb_tmp=None,
        duckdb_mem=None,
        duckdb_threads=None,
    ):
        self.parquet_root = Path(parquet_root)
        self.schema_name = str(schema_name)
        self.table_name = str(table_name)
        self.column_names = list(column_names)
        self.output_root = Path(output_dir)
        self.output_schema_dir = self.output_root / self.schema_name
        self.output_schema_dir.mkdir(parents=True, exist_ok=True)

        # resolve parquet path robustly (.parquet or .paquet or .parqu*)
        self.parquet_file = self._resolve_parquet_path(self.table_name)

        # in-memory connection is fastest
        self.con = duckdb.connect(database=":memory:")

        # Precompute the relation path (Proteus expects ".csv" suffix in names)
        self.rel_path_name = str(self.output_schema_dir / f"{self.table_name}.csv")

        if duckdb_tmp:
            Path(duckdb_tmp).mkdir(parents=True, exist_ok=True)
            _set_ddb(self.con, "temp_directory", str(duckdb_tmp))
        if duckdb_mem is not None:
            _set_ddb(self.con, "memory_limit", str(duckdb_mem))  # e.g. '250GB' or '0'
        if duckdb_threads is not None:
            _set_ddb(self.con, "threads", int(duckdb_threads))

        # Print the *effective* values (confirms they took)
        eff_tmp = _get_ddb(self.con, "temp_directory")
        eff_mem = _get_ddb(self.con, "memory_limit")
        eff_thr = _get_ddb(self.con, "threads")
        print(f"[DuckDB] temp_directory={eff_tmp} memory_limit={eff_mem} threads={eff_thr}")

    # --------- public API ---------

    def convert_relation(self, table_name: str | None = None, column_names: List[str] | None = None) -> None:
        if table_name is not None:
            self.table_name = str(table_name)
            self.parquet_file = self._resolve_parquet_path(self.table_name)
            self.rel_path_name = str(self.output_schema_dir / f"{self.table_name}.csv")
        if column_names is not None:
            self.column_names = list(column_names)

        print(
            f"Converting relation {self.table_name} from parquet file in {self.parquet_file} "
            f"with columns {self.column_names}"
        )

        # Build schema map (small)
        schema_rows = self._describe_parquet(self.parquet_file)
        name_to_type: Dict[str, str] = {col: typ for (col, typ) in schema_rows}

        # For store_sales we accept short names from your parquet
        short_map = {
            "ss_sold_date_sk": "d",
            "ss_sold_time_sk": "t",
            "ss_item_sk": "item",
            "ss_customer_sk": "cust",
            "ss_cdemo_sk": "cdemo",
            "ss_hdemo_sk": "hdemo",
            "ss_addr_sk": "addr",
            "ss_store_sk": "store",
            "ss_promo_sk": "promo",
            "ss_quantity": "qty",
        }

        def _select_expr_for(col: str) -> str:
            """Return a SELECT expression that yields the canonical column name 'col'."""
            # If parquet already has the long name, select it as-is (no aliasing).
            if col in name_to_type:
                return f'"{col}"'
            # Otherwise, if a short name exists, select it and alias to the long name.
            short = short_map.get(col)
            if short and short in name_to_type:
                return f'"{short}" AS "{col}"'
            # If neither exists, the caller’s earlier 'missing' check will have raised.
            raise KeyError(f"Column {col} not found (neither long nor short).")

        # Validate requested columns exist (either long or short) in the parquet schema
        missing = []
        for c in self.column_names:
            if c in name_to_type:
                continue
            short = short_map.get(c)
            if not short or short not in name_to_type:
                missing.append(c)
        if missing:
            raise KeyError(f"Columns not found (long or short) in {self.parquet_file}: {missing}")

        # Small COUNT for linehint
        row_count = int(self.con.execute(
            f"SELECT COUNT(*) AS cnt FROM read_parquet('{self.parquet_file}')"
        ).fetchone()[0])

        attrs_meta: List[Dict] = []

        for idx, col in enumerate(self.column_names, start=1):
            # Determine duck type: prefer long name if present, else short
            phys_col = col if col in name_to_type else short_map.get(col, col)
            duck_type = name_to_type[phys_col]
            p_type = proteus_type_for(duck_type)

            col_bin_path = Path(f"{self.rel_path_name}.{col}")
            if col_bin_path.exists():
                col_bin_path.unlink()
            col_bin_path.parent.mkdir(parents=True, exist_ok=True)

            print(f"[{self.table_name}] {idx}/{len(self.column_names)} {col}: {duck_type} -> {p_type}")

            sel = _select_expr_for(col)
            cur = self.con.execute(f"SELECT {sel} FROM read_parquet('{self.parquet_file}')")

            reader = cur.fetch_record_batch(rows_per_batch=CHUNK_ROWS)
            total = 0
            for rb in _iter_record_batches(reader):
                np_chunk = rb.column(0).to_numpy(zero_copy_only=False)

                if p_type == "int64":
                    out = _as_int64(np_chunk)
                elif p_type == "int":
                    out = _as_int32(np_chunk)
                elif p_type == "float":
                    out = _as_float64(np_chunk)
                elif p_type == "datetime":
                    out = _datetime64_to_epoch_ms(np_chunk)
                elif p_type == "date":
                    out = _date_to_epoch_ms(np_chunk)
                else:
                    raise LookupError(f"Unsupported Proteus type {p_type}")

                with open(col_bin_path, "ab") as f:
                    f.write(out.tobytes())

                total += out.shape[0]
                print(f"   -> wrote +{out.shape[0]:,} rows (total {total:,})")
                # Stream this column with aliasing/COALESCE so the client always sees the long name
                attrs_meta.append(self._attribute_meta(self.rel_path_name, p_type, col, idx))

        # Write catalog now that all columns are done
        self._write_catalog(attrs_meta, row_count)

    # --------- internals ---------

    def _resolve_parquet_path(self, table: str) -> Path:
        # Try common suffixes
        candidates = [
            self.parquet_root / f"{table}.parquet",
            self.parquet_root / f"{table}.paquet",
        ]
        for p in candidates:
            if p.exists():
                return p
        # fallback: any parqu*
        for p in sorted(self.parquet_root.glob(f"{table}.parqu*")):
            if p.is_file():
                return p
        raise FileNotFoundError(f"No parquet file for table '{table}' in {self.parquet_root}")

    def _describe_parquet(self, parquet_path: Path) -> List[Tuple[str, str]]:
        # Returns list of (column_name, duckdb_type_string)
        res = self.con.sql(f"DESCRIBE SELECT * FROM read_parquet('{parquet_path}');").fetchall()
        # DuckDB returns rows with schema: name | type | null | key | default | extra
        return [(row[0], str(row[1])) for row in res]

    def _attribute_meta(self, rel_path_name: str, p_type: str, attr_name: str, attr_no: int) -> Dict:
        return {
            "type": {"type": p_type},
            "relName": rel_path_name,
            "attrName": attr_name,
            "attrNo": attr_no,
        }

    def _write_catalog(self, attributes_meta: List[Dict], row_count: int) -> None:
        time_now = datetime.now().strftime("%Y-%m-%d %H:%M")
        catalog = {
            f"{self.schema_name}_{self.table_name}": {
                "_comment": (
                    f"Prepared by ParquetRelationConverter on {time_now} "
                    f"from {self.parquet_file}"
                ),
                "path": self.rel_path_name,
                "type": {
                    "type": "bag",
                    "inner": {"type": "record", "attributes": attributes_meta},
                },
                "plugin": {"type": "block", "linehint": row_count},
            }
        }
        out_path = self.output_schema_dir / f"{self.table_name}.catalog.json"
        with open(out_path, "w") as out:
            json.dump(catalog, out, indent=4)
            out.write("\n")
        print(f"Wrote catalog: {out_path}")

# ---------------------------
# Low-level writers & casts
# ---------------------------

def _write_binary(path: str | Path, arr: np.ndarray) -> None:
    p = Path(path)
    if not p.parent.exists():
        p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "wb") as f:
        f.write(arr.tobytes())

def _as_int64(arr: np.ndarray) -> np.ndarray:
    # Handle booleans & smaller ints; cast NaN -> 0 if present (shouldn't for ints)
    if np.issubdtype(arr.dtype, np.bool_):
        return arr.astype(np.int64, copy=False)
    if np.issubdtype(arr.dtype, np.integer):
        return arr.astype(np.int64, copy=False)
    if np.issubdtype(arr.dtype, np.floating):
        # loss: truncate toward zero
        return np.nan_to_num(arr, nan=0.0).astype(np.int64)
    if np.issubdtype(arr.dtype, np.datetime64):
        # interpret as microseconds since epoch and convert to int64 (us)
        return arr.astype("datetime64[us]").astype(np.int64)
    # try generic cast
    return arr.astype(np.int64)

def _as_int32(arr: np.ndarray) -> np.ndarray:
    if np.issubdtype(arr.dtype, np.bool_):
        return arr.astype(np.int32, copy=False)
    if np.issubdtype(arr.dtype, np.integer):
        return arr.astype(np.int32, copy=False)
    if np.issubdtype(arr.dtype, np.floating):
        return np.nan_to_num(arr, nan=0.0).astype(np.int32)
    if np.issubdtype(arr.dtype, np.datetime64):
        # interpret as microseconds since epoch and convert to int32 (may overflow if > year ~2262)
        return arr.astype("datetime64[us]").astype(np.int64).astype(np.int32)
    return arr.astype(np.int32)

def _as_float64(arr: np.ndarray) -> np.ndarray:
    if np.issubdtype(arr.dtype, np.floating):
        return arr.astype(np.float64, copy=False)
    if np.issubdtype(arr.dtype, np.integer) or np.issubdtype(arr.dtype, np.bool_):
        return arr.astype(np.float64)
    if np.issubdtype(arr.dtype, np.datetime64):
        # represent datetimes as epoch milliseconds in float64 (rarely desired, but consistent)
        ms = _datetime64_to_epoch_ms(arr)
        return ms.astype(np.float64)
    return arr.astype(np.float64)

def _datetime64_to_epoch_ms(arr: np.ndarray) -> np.ndarray:
    """
    Convert numpy datetime64[*] array to epoch milliseconds as int64.
    We standardize on microseconds first, then // 1000.
    """
    if not np.issubdtype(arr.dtype, np.datetime64):
        # Sometimes DuckDB returns strings for timestamps; try to cast via DuckDB
        # Caller should ideally ensure proper dtype by fetching from DuckDB.
        arr = arr.astype("datetime64[us]")
    us = arr.astype("datetime64[us]").astype(np.int64)
    ms = (us // 1000).astype(np.int64)
    return ms

def _date_to_epoch_ms(arr: np.ndarray) -> np.ndarray:
    """
    DuckDB returns DATE as datetime64[us] at midnight. Convert to epoch ms int64.
    """
    if not np.issubdtype(arr.dtype, np.datetime64):
        arr = arr.astype("datetime64[D]")  # day precision
    # Normalize to midnight, convert to ms
    days = arr.astype("datetime64[D]").astype(np.int64)
    # epoch days -> ms
    ms = (days * 86400000).astype(np.int64)
    return ms
