#!/usr/bin/env python3
# External Parquet sorter with a hard memory ceiling and spill-to-disk runs.

import os, uuid, heapq, resource
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds

# =====================
# HARD MEMORY CEILING
# =====================
HARD_CAP_GIB   = 150                              # <- your hard process limit
HARD_CAP_BYTES = HARD_CAP_GIB * 1024**3
# Cap total virtual address space (heap + Arrow buffers + JIT etc.)
resource.setrlimit(resource.RLIMIT_AS, (HARD_CAP_BYTES, HARD_CAP_BYTES))

# =========
# CONFIG
# =========
SRC        = "/nvme17/benello/tpcds_raw/tpcds_sf100/store_sales.parquet"
DST        = "/nvme17/benello/tpcds_raw/tpcds_sf100/store_sales_sorted.parquet"
TEMP_DIR   = "/nvme17/benello/extsort_tmp"
os.makedirs(TEMP_DIR, exist_ok=True)

# Per-run in-memory budget (stay well under the hard cap to allow sort workspace)
BYTES_BUDGET      = 110 * 1024**3   # ~110 GiB per run
SCAN_BATCH_ROWS   = 64_000          # incoming scanner batch size (lower reduces spikes)
FALLBACK_ROWS_CAP = 2_000_000       # secondary guard if batch.nbytes is missing

# Output Parquet layout
ROW_GROUP_TARGET_BYTES = 256 * 1024 * 1024  # ~256 MiB target per row group

# Sort key (lexicographic ascending)
ORDER_COLS = [
    "ss_store_sk", "ss_quantity", "ss_promo_sk", "ss_sold_date_sk", "ss_hdemo_sk", "ss_sold_time_sk", "ss_item_sk", "ss_addr_sk", "ss_customer_sk", "ss_cdemo_sk"
        ]

# =========
# Helpers
# =========
PAGE_SIZE = os.sysconf("SC_PAGE_SIZE")

def rss_bytes() -> int:
    """Resident set size (bytes)."""
    with open("/proc/self/statm", "r") as f:
        parts = f.readline().split()
    rss_pages = int(parts[1])
    return rss_pages * PAGE_SIZE

def estimate_row_group_rows(schema: pa.schema, bytes_target: int = ROW_GROUP_TARGET_BYTES) -> int:
    """
    Crude rows-per-rowgroup estimate. For mixed int columns this is reasonable.
    Adjust the divisor (bytes/row) if your schema differs materially.
    """
    approx_bytes_per_row = 64  # heuristic for these integer-heavy rows
    return max(100_000, bytes_target // approx_bytes_per_row)

def to_sort_key(table: pa.Table) -> pa.Table:
    sort_keys = [(c, "ascending") for c in ORDER_COLS]
    return table.sort_by(sort_keys)

def write_run(table: pa.Table, path: str) -> None:
    pq.write_table(
        table,
        path,
        row_group_size=estimate_row_group_rows(table.schema),
        compression="zstd"
    )

# ==================
# Run Generation
# ==================
def run_generation() -> list[str]:
    """
    Scan the source Parquet in bounded batches, accumulate into a run until
    BYTES_BUDGET (or row-cap) is reached, sort that run, and spill to TEMP_DIR.
    """
    dataset = ds.dataset(SRC, format="parquet")
    # NOTE: older pyarrow uses dataset.scanner(...), not dataset.scan(...)
    scanner = dataset.scanner(columns=None, batch_size=SCAN_BATCH_ROWS)

    cur_batches: list[pa.RecordBatch] = []
    cur_rows = 0
    cur_bytes = 0
    run_paths: list[str] = []

    def flush_run() -> str | None:
        nonlocal cur_batches, cur_rows, cur_bytes
        if not cur_batches:
            return None
        tbl = pa.Table.from_batches(cur_batches)
        sorted_tbl = to_sort_key(tbl)  # may transiently allocate; keep BYTES_BUDGET conservative
        run_path = os.path.join(TEMP_DIR, f"run-{uuid.uuid4().hex}.parquet")
        write_run(sorted_tbl, run_path)
        cur_batches, cur_rows, cur_bytes = [], 0, 0
        return run_path

    for batch in scanner.to_batches():
        cur_batches.append(batch)
        cur_rows += batch.num_rows
        cur_bytes += getattr(batch, "nbytes", getattr(batch, "total_buffer_size", 0))

        # Flush if we hit our per-run budget or, if nbytes missing, a large rows count
        if (cur_bytes >= BYTES_BUDGET) or (cur_bytes == 0 and cur_rows >= FALLBACK_ROWS_CAP):
            p = flush_run()
            if p:
                run_paths.append(p)
            continue

        # Extra safety: if RSS is already > ~90% of the hard cap, flush immediately
        if rss_bytes() > int(0.90 * HARD_CAP_BYTES):
            p = flush_run()
            if p:
                run_paths.append(p)

    if cur_rows > 0:
        p = flush_run()
        if p:
            run_paths.append(p)

    return run_paths

# ==================
# K-way Merge
# ==================
class RunReader:
    """
    Minimal streaming reader over a single sorted run parquet.
    Holds at most one RecordBatch in memory at a time.
    """
    def __init__(self, path: str):
        self.path = path
        self.pf = pq.ParquetFile(path)
        self.rg_idx = 0
        self.batch: pa.RecordBatch | None = None
        self.row_idx = 0
        self._order_idx: list[int] = []
        self._load_next_batch()

    def _load_next_batch(self) -> None:
        # Read next row group as one batch (row groups were written ~256 MiB).
        while self.rg_idx < self.pf.num_row_groups:
            tbl = self.pf.read_row_group(self.rg_idx, columns=None)
            self.rg_idx += 1
            if tbl.num_rows > 0:
                batches = tbl.to_batches()
                if not batches:
                    continue
                self.batch = batches[0]
                self.row_idx = 0
                sch = self.batch.schema
                self._order_idx = [sch.get_field_index(c) for c in ORDER_COLS]
                return
        self.batch = None

    def has_row(self) -> bool:
        return self.batch is not None and self.row_idx < self.batch.num_rows

    def _key_tuple_at(self, i: int) -> tuple:
        key_vals = []
        for idx in self._order_idx:
            col = self.batch.column(idx)  # type: ignore[union-attr]
            key_vals.append(col[i].as_py())
        return tuple(key_vals)

    def peek_key_and_row(self):
        return self._key_tuple_at(self.row_idx), self.row_idx

    def pop_row(self) -> pa.RecordBatch:
        r = self.row_idx
        self.row_idx += 1
        if self.row_idx >= self.batch.num_rows:  # type: ignore[union-attr]
            self._load_next_batch()
        return self.batch.slice(r, 1)  # type: ignore[union-attr]

def kway_merge(run_paths: list[str]) -> None:
    """
    Merge sorted runs by ORDER_COLS into a single Parquet file at DST.
    Uses an in-memory buffer to build large row groups before writing.
    """
    if not run_paths:
        # Nothing to merge; produce empty file with schema from source.
        pf = pq.ParquetFile(SRC)
        with pq.ParquetWriter(DST, pf.schema_arrow) as w:
            pass
        return

    writer: pq.ParquetWriter | None = None
    try:
        readers = [RunReader(p) for p in run_paths]
        heap: list[tuple[tuple, int, pa.RecordBatch]] = []

        for i, rr in enumerate(readers):
            if rr.has_row():
                key, _ = rr.peek_key_and_row()
                heapq.heappush(heap, (key, i, rr.pop_row()))

        # Decide a row-group rollover cadence for the writer
        target_rows_per_rg = None
        for rr in readers:
            if rr.batch is not None:
                target_rows_per_rg = estimate_row_group_rows(rr.batch.schema)
                break
        if target_rows_per_rg is None:
            target_rows_per_rg = 500_000

        # Buffer rows to write large row groups
        buffer_batches: list[pa.RecordBatch] = []
        buffered_rows = 0

        while heap:
            key, rid, row_batch = heapq.heappop(heap)

            buffer_batches.append(row_batch)
            buffered_rows += row_batch.num_rows

            rr = readers[rid]
            if rr.has_row():
                nkey, _ = rr.peek_key_and_row()
                heapq.heappush(heap, (nkey, rid, rr.pop_row()))

            # When buffer reaches target, flush as one table (one big row group)
            if buffered_rows >= target_rows_per_rg:
                table_to_write = pa.Table.from_batches(buffer_batches)
                if writer is None:
                    writer = pq.ParquetWriter(DST, table_to_write.schema, compression="zstd")
                writer.write_table(table_to_write)
                buffer_batches.clear()
                buffered_rows = 0

        # Flush any remainder
        if buffer_batches:
            table_to_write = pa.Table.from_batches(buffer_batches)
            if writer is None:
                writer = pq.ParquetWriter(DST, table_to_write.schema, compression="zstd")
            writer.write_table(table_to_write)

    finally:
        if writer is not None:
            writer.close()

# =========
# Main
# =========
def main():
    runs = run_generation()
    if len(runs) == 0:
        # no data; create empty file
        pf = pq.ParquetFile(SRC)
        with pq.ParquetWriter(DST, pf.schema_arrow) as w:
            pass
    elif len(runs) == 1:
        # Single fully-sorted run: move as final output
        os.replace(runs[0], DST)
    else:
        kway_merge(runs)
        # Cleanup
        for p in runs:
            try:
                os.remove(p)
            except FileNotFoundError:
                pass

if __name__ == "__main__":
    main()
