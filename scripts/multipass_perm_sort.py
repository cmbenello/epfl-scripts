#!/usr/bin/env python3
# multipass_perm_sort.py
# Stable multi-pass Parquet sorter with run-wise parallelism.
# Pass 1 is single-threaded. Pass k>=2 parallelizes by runs where the
# previous keys are equal. Outputs are UNCOMPRESSED Parquet.

import argparse
from pathlib import Path
import shutil
from multiprocessing import Pool
import duckdb

# ---------- helpers ----------

def ql(s: str) -> str:
    # SQL string literal
    return "'" + str(s).replace("'", "''") + "'"

def qi(s: str) -> str:
    # SQL identifier
    return '"' + str(s).replace('"', '""') + '"'

def cfg(con, temp_dir: Path, ram_limit: str, threads: int | None):
    con.execute(f"PRAGMA temp_directory={ql(str(temp_dir))};")
    con.execute(f"PRAGMA memory_limit={ql(str(ram_limit))};")
    if threads is not None and threads > 0:
        con.execute(f"PRAGMA threads={int(threads)};")

# ---------- pass 1: single-threaded whole-table stable sort ----------

def pass1_sort(in_path: Path, key_col: str, out_path: Path, temp_dir: Path, ram_limit: str):
    if out_path.exists():
        out_path.unlink()
    con = duckdb.connect(database=":memory:")
    cfg(con, temp_dir, ram_limit, threads=1)
    con.execute(f"""
        COPY (
          WITH t AS (
            SELECT
              row_number() OVER () - 1 AS rowid,
              *
            FROM read_parquet({ql(str(in_path))}, union_by_name=true)
          )
          SELECT t.*
          FROM t
          ORDER BY {qi(key_col)} NULLS LAST, rowid
        )
        TO {ql(str(out_path))}
        (FORMAT 'parquet', COMPRESSION 'UNCOMPRESSED');
    """)
    con.close()

# ---------- compute runs (no PARTITION_BY), then split per-run ----------

def compute_run_partitions(cur_path: Path, prev_cols, parts_dir: Path, temp_dir: Path, ram_limit: str, threads: int):
    """
    Create a single Parquet with run_id, then split it into:
      parts_dir/run_id=<id>/part.parquet
    Return ordered int run_ids.
    """
    if parts_dir.exists():
        shutil.rmtree(parts_dir)
    parts_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(database=":memory:")
    cfg(con, temp_dir, ram_limit, threads=threads)

    # Null-safe change detector using IS DISTINCT FROM
    change_tests = " OR ".join(
        f'{qi(c)} IS DISTINCT FROM LAG({qi(c)}) OVER (ORDER BY pos)'
        for c in prev_cols
    )

    runs_all = parts_dir / "runs_all.parquet"

    # 1) Compute run_id over current order
    con.execute(f"""
        COPY (
          WITH t AS (
            SELECT
              row_number() OVER () - 1 AS pos,
              *
            FROM read_parquet({ql(str(cur_path))}, union_by_name=true)
          ),
          b AS (
            SELECT
              pos,
              CASE
                WHEN pos = 0 THEN 1
                WHEN {change_tests} THEN 1
                ELSE 0
              END AS is_new
            FROM t
          ),
          r AS (
            SELECT
              t.*,
              SUM(is_new) OVER (ORDER BY pos ROWS UNBOUNDED PRECEDING) - 1 AS run_id
            FROM t
            JOIN b USING (pos)
          )
          SELECT * FROM r
        )
        TO {ql(str(runs_all))}
        (FORMAT 'parquet', COMPRESSION 'UNCOMPRESSED');
    """)

    # 2) Ordered run_ids (cast to int)
    run_ids = [int(row[0]) for row in con.execute(
        f"SELECT DISTINCT run_id FROM read_parquet({ql(str(runs_all))}) ORDER BY run_id"
    ).fetchall()]

    # 3) Split into per-run files
    for rid in run_ids:
        subdir = parts_dir / f"run_id={rid}"
        subdir.mkdir(parents=True, exist_ok=True)
        out_part = subdir / "part.parquet"
        if out_part.exists():
            out_part.unlink()
        con.execute(f"""
            COPY (
              SELECT *
              FROM read_parquet({ql(str(runs_all))})
              WHERE run_id = {rid}
            )
            TO {ql(str(out_part))}
            (FORMAT 'parquet', COMPRESSION 'UNCOMPRESSED');
        """)

    # Drop combined file to save space
    try:
        runs_all.unlink()
    except Exception:
        pass

    con.close()
    return run_ids

# ---------- worker: sort one run by next column (stable within run) ----------

def worker_sort_group(args):
    part_dir, run_id, next_col, out_dir, ram_limit, temp_dir = args
    rid = int(run_id)
    src_file = Path(part_dir) / f"run_id={rid}" / "part.parquet"
    out_file = Path(out_dir) / f"group_{rid:08d}.parquet"
    if out_file.exists():
        out_file.unlink()
    con = duckdb.connect(database=":memory:")
    cfg(con, Path(temp_dir), ram_limit, threads=1)
    con.execute(f"""
        COPY (
          WITH t AS (
            SELECT
              row_number() OVER () - 1 AS ord,
              *
            FROM read_parquet({ql(str(src_file))}, union_by_name=true)
          )
          SELECT *
          FROM t
          ORDER BY {qi(next_col)} NULLS LAST, ord
        )
        TO {ql(str(out_file))}
        (FORMAT 'parquet', COMPRESSION 'UNCOMPRESSED');
    """)
    con.close()
    return str(out_file)

# ---------- concatenate chunks in run order (no resort) ----------

def concatenate_in_order(files_in_order, dst_path: Path, temp_dir: Path, ram_limit: str):
    if dst_path.exists():
        dst_path.unlink()
    con = duckdb.connect(database=":memory:")
    cfg(con, temp_dir, ram_limit, threads=1)
    first = True
    for f in files_in_order:
        con.execute(f"""
            COPY (
              SELECT * FROM read_parquet({ql(str(f))}, union_by_name=true)
            )
            TO {ql(str(dst_path))}
            (FORMAT 'parquet', COMPRESSION 'UNCOMPRESSED', APPEND { 'false' if first else 'true' });
        """)
        first = False
    con.close()

# ---------- main pipeline ----------

def main():
    p = argparse.ArgumentParser(description="Run-wise parallel stable multi-pass Parquet sorter")
    p.add_argument("--input", required=True, help="Input Parquet")
    p.add_argument("--columns", nargs="+", required=True, help="Columns in final sort order")
    p.add_argument("--output-dir", required=True, help="Directory for per-pass and final outputs")
    p.add_argument("--final-name", required=True, help="Final output file name")
    p.add_argument("--work-dir", required=True, help="Working directory for run partitions and chunks")
    p.add_argument("--temp-dir", required=True, help="DuckDB spill directory")
    p.add_argument("--ram-limit", default="150GB", help="DuckDB memory_limit per connection, e.g. 150GB")
    p.add_argument("--workers", type=int, default=8, help="Parallel workers for passes k>=2")
    args = p.parse_args()

    inp = Path(args.input).resolve()
    outdir = Path(args.output_dir).resolve(); outdir.mkdir(parents=True, exist_ok=True)
    work = Path(args.work_dir).resolve(); work.mkdir(parents=True, exist_ok=True)
    temp_dir = Path(args.temp_dir).resolve(); temp_dir.mkdir(parents=True, exist_ok=True)
    final_out = outdir / args.final_name

    cols = list(args.columns)
    assert len(cols) >= 1

    # Pass 1: single-threaded stable sort by first column
    cur = outdir / f"{inp.stem}_sorted_by_{cols[0]}.parquet"
    print(f"[pass 1/{len(cols)}] key={cols[0]} (single-threaded)")
    pass1_sort(inp, cols[0], cur, temp_dir, args.ram_limit)
    print(f"  wrote: {cur}")

    # Pass k >= 2
    for k in range(2, len(cols) + 1):
        prev_cols = cols[:k-1]
        keyk = cols[k-1]
        print(f"[pass {k}/{len(cols)}] key={keyk} (parallel by runs of {prev_cols})")

        parts_dir = work / f"runs_k{k}"
        chunks_dir = work / f"chunks_k{k}"
        if chunks_dir.exists():
            shutil.rmtree(chunks_dir)
        chunks_dir.mkdir(parents=True, exist_ok=True)

        # 1) Partition current file into runs by previous keys
        run_ids = compute_run_partitions(cur, prev_cols, parts_dir, temp_dir, args.ram_limit, threads=args.workers)
        print(f"  runs: {len(run_ids)}")

        # 2) Sort each run by keyk in parallel
        tasks = [(str(parts_dir), int(rid), keyk, str(chunks_dir), str(args.ram_limit), str(temp_dir)) for rid in run_ids]
        with Pool(processes=args.workers) as pool:
            _ = pool.map(worker_sort_group, tasks)

        # 3) Concatenate sorted run files in run_id order
        out_i = outdir / f"{inp.stem}_sorted_by_{'_'.join(cols[:k])}.parquet"
        files_in_order = [str(Path(chunks_dir) / f"group_{int(rid):08d}.parquet") for rid in run_ids]
        print(f"  writing: {out_i}")
        concatenate_in_order(files_in_order, out_i, temp_dir, args.ram_limit)

        # Cleanup and advance
        try:
            if cur.exists():
                cur.unlink()
        except Exception:
            pass
        cur = out_i
        try:
            shutil.rmtree(parts_dir)
            shutil.rmtree(chunks_dir)
        except Exception:
            pass

    # Final rename/copy to requested name
    if final_out.exists():
        final_out.unlink()
    con = duckdb.connect(database=":memory:")
    cfg(con, temp_dir, args.ram_limit, threads=1)
    con.execute(f"""
        COPY (SELECT * FROM read_parquet({ql(str(cur))}, union_by_name=true))
        TO {ql(str(final_out))}
        (FORMAT 'parquet', COMPRESSION 'UNCOMPRESSED');
    """)
    con.close()
    if cur != final_out:
        try:
            Path(cur).unlink()
        except Exception:
            pass

    print(f"Final output: {final_out}")

if __name__ == "__main__":
    main()
