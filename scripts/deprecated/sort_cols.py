#!/usr/bin/env python3
"""
Sort a Parquet store_sales table by one or more columns using DuckDB,
output a single sorted Parquet file and a permutation CSV,
with configurable temp directory to avoid "No space left" errors.
"""

import argparse
import os
import duckdb

def main(input_parquet: str, columns: list, output_dir: str, ram_limit: str):
    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)
    # Create a dedicated temp directory for DuckDB spills
    temp_dir = os.path.join(output_dir, "duckdb_temp")
    os.makedirs(temp_dir, exist_ok=True)

    # Connect to DuckDB and set memory & temp_directory
    con = duckdb.connect()
    con.execute(f"PRAGMA memory_limit='{ram_limit}'")
    con.execute(f"PRAGMA temp_directory='{temp_dir}'")

    # Load data and add original row index
    con.execute(f"""
CREATE OR REPLACE TEMP VIEW base AS
SELECT *, row_number() OVER () - 1 AS orig_idx
FROM read_parquet('{input_parquet}');
""")

    # Build ORDER BY clause and filename suffix from columns list
    order_by = ", ".join(columns)
    suffix = "_".join(columns)

    # Define output filenames
    sorted_parquet = os.path.join(
        output_dir,
        f"store_sales_sorted_by_{suffix}.parquet"
    )
    perm_csv = os.path.join(
        output_dir,
        f"{suffix}_permutation.csv"
    )

    # Export sorted Parquet
    con.execute(f"""
COPY (
    SELECT * EXCLUDE(orig_idx)
    FROM base
    ORDER BY {order_by}
) TO '{sorted_parquet}' (FORMAT PARQUET);
""")

    # Export permutation CSV of original indices
    con.execute(f"""
COPY (
    SELECT orig_idx
    FROM base
    ORDER BY {order_by}
) TO '{perm_csv}' (HEADER true);
""")

    con.close()

    print("Sorting complete.")
    print(f"  Sorted Parquet: {sorted_parquet}")
    print(f"  Permutation CSV: {perm_csv}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Sort a Parquet file by specified columns and output "
            "sorted Parquet + permutation CSV."
        )
    )
    parser.add_argument(
        "--input", required=True,
        help="Path to the input Parquet file."
    )
    parser.add_argument(
        "--columns", nargs="+", required=True,
        help=(
            "Columns to sort by in priority order, "
            "e.g. ss_store_sk ss_quantity."
        )
    )
    parser.add_argument(
        "--output-dir", required=True,
        help=(
            "Directory where outputs and temp directory "
            "will be created."
        )
    )
    parser.add_argument(
        "--ram-limit", default="2GB",
        help="DuckDB RAM limit for sorting, e.g. '4GB'."
    )
    args = parser.parse_args()

    main(
        input_parquet=args.input,
        columns=args.columns,
        output_dir=args.output_dir,
        ram_limit=args.ram_limit
    )
