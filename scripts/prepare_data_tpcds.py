import subprocess
import os
import re
from multiprocessing.pool import ThreadPool
from typing import Dict, List

import argparse
from pathlib import Path
from data_conversion import ParquetRelationConverter


pool = ThreadPool(processes=os.cpu_count())

do_execute = True
do_clean = True


def run(cmd: str, force_run: bool = False) -> bytes:
    if do_execute or force_run:
        process = subprocess.run(["bash", "-c", cmd], capture_output=True)
        if process.returncode != 0:
            print(
                f"cmd {cmd} failed with stdout: {process.stdout.decode('ascii')}, stderr: {process.stderr.decode('ascii')}")
        return process.stdout
    else:
        return b''

def clean_up(file: str) -> None:
    if do_clean:
        print("rm " + file + " # Deleting file: " + file)
        os.remove(file)
    else:
        print("# TODO: delete file: " + file)


def raw_filename(relName: str) -> str:
    return "raw/" + relName + ".tbl"


def prepare_attr(relName: str, attrName: str, attrIndex: int, type: str, relPathName, delim="'|'"):
    raw_file = raw_filename(relName)
    # extract column
    argNo = attrIndex + 1
    run(r"""# prepare """ + relName + "." + attrName)
    # if (attrName in ["lo_orderkey", "lo_linenumber", "lo_custkey", "lo_partkey", "lo_suppkey", "lo_orderdate"]): return;
    columnFileTxt = attrName + ".csv"
    columnFileBin = relName + ".csv." + attrName
    # convert to binary based on type
    pelago_type = type
    constraints: List[Dict] = []
    if type == "int" or type == "boolean":  # FIXME: do we handle bools as ints ? should we do something better?
        # for ints, just parse it
        parse_cmd = "cut -d " + delim + " -f" + str(
            argNo) + " " + raw_file + " | " + r"""perl -pe '$_=pack"l",$_' > """ + columnFileBin
        run(parse_cmd)
        pelago_type = "int"  # FIXME: booleans should NOT be considered ints
    elif type == "int64":  # FIXME: do we handle bools as ints ? should we do something better?
        parse_cmd = "cut -d " + delim + " -f" + str(
            argNo) + " " + raw_file + " | " + r"""perl -pe '$_=pack"q",$_' > """ + columnFileBin
        run(parse_cmd)
        pelago_type = "int64"  # FIXME: booleans should NOT be considered ints
    elif type == "string":
        columnFileDict = columnFileBin + ".dict"
        build_dict_cmd = "cut -d " + delim + " -f" + str(
            argNo) + " " + raw_file + " | tee " + columnFileTxt + r""" | sort -S1G --parallel=24 -u | awk '{printf("%s:%d\n", $0, NR-1)}' | tee """ + columnFileDict + r""" | wc -l"""
        # force run to get metadata even when doing a --dry-run
        line_cnt: bytes = run(build_dict_cmd, True)
        first: bytes = run(r"""head -n 1 """ + columnFileDict, True)
        last: bytes = run(r"""tail -n 1 """ + columnFileDict, True)
        constraints.append({
            "column": attrName,
            # Use rsplit as we only know that the last ':' is our delimeter
            "min": first.rsplit(b":", 1)[0].decode('ascii'),
            "max": last.rsplit(b":", 1)[0].decode('ascii'),
            "type": "range"
        })
        constraints.append({
            "columns": [attrName],
            "values": int(line_cnt),
            "type": "distinct_cnt"
        })
        parse_cmd = r"""awk -F: 'FNR==NR {dict[$1]=$2; next} {$1=($1 in dict) ? dict[$1] : $1}1' """ + columnFileDict + r""" """ + columnFileTxt + r""" | perl -pe '$_=pack"l",$_' > """ + columnFileBin
        run(parse_cmd)
        clean_up(columnFileTxt)
        pelago_type = "dstring"
    elif type == "date":
        parse_cmd = "cut -d " + delim + " -f" + str(
            argNo) + " " + raw_file + " | " + r"""perl -MTime::Piece -pE '$_=pack("q",Time::Piece->strptime($_, "%Y-%m-%d\n")->epoch * 1000)' > """ + columnFileBin
        run(parse_cmd)
    elif type == "datetime":
        parse_cmd = "cut -d " + delim + " -f" + str(
            argNo) + " " + raw_file + " | " + r"""perl -MTime::Piece -pE '$_=pack("q",(eval{Time::Piece->strptime($_, "%Y-%m-%d %H:%M:%S\n")->epoch} or do { 0 } ) * 1000)' > """ + columnFileBin
        run(parse_cmd)
    elif type == "float":
        parse_cmd = "cut -d " + delim + " -f" + str(
            argNo) + " " + raw_file + " | " + r"""perl -pe '$_=pack"d",$_' > """ + columnFileBin
        run(parse_cmd)
    else:
        assert (False)  # Unknown type!
    return ({
                "type": {
                    "type": pelago_type
                },
                "relName": relPathName,
                "attrName": attrName,
                "attrNo": argNo
            }, constraints)


def build_relname(schemaName: str, relName: str) -> str:
    return schemaName + "_" + relName


def create_constraint(attrName: str, constraints_string: str, get_relname) -> List[Dict]:
    contraints_dicts: List[Dict] = []
    s = " " + ' '.join(constraints_string.split()).lower() + " "  # get rid of extra whitespaces
    if " primary key " in s:
        contraints_dicts.append({
            "type": "primary_key",
            "columns": [attrName]
        })
    if " unique " in s:
        contraints_dicts.append({
            "type": "unique",
            "columns": [attrName]
        })
    if " foreign key references " in s:
        assert (s.count(" foreign key references ") == 1)
        m = re.match(r""".*foreign key references\s+(\w+)\s*\(\s*(\w+)\s*\).*""", s)
        if not m:
            print(s)
        assert (m)
        contraints_dicts.append({
            "type": "foreign_key",
            "referencedTable": get_relname(m.group(1)),
            "references": [{
                "referee": attrName,
                "referred": m.group(2)
            }]
        })
    return contraints_dicts


def prepare_constraints_and_attribute(ind, column: List[str], relName: str, relPathName: str, schemaName: str,
                                      delim="'|'"):
    (att, con) = prepare_attr(relName, column[0], ind, column[1], relPathName, delim)
    if len(column) > 2 and len(column[2]) > 0:
        con.extend(create_constraint(column[0], column[2], lambda x: build_relname(schemaName, x)))
    return (att, con)


def count_lines(relName: str) -> int:
    with open(raw_filename(relName)) as f:
        return sum(1 for _ in f)


def prepare_rel(relName: str, namespace: Dict[str, str], relFolder: str, schemaName: str, delim="'|'"):
    schema: str = namespace[relName]
    columns: List[List[str]] = [attr.split(None, 2) for attr in schema.split(",")]
    relPathName = relFolder + "/" + schemaName + "/" + relName + ".csv"
    linehint = pool.apply_async(count_lines, (relName,));

    results = []
    attrs = []
    constraints = []
    for (ind, column) in enumerate(columns):
        results.append(
            pool.apply_async(prepare_constraints_and_attribute, (ind, column, relName, relPathName, schemaName, delim)))

    for r in results:
        tmp = r.get()
        attrs.append(tmp[0])
        constraints.extend(tmp[1])
    print(f"Completed preparation of {relName}")
    return {
        build_relname(schemaName, relName): {
            "path": relPathName,
            "type": {
                "type": "bag",
                "inner": {
                    "type": "record",
                    "attributes": attrs
                }
            },
            "plugin": {
                "type": "block",
                "linehint": linehint.get()
            },
            "constraints": constraints
        }
    }


# parser = argparse.ArgumentParser(description=
# """Convert flat text files to columnar binary files.

# This utility assumes that the *.tbl files are contained in a `raw/` folder.
# To use this tool, navigate to the parent folder containing the `raw/` folder,
# and execute:
# `python3 """ + __file__ + """ --schema-name ssbm1000 --ddl ssb`
# """)
# parser.add_argument('--rel-folder', default="inputs")
# parser.add_argument('--schema-name', required=True)
# parser.add_argument('--ddl', choices=ddl.keys(), required=True)
# parser.add_argument('--dry-run', action='store_true')

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="TPC-DS parquet → Proteus binary converter (with DuckDB spill).")
    parser.add_argument("--input-dir", type=Path, required=True, help="Directory with parquet files")
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory")
    parser.add_argument("--sf", type=int, required=True, help="Scale factor (used in schema name)")

    # Spill / performance controls
    parser.add_argument("--duckdb-tmp", type=Path, default=Path("/nvme4/benello/duck_tmp"),
                        help="DuckDB temp_directory for spilling")
    parser.add_argument("--duckdb-mem", type=str, default="200GB",
                        help="DuckDB memory_limit (e.g., 32GB, 200GB, 0 = unlimited)")
    parser.add_argument("--duckdb-threads", type=int, default=os.cpu_count(),
                        help="DuckDB threads to use")

    args = parser.parse_args()

    schema_name = f"tpcds_sf{args.sf}"
    parquet_root = args.input_dir

    if not args.input_dir.is_dir():
        raise FileNotFoundError(f"Input directory does not exist: {args.input_dir}")

    args.output_dir.mkdir(parents=True, exist_ok=True)
    args.duckdb_tmp.mkdir(parents=True, exist_ok=True)

    # Optional: set env vars (DuckDB mostly obeys PRAGMAs we’ll set in the converter)
    os.environ["DUCKDB_TMPDIR"] = str(args.duckdb_tmp)

    tables_columns_to_convert = {
       "store_sales" : ["ss_sold_date_sk", "ss_sold_time_sk", "ss_item_sk", "ss_customer_sk", "ss_cdemo_sk", "ss_hdemo_sk", "ss_addr_sk", "ss_store_sk", "ss_promo_sk", "ss_quantity"],
       # "date_dim": ["d_date_sk"],
       # "time_dim": ["t_time_sk"],
       # "item": ["i_item_sk"],
       # "customer": ["c_customer_sk"],
       # "customer_demographics": ["cd_demo_sk"],
       # "household_demographics": ["hd_demo_sk"],
       # "customer_address": ["ca_address_sk"],
       # "store": ["s_store_sk"],
       # "promotion": ["p_promo_sk"],
    }

    parquet_file_path = args.input_dir

    for table, columns in tables_columns_to_convert.items():
        print("hi", table, columns)
        converter = ParquetRelationConverter(parquet_root, schema_name, table, columns, args.output_dir)

        """
        For now skipping this column because it is not used in queries and to add it we need to extend the convertor to
        handle string types. String types are slightly non-trivial, because we are using DuckDB which treats all strings as
        varchars, even if they are known fixed length like "store_and_fwd_flag"
        """

        converter.convert_relation(table, columns)
