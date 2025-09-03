#!/usr/bin/env python3
import json
import re
import sys
from pathlib import Path
from typing import Dict, Any, Tuple, List

# ---------- helpers ----------------------------------------------------------

_key_re = re.compile(r'^tpcds_sf\d+_')  # strip this from table names


def strip_sf_prefix(key: str) -> str:
    """remove leading 'tpcds_sf<digits>_' if present"""
    return _key_re.sub('', key, count=1)


def rebase_path(old: str, target_dir: Path) -> str:
    """
    Put the CSV inside *target_dir* while preserving the original file name.
    Example:  '/some/path/a.csv' -> '<target_dir>/a.csv'
    """
    return str(target_dir / Path(old).name)


def rebase_rel_names(meta: Dict[str, Any], target_dir: Path) -> None:
    """fix every attribute['relName'] inside a single table entry"""
    try:
        attrs = meta["type"]["inner"]["attributes"]
    except (KeyError, TypeError):
        return
    for attr in attrs:
        if isinstance(attr, dict) and isinstance(attr.get("relName"), str):
            attr["relName"] = rebase_path(attr["relName"], target_dir)

# ---------- main logic -------------------------------------------------------

def combine_catalogs(input_dir: str, output_file: str = "catalog.json", allow_overwrite: bool = False) -> None:
    root = Path(input_dir).resolve()
    combined: Dict[str, Any] = {}

    # Track provenance for duplicate detection
    # seen[key] = (first_file, first_raw_key)
    seen: Dict[str, Tuple[Path, str]] = {}
    # dupes[key] = list of (conflicting_file, conflicting_raw_key)
    dupes: Dict[str, List[Tuple[Path, str]]] = {}

    for jf in sorted(root.rglob("*.json")):
        if jf.name == output_file:
            continue  # skip the file we are producing

        try:
            data = json.loads(jf.read_text())
        except json.JSONDecodeError as e:
            print(f"[WARN] {jf}: JSON decode error - {e}")
            continue
        if not (isinstance(data, dict) and data):
            print(f"[WARN] {jf}: not a single-object JSON dict - skipped")
            continue

        for raw_key, meta in data.items():
            key = strip_sf_prefix(raw_key)

            # top-level path
            if isinstance(meta, dict) and isinstance(meta.get("path"), str):
                meta["path"] = rebase_path(meta["path"], root)

            # nested relNames
            rebase_rel_names(meta, root)

            if key in seen:
                # record duplicate provenance
                dupes.setdefault(key, []).append((jf, raw_key))
                msg = (
                    f"[DUPLICATE] logical key '{key}' seen again\n"
                    f"  first at: {seen[key][0]} (raw key: '{seen[key][1]}')\n"
                    f"  again at: {jf} (raw key: '{raw_key}')"
                )
                print(msg)
                if allow_overwrite:
                    # still overwrite if user asked; retain combined but keep report
                    combined[key] = meta
                else:
                    # do not mutate combined; keep the first definition for now
                    pass
            else:
                seen[key] = (jf, raw_key)
                combined[key] = meta

    # If duplicates were found and overwriting is not allowed, fail loudly
    if dupes and not allow_overwrite:
        print("\n[ERROR] Duplicate logical keys detected. No output written.")
        print("Summary:")
        for key, conflicts in sorted(dupes.items()):
            first_file, first_raw = seen[key]
            print(f"  - '{key}':")
            print(f"      first: {first_file} (raw: '{first_raw}')")
            for cf_file, cf_raw in conflicts:
                print(f"      also:  {cf_file} (raw: '{cf_raw}')")
        sys.exit(2)

    out_path = root / output_file
    out_path.write_text(json.dumps(combined, indent=2))
    if dupes:
        print(f"[OK] combined catalog written to {out_path} (duplicates existed; last wins = {allow_overwrite})")
    else:
        print(f"[OK] combined catalog written to {out_path} (no duplicates)")

# ---------- CLI --------------------------------------------------------------

if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(
        description="Merge per-table catalog fragments into a single catalog.json, reporting duplicates clearly."
    )
    ap.add_argument(
        "--dir", required=True,
        help="Directory that contains the *.catalog.json files AND the CSVs "
             "(this will also be the base path for every CSV reference)")
    ap.add_argument("--output", default="catalog.json",
                    help="Name of the combined catalog file (default: catalog.json)")
    ap.add_argument("--allow-overwrite", action="store_true",
                    help="If set, keep going and let the last duplicate definition win (still reports all duplicates).")
    args = ap.parse_args()

    try:
        combine_catalogs(args.dir, args.output, allow_overwrite=args.allow_overwrite)
    except SystemExit:
        raise
    except Exception as exc:
        print(f"[FATAL] {exc}", file=sys.stderr)
        sys.exit(1)
