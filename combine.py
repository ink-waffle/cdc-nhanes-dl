#!/usr/bin/env python3
"""Combine all NHANES Parquet files into a single wide Parquet table.

Reads every Parquet file under data/parquet/<cycle>/, strips cycle suffixes
from table names, stacks rows across cycles, then outer-joins everything on
SEQN.

Column naming: uses human-readable labels from the Parquet metadata, prefixed
with the source table name.  e.g. "BMX: Weight (kg)" instead of "BMXWT".
The raw NHANES variable codes are stored in:
  - Arrow field-level metadata (b"nhanes_code", b"nhanes_table")
  - Table-level metadata key b"nhanes_columns" (JSON {readable: {code, table}})

Files without a SEQN column (format/lookup/pooled-sample tables) are skipped.
A CYCLE column (e.g. "1999-2000") is added to every row.

Usage:
    python nhanes-dl/combine.py                      # single wide parquet
    python nhanes-dl/combine.py --per-table           # one parquet per base table
    python nhanes-dl/combine.py -o out.parquet        # custom output path
    python nhanes-dl/combine.py --dump-codes FILE     # print readable->code map
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
import time
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import TypeAlias

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

Labels: TypeAlias = dict[str, str]  # raw_code -> label
CodeMap: TypeAlias = dict[str, dict[str, str]]  # readable_name -> {code, table}
DescMap: TypeAlias = dict[str, str]  # data_file_name -> description

# ── Cycle-aware suffix stripping ─────────────────────────────────────

_CYCLE_SUFFIX: dict[str, str] = {
    "2001-2002": "_B",
    "2003-2004": "_C",
    "2005-2006": "_D",
    "2007-2008": "_E",
    "2009-2010": "_F",
    "2011-2012": "_G",
    "2013-2014": "_H",
    "2015-2016": "_I",
    "2017-2018": "_J",
    "2021-2023": "_L",
}
_P_PREFIX_CYCLES: set[str] = {"2017-2020"}

# Continuous NHANES cycles only (standard 2-year + pre-pandemic + post-pandemic)
_CONTINUOUS_CYCLES: set[str] = {
    "1999-2000",
    "2001-2002",
    "2003-2004",
    "2005-2006",
    "2007-2008",
    "2009-2010",
    "2011-2012",
    "2013-2014",
    "2015-2016",
    "2017-2018",
    "2017-2020",
    "2021-2023",
    "2025-2026",
}


def strip_cycle_suffix(stem: str, cycle: str) -> str:
    """Strip the cycle-specific suffix/prefix to get the base table name."""
    if cycle in _P_PREFIX_CYCLES and stem.startswith("P_"):
        return stem[2:]
    suffix = _CYCLE_SUFFIX.get(cycle)
    if suffix and stem.endswith(suffix):
        return stem[: -len(suffix)]
    return stem


# ── Table descriptions ────────────────────────────────────────────────


def load_table_descriptions(desc_path: Path) -> DescMap:
    """Load {data_file_name: description} from the JSON produced by download.py.

    Resolves cycle-suffixed names to base names so that e.g. both ``BMX_J`` and
    ``BMX`` map to ``"Body Measures"``.  When multiple descriptions exist for the
    same base name, the latest (alphabetically last file name) wins.
    """
    if not desc_path.exists():
        print(
            f"WARNING: {desc_path} not found — run download.py first to "
            "scrape table descriptions.",
            file=sys.stderr,
        )
        return {}

    raw: dict[str, str] = json.loads(desc_path.read_text())

    # Build base_name -> description (sorted so latest cycle wins)
    base_map: DescMap = {}
    for fname in sorted(raw):
        desc = raw[fname]
        # Try stripping every known cycle suffix / P_ prefix
        base = fname
        for cycle, suffix in _CYCLE_SUFFIX.items():
            if fname.endswith(suffix):
                base = fname[: -len(suffix)]
                break
        if fname.startswith("P_"):
            base = fname[2:]
        base_map[base] = desc

    # Also keep originals so callers can look up either form
    base_map.update(raw)
    return base_map


# ── Reading ──────────────────────────────────────────────────────────


def _parse_column_labels(raw: bytes) -> Labels:
    """Parse nhanes_column_labels metadata (JSON or Python repr)."""
    text = raw.decode()
    try:
        result: Labels = json.loads(text)
        return result
    except (json.JSONDecodeError, ValueError):
        pass
    result = ast.literal_eval(text)
    return result


def read_parquet(path: Path, cycle: str) -> tuple[str, str, pa.Table | None, Labels]:
    """Read one Parquet file produced by download.py.

    Returns (base_name, cycle, arrow_table | None, {code: label}).
    """
    stem = path.stem
    base = strip_cycle_suffix(stem, cycle)

    try:
        table = pq.read_table(str(path))
    except Exception as exc:
        print(f"  WARN: cannot read {path.name}: {exc}", file=sys.stderr)
        return base, cycle, None, {}

    if "SEQN" not in table.column_names:
        return base, cycle, None, {}

    labels: Labels = {}
    meta = table.schema.metadata
    if meta and b"nhanes_column_labels" in meta:
        raw_labels = _parse_column_labels(meta[b"nhanes_column_labels"])
        for col, label in raw_labels.items():
            label = label.strip()
            if label:
                labels[col] = label

    seqn_idx = table.column_names.index("SEQN")
    table = table.set_column(seqn_idx, "SEQN", table.column("SEQN").cast(pa.int64()))
    table = table.append_column("CYCLE", pa.array([cycle] * table.num_rows))

    return base, cycle, table, labels


def collect_tables(
    parquet_root: Path,
) -> tuple[dict[str, list[pa.Table]], dict[str, Labels]]:
    """Read all Parquet files grouped by base table name.

    Returns (groups, label_map) where label_map[base][code] = label.
    When the same code has different labels across cycles, the latest wins.
    """
    groups: dict[str, list[pa.Table]] = defaultdict(list)
    label_map: dict[str, Labels] = defaultdict(dict)

    cycle_dirs = sorted(
        d for d in parquet_root.iterdir() if d.is_dir() and d.name in _CONTINUOUS_CYCLES
    )
    pq_files: list[tuple[Path, str]] = []
    for cdir in cycle_dirs:
        cycle = cdir.name
        for f in sorted(cdir.glob("*.parquet")):
            pq_files.append((f, cycle))

    total = len(pq_files)
    print(f"Reading {total} Parquet files across {len(cycle_dirs)} cycles...")

    done = 0
    skipped = 0
    errors = 0

    results_by_cycle: dict[str, list[tuple[str, pa.Table, Labels]]] = defaultdict(list)

    with ProcessPoolExecutor() as pool:
        futures = {
            pool.submit(read_parquet, path, cycle): (path, cycle)
            for path, cycle in pq_files
        }
        for fut in as_completed(futures):
            done += 1
            path, _cycle = futures[fut]
            try:
                base, cycle, table, labels = fut.result()
                if table is None:
                    skipped += 1
                else:
                    results_by_cycle[cycle].append((base, table, labels))
                    if done % 200 == 0:
                        print(f"  [{done}/{total}] read so far...")
            except Exception as exc:
                errors += 1
                print(f"  ERROR {path.name}: {exc}", file=sys.stderr)

    # Apply in sorted cycle order so latest labels win
    for cycle in sorted(results_by_cycle):
        for base, table, labels in results_by_cycle[cycle]:
            groups[base].append(table)
            label_map[base].update(labels)

    print(
        f"Read complete: {done - skipped - errors} loaded, "
        f"{skipped} skipped (no SEQN), {errors} errors."
    )
    return dict(groups), dict(label_map)


# ── Stacking ─────────────────────────────────────────────────────────


def _unify_schema(tables: list[pa.Table]) -> list[pa.Table]:
    """Cast all tables to a unified schema so concat_tables succeeds.

    When the same column has incompatible types across cycles (e.g. string vs
    double), cast every instance to large_string as the safest common type.
    """
    # Collect all field types per column name
    col_types: dict[str, list[pa.DataType]] = defaultdict(list)
    for t in tables:
        for field in t.schema:
            col_types[field.name].append(field.type)

    # Find columns that need coercion
    coerce: dict[str, pa.DataType] = {}
    for name, types in col_types.items():
        unique = set(types)
        if len(unique) <= 1:
            continue
        # If all types are numeric, promote_options handles it.
        # If any type is string-like mixed with non-string, cast to large_string.
        has_string = any(
            pa.types.is_string(t) or pa.types.is_large_string(t) for t in unique
        )
        has_non_string = any(
            not pa.types.is_string(t) and not pa.types.is_large_string(t)
            for t in unique
        )
        if has_string and has_non_string:
            coerce[name] = pa.large_string()

    if not coerce:
        return tables

    out: list[pa.Table] = []
    for t in tables:
        cols_to_cast: dict[str, pa.DataType] = {}
        for field in t.schema:
            target = coerce.get(field.name)
            if target and field.type != target:
                cols_to_cast[field.name] = target
        if cols_to_cast:
            arrays: list[pa.ChunkedArray] = []
            fields: list[pa.Field] = []
            for field in t.schema:
                if field.name in cols_to_cast:
                    arrays.append(t.column(field.name).cast(cols_to_cast[field.name]))
                    fields.append(field.with_type(cols_to_cast[field.name]))
                else:
                    arrays.append(t.column(field.name))
                    fields.append(field)
            t = pa.table(arrays, schema=pa.schema(fields, metadata=t.schema.metadata))
        out.append(t)
    return out


def stack_tables(groups: dict[str, list[pa.Table]]) -> dict[str, pa.Table]:
    """Vertically concatenate tables within each group, aligning schemas."""
    stacked: dict[str, pa.Table] = {}
    for base, tables in sorted(groups.items()):
        tables = _unify_schema(tables)
        stacked[base] = pa.concat_tables(tables, promote_options="default")
    return stacked


# ── Column renaming ──────────────────────────────────────────────────


def _unique_name(candidate: str, seen: set[str]) -> str:
    """Return candidate or candidate with numeric suffix to ensure uniqueness."""
    if candidate not in seen:
        seen.add(candidate)
        return candidate
    orig = candidate
    n = 2
    while candidate in seen:
        candidate = f"{orig} ({n})"
        n += 1
    seen.add(candidate)
    return candidate


def build_rename_map(
    columns: list[str],
    base: str,
    labels: Labels,
    seen: set[str],
    is_spine: bool,
) -> tuple[list[str], CodeMap]:
    """Build a rename mapping for one table's columns.

    Returns (new_names, code_map) where code_map maps readable -> {code, table}.
    """
    new_names: list[str] = []
    code_map: CodeMap = {}

    # Pre-scan for within-table label collisions
    label_counts: dict[str, int] = defaultdict(int)
    for col in columns:
        if col in ("SEQN", "CYCLE"):
            continue
        label = labels.get(col, "")
        if label:
            label_counts[label] += 1

    for col in columns:
        if col in ("SEQN", "CYCLE"):
            new_names.append(col)
            continue

        label = labels.get(col, "")

        if is_spine:
            if label:
                name = _unique_name(f"{col} \u2014 {label}", seen)
            else:
                name = _unique_name(col, seen)
        else:
            if label:
                name = _unique_name(f"{base}.{col} \u2014 {label}", seen)
            else:
                name = _unique_name(f"{base}.{col}", seen)

        new_names.append(name)
        code_map[name] = {"code": col, "table": base}

    return new_names, code_map


def apply_field_metadata(table: pa.Table, code_map: CodeMap) -> pa.Table:
    """Stamp nhanes_code / nhanes_table into each field's metadata."""
    fields: list[pa.Field] = []
    for i in range(table.num_columns):
        field = table.schema.field(i)
        info = code_map.get(field.name)
        if info:
            meta = dict(field.metadata) if field.metadata else {}
            meta[b"nhanes_code"] = info["code"].encode()
            meta[b"nhanes_table"] = info["table"].encode()
            fields.append(field.with_metadata(meta))
        else:
            fields.append(field)

    new_schema = pa.schema(fields, metadata=table.schema.metadata)
    return table.cast(new_schema)


def apply_table_metadata(table: pa.Table, code_map: CodeMap) -> pa.Table:
    """Store the full code map as table-level Parquet metadata."""
    existing = dict(table.schema.metadata) if table.schema.metadata else {}
    existing[b"nhanes_columns"] = json.dumps(code_map).encode()
    return table.replace_schema_metadata(existing)


# ── Joining ──────────────────────────────────────────────────────────


def join_all(stacked: dict[str, pa.Table], label_map: dict[str, Labels]) -> pa.Table:
    """Outer-join all stacked tables on SEQN.

    DEMO is the spine. Columns get human-readable names.
    """
    if "DEMO" not in stacked:
        print("WARNING: DEMO not found, using first table as spine.", file=sys.stderr)
        spine_key = next(iter(stacked))
    else:
        spine_key = "DEMO"

    seen: set[str] = set()
    all_codes: CodeMap = {}

    # Rename spine
    spine = stacked.pop(spine_key)
    new_names, codes = build_rename_map(
        spine.column_names, spine_key, label_map.get(spine_key, {}), seen, is_spine=True
    )
    result = spine.rename_columns(new_names)
    all_codes.update(codes)

    total = len(stacked)
    print(f"Joining {total} tables onto {spine_key} spine ({result.num_rows} rows)...")

    for i, (base, table) in enumerate(sorted(stacked.items()), 1):
        # Drop CYCLE from non-spine tables
        if "CYCLE" in table.column_names:
            table = table.remove_column(table.column_names.index("CYCLE"))

        new_names, codes = build_rename_map(
            table.column_names, base, label_map.get(base, {}), seen, is_spine=False
        )
        table = table.rename_columns(new_names)
        all_codes.update(codes)

        result = result.join(table, keys="SEQN", join_type="full outer")

        if i % 50 == 0:
            print(f"  [{i}/{total}] joined, {result.num_columns} cols...")

    print(f"Final table: {result.num_rows} rows x {result.num_columns} columns.")

    # Apply metadata after all joins (joins strip field metadata)
    result = apply_field_metadata(result, all_codes)
    result = apply_table_metadata(result, all_codes)
    return result


def write_per_table(
    stacked: dict[str, pa.Table],
    label_map: dict[str, Labels],
    out_dir: Path,
    desc_map: DescMap | None = None,
) -> None:
    """Write one Parquet per base table with readable column names."""
    out_dir.mkdir(parents=True, exist_ok=True)
    desc_map = desc_map or {}
    for base, table in sorted(stacked.items()):
        seen: set[str] = set()
        new_names, codes = build_rename_map(
            table.column_names, base, label_map.get(base, {}), seen, is_spine=True
        )
        table = table.rename_columns(new_names)
        table = apply_field_metadata(table, codes)
        table = apply_table_metadata(table, codes)

        # Embed table description in Parquet metadata
        desc = desc_map.get(base, "")
        if desc:
            meta = dict(table.schema.metadata) if table.schema.metadata else {}
            meta[b"nhanes_table_code"] = base.encode()
            meta[b"nhanes_table_description"] = desc.encode()
            table = table.replace_schema_metadata(meta)

        safe_desc = desc.replace("/", "-")
        filename = f"{base} — {safe_desc}.parquet" if safe_desc else f"{base}.parquet"
        dest = out_dir / filename
        pq.write_table(table, str(dest), compression="zstd")
        print(
            f"  {dest.name:50s} {table.num_rows:>8} rows  {table.num_columns:>4} cols"
        )
    print(f"\nWrote {len(stacked)} tables to {out_dir}/")


# ── Reverse lookup helper ────────────────────────────────────────────


def build_code_map_from_file(path: Path) -> CodeMap:
    """Read a combined Parquet and return {readable_name: {code, table}}."""
    schema = pq.read_schema(str(path))
    if schema.metadata and b"nhanes_columns" in schema.metadata:
        raw: CodeMap = json.loads(schema.metadata[b"nhanes_columns"])
        return raw
    # Fallback: read from field metadata
    mapping: CodeMap = {}
    for field in schema:
        if field.metadata and b"nhanes_code" in field.metadata:
            mapping[field.name] = {
                "code": field.metadata[b"nhanes_code"].decode(),
                "table": field.metadata.get(b"nhanes_table", b"").decode(),
            }
    return mapping


# ── CLI ──────────────────────────────────────────────────────────────


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Combine NHANES Parquet files into a single wide table."
    )
    parser.add_argument(
        "-i",
        "--input",
        type=Path,
        default=Path("data/nhanes/parquet"),
        help="Root Parquet directory (default: data/nhanes/parquet)",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("data/nhanes"),
        help="Output directory (default: data/nhanes)",
    )
    parser.add_argument(
        "--per-table",
        action="store_true",
        help="Write one Parquet per base table instead of joining. Stores under output/nhanes_tables",
    )
    parser.add_argument(
        "--dump-codes",
        type=Path,
        default=None,
        help="Read a combined Parquet and dump readable->code map as JSON.",
    )
    parser.add_argument(
        "--descriptions",
        type=Path,
        default=None,
        help="Path to table_descriptions.json (default: <input>/../table_descriptions.json)",
    )
    args = parser.parse_args()

    if args.dump_codes:
        mapping = build_code_map_from_file(args.dump_codes)
        print(json.dumps(mapping, indent=2))
        return

    t0 = time.monotonic()

    groups, label_map = collect_tables(args.input)
    stacked = stack_tables(groups)

    # Load table descriptions
    desc_path: Path = args.descriptions or (args.input.parent / "table_descriptions.json")
    desc_map = load_table_descriptions(desc_path)

    out_dir: Path = args.output
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.per_table:
        write_per_table(stacked, label_map, out_dir / "nhanes_tables", desc_map)
        print(f"Done in {time.monotonic() - t0:.1f}s.")
        return

    result = join_all(stacked, label_map)

    # Embed table descriptions index in combined output metadata
    if desc_map:
        # Only include base tables that are actually in the combined output
        bases_used = {
            info["table"] for info in json.loads(
                result.schema.metadata.get(b"nhanes_columns", b"{}"),
            ).values()
        }
        relevant: DescMap = {b: desc_map[b] for b in sorted(bases_used) if b in desc_map}
        if relevant:
            meta = dict(result.schema.metadata) if result.schema.metadata else {}
            meta[b"nhanes_table_descriptions"] = json.dumps(relevant).encode()
            result = result.replace_schema_metadata(meta)

    out_path = out_dir / "nhanes_combined.parquet"
    print(f"Writing {out_path}...")
    pq.write_table(result, str(out_path), compression="zstd")

    size_mb = out_path.stat().st_size / 1024**2
    print(f"Done in {time.monotonic() - t0:.1f}s. Output: {size_mb:.1f} MB")


if __name__ == "__main__":
    main()
