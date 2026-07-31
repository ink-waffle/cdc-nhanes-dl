"""Stack per-cycle Parquet files into one Parquet per base table.

NHANES ships each table once per two-year cycle under a suffixed name (``BMX_J``,
``BMX_I``, …). This step strips the suffix, concatenates the rows, adds a
``CYCLE`` column so provenance survives, and renames columns from raw variable
codes to ``CODE — Label`` using the labels captured during conversion.

The raw code stays recoverable from three places in the output Parquet:
field-level metadata (``nhanes_code``, ``nhanes_table``), the table-level
``nhanes_columns`` JSON map, and the leading token of the column name itself.
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path
from typing import TypeAlias

import pyarrow as pa
import pyarrow.parquet as pq

from .cycles import CONTINUOUS_CYCLES, strip_any_suffix, strip_cycle_suffix
from .download import DEFAULT_OUTPUT

Labels: TypeAlias = dict[str, str]  # raw code -> label
CodeMap: TypeAlias = dict[str, dict[str, str]]  # readable name -> {code, table}
DescMap: TypeAlias = dict[str, str]  # data file name -> description


def load_table_descriptions(desc_path: Path) -> DescMap:
    """Load table descriptions keyed by both suffixed and base name.

    Descriptions are scraped per data file (``BMX_J``), but tables are written
    per base name (``BMX``), so both forms are indexed. Sorting means the
    alphabetically last file — in practice the latest cycle — wins.
    """
    if not desc_path.exists():
        print(f"WARNING: {desc_path} not found — run the metadata step first.", file=sys.stderr)
        return {}

    raw: DescMap = json.loads(desc_path.read_text())
    base_map: DescMap = {strip_any_suffix(fname): raw[fname] for fname in sorted(raw)}
    base_map.update(raw)
    return base_map


# ── Reading ──────────────────────────────────────────────────────────


def _parse_column_labels(raw: bytes) -> Labels:
    """Parse the label metadata, tolerating Python-repr dicts written by older versions."""
    text = raw.decode()
    try:
        parsed: Labels = json.loads(text)
        return parsed
    except (json.JSONDecodeError, ValueError):
        parsed = ast.literal_eval(text)
        return parsed


def read_parquet(path: Path, cycle: str) -> tuple[str, str, pa.Table | None, Labels]:
    """Load one converted file, tagged with its cycle. Returns a None table when unusable."""
    base = strip_cycle_suffix(path.stem, cycle)

    try:
        table = pq.read_table(str(path))
    except Exception as exc:
        print(f"  WARN: cannot read {path.name}: {exc}", file=sys.stderr)
        return base, cycle, None, {}

    # No SEQN means the file is a format/lookup/pooled-sample table with no
    # respondent to join on, so it cannot be stacked with the rest.
    if "SEQN" not in table.column_names:
        return base, cycle, None, {}

    labels: Labels = {}
    meta = table.schema.metadata
    if meta and b"nhanes_column_labels" in meta:
        for col, label in _parse_column_labels(meta[b"nhanes_column_labels"]).items():
            if label.strip():
                labels[col] = label.strip()

    # SEQN arrives as float64 from SAS; int64 makes it usable as a join key.
    seqn_idx = table.column_names.index("SEQN")
    table = table.set_column(seqn_idx, "SEQN", table.column("SEQN").cast(pa.int64()))
    table = table.append_column("CYCLE", pa.array([cycle] * table.num_rows))

    return base, cycle, table, labels


def collect_tables(
    parquet_root: Path,
    cycles: set[str] | None = None,
    tables: set[str] | None = None,
) -> tuple[dict[str, list[pa.Table]], dict[str, Labels]]:
    """Read every converted file, grouped by base table name."""
    groups: dict[str, list[pa.Table]] = defaultdict(list)
    label_map: dict[str, Labels] = defaultdict(dict)

    wanted_cycles = CONTINUOUS_CYCLES if cycles is None else CONTINUOUS_CYCLES & cycles
    cycle_dirs = sorted(
        d for d in parquet_root.iterdir() if d.is_dir() and d.name in wanted_cycles
    )
    wanted_tables = {t.upper() for t in tables} if tables else None

    pq_files: list[tuple[Path, str]] = [
        (f, cdir.name)
        for cdir in cycle_dirs
        for f in sorted(cdir.glob("*.parquet"))
        if wanted_tables is None or strip_cycle_suffix(f.stem, cdir.name).upper() in wanted_tables
    ]

    total = len(pq_files)
    print(f"Reading {total} Parquet files across {len(cycle_dirs)} cycles...")

    done = skipped = errors = 0
    results_by_cycle: dict[str, list[tuple[str, pa.Table, Labels]]] = defaultdict(list)

    with ProcessPoolExecutor() as pool:
        futures = {pool.submit(read_parquet, p, c): (p, c) for p, c in pq_files}
        for fut in as_completed(futures):
            done += 1
            path, _ = futures[fut]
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

    # Applied in cycle order so that when a code's label was reworded between
    # cycles, the most recent wording is the one that ends up in the column name.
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
    """Reconcile columns whose type changed between cycles.

    Arrow's promote_options already handles numeric widening. The case it cannot
    resolve is a column stored as text in one cycle and numeric in another —
    those are cast to large_string, since that direction never loses data.
    """
    col_types: dict[str, list[pa.DataType]] = defaultdict(list)
    for t in tables:
        for field in t.schema:
            col_types[field.name].append(field.type)

    coerce: dict[str, pa.DataType] = {}
    for name, types in col_types.items():
        unique = set(types)
        if len(unique) <= 1:
            continue
        is_str = [pa.types.is_string(t) or pa.types.is_large_string(t) for t in unique]
        if any(is_str) and not all(is_str):
            coerce[name] = pa.large_string()

    if not coerce:
        return tables

    out: list[pa.Table] = []
    for table in tables:
        cols_to_cast = {
            field.name: coerce[field.name]
            for field in table.schema
            if field.name in coerce and field.type != coerce[field.name]
        }
        if not cols_to_cast:
            out.append(table)
            continue

        arrays: list[pa.ChunkedArray] = []
        fields: list[pa.Field] = []
        for field in table.schema:
            target = cols_to_cast.get(field.name)
            column = table.column(field.name)
            arrays.append(column.cast(target) if target else column)
            fields.append(field.with_type(target) if target else field)
        out.append(pa.table(arrays, schema=pa.schema(fields, metadata=table.schema.metadata)))
    return out


def stack_tables(groups: dict[str, list[pa.Table]]) -> dict[str, pa.Table]:
    return {
        base: pa.concat_tables(_unify_schema(tables), promote_options="default")
        for base, tables in sorted(groups.items())
    }


# ── Column renaming ──────────────────────────────────────────────────


def _unique_name(candidate: str, seen: set[str]) -> str:
    if candidate not in seen:
        seen.add(candidate)
        return candidate
    n = 2
    while f"{candidate} ({n})" in seen:
        n += 1
    unique = f"{candidate} ({n})"
    seen.add(unique)
    return unique


def build_rename_map(
    columns: list[str], base: str, labels: Labels, seen: set[str]
) -> tuple[list[str], CodeMap]:
    """Map raw codes to ``CODE — Label``, leaving SEQN and CYCLE alone as join keys."""
    new_names: list[str] = []
    code_map: CodeMap = {}

    for col in columns:
        if col in ("SEQN", "CYCLE"):
            new_names.append(col)
            continue

        label = labels.get(col, "")
        name = _unique_name(f"{col} — {label}" if label else col, seen)
        new_names.append(name)
        code_map[name] = {"code": col, "table": base}

    return new_names, code_map


def apply_field_metadata(table: pa.Table, code_map: CodeMap) -> pa.Table:
    fields: list[pa.Field] = []
    for i in range(table.num_columns):
        field = table.schema.field(i)
        info = code_map.get(field.name)
        if info:
            meta = dict(field.metadata) if field.metadata else {}
            meta[b"nhanes_code"] = info["code"].encode()
            meta[b"nhanes_table"] = info["table"].encode()
            field = field.with_metadata(meta)
        fields.append(field)
    return table.cast(pa.schema(fields, metadata=table.schema.metadata))


def write_per_table(
    stacked: dict[str, pa.Table],
    label_map: dict[str, Labels],
    out_dir: Path,
    desc_map: DescMap | None = None,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    desc_map = desc_map or {}

    for base, table in sorted(stacked.items()):
        seen: set[str] = set()
        new_names, codes = build_rename_map(
            table.column_names, base, label_map.get(base, {}), seen
        )
        table = table.rename_columns(new_names)
        table = apply_field_metadata(table, codes)

        meta = dict(table.schema.metadata) if table.schema.metadata else {}
        meta[b"nhanes_columns"] = json.dumps(codes).encode()
        meta[b"nhanes_table_code"] = base.encode()
        desc = desc_map.get(base, "")
        if desc:
            meta[b"nhanes_table_description"] = desc.encode()
        table = table.replace_schema_metadata(meta)

        safe_desc = desc.replace("/", "-")
        filename = f"{base} — {safe_desc}.parquet" if safe_desc else f"{base}.parquet"
        dest = out_dir / filename
        pq.write_table(table, str(dest), compression="zstd")
        print(f"  {dest.name:60s} {table.num_rows:>8} rows  {table.num_columns:>4} cols")

    print(f"\nWrote {len(stacked)} tables to {out_dir}/")


def combine(
    out_dir: Path,
    cycles: set[str] | None = None,
    tables: set[str] | None = None,
) -> None:
    groups, label_map = collect_tables(out_dir / "parquet", cycles, tables)
    stacked = stack_tables(groups)
    desc_map = load_table_descriptions(out_dir / "table_descriptions.json")
    write_per_table(stacked, label_map, out_dir / "nhanes_tables", desc_map)


def main() -> None:
    parser = argparse.ArgumentParser(description="Stack NHANES cycles into per-table Parquet.")
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--cycles", default=None, help="Comma-separated cycles, e.g. 2017-2018")
    parser.add_argument("--tables", default=None, help="Comma-separated base names, e.g. BMX,DEMO")
    args = parser.parse_args()

    combine(
        args.output,
        {c.strip() for c in args.cycles.split(",")} if args.cycles else None,
        {t.strip() for t in args.tables.split(",")} if args.tables else None,
    )


if __name__ == "__main__":
    main()
