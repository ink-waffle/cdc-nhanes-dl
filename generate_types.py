#!/usr/bin/env python3
"""Generate pandera DataFrameModel schemas from NHANES per-table Parquet files.

Reads combined per-table Parquet files and table_categories.json to produce
typed Python modules organized by category (demographics, dietary, etc.).

Usage:
    python nhanes-dl/generate_types.py
    python nhanes-dl/generate_types.py --input data/nhanes/nhanes_tables --output data/nhanes/types
    python nhanes-dl/generate_types.py --import-prefix data.nhanes.types
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
from pathlib import Path

import pandas as pd  # type: ignore[import-untyped]

DTYPE_MAP: dict[str, str] = {
    "int64": "int",
    "float64": "float",
    "object": "str",
    "str": "str",
    "string": "str",
}

CATEGORY_SLUG: dict[str, str] = {
    "Demographics": "demographics",
    "Dietary": "dietary",
    "Examination": "examination",
    "Laboratory": "laboratory",
    "Questionnaire": "questionnaire",
    "Limited Access": "limited_access",
}


def _to_pascal(code: str) -> str:
    """BMX -> Bmx, ALB_CR -> AlbCr, L06BMT -> L06bmt."""
    parts = code.split("_")
    return "".join(
        p.capitalize()
        if p.isalpha()
        else p[0].upper() + p[1:].lower()
        if len(p) > 1
        else p.upper()
        for p in parts
    )


def _safe_class_name(code: str) -> str:
    name = _to_pascal(code) + "Schema"
    if name[0].isdigit():
        name = "_" + name
    return name


def _make_field_name(col_code: str) -> str:
    return col_code.lower()


def _escape_alias(col: str) -> str:
    """Escape backslashes and double quotes for use inside a Python string literal."""
    return col.replace("\\", "\\\\").replace('"', '\\"')


def _build_category_lookup(
    categories_path: Path,
) -> dict[str, str]:
    """Build base_code -> category, preferring non-Limited Access."""
    with open(categories_path) as f:
        raw: dict[str, list[str]] = json.load(f)

    lookup: dict[str, str] = {}
    for cat, bases in raw.items():
        for base in bases:
            prev = lookup.get(base)
            if prev is None or prev == "Limited Access":
                lookup[base] = cat
    return lookup


def generate(
    tables_dir: Path,
    types_dir: Path,
    categories_path: Path,
    import_prefix: str | None = None,
) -> None:
    """Generate pandera schemas from per-table Parquet files."""
    base_to_category = _build_category_lookup(categories_path)
    category_lines: dict[str, list[str]] = {}

    parquets = sorted(tables_dir.glob("*.parquet"))
    print(f"Processing {len(parquets)} parquet files...")

    for pq_path in parquets:
        stem = pq_path.stem
        match = re.match(r"^([A-Za-z0-9_]+)\s*\u2014\s*(.+)$", stem)
        table_code = match.group(1) if match else stem
        table_desc = stem

        category = base_to_category.get(table_code, "Limited Access")
        slug = CATEGORY_SLUG.get(category, "limited_access")

        if slug not in category_lines:
            category_lines[slug] = []
        lines = category_lines[slug]

        class_name = _safe_class_name(table_code)
        df = pd.read_parquet(pq_path)

        lines.append("")
        lines.append("")
        lines.append(f"class {class_name}(pa.DataFrameModel):")
        lines.append(f'    """{table_desc}."""')
        lines.append("")
        lines.append("    SEQN: Series[int]")
        lines.append("    CYCLE: Series[str]")

        for col in df.columns:
            if col in ("SEQN", "CYCLE"):
                continue
            dtype_str = str(df[col].dtype)
            py_type = DTYPE_MAP.get(dtype_str, "float")

            col_match = re.match(r"^([A-Za-z0-9_]+)\s*\u2014", col)
            field_name = _make_field_name(col_match.group(1)) if col_match else _make_field_name(col)

            lines.append(
                f"    {field_name}: Series[{py_type}] = pa.Field("
                f'alias="{_escape_alias(col)}", nullable=True)'
            )

        lines.append("")
        lines.append("    class Config(pa.DataFrameModel.Config):")
        lines.append("        strict = False")
        lines.append("        coerce = True")

    # Write output
    if types_dir.exists():
        shutil.rmtree(types_dir)
    types_dir.mkdir(parents=True)

    # Root __init__.py
    init_lines: list[str] = [
        '"""Pandera schemas for NHANES tables, organized by category."""',
        "",
    ]
    for slug in sorted(category_lines):
        if import_prefix:
            init_lines.append(f"from {import_prefix}.{slug}.types import *  # noqa: F403")
        else:
            init_lines.append(f"from .{slug}.types import *  # noqa: F403")
    init_lines.append("")
    (types_dir / "__init__.py").write_text("\n".join(init_lines))

    # Per-category files
    for slug, lines in sorted(category_lines.items()):
        cat_dir = types_dir / slug
        cat_dir.mkdir()

        header: list[str] = [
            f'"""Pandera schemas for NHANES {slug} tables."""',
            "",
            "import pandera.pandas as pa",
            "from pandera.typing import Series",
        ]

        content = "\n".join(header + lines) + "\n"
        (cat_dir / "types.py").write_text(content)

        if import_prefix:
            init_import = f"from {import_prefix}.{slug}.types import *  # noqa: F403\n"
        else:
            init_import = f"from .{slug}.types import *  # noqa: F403\n"
        (cat_dir / "__init__.py").write_text(init_import)

        n_classes = sum(1 for line in lines if line.startswith("class "))
        print(f"  {slug}/types.py: {n_classes} schemas")

    print(f"Written {len(parquets)} schemas across {len(category_lines)} categories to {types_dir}")


# ── CLI ──────────────────────────────────────────────────────────────


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate pandera schemas from NHANES per-table Parquet files."
    )
    parser.add_argument(
        "-i",
        "--input",
        type=Path,
        default=Path("data/nhanes/nhanes_tables"),
        help="Directory with per-table Parquet files (default: data/nhanes/nhanes_tables)",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("data/nhanes/types"),
        help="Output directory for generated types (default: data/nhanes/types)",
    )
    parser.add_argument(
        "--categories",
        type=Path,
        default=Path("data/nhanes/table_categories.json"),
        help="Path to table_categories.json (default: data/nhanes/table_categories.json)",
    )
    parser.add_argument(
        "--import-prefix",
        default=None,
        help="Python import prefix for generated modules (default: relative imports)",
    )
    args = parser.parse_args()

    generate(args.input, args.output, args.categories, args.import_prefix)


if __name__ == "__main__":
    main()
