"""Emit pandera DataFrameModel classes for the combined tables.

One module per component, so that analysis code can import a schema and get
autocomplete plus validation over columns whose real names are long strings like
``BMXWT — Weight (kg)``. Each field is declared under the lowercased variable
code and aliased to that full column name.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
from pathlib import Path

import pandas as pd

from .download import DEFAULT_OUTPUT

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

# Splits "BMX — Body Measures" into code and description.
_TABLE_NAME_RE = re.compile(r"^([A-Za-z0-9_]+)\s*—\s*(.+)$")
_COLUMN_CODE_RE = re.compile(r"^([A-Za-z0-9_]+)\s*—")


def _to_pascal(code: str) -> str:
    """BMX -> Bmx, ALB_CR -> AlbCr, L06BMT -> L06bmt."""
    return "".join(
        p.capitalize() if p.isalpha() else p[0].upper() + p[1:].lower() if len(p) > 1 else p.upper()
        for p in code.split("_")
    )


def _safe_class_name(code: str) -> str:
    name = _to_pascal(code) + "Schema"
    return "_" + name if name[0].isdigit() else name


def _escape_alias(col: str) -> str:
    return col.replace("\\", "\\\\").replace('"', '\\"')


def _build_category_lookup(categories_path: Path) -> dict[str, str]:
    """Map base table name -> component.

    A table can appear under both its component and Limited Access; the real
    component is the more informative of the two, so it wins.
    """
    raw: dict[str, list[str]] = json.loads(categories_path.read_text())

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
    base_to_category = _build_category_lookup(categories_path)
    category_lines: dict[str, list[str]] = {}

    parquets = sorted(tables_dir.glob("*.parquet"))
    print(f"Processing {len(parquets)} parquet files...")

    for pq_path in parquets:
        stem = pq_path.stem
        match = _TABLE_NAME_RE.match(stem)
        table_code = match.group(1) if match else stem

        category = base_to_category.get(table_code, "Limited Access")
        slug = CATEGORY_SLUG.get(category, "limited_access")
        lines = category_lines.setdefault(slug, [])

        df = pd.read_parquet(pq_path)

        lines += [
            "",
            "",
            f"class {_safe_class_name(table_code)}(pa.DataFrameModel):",
            f'    """{stem}."""',
            "",
            "    SEQN: Series[int]",
            "    CYCLE: Series[str]",
        ]

        for col in df.columns:
            if col in ("SEQN", "CYCLE"):
                continue
            py_type = DTYPE_MAP.get(str(df[col].dtype), "float")
            col_match = _COLUMN_CODE_RE.match(col)
            field_name = (col_match.group(1) if col_match else col).lower()
            lines.append(
                f"    {field_name}: Series[{py_type}] = pa.Field("
                f'alias="{_escape_alias(col)}", nullable=True)'
            )

        lines += [
            "",
            "    class Config(pa.DataFrameModel.Config):",
            "        strict = False",
            "        coerce = True",
        ]

    # Regenerated wholesale: a table dropped upstream must not leave a stale schema.
    if types_dir.exists():
        shutil.rmtree(types_dir)
    types_dir.mkdir(parents=True)

    def star_import(slug: str) -> str:
        target = f"{import_prefix}.{slug}.types" if import_prefix else f".{slug}.types"
        return f"from {target} import *  # noqa: F403"

    root_init = ['"""Pandera schemas for NHANES tables, organized by category."""', ""]
    root_init += [star_import(slug) for slug in sorted(category_lines)]
    (types_dir / "__init__.py").write_text("\n".join(root_init) + "\n")

    for slug, lines in sorted(category_lines.items()):
        cat_dir = types_dir / slug
        cat_dir.mkdir()
        header = [
            f'"""Pandera schemas for NHANES {slug} tables."""',
            "",
            "import pandera.pandas as pa",
            "from pandera.typing import Series",
        ]
        (cat_dir / "types.py").write_text("\n".join(header + lines) + "\n")
        (cat_dir / "__init__.py").write_text(star_import(slug) + "\n")

        n_classes = sum(1 for line in lines if line.startswith("class "))
        print(f"  {slug}/types.py: {n_classes} schemas")

    print(f"Written {len(parquets)} schemas across {len(category_lines)} categories to {types_dir}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate pandera schemas for NHANES tables.")
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument(
        "--import-prefix",
        default=None,
        help="Import prefix for the generated modules, e.g. output.nhanes.types "
        "(default: relative imports)",
    )
    args = parser.parse_args()

    out_dir: Path = args.output
    generate(
        tables_dir=out_dir / "nhanes_tables",
        types_dir=out_dir / "types",
        categories_path=out_dir / "table_categories.json",
        import_prefix=args.import_prefix,
    )


if __name__ == "__main__":
    main()
