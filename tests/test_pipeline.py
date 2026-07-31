"""End-to-end test: runs the real CLI against CDC and checks the output.

Restricted to two of the smallest NHANES tables in one cycle, so the whole thing
downloads well under a megabyte.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

pytestmark = pytest.mark.network


def _table_path(snapshot: Path, base: str, description: str) -> Path:
    return snapshot / "nhanes_tables" / f"{base} — {description}.parquet"


def test_manifest_includes_expected_tables(expected: dict[str, Any]) -> None:
    from cdc_nhanes_dl.download import scrape_manifest

    entries = scrape_manifest()
    assert len(entries) > 1000

    by_name = {(e.name, e.years): e for e in entries}
    for spec in expected["tables"].values():
        entry = by_name[(spec["xpt_name"], expected["cycle"])]
        assert entry.data_url.endswith(f"{spec['xpt_name']}.xpt") or entry.data_url.endswith(
            f"{spec['xpt_name']}.XPT"
        )


def test_intermediates_kept_for_resume(snapshot: Path, expected: dict[str, Any]) -> None:
    cycle = expected["cycle"]
    for spec in expected["tables"].values():
        assert (snapshot / "xpt" / cycle / f"{spec['xpt_name']}.XPT").stat().st_size > 0
        assert (snapshot / "parquet" / cycle / f"{spec['xpt_name']}.parquet").stat().st_size > 0
    # An interrupted download must not leave a partial file behind.
    assert not list(snapshot.rglob("*.part"))


def test_metadata_scraped(snapshot: Path, expected: dict[str, Any]) -> None:
    descriptions = json.loads((snapshot / "table_descriptions.json").read_text())
    categories = json.loads((snapshot / "table_categories.json").read_text())

    for base, spec in expected["tables"].items():
        assert descriptions[spec["xpt_name"]] == spec["description"]
        assert base in categories[spec["category"]]


def test_combined_tables_match_fixture(snapshot: Path, expected: dict[str, Any]) -> None:
    for base, spec in expected["tables"].items():
        table = pq.read_table(_table_path(snapshot, base, spec["description"]))

        assert table.num_rows == spec["rows"]
        assert set(table.column_names) == set(spec["columns"])
        assert set(table.column("CYCLE").to_pylist()) == {expected["cycle"]}
        # SEQN is the cross-table join key and must survive as an integer.
        assert table.schema.field("SEQN").type == "int64"


def test_raw_codes_recoverable_from_metadata(snapshot: Path, expected: dict[str, Any]) -> None:
    for base, spec in expected["tables"].items():
        table = pq.read_table(_table_path(snapshot, base, spec["description"]))
        meta = table.schema.metadata or {}

        assert meta[b"nhanes_table_code"].decode() == base
        assert meta[b"nhanes_table_description"].decode() == spec["description"]

        code_map = json.loads(meta[b"nhanes_columns"].decode())
        for column, code in spec["codes"].items():
            assert code_map[column] == {"code": code, "table": base}
            assert table.schema.field(column).metadata[b"nhanes_code"].decode() == code


def test_generated_schemas(snapshot: Path, expected: dict[str, Any]) -> None:
    for spec in expected["tables"].values():
        slug = spec["category"].lower().replace(" ", "_")
        source = (snapshot / "types" / slug / "types.py").read_text()

        assert f"class {spec['schema_class']}(pa.DataFrameModel):" in source
        for column, code in spec["codes"].items():
            assert f'{code.lower()}: Series[float] = pa.Field(alias="{column}"' in source

    root = (snapshot / "types" / "__init__.py").read_text()
    assert "from types.laboratory.types import *" in root  # honours --import-prefix
