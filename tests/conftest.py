from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def expected() -> dict[str, Any]:
    data: dict[str, Any] = json.loads((FIXTURES / "expected.json").read_text())
    return data


@pytest.fixture(scope="session")
def snapshot(expected: dict[str, Any], tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Run the real CLI over two small tables and return the output directory.

    Session-scoped: the download happens once and every assertion reads the same
    snapshot. Invoked as a subprocess so argparse and the module entry point are
    exercised the same way a user's shell would.
    """
    out_dir = tmp_path_factory.mktemp("nhanes")
    cmd = [
        sys.executable,
        "-m",
        "cdc_nhanes_dl",
        "-o",
        str(out_dir),
        "--cycles",
        expected["cycle"],
        "--tables",
        ",".join(expected["tables"]),
        "--import-prefix",
        "types",
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    if result.returncode != 0:
        pytest.fail(f"CLI failed:\n{result.stdout}\n{result.stderr}")
    return out_dir
