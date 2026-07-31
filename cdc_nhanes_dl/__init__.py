"""Snapshot the public NHANES dataset from CDC into analysis-ready Parquet."""

from .cli import run
from .download import DEFAULT_OUTPUT, TableEntry, scrape_manifest

__all__ = ["DEFAULT_OUTPUT", "TableEntry", "run", "scrape_manifest"]
