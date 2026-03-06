#!/usr/bin/env python3
"""nhanes-dl: Download, convert, and process the full NHANES dataset.

Master CLI that chains all steps:
  1. download  — scrape manifest + download XPT files from CDC
  2. convert   — convert XPT to Parquet
  3. metadata  — scrape table categories and descriptions
  4. combine   — stack cycles into per-table Parquet files
  5. types     — generate pandera DataFrameModel schemas

Usage:
    nhanes-dl                           # run all steps
    nhanes-dl --only download           # run a single step
    nhanes-dl --skip-types              # run all except types
    nhanes-dl -o ./my-data -w 16        # custom output dir + workers
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

STEPS = ("download", "convert", "metadata", "combine", "types")


def _run_download(out_dir: Path, workers: int) -> None:
    from download import download_all, scrape_manifest

    print("Fetching manifest from CDC...")
    entries = scrape_manifest()
    print(f"Found {len(entries)} tables.")
    download_all(entries, out_dir, workers)


def _run_convert(out_dir: Path, workers: int) -> None:
    from download import convert_all

    convert_all(out_dir, workers)


def _run_metadata(out_dir: Path) -> None:
    from metadata import scrape_cycles, scrape_metadata

    import json

    cat_path = out_dir / "table_categories.json"
    desc_path = out_dir / "table_descriptions.json"

    print("Fetching cycles from manifest...")
    cycles = scrape_cycles()
    print(f"Found {len(cycles)} cycles.")

    categories, descriptions = scrape_metadata(cycles)

    out_dir.mkdir(parents=True, exist_ok=True)
    cat_path.write_text(json.dumps(categories, indent=2))
    desc_path.write_text(json.dumps(descriptions, indent=2, sort_keys=True))
    print(f"Saved {cat_path}")
    print(f"Saved {desc_path}")


def _run_combine(out_dir: Path) -> None:
    from combine import collect_tables, load_table_descriptions, stack_tables, write_per_table

    parquet_dir = out_dir / "parquet"
    groups, label_map = collect_tables(parquet_dir)
    stacked = stack_tables(groups)
    desc_path = out_dir / "table_descriptions.json"
    desc_map = load_table_descriptions(desc_path)
    write_per_table(stacked, label_map, out_dir / "nhanes_tables", desc_map)


def _run_types(out_dir: Path, import_prefix: str | None) -> None:
    from generate_types import generate

    generate(
        tables_dir=out_dir / "nhanes_tables",
        types_dir=out_dir / "types",
        categories_path=out_dir / "table_categories.json",
        import_prefix=import_prefix,
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="nhanes-dl",
        description="Download, convert, and process the full NHANES dataset from CDC.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("data/nhanes"),
        help="Output directory (default: data/nhanes)",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=8,
        help="Parallel workers for download/convert (default: 8)",
    )
    parser.add_argument(
        "--only",
        choices=STEPS,
        default=None,
        help="Run only this step",
    )
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="Skip the download step",
    )
    parser.add_argument(
        "--skip-convert",
        action="store_true",
        help="Skip the XPT-to-Parquet conversion step",
    )
    parser.add_argument(
        "--skip-metadata",
        action="store_true",
        help="Skip the metadata scraping step",
    )
    parser.add_argument(
        "--skip-combine",
        action="store_true",
        help="Skip the per-table combination step",
    )
    parser.add_argument(
        "--skip-types",
        action="store_true",
        help="Skip the pandera schema generation step",
    )
    parser.add_argument(
        "--import-prefix",
        default=None,
        help="Python import prefix for generated type modules (default: relative imports)",
    )
    args = parser.parse_args()

    out_dir: Path = args.output
    out_dir.mkdir(parents=True, exist_ok=True)

    skips: dict[str, bool] = {
        "download": args.skip_download,
        "convert": args.skip_convert,
        "metadata": args.skip_metadata,
        "combine": args.skip_combine,
        "types": args.skip_types,
    }

    only: str | None = args.only

    def should_run(step: str) -> bool:
        if only:
            return step == only
        return not skips.get(step, False)

    t0 = time.monotonic()
    ran: list[str] = []

    if should_run("download"):
        print("\n=== Step 1/5: Download ===")
        _run_download(out_dir, args.workers)
        ran.append("download")

    if should_run("convert"):
        print("\n=== Step 2/5: Convert ===")
        _run_convert(out_dir, args.workers)
        ran.append("convert")

    if should_run("metadata"):
        print("\n=== Step 3/5: Metadata ===")
        _run_metadata(out_dir)
        ran.append("metadata")

    if should_run("combine"):
        print("\n=== Step 4/5: Combine ===")
        _run_combine(out_dir)
        ran.append("combine")

    if should_run("types"):
        print("\n=== Step 5/5: Generate Types ===")
        _run_types(out_dir, args.import_prefix)
        ran.append("types")

    if not ran:
        print("Nothing to do — all steps skipped.", file=sys.stderr)
        sys.exit(1)

    elapsed = time.monotonic() - t0
    print(f"\nAll done ({', '.join(ran)}) in {elapsed:.1f}s.")


if __name__ == "__main__":
    main()
