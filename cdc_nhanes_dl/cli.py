"""Entry point chaining the five pipeline steps."""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from .combine import combine
from .download import DEFAULT_OUTPUT, convert_all, download_all, filter_entries, scrape_manifest
from .generate_types import generate
from .metadata import scrape_cycles, write_metadata

STEPS = ("download", "convert", "metadata", "combine", "types")


def _csv_set(value: str | None) -> set[str] | None:
    return {v.strip() for v in value.split(",") if v.strip()} if value else None


def run(
    out_dir: Path = DEFAULT_OUTPUT,
    workers: int = 8,
    steps: tuple[str, ...] = STEPS,
    cycles: set[str] | None = None,
    tables: set[str] | None = None,
    limit: int | None = None,
    import_prefix: str | None = None,
) -> None:
    """Run the pipeline. Every step is idempotent, so a partial run can be resumed."""
    out_dir.mkdir(parents=True, exist_ok=True)

    if "download" in steps:
        print("\n=== Download ===")
        print("Fetching manifest from CDC...")
        entries = filter_entries(scrape_manifest(), cycles, tables, limit)
        print(f"Selected {len(entries)} tables.")
        download_all(entries, out_dir, workers)

    if "convert" in steps:
        print("\n=== Convert ===")
        convert_all(out_dir, workers, cycles)

    if "metadata" in steps:
        print("\n=== Metadata ===")
        if cycles is None:
            print("Fetching cycles from manifest...")
            cycle_list = scrape_cycles()
            print(f"Found {len(cycle_list)} cycles.")
        else:
            cycle_list = sorted(cycles)
        cat_path, desc_path = write_metadata(out_dir, cycle_list, workers)
        print(f"Saved {cat_path}\nSaved {desc_path}")

    if "combine" in steps:
        print("\n=== Combine ===")
        combine(out_dir, cycles, tables)

    if "types" in steps:
        print("\n=== Generate types ===")
        generate(
            tables_dir=out_dir / "nhanes_tables",
            types_dir=out_dir / "types",
            categories_path=out_dir / "table_categories.json",
            import_prefix=import_prefix,
        )


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="cdc-nhanes-dl",
        description="Snapshot the public NHANES dataset from CDC into Parquet.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"Output directory (default: {DEFAULT_OUTPUT})",
    )
    parser.add_argument(
        "-w", "--workers", type=int, default=8, help="Parallel workers (default: 8)"
    )
    parser.add_argument("--only", choices=STEPS, default=None, help="Run only this step")
    for step in STEPS:
        parser.add_argument(f"--skip-{step}", action="store_true", help=f"Skip the {step} step")
    parser.add_argument(
        "--cycles", default=None, help="Restrict to these cycles, e.g. 2017-2018,2021-2023"
    )
    parser.add_argument(
        "--tables", default=None, help="Restrict to these base table names, e.g. BMX,DEMO"
    )
    parser.add_argument("--limit", type=int, default=None, help="Cap the number of tables fetched")
    parser.add_argument(
        "--import-prefix",
        default=None,
        help="Import prefix for generated type modules (default: relative imports)",
    )
    args = parser.parse_args()

    skipped = {step for step in STEPS if getattr(args, f"skip_{step}")}
    steps = (args.only,) if args.only else tuple(s for s in STEPS if s not in skipped)

    if not steps:
        print("Nothing to do — all steps skipped.", file=sys.stderr)
        sys.exit(1)

    t0 = time.monotonic()
    run(
        out_dir=args.output,
        workers=args.workers,
        steps=steps,
        cycles=_csv_set(args.cycles),
        tables=_csv_set(args.tables),
        limit=args.limit,
        import_prefix=args.import_prefix,
    )
    print(f"\nAll done ({', '.join(steps)}) in {time.monotonic() - t0:.1f}s.")


if __name__ == "__main__":
    main()
