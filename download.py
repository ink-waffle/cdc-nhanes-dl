#!/usr/bin/env python3
"""Download the entire NHANES dataset from CDC.

Scrapes the manifest from the CDC website, downloads all XPT files in parallel,
and converts them to Parquet. Fully idempotent — safe to interrupt and re-run.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
import pyreadstat  # type: ignore[import-untyped]
import requests
from bs4 import BeautifulSoup, Tag

BASE_URL = "https://wwwn.cdc.gov"
MANIFEST_URL = f"{BASE_URL}/Nchs/Nhanes/search/DataPage.aspx"
VARLIST_URL = f"{BASE_URL}/Nchs/Nhanes/search/variablelist.aspx"
HEADERS = {"User-Agent": "nhanes-dl/1.0"}
CHUNK_SIZE = 64 * 1024  # 64 KB

_COMPONENTS: list[str] = [
    "Demographics",
    "Dietary",
    "Examination",
    "Laboratory",
    "Questionnaire",
]


# ── Manifest ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class TableEntry:
    name: str
    years: str
    doc_url: str
    data_url: str
    published: str


def scrape_manifest() -> list[TableEntry]:
    """Scrape the CDC DataPage for all public NHANES tables."""
    resp = requests.get(MANIFEST_URL, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "lxml")

    grid = soup.find(id="GridView1")
    if not isinstance(grid, Tag):
        print("ERROR: Could not find GridView1 on the manifest page.", file=sys.stderr)
        sys.exit(1)

    entries: list[TableEntry] = []
    for row in grid.find_all("tr")[1:]:  # skip header
        cells = row.find_all("td")
        if len(cells) < 4:
            continue

        years = cells[0].get_text(strip=True)

        doc_link = cells[1].find("a")
        doc_url = (BASE_URL + str(doc_link["href"])) if doc_link else ""

        data_link = cells[2].find("a")
        if data_link is None:
            continue
        href = str(data_link["href"])
        data_url = href if href.startswith("http") else BASE_URL + href

        name = Path(href).stem

        published = cells[3].get_text(strip=True)
        entries.append(
            TableEntry(
                name=name,
                years=years,
                doc_url=doc_url,
                data_url=data_url,
                published=published,
            )
        )

    return entries


# ── Download ─────────────────────────────────────────────────────────


def year_dir(entry: TableEntry) -> str:
    """Normalise the year string into a directory-friendly name."""
    return entry.years.replace(" ", "")


def download_xpt(entry: TableEntry, out_dir: Path) -> Path | None:
    """Download a single XPT file. Returns path on success, None if skipped/failed."""
    dest_dir = out_dir / "xpt" / year_dir(entry)
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / f"{entry.name}.XPT"

    if dest.exists() and dest.stat().st_size > 0:
        return None  # already downloaded

    tmp = dest.with_suffix(".XPT.part")
    try:
        with requests.get(
            entry.data_url, headers=HEADERS, stream=True, timeout=120
        ) as r:
            r.raise_for_status()
            with tmp.open("wb") as f:
                for chunk in r.iter_content(CHUNK_SIZE):
                    f.write(chunk)
        tmp.rename(dest)
        return dest
    except Exception as exc:
        print(f"  FAIL {entry.name}: {exc}", file=sys.stderr)
        tmp.unlink(missing_ok=True)
        return None


def download_all(entries: list[TableEntry], out_dir: Path, workers: int) -> None:
    """Download all XPT files with a thread pool."""
    total = len(entries)
    done = 0
    skipped = 0
    failed = 0

    print(f"Downloading {total} XPT files with {workers} workers...")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(download_xpt, e, out_dir): e for e in entries}
        for fut in as_completed(futures):
            entry = futures[fut]
            done += 1
            try:
                result = fut.result()
                if result is None:
                    skipped += 1
                else:
                    print(f"  [{done}/{total}] {entry.name}")
            except Exception as exc:
                failed += 1
                print(f"  [{done}/{total}] FAIL {entry.name}: {exc}", file=sys.stderr)

    print(
        f"Done: {total - skipped - failed} downloaded, {skipped} skipped, {failed} failed."
    )


# ── Convert ──────────────────────────────────────────────────────────


def convert_xpt_to_parquet(xpt_path: Path, parquet_dir: Path) -> Path | None:
    """Convert a single XPT file to Parquet. Returns path on success."""
    rel = xpt_path.parent.name  # year dir
    dest_dir = parquet_dir / rel
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / xpt_path.with_suffix(".parquet").name

    if dest.exists() and dest.stat().st_size > 0:
        return None  # already converted

    try:
        df, meta = pyreadstat.read_xport(str(xpt_path))
        col_labels = {
            col: (meta.column_names_to_labels.get(col) or "") for col in df.columns
        }
        table = pa.Table.from_pandas(df)
        combined_meta = {
            **(table.schema.metadata or {}),
            b"nhanes_column_labels": json.dumps(col_labels).encode(),
        }
        table = table.replace_schema_metadata(combined_meta)
        pq.write_table(table, str(dest), compression="zstd")
        return dest
    except Exception as exc:
        print(f"  FAIL convert {xpt_path.name}: {exc}", file=sys.stderr)
        return None


def convert_all(out_dir: Path, workers: int) -> None:
    """Convert all downloaded XPT files to Parquet."""
    xpt_dir = out_dir / "xpt"
    parquet_dir = out_dir / "parquet"
    xpt_files = sorted(xpt_dir.rglob("*.XPT"))

    if not xpt_files:
        print("No XPT files found to convert.")
        return

    total = len(xpt_files)
    done = 0
    skipped = 0

    print(f"Converting {total} XPT files to Parquet with {workers} workers...")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(convert_xpt_to_parquet, f, parquet_dir): f for f in xpt_files
        }
        for fut in as_completed(futures):
            xpt_f = futures[fut]
            done += 1
            result = fut.result()
            if result is None:
                skipped += 1
            else:
                print(f"  [{done}/{total}] {xpt_f.stem}")

    print(f"Conversion done: {total - skipped} converted, {skipped} skipped.")


# ── Table descriptions ───────────────────────────────────────────────


def _scrape_varlist_page(component: str, cycle: str) -> dict[str, str]:
    """Scrape one variablelist page, return {data_file_name: description}."""
    resp = requests.get(
        VARLIST_URL,
        params={"Component": component, "Cycle": cycle},
        headers=HEADERS,
        timeout=60,
    )
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "lxml")
    grid = soup.find("table", id="GridView1")
    if not isinstance(grid, Tag):
        return {}
    mapping: dict[str, str] = {}
    for row in grid.find_all("tr")[1:]:
        cells = row.find_all("td")
        if len(cells) < 4:
            continue
        fname = cells[2].get_text(strip=True)
        fdesc = cells[3].get_text(strip=True)
        if fname and fdesc:
            mapping[fname] = fdesc
    return mapping


def scrape_table_descriptions(cycles: list[str]) -> dict[str, str]:
    """Scrape CDC variable-list pages to build {data_file_name: description}.

    Queries every Component × Cycle combination in parallel.
    """
    result: dict[str, str] = {}
    tasks: list[tuple[str, str]] = [
        (comp, cycle) for comp in _COMPONENTS for cycle in cycles
    ]

    print(f"Scraping table descriptions ({len(tasks)} pages)...")
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {
            pool.submit(_scrape_varlist_page, comp, cycle): (comp, cycle)
            for comp, cycle in tasks
        }
        for fut in as_completed(futures):
            try:
                result.update(fut.result())
            except Exception as exc:
                comp, cycle = futures[fut]
                print(
                    f"  WARN: variablelist {comp}/{cycle}: {exc}",
                    file=sys.stderr,
                )

    print(f"Found descriptions for {len(result)} data files.")
    return result


def save_table_descriptions(out_dir: Path, cycles: list[str]) -> None:
    """Scrape and save table descriptions JSON. Skips if file already exists."""
    dest = out_dir / "table_descriptions.json"
    if dest.exists():
        print(f"Table descriptions already exist at {dest}, skipping.")
        return

    mapping = scrape_table_descriptions(cycles)
    out_dir.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(mapping, indent=2, sort_keys=True))
    print(f"Saved table descriptions to {dest}")


# ── CLI ──────────────────────────────────────────────────────────────


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Download the full NHANES dataset from CDC."
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("data/nhanes"),
        help="Output directory (default: ./data/nhanes)",
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=8,
        help="Parallel download workers (default: 8)",
    )
    parser.add_argument(
        "--skip-convert",
        action="store_true",
        help="Only download XPT, skip Parquet conversion",
    )
    parser.add_argument(
        "--convert-only",
        action="store_true",
        help="Only convert existing XPT to Parquet",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        dest="list_tables",
        help="List available tables and exit",
    )
    parser.add_argument(
        "--refresh-descriptions",
        action="store_true",
        help="Force re-scrape of table descriptions even if JSON exists",
    )
    args = parser.parse_args()

    if not args.convert_only:
        print("Fetching manifest from CDC...")
        t0 = time.monotonic()
        entries = scrape_manifest()
        print(f"Found {len(entries)} tables in {time.monotonic() - t0:.1f}s.")

        if args.list_tables:
            for e in entries:
                print(f"  {e.name:20s}  {e.years:12s}  {e.published}")
            return

        download_all(entries, args.output, args.workers)

        # Scrape table descriptions (idempotent — skips if JSON exists)
        cycles = sorted({e.years.replace(" ", "") for e in entries})
        if args.refresh_descriptions:
            dest = args.output / "table_descriptions.json"
            dest.unlink(missing_ok=True)
        save_table_descriptions(args.output, cycles)

    if not args.skip_convert:
        convert_all(args.output, args.workers)


if __name__ == "__main__":
    main()
