"""Manifest scraping, XPT download, and Parquet conversion."""

from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pyreadstat  # type: ignore[import-untyped]
import requests
from bs4 import BeautifulSoup, Tag

from .cycles import strip_cycle_suffix

BASE_URL = "https://wwwn.cdc.gov"
MANIFEST_URL = f"{BASE_URL}/Nchs/Nhanes/search/DataPage.aspx"
HEADERS = {"User-Agent": "cdc-nhanes-dl"}
CHUNK_SIZE = 64 * 1024

DEFAULT_OUTPUT = Path("output/nhanes")


@dataclass(frozen=True)
class TableEntry:
    name: str
    years: str
    doc_url: str
    data_url: str
    published: str

    @property
    def base_name(self) -> str:
        return strip_cycle_suffix(self.name, self.years)


def scrape_manifest() -> list[TableEntry]:
    """Read the full public table list off the CDC data-search page."""
    resp = requests.get(MANIFEST_URL, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "lxml")

    grid = soup.find(id="GridView1")
    if not isinstance(grid, Tag):
        raise RuntimeError(f"No GridView1 table on {MANIFEST_URL} — page layout changed?")

    entries: list[TableEntry] = []
    for row in grid.find_all("tr")[1:]:
        cells = row.find_all("td")
        if len(cells) < 4:
            continue

        data_link = cells[2].find("a")
        if data_link is None:
            continue  # doc-only rows, e.g. tables withdrawn from public release
        href = str(data_link["href"])

        doc_link = cells[1].find("a")
        entries.append(
            TableEntry(
                name=Path(href).stem,
                years=cells[0].get_text(strip=True).replace(" ", ""),
                doc_url=(BASE_URL + str(doc_link["href"])) if doc_link else "",
                data_url=href if href.startswith("http") else BASE_URL + href,
                published=cells[3].get_text(strip=True),
            )
        )

    return entries


def filter_entries(
    entries: list[TableEntry],
    cycles: set[str] | None = None,
    tables: set[str] | None = None,
    limit: int | None = None,
) -> list[TableEntry]:
    """Narrow the manifest. ``tables`` matches base names, so ``BMX`` selects every cycle's BMX."""
    out = entries
    if cycles:
        out = [e for e in out if e.years in cycles]
    if tables:
        wanted = {t.upper() for t in tables}
        out = [e for e in out if e.base_name.upper() in wanted]
    if limit is not None:
        out = out[:limit]
    return out


# ── Download ─────────────────────────────────────────────────────────


def download_xpt(entry: TableEntry, out_dir: Path) -> Path | None:
    """Fetch one XPT file, or return None if it is already on disk or the fetch failed."""
    dest_dir = out_dir / "xpt" / entry.years
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / f"{entry.name}.XPT"

    if dest.exists() and dest.stat().st_size > 0:
        return None

    # Download to .part and rename, so an interrupted run never leaves a
    # truncated file that the size check above would accept as complete.
    tmp = dest.with_suffix(".XPT.part")
    try:
        with requests.get(entry.data_url, headers=HEADERS, stream=True, timeout=120) as r:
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
    total = len(entries)
    done = skipped = failed = 0

    print(f"Downloading {total} XPT files with {workers} workers...")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(download_xpt, e, out_dir): e for e in entries}
        for fut in as_completed(futures):
            entry = futures[fut]
            done += 1
            try:
                if fut.result() is None:
                    skipped += 1
                else:
                    print(f"  [{done}/{total}] {entry.name}")
            except Exception as exc:
                failed += 1
                print(f"  [{done}/{total}] FAIL {entry.name}: {exc}", file=sys.stderr)

    print(f"Done: {total - skipped - failed} downloaded, {skipped} skipped, {failed} failed.")


# ── Convert ──────────────────────────────────────────────────────────


def convert_xpt_to_parquet(xpt_path: Path, parquet_dir: Path) -> Path | None:
    """Convert one XPT to Parquet, carrying the SAS column labels into schema metadata."""
    dest_dir = parquet_dir / xpt_path.parent.name
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / xpt_path.with_suffix(".parquet").name

    if dest.exists() and dest.stat().st_size > 0:
        return None

    try:
        df, meta = pyreadstat.read_xport(str(xpt_path))
        # The labels are the only human-readable description of NHANES variable
        # codes, and they exist nowhere else once the XPT is discarded.
        labels = {col: (meta.column_names_to_labels.get(col) or "") for col in df.columns}
        table = pa.Table.from_pandas(df)
        table = table.replace_schema_metadata(
            {
                **(table.schema.metadata or {}),
                b"nhanes_column_labels": json.dumps(labels).encode(),
            }
        )
        pq.write_table(table, str(dest), compression="zstd")
        return dest
    except Exception as exc:
        print(f"  FAIL convert {xpt_path.name}: {exc}", file=sys.stderr)
        return None


def convert_all(out_dir: Path, workers: int, cycles: set[str] | None = None) -> None:
    xpt_dir = out_dir / "xpt"
    xpt_files = sorted(
        f for f in xpt_dir.rglob("*.XPT") if cycles is None or f.parent.name in cycles
    )
    if not xpt_files:
        print("No XPT files found to convert.")
        return

    total = len(xpt_files)
    done = skipped = 0

    print(f"Converting {total} XPT files to Parquet with {workers} workers...")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(convert_xpt_to_parquet, f, out_dir / "parquet"): f for f in xpt_files
        }
        for fut in as_completed(futures):
            done += 1
            if fut.result() is None:
                skipped += 1
            else:
                print(f"  [{done}/{total}] {futures[fut].stem}")

    print(f"Conversion done: {total - skipped} converted, {skipped} skipped.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Download NHANES XPT files from CDC.")
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("-w", "--workers", type=int, default=8)
    parser.add_argument("--cycles", default=None, help="Comma-separated cycles, e.g. 2017-2018")
    parser.add_argument("--tables", default=None, help="Comma-separated base names, e.g. BMX,DEMO")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--skip-convert", action="store_true")
    parser.add_argument("--list", action="store_true", dest="list_tables")
    args = parser.parse_args()

    cycles = {c.strip() for c in args.cycles.split(",")} if args.cycles else None
    tables = {t.strip() for t in args.tables.split(",")} if args.tables else None

    print("Fetching manifest from CDC...")
    entries = filter_entries(scrape_manifest(), cycles, tables, args.limit)
    print(f"Selected {len(entries)} tables.")

    if args.list_tables:
        for e in entries:
            print(f"  {e.name:20s}  {e.years:12s}  {e.published}")
        return

    download_all(entries, args.output, args.workers)
    if not args.skip_convert:
        convert_all(args.output, args.workers, cycles)


if __name__ == "__main__":
    main()
