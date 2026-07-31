"""Scrape table categories and descriptions from CDC's variable-list pages.

The XPT files carry column labels but no table-level information, so the
component a table belongs to (Laboratory, Examination, …) and its plain-English
name only exist on the website. Both are recovered by walking the
variablelist.aspx grid for every component x cycle pair.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from bs4 import BeautifulSoup, Tag

from .cycles import strip_any_suffix
from .download import DEFAULT_OUTPUT, HEADERS, MANIFEST_URL

BASE_URL = "https://wwwn.cdc.gov"
VARLIST_URL = f"{BASE_URL}/Nchs/Nhanes/search/variablelist.aspx"

# Display name -> the value CDC's Component query parameter expects.
COMPONENTS: dict[str, str] = {
    "Demographics": "Demographics",
    "Dietary": "Dietary",
    "Examination": "Examination",
    "Laboratory": "Laboratory",
    "Questionnaire": "Questionnaire",
    "Limited Access": "LimitedAccess",
}


def scrape_cycles() -> list[str]:
    """List every cycle the manifest mentions."""
    resp = requests.get(MANIFEST_URL, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "lxml")

    grid = soup.find(id="GridView1")
    if not isinstance(grid, Tag):
        raise RuntimeError(f"No GridView1 table on {MANIFEST_URL} — page layout changed?")

    cycles: set[str] = set()
    for row in grid.find_all("tr")[1:]:
        cells = row.find_all("td")
        if cells:
            years = cells[0].get_text(strip=True).replace(" ", "")
            if years:
                cycles.add(years)
    return sorted(cycles)


def _scrape_varlist_page(component: str, cycle: str) -> dict[str, str]:
    """Return {data_file_name: description} for one component x cycle page."""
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
        return {}  # component not surveyed in this cycle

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


def scrape_metadata(
    cycles: list[str], workers: int = 8
) -> tuple[dict[str, list[str]], dict[str, str]]:
    """Return ({component: base table names}, {data file name: description})."""
    categories: dict[str, set[str]] = defaultdict(set)
    descriptions: dict[str, str] = {}

    tasks = [(display, param, cycle) for display, param in COMPONENTS.items() for cycle in cycles]
    print(f"Scraping metadata ({len(tasks)} pages)...")

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(_scrape_varlist_page, param, cycle): (display, cycle)
            for display, param, cycle in tasks
        }
        done = 0
        for fut in as_completed(futures):
            display, cycle = futures[fut]
            done += 1
            try:
                for fname, desc in fut.result().items():
                    descriptions[fname] = desc
                    categories[display].add(strip_any_suffix(fname))
            except Exception as exc:
                print(f"  WARN {display}/{cycle}: {exc}", file=sys.stderr)
            if done % 20 == 0:
                print(f"  [{done}/{len(tasks)}] scraped...")

    sorted_cats = {comp: sorted(bases) for comp, bases in sorted(categories.items())}
    print(
        f"Found {sum(len(v) for v in sorted_cats.values())} base tables "
        f"across {len(sorted_cats)} categories, {len(descriptions)} descriptions."
    )
    return sorted_cats, descriptions


def write_metadata(out_dir: Path, cycles: list[str], workers: int = 8) -> tuple[Path, Path]:
    categories, descriptions = scrape_metadata(cycles, workers)
    out_dir.mkdir(parents=True, exist_ok=True)
    cat_path = out_dir / "table_categories.json"
    desc_path = out_dir / "table_descriptions.json"
    cat_path.write_text(json.dumps(categories, indent=2))
    desc_path.write_text(json.dumps(descriptions, indent=2, sort_keys=True))
    return cat_path, desc_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Scrape NHANES table metadata from CDC.")
    parser.add_argument("-o", "--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("-w", "--workers", type=int, default=8)
    parser.add_argument("--cycles", default=None, help="Comma-separated cycles, e.g. 2017-2018")
    parser.add_argument("--force", action="store_true", help="Re-scrape even if output exists")
    args = parser.parse_args()

    out_dir: Path = args.output
    if (
        not args.force
        and (out_dir / "table_categories.json").exists()
        and (out_dir / "table_descriptions.json").exists()
    ):
        print(f"Metadata already present in {out_dir}. Use --force to re-scrape.")
        return

    if args.cycles:
        cycles = [c.strip() for c in args.cycles.split(",")]
    else:
        print("Fetching cycles from manifest...")
        cycles = scrape_cycles()
        print(f"Found {len(cycles)} cycles.")

    cat_path, desc_path = write_metadata(out_dir, cycles, args.workers)
    print(f"Saved {cat_path}\nSaved {desc_path}")


if __name__ == "__main__":
    main()
