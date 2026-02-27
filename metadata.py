#!/usr/bin/env python3
"""Scrape NHANES metadata: table categories and descriptions.

Produces two JSON files:
  - table_categories.json: {component: [base_table_name, ...]}
  - table_descriptions.json: {data_file_name: description}

Usage:
    python nhanes-dl/metadata.py
    python nhanes-dl/metadata.py -o data/nhanes --force
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from bs4 import BeautifulSoup, Tag

BASE_URL = "https://wwwn.cdc.gov"
MANIFEST_URL = f"{BASE_URL}/Nchs/Nhanes/search/DataPage.aspx"
VARLIST_URL = f"{BASE_URL}/Nchs/Nhanes/search/variablelist.aspx"
HEADERS = {"User-Agent": "nhanes-dl/1.0"}

# Display name -> CDC query parameter value
_COMPONENTS: dict[str, str] = {
    "Demographics": "Demographics",
    "Dietary": "Dietary",
    "Examination": "Examination",
    "Laboratory": "Laboratory",
    "Questionnaire": "Questionnaire",
    "Limited Access": "LimitedAccess",
}

_CYCLE_SUFFIX: dict[str, str] = {
    "2001-2002": "_B",
    "2003-2004": "_C",
    "2005-2006": "_D",
    "2007-2008": "_E",
    "2009-2010": "_F",
    "2011-2012": "_G",
    "2013-2014": "_H",
    "2015-2016": "_I",
    "2017-2018": "_J",
    "2021-2023": "_L",
}


def _strip_to_base(fname: str) -> str:
    """Strip cycle suffix / P_ prefix to get the base table name."""
    for suffix in _CYCLE_SUFFIX.values():
        if fname.endswith(suffix):
            return fname[: -len(suffix)]
    if fname.startswith("P_"):
        return fname[2:]
    return fname


# ── Cycle discovery ──────────────────────────────────────────────────


def scrape_cycles() -> list[str]:
    """Scrape the manifest page to discover all available cycles."""
    resp = requests.get(MANIFEST_URL, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "lxml")

    grid = soup.find(id="GridView1")
    if not isinstance(grid, Tag):
        print("ERROR: Could not find GridView1 on manifest page.", file=sys.stderr)
        sys.exit(1)

    cycles: set[str] = set()
    for row in grid.find_all("tr")[1:]:
        cells = row.find_all("td")
        if cells:
            years = cells[0].get_text(strip=True)
            if years:
                cycles.add(years.replace(" ", ""))
    return sorted(cycles)


# ── Variable-list scraping ───────────────────────────────────────────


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


def scrape_metadata(
    cycles: list[str],
) -> tuple[dict[str, list[str]], dict[str, str]]:
    """Scrape all Component x Cycle pages.

    Returns (categories, descriptions):
      categories: {component: sorted [base_table_names]}
      descriptions: {data_file_name: description}
    """
    categories: dict[str, set[str]] = defaultdict(set)
    descriptions: dict[str, str] = {}

    tasks = [
        (display, param, cycle)
        for display, param in _COMPONENTS.items()
        for cycle in cycles
    ]

    print(f"Scraping metadata ({len(tasks)} pages)...")
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {
            pool.submit(_scrape_varlist_page, param, cycle): (display, cycle)
            for display, param, cycle in tasks
        }
        done = 0
        for fut in as_completed(futures):
            display, cycle = futures[fut]
            done += 1
            try:
                mapping = fut.result()
                for fname, desc in mapping.items():
                    descriptions[fname] = desc
                    categories[display].add(_strip_to_base(fname))
            except Exception as exc:
                print(f"  WARN: {display}/{cycle}: {exc}", file=sys.stderr)
            if done % 20 == 0:
                print(f"  [{done}/{len(tasks)}] scraped...")

    sorted_cats = {comp: sorted(bases) for comp, bases in sorted(categories.items())}
    n_tables = sum(len(v) for v in sorted_cats.values())
    print(f"Found {n_tables} base tables across {len(sorted_cats)} categories.")
    print(f"Found descriptions for {len(descriptions)} data files.")
    return sorted_cats, descriptions


# ── CLI ──────────────────────────────────────────────────────────────


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Scrape NHANES table categories and descriptions from CDC."
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=Path("data/nhanes"),
        help="Output directory (default: data/nhanes)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-scrape even if output files already exist",
    )
    args = parser.parse_args()

    out_dir: Path = args.output
    cat_path = out_dir / "table_categories.json"
    desc_path = out_dir / "table_descriptions.json"

    if not args.force and cat_path.exists() and desc_path.exists():
        print(
            f"Both {cat_path} and {desc_path} already exist. "
            "Use --force to re-scrape."
        )
        return

    t0 = time.monotonic()

    print("Fetching cycles from manifest...")
    cycles = scrape_cycles()
    print(f"Found {len(cycles)} cycles.")

    categories, descriptions = scrape_metadata(cycles)

    out_dir.mkdir(parents=True, exist_ok=True)
    cat_path.write_text(json.dumps(categories, indent=2))
    desc_path.write_text(json.dumps(descriptions, indent=2, sort_keys=True))

    print(f"\nSaved {cat_path}")
    print(f"Saved {desc_path}")
    print(f"Done in {time.monotonic() - t0:.1f}s.")


if __name__ == "__main__":
    main()
