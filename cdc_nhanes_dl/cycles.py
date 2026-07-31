"""NHANES cycle naming.

CDC encodes the survey cycle in the file name rather than in the data: a
trailing letter suffix for the standard two-year cycles, a ``P_`` prefix for the
pooled 2017-2020 pre-pandemic release. 1999-2000 files carry no marker at all.
Stripping that marker is what lets rows from different cycles stack into one
table.
"""

from __future__ import annotations

CYCLE_SUFFIX: dict[str, str] = {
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

P_PREFIX_CYCLES: frozenset[str] = frozenset({"2017-2020"})

# The manifest also lists multi-cycle aggregates (1999-2004, 1988-2020, …) that
# duplicate rows already present in the individual cycles. Only these are stacked.
CONTINUOUS_CYCLES: frozenset[str] = frozenset(
    {
        "1999-2000",
        "2001-2002",
        "2003-2004",
        "2005-2006",
        "2007-2008",
        "2009-2010",
        "2011-2012",
        "2013-2014",
        "2015-2016",
        "2017-2018",
        "2017-2020",
        "2021-2023",
        "2025-2026",
    }
)


def strip_cycle_suffix(stem: str, cycle: str) -> str:
    """Reduce a cycle-specific file stem to its base table name (``BMX_J`` -> ``BMX``)."""
    if cycle in P_PREFIX_CYCLES and stem.startswith("P_"):
        return stem[2:]
    suffix = CYCLE_SUFFIX.get(cycle)
    if suffix and stem.endswith(suffix):
        return stem[: -len(suffix)]
    return stem


def strip_any_suffix(stem: str) -> str:
    """Reduce a file stem to its base name without knowing which cycle it came from.

    Used when the only thing available is the file name, e.g. the metadata pages
    list ``BMX_J`` with no separate cycle column.
    """
    for suffix in CYCLE_SUFFIX.values():
        if stem.endswith(suffix):
            return stem[: -len(suffix)]
    if stem.startswith("P_"):
        return stem[2:]
    return stem
