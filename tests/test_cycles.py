from __future__ import annotations

import pytest

from cdc_nhanes_dl.cycles import CONTINUOUS_CYCLES, strip_any_suffix, strip_cycle_suffix
from cdc_nhanes_dl.download import TableEntry, filter_entries


@pytest.mark.parametrize(
    ("stem", "cycle", "base"),
    [
        ("BMX_J", "2017-2018", "BMX"),
        ("P_BMX", "2017-2020", "BMX"),
        ("BMX", "1999-2000", "BMX"),
        ("ALB_CR_J", "2017-2018", "ALB_CR"),
        # The suffix only means a cycle when it matches that cycle's letter.
        ("BMX_J", "2015-2016", "BMX_J"),
        # P_ is only a prefix for the pooled release, not elsewhere.
        ("P_BMX", "2017-2018", "P_BMX"),
    ],
)
def test_strip_cycle_suffix(stem: str, cycle: str, base: str) -> None:
    assert strip_cycle_suffix(stem, cycle) == base


@pytest.mark.parametrize(
    ("stem", "base"),
    [("BMX_J", "BMX"), ("P_BMX", "BMX"), ("DEMO", "DEMO"), ("ALB_CR_C", "ALB_CR")],
)
def test_strip_any_suffix(stem: str, base: str) -> None:
    assert strip_any_suffix(stem) == base


def test_aggregate_cycles_are_not_continuous() -> None:
    # Multi-cycle releases duplicate rows from the individual cycles.
    for aggregate in ("1999-2004", "1988-2020", "2007-2012"):
        assert aggregate not in CONTINUOUS_CYCLES


def _entry(name: str, years: str) -> TableEntry:
    return TableEntry(name=name, years=years, doc_url="", data_url="", published="")


ENTRIES = [
    _entry("BMX_J", "2017-2018"),
    _entry("BMX_I", "2015-2016"),
    _entry("DEMO_J", "2017-2018"),
    _entry("P_BMX", "2017-2020"),
]


def test_filter_by_cycle() -> None:
    got = filter_entries(ENTRIES, cycles={"2017-2018"})
    assert [e.name for e in got] == ["BMX_J", "DEMO_J"]


def test_filter_by_table_spans_cycles() -> None:
    got = filter_entries(ENTRIES, tables={"BMX"})
    assert [e.name for e in got] == ["BMX_J", "BMX_I", "P_BMX"]


def test_filter_is_case_insensitive() -> None:
    assert filter_entries(ENTRIES, tables={"bmx"}) == filter_entries(ENTRIES, tables={"BMX"})


def test_filters_combine_and_limit() -> None:
    assert [e.name for e in filter_entries(ENTRIES, {"2017-2018"}, {"BMX"})] == ["BMX_J"]
    assert len(filter_entries(ENTRIES, limit=2)) == 2


def test_no_filters_passes_everything_through() -> None:
    assert filter_entries(ENTRIES) == ENTRIES
