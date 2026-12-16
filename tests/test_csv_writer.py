"""Tests for CSVWriter quoting and null handling."""

import csv
import datetime as dt
import io
from decimal import Decimal
from typing import Any, Dict, List

import pytest

from dbtk.writers.csv import CSVWriter

ROWS = [
    {"i": 42, "f": 3.5, "d": Decimal("12.30"), "s": "abc", "dt": dt.date(2026, 5, 5),
     "n": None, "b": True},
]


def write_csv(rows: List[Dict[str, Any]], **kwargs: Any) -> str:
    """Write rows with CSVWriter and return the text, header row excluded."""
    buf = io.StringIO()
    with CSVWriter(data=None, file=buf, write_headers=False, **kwargs) as writer:
        writer.write_batch(rows)
    return buf.getvalue()


def test_quote_nonnumeric_leaves_numbers_unquoted():
    """int, float and Decimal are unquoted; strings, dates, bools and None are quoted."""
    out = write_csv(ROWS, quoting=csv.QUOTE_NONNUMERIC)
    assert out == '42,3.5,12.30,"abc","2026-05-05","","True"\r\n'


def test_quote_minimal_output_unchanged():
    """QUOTE_MINIMAL (the default) writes the same text as before."""
    assert write_csv(ROWS) == "42,3.5,12.30,abc,2026-05-05,,True\r\n"
    assert write_csv(ROWS, quoting=csv.QUOTE_MINIMAL) == "42,3.5,12.30,abc,2026-05-05,,True\r\n"


def test_quote_all_output_unchanged():
    """QUOTE_ALL quotes everything, numbers included, as before."""
    out = write_csv(ROWS, quoting=csv.QUOTE_ALL)
    assert out == '"42","3.5","12.30","abc","2026-05-05","","True"\r\n'


@pytest.mark.parametrize("null_string", ["NULL", "\\N"])
def test_null_string_written_for_none(null_string: str):
    """null_string replaces None, including Postgres COPY's '\\N'."""
    rows = [{"a": None, "b": "", "c": 1}]
    out = write_csv(rows, null_string=null_string)
    assert out == "{},,1\r\n".format(null_string)


def test_null_string_with_quote_nonnumeric():
    """null_string is still used for None under QUOTE_NONNUMERIC."""
    out = write_csv([{"a": None, "c": 1}], null_string="\\N", quoting=csv.QUOTE_NONNUMERIC)
    assert out == '"\\N",1\r\n'


def test_quote_nonnumeric_round_trip():
    """csv's own QUOTE_NONNUMERIC reader can read the numbers back as floats."""
    out = write_csv([{"i": 7, "s": "x"}], quoting=csv.QUOTE_NONNUMERIC)
    row = next(csv.reader(io.StringIO(out), quoting=csv.QUOTE_NONNUMERIC))
    assert row == [7.0, "x"]
