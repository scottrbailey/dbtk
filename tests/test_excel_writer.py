"""Tests for ExcelWriter BatchWriter modes and options."""

import logging
import os
from pathlib import Path
from typing import Any, Dict, Iterator, List, Tuple

import pytest
pytest.importorskip("openpyxl")

from openpyxl import Workbook, load_workbook

import dbtk.writers.excel as excel_module
from dbtk.writers.excel import ExcelWriter, LinkedExcelWriter

DATA1 = [
    {"id": 1, "name": "Alice", "score": 95},
    {"id": 2, "name": "Bob",   "score": 87},
]
DATA2 = [
    {"id": 3, "name": "Charlie", "score": 92},
    {"id": 4, "name": "Diana",   "score": 88},
]
DATA3 = [
    {"id": 5, "name": "Eve", "score": 91},
]

HEADER = ("id", "name", "score")


def rows_of(data: List[Dict[str, Any]]) -> List[Tuple[Any, ...]]:
    """Expected sheet rows (without header) for a list of dicts."""
    return [tuple(d.values()) for d in data]


def read_sheet(path: Path, sheet: str = "Data") -> List[Tuple[Any, ...]]:
    """Read every row of a sheet back from disk."""
    wb = load_workbook(path)
    return list(wb[sheet].iter_rows(values_only=True))


def failing_rows(good: List[Dict[str, Any]]) -> Iterator[Dict[str, Any]]:
    """Yield some rows, then fail as a dying cursor would."""
    for row in good:
        yield row
    raise RuntimeError("query died")


def make_workbook(path: Path, sheet: str = "Old") -> None:
    """Create a valid workbook with one populated sheet."""
    wb = Workbook()
    ws = wb.active
    ws.title = sheet
    ws.append(["keep"])
    ws.append(["me"])
    wb.save(path)


# ---------------------------------------------------------------------------
# Modes (read back, not just exists())
# ---------------------------------------------------------------------------

def test_mode1_data_on_init(tmp_path):
    """Mode 1: data passed to __init__, written and saved by write() alone."""
    filepath = tmp_path / "out.xlsx"
    writer = ExcelWriter(DATA1, str(filepath))
    assert writer.write() == 2
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA1)


def test_mode2_write_batch(tmp_path):
    """Mode 2: no data on init, streamed via write_batch()."""
    filepath = tmp_path / "out.xlsx"
    with ExcelWriter(file=str(filepath)) as writer:
        writer.write_batch(DATA1)
        writer.write_batch(DATA2)
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA1 + DATA2)


def test_mode3_hybrid(tmp_path):
    """Mode 3: write() inside a with block doesn't save early; write_batch() still works."""
    filepath = tmp_path / "out.xlsx"
    with ExcelWriter(DATA1, str(filepath)) as writer:
        writer.write()
        writer.write_batch(DATA2)
        writer.write_batch(DATA3)
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA1 + DATA2 + DATA3)


def test_sheet_name(tmp_path):
    """Custom sheet_name is used for write_batch() without an explicit sheet."""
    filepath = tmp_path / "out.xlsx"
    with ExcelWriter(file=str(filepath), sheet_name="TestSheet") as writer:
        writer.write_batch(DATA1)
    assert read_sheet(filepath, "TestSheet") == [HEADER] + rows_of(DATA1)


# ---------------------------------------------------------------------------
# Writability probe
# ---------------------------------------------------------------------------

def test_probe_leaves_no_file_behind(tmp_path):
    """Init checks writability but doesn't leave an empty file behind."""
    filepath = tmp_path / "out.xlsx"
    ExcelWriter(file=str(filepath))
    assert not filepath.exists()


def test_rerun_after_leftover_zero_byte_file(tmp_path):
    """A 0-byte file left by an earlier crash is treated as a new workbook."""
    filepath = tmp_path / "out.xlsx"
    filepath.write_bytes(b"")
    ExcelWriter(DATA1, str(filepath)).write()
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA1)


def test_rerun_after_abandoned_writer(tmp_path):
    """A writer abandoned without a with block doesn't break the next run."""
    filepath = tmp_path / "out.xlsx"
    abandoned = ExcelWriter(DATA2, str(filepath))  # never written, never closed
    del abandoned
    ExcelWriter(DATA1, str(filepath)).write()
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA1)


def test_abandoned_writer_leaves_existing_workbook_untouched(tmp_path):
    """Opening a writer on a valid workbook and abandoning it changes nothing."""
    filepath = tmp_path / "out.xlsx"
    make_workbook(filepath)
    before = filepath.read_bytes()

    abandoned = ExcelWriter(DATA1, str(filepath))
    del abandoned

    assert filepath.read_bytes() == before


def test_read_only_file_raises_and_is_untouched(tmp_path, monkeypatch):
    """A file that can't be opened for writing raises PermissionError and is left alone."""
    filepath = tmp_path / "out.xlsx"
    make_workbook(filepath)
    before = filepath.read_bytes()
    os.chmod(str(filepath), 0o444)
    try:
        if os.access(str(filepath), os.W_OK):
            # Running as root: chmod doesn't stop us, so simulate the lock.
            real_open = open

            def locked_open(file, mode="r", *args, **kwargs):
                if Path(file) == filepath and mode == "r+b":
                    raise PermissionError(13, "Permission denied", str(file))
                return real_open(file, mode, *args, **kwargs)

            monkeypatch.setattr(excel_module, "open", locked_open, raising=False)

        with pytest.raises(PermissionError):
            ExcelWriter(DATA1, str(filepath))
        assert filepath.read_bytes() == before
    finally:
        os.chmod(str(filepath), 0o644)


# ---------------------------------------------------------------------------
# Failure handling
# ---------------------------------------------------------------------------

def test_write_failure_without_with_block_saves_nothing(tmp_path):
    """write() that fails outside a with block leaves no file behind."""
    filepath = tmp_path / "out.xlsx"
    writer = ExcelWriter(failing_rows(DATA1), str(filepath))
    with pytest.raises(RuntimeError, match="query died"):
        writer.write()
    assert not filepath.exists()
    # and the next run is fine
    ExcelWriter(DATA2, str(filepath)).write()
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA2)


def test_failed_batch_removes_sheet_and_keeps_completed_sheets(tmp_path, caplog):
    """A sheet whose write fails is dropped; sheets completed earlier are saved."""
    filepath = tmp_path / "out.xlsx"
    with caplog.at_level(logging.WARNING, logger="dbtk.writers.excel"):
        with pytest.raises(RuntimeError, match="query died"):
            with ExcelWriter(file=str(filepath)) as writer:
                writer.write_batch(DATA1, sheet_name="Done")
                writer.write_batch(failing_rows(DATA2), sheet_name="Broken")

    wb = load_workbook(filepath)
    assert wb.sheetnames == ["Done"]
    assert read_sheet(filepath, "Done") == [HEADER] + rows_of(DATA1)
    assert "Done" in caplog.text


def test_failed_later_batch_removes_whole_sheet(tmp_path):
    """A failure inside a later write_batch() to the same sheet drops that sheet."""
    filepath = tmp_path / "out.xlsx"
    with pytest.raises(RuntimeError, match="query died"):
        with ExcelWriter(file=str(filepath)) as writer:
            writer.write_batch(DATA1, sheet_name="Done")
            writer.write_batch(DATA1, sheet_name="Partial")
            writer.write_batch(failing_rows(DATA2), sheet_name="Partial")
    assert load_workbook(filepath).sheetnames == ["Done"]


def test_failed_write_in_with_block_removes_sheet(tmp_path):
    """write() failing inside a with block also drops its sheet."""
    filepath = tmp_path / "out.xlsx"
    with pytest.raises(RuntimeError, match="query died"):
        with ExcelWriter(failing_rows(DATA1), str(filepath)) as writer:
            writer.write()
    assert not filepath.exists()


def test_exception_with_no_sheets_saves_nothing(tmp_path):
    """No sheets + exception: skip the save, surface the real error, next run works."""
    filepath = tmp_path / "out.xlsx"
    with pytest.raises(RuntimeError, match="query died"):
        with ExcelWriter(file=str(filepath)) as writer:
            writer.write_batch(failing_rows(DATA1))
    assert not filepath.exists()

    ExcelWriter(DATA2, str(filepath)).write()
    assert read_sheet(filepath) == [HEADER] + rows_of(DATA2)


def test_exception_before_any_write_saves_nothing(tmp_path):
    """An error before anything is written (e.g. the first query fails) leaves no file."""
    filepath = tmp_path / "out.xlsx"
    with pytest.raises(RuntimeError, match="query died"):
        with ExcelWriter(file=str(filepath)):
            raise RuntimeError("query died")
    assert not filepath.exists()


def test_exception_keeps_left_over_sheets_and_warns(tmp_path, caplog):
    """On error, sheets from earlier runs survive and the warning lists both kinds."""
    filepath = tmp_path / "out.xlsx"
    make_workbook(filepath, sheet="Old")

    with caplog.at_level(logging.WARNING, logger="dbtk.writers.excel"):
        with pytest.raises(RuntimeError, match="query died"):
            with ExcelWriter(file=str(filepath)) as writer:
                writer.write_batch(DATA1, sheet_name="New")
                raise RuntimeError("query died")

    wb = load_workbook(filepath)
    assert sorted(wb.sheetnames) == ["New", "Old"]
    assert read_sheet(filepath, "Old") == [("keep",), ("me",)]
    assert read_sheet(filepath, "New") == [HEADER] + rows_of(DATA1)
    warning = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING][-1]
    assert "written this run: ['New']" in warning
    assert "left over from before: ['Old']" in warning


def test_exception_with_only_left_over_sheets_keeps_file(tmp_path):
    """A failing first query on an existing workbook doesn't damage it."""
    filepath = tmp_path / "out.xlsx"
    make_workbook(filepath, sheet="Old")
    with pytest.raises(RuntimeError, match="query died"):
        with ExcelWriter(file=str(filepath)) as writer:
            writer.write_batch(failing_rows(DATA1), sheet_name="New")
    assert load_workbook(filepath).sheetnames == ["Old"]
    assert read_sheet(filepath, "Old") == [("keep",), ("me",)]


def test_linked_writer_failed_batch_removes_sheet(tmp_path):
    """LinkedExcelWriter.write_batch() drops the sheet on failure too."""
    filepath = tmp_path / "out.xlsx"
    with pytest.raises(ValueError, match="Unknown LinkSource"):
        with LinkedExcelWriter(file=str(filepath)) as writer:
            writer.write_batch(DATA1, sheet_name="Done")
            writer.write_batch(DATA2, sheet_name="Broken", links={"id": "nope"})
    assert load_workbook(filepath).sheetnames == ["Done"]
