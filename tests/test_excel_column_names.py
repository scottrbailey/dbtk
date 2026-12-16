"""ExcelWriter / LinkedExcelWriter accept original or normalized column names, consistently.

Original names are what the data reports (``'Student ID'``); normalized names
are the Record attribute form (``'student_id'``). Column rules (globs,
literals, ranges), ``links`` keys and ``LinkSource.key_column`` all accept
either form, case-sensitively.
"""

import logging
from pathlib import Path
from typing import Any, Dict, List, Type

import pytest
pytest.importorskip("openpyxl")

from openpyxl import load_workbook

from dbtk.record import Record
from dbtk.writers.excel import ExcelWriter, LinkedExcelWriter, LinkSource


def record_class(fields: List[str]) -> Type[Record]:
    """A throwaway Record subclass with the given original field names."""
    cls = type('TestRecord', (Record,), {})
    cls.set_fields(fields)
    return cls


StudentRec = record_class(['Student ID', 'Full Name', 'Score'])


def students() -> List[Record]:
    return [StudentRec(1, 'Aang', 90), StudentRec(2, 'Katara', 40)]


def widths(path: Path, sheet: str = 'Data') -> Dict[str, float]:
    """Column widths for A..C."""
    ws = load_workbook(path)[sheet]
    return {col: ws.column_dimensions[col].width for col in 'ABC'}


def write_with_columns(path: Path, rules: Dict[str, Any], rows: Any = None) -> None:
    with ExcelWriter(file=path, formatting={'columns': rules}) as writer:
        writer.write_batch(rows if rows is not None else students())


# ---------------------------------------------------------------------------
# Column rules
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('pattern', ['Student ID', 'student_id'])
def test_literal_matches_original_or_normalized(tmp_path, pattern):
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {pattern: {'width': 33}})
    assert widths(path)['A'] == 33


def test_literal_is_case_sensitive(tmp_path):
    """No case-insensitive step: 'student id' is neither the original nor the normalized name."""
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {'student id': {'width': 33}})
    assert widths(path)['A'] != 33


def test_glob_matches_normalized_name(tmp_path):
    """'*_id' now matches 'Student ID' through its normalized name."""
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {'*_id': {'width': 33}})
    assert widths(path)['A'] == 33


def test_glob_matches_original_name_case_sensitively(tmp_path):
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {'Full*': {'width': 33}, 'FULL*': {'width': 44}})
    assert widths(path)['B'] == 33


def test_glob_matching_both_forms_applies_once(tmp_path):
    """A column matching in both forms gets the rule once (no doubled style)."""
    writer = ExcelWriter(file=tmp_path / 'out.xlsx')
    col_fmt = writer._build_col_fmt_map(
        ['score'], col_rules=[('*', {'style': 'bold_style'})], normalized=['score'],
    )
    assert col_fmt[0]['style'] == 'bold_style'


@pytest.mark.parametrize('pattern', ['Student ID:Full Name', 'student_id:full_name', 'Student ID:full_name'])
def test_range_endpoints_accept_either_form(tmp_path, pattern):
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {pattern: {'width': 33}})
    w = widths(path)
    assert (w['A'], w['B']) == (33, 33)
    assert w['C'] != 33


def test_range_missing_endpoint_raises(tmp_path):
    path = tmp_path / 'out.xlsx'
    with pytest.raises(ValueError, match="Range start column 'nope' not found"):
        write_with_columns(path, {'nope:full_name': {'width': 33}})


def test_shared_format_skips_missing_literal_and_glob(tmp_path):
    """One formatting dict across sheets with different columns doesn't raise."""
    path = tmp_path / 'out.xlsx'
    fmt = {'columns': {'student_id': {'width': 33}, 'course_*': {'width': 44}}}
    courses = [{'course_code': 'AIR101'}]
    with ExcelWriter(file=path, formatting=fmt) as writer:
        writer.write_batch(students(), sheet_name='Students')
        writer.write_batch(courses, sheet_name='Courses')
    assert widths(path, 'Students')['A'] == 33
    assert widths(path, 'Courses')['A'] == 44


def test_dict_rows_match_normalized_name(tmp_path):
    """Plain dict rows are normalized with normalize_field_name()."""
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {'late_fee_usd': {'width': 33}}, rows=[{'Late Fee (USD)': 5}])
    assert widths(path)['A'] == 33


def test_literal_prefers_exact_original_over_normalized_collision(tmp_path):
    """Dict keys 'First Name' and 'first_name' both normalize to 'first_name':
    the literal picks the column whose original name is exactly 'first_name'."""
    path = tmp_path / 'out.xlsx'
    rows = [{'First Name': 'a', 'first_name': 'b'}]
    write_with_columns(path, {'first_name': {'width': 33}}, rows=rows)
    w = widths(path)
    assert w['A'] != 33
    assert w['B'] == 33


def test_record_collision_uses_records_own_normalized_names(tmp_path):
    """Record renames the colliding second field to 'student_id_2'; that name works."""
    cls = record_class(['Student ID', 'student id'])
    path = tmp_path / 'out.xlsx'
    write_with_columns(path, {'student_id_2': {'width': 33}}, rows=[cls(1, 2)])
    w = widths(path)
    assert w['A'] != 33
    assert w['B'] == 33


# ---------------------------------------------------------------------------
# LinkedExcelWriter: links keys and key_column
# ---------------------------------------------------------------------------

def link_target(cell) -> Any:
    return (cell.hyperlink.location or cell.hyperlink.target) if cell.hyperlink else None


@pytest.mark.parametrize('link_col, key_col', [
    ('Student ID', 'Student ID'),
    ('student_id', 'Student ID'),
    ('Student ID', 'student_id'),
    ('student_id', 'student_id'),
])
def test_links_and_key_column_accept_either_form(tmp_path, link_col, key_col):
    path = tmp_path / 'out.xlsx'
    with LinkedExcelWriter(file=path) as writer:
        writer.register_link_source(LinkSource('stu', source_sheet='Students', key_column=key_col,
                                               text_template='{Full Name}'))
        writer.write_batch(students(), sheet_name='Students', links={link_col: 'stu:internal'})
        writer.write_batch(students(), sheet_name='Detail', links={link_col: 'stu:internal'})
    wb = load_workbook(path)
    for sheet in ('Students', 'Detail'):
        cell = wb[sheet]['A2']
        assert cell.value == 'Aang'
        assert link_target(cell) == '#Students!A2'


def test_self_link_without_template_on_dict_rows_with_normalized_key_column(tmp_path):
    """No text_template: the key value is read via the resolved column, even for dict rows."""
    path = tmp_path / 'out.xlsx'
    rows = [{'Student ID': 7, 'Full Name': 'Toph'}]
    with LinkedExcelWriter(file=path) as writer:
        writer.register_link_source(LinkSource('stu', source_sheet='S', key_column='student_id'))
        writer.write_batch(rows, sheet_name='S', links={'student_id': 'stu:internal'})
    cell = load_workbook(path)['S']['A2']
    assert cell.value == '7'
    assert link_target(cell) == '#S!A2'


def test_unmatched_links_key_warns_and_writes_sheet(tmp_path, caplog):
    path = tmp_path / 'out.xlsx'
    with caplog.at_level(logging.WARNING, logger='dbtk.writers.excel'):
        with LinkedExcelWriter(file=path) as writer:
            writer.register_link_source(LinkSource('x', url_template='https://x/{Student ID}',
                                                   external_only=True))
            writer.write_batch(students(), sheet_name='S', links={'nope': 'x'})
    assert "links: column 'nope' not found on sheet 'S'" in caplog.text
    assert load_workbook(path)['S']['A2'].value == 1


def test_missing_key_column_raises_clearly_and_drops_sheet(tmp_path):
    path = tmp_path / 'out.xlsx'
    with pytest.raises(ValueError, match="key_column 'nope' not found on its source sheet 'Students'"):
        with LinkedExcelWriter(file=path) as writer:
            writer.write_batch(students(), sheet_name='Other')
            writer.register_link_source(LinkSource('stu', source_sheet='Students', key_column='nope'))
            writer.write_batch(students(), sheet_name='Students')
    assert load_workbook(path).sheetnames == ['Other']


def test_linked_writer_write_path(tmp_path):
    """write() (data on init) works on LinkedExcelWriter with column rules."""
    path = tmp_path / 'out.xlsx'
    LinkedExcelWriter(students(), path, formatting={'columns': {'student_id': {'width': 33}}}).write()
    assert widths(path)['A'] == 33
