# dbtk/writers/csv.py

import csv
import logging
from decimal import Decimal
from typing import Union, List, Optional, Any, TextIO
from pathlib import Path

from .base import BatchWriter, to_string
from ..defaults import settings

logger = logging.getLogger(__name__)


class CSVWriter(BatchWriter):
    """CSV writer class that extends BatchWriter."""

    def __init__(self,
                 data=None,
                 file: Optional[Union[str, Path, TextIO]] = None,
                 headers: Optional[List[str]] = None,
                 write_headers: bool = True,
                 null_string: str = None,
                 compression: str = 'infer',
                 **csv_kwargs):
        """
        Initialize CSV writer.

        Args:
            data: Cursor object or list of records. Plain positional data
                (lists/tuples with no column names of their own) isn't
                accepted directly - attach names first with
                RecordShaper.from_tuples().
            file: Output file. If None, writes to stdout
            headers: Header row text. If None, checks data.description for original column names,
                    then falls back to detected column names. Useful when field names have been
                    normalized but you want original database column names in the CSV header.
            write_headers: Whether to include column headers
            null_string: String representation for null values
            compression: Compression type ('infer', 'gzip', 'bz2', 'lzma', or None)
            **csv_kwargs: Additional arguments passed to csv.writer
        """
        # Always convert to text for CSV output
        super().__init__(data, file, headers=headers, write_headers=write_headers,
                         compression=compression, **csv_kwargs)
        self.null_string = null_string or settings.get('null_string_csv', '')

    def to_string(self, obj: Any) -> Any:
        """Convert object to string for CSV output.
           Change settings['null_string_csv'] to change null value representation.

           int, float and Decimal are returned unchanged so csv.QUOTE_NONNUMERIC
           can tell they are numbers; csv.writer writes them with str(), so other
           quoting modes produce the same text as before. bool is converted to a
           string like any other value."""
        if obj is None:
            return self.null_string
        elif isinstance(obj, (int, float, Decimal)) and not isinstance(obj, bool):
            return obj
        else:
            return to_string(obj)

    def _write_data(self, file_obj) -> None:
        """Write CSV data to file object."""
        writer = csv.writer(
            file_obj,
            **self._format_kwargs
        )

        # Write headers if requested
        if self.write_headers and not self._headers_written:
            writer.writerow(self._get_headers())
            self._headers_written = True

        # Write data rows
        for record in self.data_iterator:
            row = self._row_to_tuple(record)
            writer.writerow(row)
            self._row_num += 1

def to_csv(data,
           file: Optional[Union[str, Path]] = None,
           headers: Optional[List[str]] = None,
           write_headers: bool = True,
           null_string: str = None,
           compression: str = 'infer',
           **csv_kwargs) -> None:
    """
    Export cursor or result set to CSV file.

    Args:
        data: Cursor object or list of records
        file: Output file. If None, writes to stdout
        headers: Header row text. If None, uses cursor.description or detected column names
        write_headers: Whether to include column headers
        null_string: String representation for null values
        compression: Compression type. 'infer' detects from file extension (.gz, .bz2, .xz).
                    Pass 'gzip', 'bz2', or 'lzma' to override, or None to disable.
        **csv_kwargs: Additional arguments passed to csv.writer

    Example:
        # Write to file
        to_csv(cursor, 'users.csv')

        # Write to stdout
        to_csv(cursor)

        # Custom delimiter
        to_csv(cursor, 'data.tsv', delimiter='\t')

        # Override header names
        to_csv(cursor, 'users.csv', headers=['User ID', 'Full Name', 'Email'])
    """
    with CSVWriter(
        data=data,
        file=file,
        headers=headers,
        write_headers=write_headers,
        null_string=null_string,
        compression=compression,
        **csv_kwargs
    ) as writer:
        writer.write()