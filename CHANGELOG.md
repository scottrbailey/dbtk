# Changelog

All notable changes to DBTK will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

### Added

- **Encryption key file `~/.config/dbtk.key`** — for headless servers without a keyring,
  and for jobs whose process environment may not carry `DBTK_ENCRYPTION_KEY` (e.g. a
  job scheduler that wasn't restarted after the variable was added). Lookup order is now
  `DBTK_ENCRYPTION_KEY` → key file → keyring; when a key file exists the keyring isn't
  touched, avoiding keyring errors on servers without D-Bus/Secret Service.
  - `dbtk store-key --file [key]` creates the file atomically with mode `600` and won't
    overwrite it without `--force` (which replaces it atomically).
  - Linux/macOS: a key file not owned by the current user, or accessible by group/other,
    is refused with a message giving the `chmod 600` command.
  - Windows: file modes don't reflect NTFS permissions, so the key file is only read from
    inside `%USERPROFILE%`, and `store-key --file` removes inherited permissions with
    `icacls` (best effort, with a warning if it fails). Permissions aren't checked when
    reading.
  - A key file that is refused or invalid raises instead of falling back to the keyring.
  - `dbtk checkup` reports the key file, which key source is in use, and whether env, key
    file and keyring keys agree. It no longer crashes when the keyring is installed but
    inaccessible.

- **Generated encryption keys never start with `-`** — about 1 in 64 Fernet keys did, and
  the command line read such a key as an option (`dbtk store-key -AbC…` failed with
  "unrecognized arguments"). Key generation now discards those and generates again.
  Existing keys are unaffected; for a key that starts with `-`, put `--` before it
  (`dbtk store-key -- -AbC…`) or use `--new-key=-AbC…`.

### Changed

- **`CSVWriter` with `quoting=csv.QUOTE_NONNUMERIC` no longer quotes numbers** — every
  value used to be turned into a string before `csv.writer` saw it, so `QUOTE_NONNUMERIC`
  quoted `int`, `float` and `Decimal` values too (it behaved like `QUOTE_ALL`).
  `CSVWriter.to_string()` now returns `int`, `float` and `Decimal` unchanged, so they are
  written unquoted. **Output changes for anyone already using `QUOTE_NONNUMERIC`.**
  `bool` is still written as a quoted string. `QUOTE_MINIMAL` (the default), `QUOTE_ALL`
  and `null_string` output are unchanged.

- **`ExcelWriter` / `LinkedExcelWriter` column names: original or normalized, everywhere** —
  column rules (`formatting['columns']` literals, globs and range endpoints), `links` keys
  and `LinkSource.key_column` now all accept a column's original name (`'Student ID'`) or
  its normalized Record name (`'student_id'`; for Record rows, the Record's own
  `_fields_normalized`, so collision names like `student_id_2` work). Previously each
  accepted only the original name, and `links`/`key_column` only in exact case, while
  templates and `conditional_style` callables already accepted both through the Record.
  **Output can change for existing reports:**
  - Column rules are now **case-sensitive**: a pattern must match the original or the
    normalized name exactly. `'email_address'` still matches `EMAIL_ADDRESS` (via its
    normalized name), but `'Student id'` no longer matches `'Student ID'`.
  - Globs match either form, so `'*_id'` now also matches `'Student ID'`, and
    `'resv_*'` matches `'Resv. Date'`. Columns with spaces or punctuation in their names
    may pick up rules they didn't before.
  - Matching uses `fnmatch.fnmatchcase`, so results no longer depend on the OS.
  - A literal that is one column's original name and another's normalized name picks the
    original (same as `record['name']`).

### Fixed

- **`LinkedExcelWriter` name handling** — a `links` key that matches no column now logs a
  warning instead of silently adding no links. A `key_column` missing from its source
  sheet raises a `ValueError` naming the LinkSource and the available columns, instead of
  a bare `KeyError`.

- **`ExcelWriter(data, file).write()` now saves the workbook** — without a `with` block,
  `write()` returned the right row count but never saved, leaving a 0-byte file. This is
  the one-shot usage shown in the Excel docs. Inside a `with` block, `write()` still leaves
  saving to exit, so `write_batch()` can follow it.

- **`ExcelWriter` no longer leaves an empty file behind** — the writability check at init
  created an empty file and kept it, so a run that was killed, or failed outside a `with`
  block, broke the next run with "not a valid Excel workbook". The probe file is now
  created with `'xb'` (it can't truncate a file another job just created) and deleted
  straight away. An existing 0-byte file is treated as a new workbook. An existing
  non-empty file is never deleted or altered by the check, which still raises
  `PermissionError` at init when the file is locked (e.g. open in Excel).

- **`ExcelWriter` failure handling** — completed sheets survive a failure and half-written
  sheets don't:
  - If `write_batch()` (or `write()`) fails while writing, that sheet is removed from the
    workbook and the error is re-raised. Applies to `LinkedExcelWriter` too.
  - If a `with` block exits with an exception and no sheets remain, nothing is saved.
    Previously openpyxl wrote ~3 KB of junk, the real error was masked by an `IndexError`,
    and the next run failed with a `KeyError`.
  - Otherwise the workbook is saved and a warning lists the sheets written this run and
    the sheets left over from earlier runs.
  - Note: if a query fails *between* batches to the same sheet, the partial sheet is kept,
    because the writer can't tell it's incomplete. Jobs sharing one workbook must run one
    after another: each writer loads and saves the whole file, so the last save wins.

---

## [0.9.1] - 2026-10-22

### Added

- **`dbtk.utils.expire_files(src_dir, days_old, pattern='*', archive_dir=None, dry_run=False)`**
  — general-purpose delete-or-archive-by-age utility for the "clear out files past a
  retention window" pattern that integration jobs end up hand-rolling over and over.
  Without `archive_dir`, matching files older than `days_old` are deleted; with it,
  they're moved there instead (a name collision at the destination leaves the source
  file in place rather than overwriting). `dbtk.cleanup_old_logs()` is now a thin
  wrapper around this function.

- **`setup_logging()` gained `format`, `timestamp_format`, and `filename_format`
  keyword arguments** — previously these three `logging.*` config settings could only
  be set in `dbtk.yml`, with no way to override them per-script like the other five
  settings (`log_dir`, `level`, `split_errors`, `console`, plus the new `script_name`).
 
- **Generalized encrypted parameter support** — any connection config key prefixed with
  `encrypted_` is now decrypted at connection time and stored under the bare key name
  (e.g. `encrypted_private_key_file_pwd` → `private_key_file_pwd`). Previously only
  `encrypted_password` was handled. `migrate_config()` re-encrypts all such keys, and
  `_validate_connection_params(config_only=True)` keeps them without warnings. Note that
  `encrypt_config_file()` still only encrypts `password`; other values must be encrypted
  with `encrypt_password()` and added to the config by hand.

### Changed

- **`RecordShaper` always emits Records** — dict and namedtuple rows are converted to
  Records as they're read, so a bare `RecordShaper`, a no-op step, and a step that changes
  something all yield the same type. Record rows pass through untouched. Plain tuples now
  raise `TypeError` (pointing at `from_tuples()`) as soon as iteration starts, even with no
  method called.

- **`RecordShaper` matches original or normalized column names** — `select()`,
  `exclude()`, and `rename()` dict keys now accept either form, the same way
  `record['...']` does. Previously only original names matched, so a column named
  `Start Year` couldn't be selected as `start_year`. An exact original-name match wins over
  a normalized one, and output columns keep their original names.

- **`RecordShaper.rename()` accepts a function** — `rename(fn)` calls `fn` once per column
  with its current name and uses the returned name, or keeps the name if the result is
  falsy. The function runs when `rename()` is called, not per row. An exception from it is
  re-raised as `ValueError` naming the column, and a non-string, truthy return value raises
  `TypeError`.

- **`RecordShaper` is now an iterator** — `next(shaper)` returns one row at a time, and a
  `for` loop continues where `next()` left off, matching readers and cursors. An exhausted
  `RecordShaper` now yields nothing on a second pass instead of raising. Other steps in the
  same chain still raise `RuntimeError` once one step has started reading.

- **`RecordShaper` retires a step once a method is chained from it** — iterating a step
  that `select()`/`exclude()`/`rename()` was called on raises `RuntimeError` naming the
  method, so `shaper.rename(...)` without keeping the result fails loudly instead of
  silently writing un-renamed data. Calling those methods after reading has started also
  raises. `.columns` still works on a retired step.

- **`RecordShaper.rename({})` and `exclude([])` are now no-ops** instead of raising
  `ValueError`, so mappings and drop-lists built in code don't need an emptiness check.
  `select([])` still raises.

- **`RecordShaper` raises instead of silently de-duplicating column names** — a `rename()`
  that would give two columns the same name, a `select()` that names the same column twice,
  or a `rename()` mapping with two keys for the same column now raises `ValueError`.
  Previously the output Record class renamed the duplicate to `name_2` and logged a warning.

- **`cleanup_old_logs()` no longer accepts a `retention_days` parameter.** Retention is
  now config-only (`logging.retention_days` in `dbtk.yml`, default 30) — a per-script
  override made it too easy for one job to quietly shorten everyone else's log
  retention. `setup_logging()` never accepted `retention_days` and still doesn't.

### Fixed

- **Dotted table names in `table_metadata()` / `column_defs_from_db()`** — all four
  dialects now parse names through one shared `DatabaseDialect.split_table_name()`:
  - **SQL Server** supports `schema.table` and `database.schema.table`; a three-part name
    reads that database's catalog views (`[db].information_schema...`, `[db].sys...`).
    Previously a dotted name was passed through whole and found no columns.
  - **PostgreSQL** supports `schema.table`, and `database.schema.table` when the database
    is the one you're connected to; any other database raises `ValueError`, since
    PostgreSQL can't read another database's catalog over the same connection.
    Previously a three-part name lost its schema entirely.
  - **MySQL** supports `database.table` (in MySQL a schema is a database). **Oracle**
    supports `schema.table`. Both raise `ValueError` for longer names, as does
    BulkSurge's Oracle direct-path load. Previously SQL Server and MySQL passed dotted
    names through whole.
  - Unqualified names are resolved the way the database itself would resolve them in a
    query — PostgreSQL through `search_path` (`to_regclass()`), SQL Server through the
    user's default schema and then `dbo` (`OBJECT_ID()`) — instead of matching a table of
    that name in every schema. A table that isn't found that way still falls back to
    matching any schema.

- **Same-named tables in different schemas no longer cross-match** — the PostgreSQL and
  SQL Server column queries joined primary-key constraints and the system catalogs on
  table name only. With `public.users` and `audit.users` both present, metadata for one
  could pick up the other's columns, primary-key flags, and column comments. Every join
  now matches on schema as well.

- **`Table.get_column_definitions()` now quotes the table name** with `quote_identifier()`,
  matching every other SQL statement `Table` generates. A name that needs quoting
  (spaces, mixed case) previously failed in the introspection query.


### Documentation

- **RecordShaper documented in place of the removed column-shaping functions** — the
  "Working with Streaming Records" guide, readers/writers guides, and API reference still
  described `select_columns()`/`exclude_columns()`/`rename_columns()`/`tuples_to_records()`
  after their 0.9.0 removal. They now cover `RecordShaper`, including `strict=False` and
  single-pass behavior. The removed `columns=` writer parameter was also dropped from the
  documented signatures.
---

## [0.9.0] - 2026-10-13

### Added

- **`dbtk.record.RecordShaper`** — chainable, single-pass column shaping for a
  stream of dict/Record/namedtuple rows (or a cursor): `select()`, `exclude()`,
  `rename()`, and the classmethod `from_tuples()` for naming positional data.
  Each call returns a new instance rather than mutating in place, and
  validates column names eagerly against the schema *at that point in the
  chain* — a rename followed by a select against the new name works, but the
  old name no longer does, since the point of the whole design is to catch
  exactly that class of mistake instead of silently reading the wrong column.
  A shared consumed-flag spanning an entire lineage (the root plus every
  stage chained from it, including forks) raises `RuntimeError` on reuse
  rather than silently returning partial or empty results. `select()`/
  `exclude()`/`rename()` take `strict: bool = True`; pass `False` to tolerate
  unknown column names instead of raising. Deliberately not exported from
  `dbtk.__init__` — it's a reach-for-it-when-needed tool, not a default-path
  one; import via `dbtk.record.RecordShaper`.

### Changed

- **`_row_num` on readers now reflects true source-file position** — previously
  computed as `skip_rows + <count of records that passed filters>`, which only
  matched a row's actual position in the source file when nothing along the way
  was filtered out. It's now `skip_rows + <count of rows read from the post-skip
  stream, filtered or not>`, so it stays useful for tracing a problem row back to
  its place in the source file even when `add_filter()` is combined with
  `skip_rows`. If code relied on `_row_num` as a count of records returned rather
  than a file position, this changes its value once filters are involved.

- **`Table` now raises `ValueError` on a duplicate `bind_name`** — two columns
  whose names sanitize to the same SQL bind placeholder previously collided
  silently, with one column's value overwriting the other's in the generated
  statement. This is now caught at construction time.

- **BREAKING: `dbtk.writers.select_columns()` / `exclude_columns()` /
  `rename_columns()` / `dbtk.record.tuples_to_records()` removed** — added in
  0.8.8, now fully superseded by `RecordShaper` (`.select()`/`.exclude()`/
  `.rename()`/`.from_tuples()`), which closes a validation gap the free
  functions had no way to address when chained: each one only ever saw the
  original source's columns, never the output of an earlier step, so
  `select_columns(rename_columns(rows, {...}), [...])` could validate against
  a name that the rename had already replaced.
  `RecordShaper(rows).rename({...}).select([...])` replaces that pattern and
  additionally enforces single-pass consumption.

- **BREAKING: `columns=` removed from `BaseWriter`, `CSVWriter`,
  `JSONWriter`, `NDJSONWriter`, `XMLWriter`, and `XMLStreamer`** — previously
  let positional (plain list/tuple) data be named directly at the writer;
  replaced by `RecordShaper.from_tuples()`, so there's one way to attach
  names to positional data instead of two. Positional data with no attached
  names now raises `TypeError` pointing at `RecordShaper.from_tuples()`
  instead of silently generating `col_001`/`col_002`/... headers — but only
  when those names would actually be displayed (`write_headers=True`, or a
  format like JSON/XML/NDJSON that's inherently name-keyed on every row and
  so never exposes `write_headers` at all). `write_headers=False`, or an
  explicit `headers=` override, both still work with unnamed positional
  data, since neither case has anything to protect the user from.
  `FixedWidthWriter`'s own `columns: List[FixedColumn]` (the column
  *definition*, not a name override) is unaffected, and `ExcelWriter`/
  `DatabaseWriter` never exposed `columns=` to begin with.

- **`FixedColumn` moved from `dbtk.utils` to `dbtk.record`** — it was never a
  general-purpose utility; it's a fixed-width column spec used only by
  `FixedWidthRecord`/`fixed_record_factory` (already in `dbtk.record`) and the
  fixed-width readers/writers, which already depended on `dbtk.record` for
  those. Update `from dbtk.utils import FixedColumn` to
  `from dbtk.record import FixedColumn`.

- **`FixedColumn`, `FixedWidthRecord`, `fixed_record_factory` no longer
  exported from `dbtk.__init__`** — specialized fixed-width/EDI tooling that
  the package's own documented usage never reaches for at the root; still
  available via `dbtk.record.*`.

### Fixed

- **Record subclasses were missing `__slots__`** — every dynamically generated
  `Record`/`FixedWidthRecord` subclass (used by cursors, readers, writers, and
  ETL) omitted `__slots__ = ()`, so each instance carried an unused `__dict__`
  alongside the slotted storage `Record` is designed around. Fixed across all
  dynamic subclass sites and on `FixedWidthRecord` itself.

- **`Record.__repr__()` disagreed with `str()`/`to_dict()`** — a field removed
  with `pop()` still appeared in `repr()` (`pop()` only hides it from name-based
  access; the value stays in the backing list) while every other view of the
  record hid it. `repr()` now agrees with the rest.

- **`BaseWriter._row_to_tuple()` read `Record` values by position instead of
  by name** — `Record` is itself a `list` subclass, so
  `isinstance(record, (list, tuple))` always matched it, same as genuinely
  positional data. Invisible whenever a writer's column list happened to
  match the record's own field order (the common case), but any mismatch —
  e.g. a manually reordered `self.columns`, or a later record whose field
  order didn't match the one the writer detected its columns from — silently
  wrote values under the wrong header instead of raising or correcting.
  `_row_to_dict()` already handled this correctly (checks `.keys()` before
  falling back to `isinstance(list, tuple)`); `_row_to_tuple()` now follows
  the same dispatch order. Affects `CSVWriter` and `ExcelWriter`, the two
  writers that call `_row_to_tuple()`.

- **`Table.__init__` mutated the caller's `columns` dict** — column definitions
  passed in were modified in place and kept live via the `columns` property, so
  reusing the same column spec for a second `Table` — including `DataSurge`'s own
  temp-table merge step — could pick up state left over from the first. Each
  column definition is now copied before use.

- **`Table.last_error` could hold a stale value** — it was only set when a row
  raised a real database error, so an error from an earlier row could still be
  sitting there when a later row simply failed a "requirements met" check. It's
  now set on every non-zero `execute()` return.

- **`DataSurge.total_read` never incremented** — the insert/update/delete/merge
  path (`_execute_batches`) reads its source directly rather than through the
  counters `BulkSurge` uses, so the documented "rows read from source" total
  stayed at zero for `DataSurge`. Now tracked correctly.

- **`DataSurge`'s temp-table merge understated skip counts** — rows skipped for 
  missing required fields were counted as loaded,
  and the run's skip statistics were computed on a throwaway internal object
  instead of being carried back onto the `DataSurge` instance the caller holds.
  Both are now accurate and visible on the outer instance.

- **`DataSurge(pass_through=True)` still ran full transformation** — the flag
  wasn't checked on the insert/update/delete/merge path, so raw tuples raised
  `AttributeError` and same-shape source records went through the full
  field-mapping pipeline regardless of the setting. `pass_through` now does what
  it says.

- **`BulkSurge` external loaders (Oracle SQL\*Loader, SQL Server BCP, MySQL
  `LOAD DATA`) failed** — each called an internal `dump()` helper
  with a keyword argument (`file`) that doesn't match its actual parameter name
  (`filename`); a catch-all `**kwargs` absorbed the typo instead of raising it
  at the call site, so it only surfaced as a confusing "multiple values for
  keyword argument" error at write time. All three call sites are corrected. A
  related issue in the same path — `dump()` rejecting its `headers` argument
  whenever the caller also passed `write_headers=False` — is fixed alongside it.

- **`BulkSurge`'s COPY-based Postgres load could leave a partial batch that a
  later, unrelated `commit()` would make permanent** — when the background
  writer thread feeding `copy_expert()` failed partway through, the rows it had
  already streamed were well-formed and remained in the open transaction;
  Postgres has no way to distinguish that from a normal end of input. The load
  path now rolls back explicitly before re-raising, matching what the psycopg3
  COPY path already did via its context manager.

- **`BulkSurge`'s internal queue buffer could recurse until `RecursionError`, or
  hang indefinitely** — the read side retried on an empty queue via a recursive
  call instead of a loop, and the write side had no way to notice the buffer had
  been closed once nothing remained to drain it. Both are now plain loops that
  respond to the buffer's closed state.

- **Postgres/ODBC connection strings broke on passwords containing a space or
  semicolon** — neither `_get_connection_string()` (libpq) nor
  `_get_odbc_string()` (ODBC) quoted values, so a password with a space produced
  a DSN parse error instead of a clean authentication failure, and a semicolon
  in an ODBC value silently split into an extra, bogus parameter. Both now quote
  values per their format's own rules.

- **Ragged CSV/Excel rows could lose their `_row_num`** — a source row with more
  columns than the header overflowed past where `_row_num` was appended, and the
  subsequent truncate-to-header-width step cut the row number back off instead
  of the extra data. Row padding/truncation now happens before `_row_num` is
  appended.

- **Readers could crash on `null_values` comparison against list-valued
  fields** — an unflattened JSON/XML array value in a row raised
  `TypeError: unhashable type: 'list'` when compared against `null_values`.
  Since `null_values` are always strings, no such value could ever have matched
  one anyway; the check is now wrapped defensively.

- **`NDJSONReader` required a seekable file** — schema discovery rewound the
  file with `seek(0)`, which fails on a genuine stream (piped stdin, an HTTP
  response body) even though the reader's own documentation describes that as
  supported. It now buffers the sample it reads instead of seeking, and replays
  it before continuing the live stream.

- **ZIP encoding detection could sample the wrong archive member** —
  `encoding='detect'` on a multi-file ZIP always inspected the first member
  regardless of which one was actually being opened. The requested member is
  now the one sampled.

---

## [0.8.9] - 2026-08-18

### Fixed

- **`process_sql_parameters()` mistook colons inside string literals/comments for bind
  placeholders** — e.g. `to_char(act.start_date, 'FMHH:FMMIAM')` made dbtk treat
  `:FMMIAM` as a bind parameter, and oracledb raised `DPY-4008: no bind placeholder
  named ":FMMIAM" was found`. Parameter detection and substitution now skip over
  single-quoted string literals and `--`/`/* */` comments. As a second layer of
  protection, the `:name` pattern also now requires the colon not be glued to a
  preceding identifier/digit (`(?<![:\w]):(\w+)` instead of `(?<!:):(\w+)`), so a
  format mask like `'FMHH:FMMIAM'` is never mistaken for a placeholder even outside a
  literal, while unspaced binds (`id=:id`, `VALUES(:a,:b)`) and the PostgreSQL `::`
  cast operator continue to work correctly.

- **`cursor.execute_file()` passed an empty tuple `()` instead of an empty dict `{}`
  when called with no `bind_vars`** — for named-paramstyle cursors (Oracle, psycopg)
  this bypassed `prepare_params()`, which normally returns the empty container shape
  matching the cursor's paramstyle. A query with zero real bind placeholders would
  then be executed with a tuple against a driver cursor configured for named/dict
  binding, which some driver builds reject with `TypeError: expecting a dictionary,
  sequence or keyword args`. `prepare_file()`/`PreparedStatement.execute()` were
  unaffected since they already built `{}` in this case. `execute_file()` now always
  routes through `prepare_params()` so the two agree.

## [0.8.8] - 2026-07-20

### Added

- **Oracle DB object/collection columns auto-converted at fetch time** — when a query
  returns an Oracle `OBJECT` type column, the cursor now converts it to a Python `dict`
  keyed by attribute name. `VARRAY` and nested `TABLE` collection columns are converted
  to a Python `list`. Conversion is recursive, so nested objects are fully unwound.
  Detection is done once per query by inspecting `cursor.description`; queries with no
  object columns have zero per-row overhead. Postgres arrays and JSON columns (which
  already arrive as native Python types) are unaffected.

- **`cursor.native_cursor` and `connection.native_connection`** — read-only properties
  that expose the underlying driver cursor and connection objects for driver-specific
  operations that dbtk doesn't wrap.

- **`db.cursor(add_row_num=True)`** — brings the reader family's `add_row_num` field to
  database cursors too. Adds a `_row_num` field (1-based position within the current
  result set) to each record; the counter is shared across `fetchone()`/`fetchmany()`/
  `fetchall()` regardless of how they're mixed, and resets on every `execute()`/
  `executemany()`. Settable per-call (`db.cursor(add_row_num=True)`) or per-connection via
  `cursor_settings`/YAML config, same as `batch_size`/`debug`/`return_cursor`. Off by
  default: `BulkSurge`'s `pass_through=True` mode forwards Record values positionally into
  the target's bind parameters, so an extra trailing field there would mismatch the
  parameter count.

- **`dbtk.writers.select_columns()` / `exclude_columns()` / `rename_columns()`** — lazily
  reshape a row stream before it reaches a writer, without materializing the source or adding
  `exclude=`/`headers=` params to every writer. Each does one job: `select_columns(rows,
  col_names)` is an allow-list that also sets output order; `exclude_columns(rows, col_names)`
  is a block-list (list/tuple/set — order doesn't matter) that preserves source order;
  `rename_columns(rows, mapping)` relabels only the columns in `mapping` and passes everything
  else through unchanged, in place (a falsy mapping value is a no-op for that column). All
  three work on self-describing rows (cursors, `Record`, dict, namedtuple), inferring column
  names from the first row, and compose freely — e.g.
  `rename_columns(exclude_columns(rows, [...]), {...})`. For raw list/tuple rows with no
  column names of their own, convert first with the new **`dbtk.record.tuples_to_records()`**
  (also re-exported from `dbtk.writers`); a falsy entry in its `columns` list drops that
  position from the output entirely instead of naming it, for filler/padding data. All four
  yield `Record` objects built via a shared `itemgetter`-based fast path, so per-row cost stays
  low.

### Changed

- **BREAKING: `add_row_num` now defaults to `False` on every reader** (`CSVReader`,
  `ExcelReader`, `XLSReader`, `JSONReader`, `NDJSONReader`, `XMLReader`, `DataFrameReader`) —
  previously only `FixedReader`/`EDIReader` defaulted to `False` (fixed-width files have
  explicit column specs, making row numbers less useful there); the rest defaulted to `True`.
  `_row_num` is a real field, not cosmetic — it flows into `.keys()`/`.to_dict()`/iteration
  like any other column, and since writers derive their output columns from the first
  record when no explicit `columns=` is given, it previously leaked into default CSV
  headers, JSON/XML/Excel output, and `DatabaseWriter`/`cursor_to_cursor`'s generated
  `INSERT` column list (already called out as a footgun in the writers docs). `Table`/
  `DataSurge`/`BulkSurge` are unaffected — they only pull explicitly mapped fields, so this
  doesn't change generated SQL through that path. If you relied on the previous default,
  pass `add_row_num=True` explicitly.

### Fixed

- **Empty Excel header cells produced `None` in `record._fields`** — `cell.value` is
  `None` for blank header cells; `set_fields` now replaces `None` and empty strings with
  `'col'` before deduplication, so multiple unnamed columns become `col`, `col_2`,
  `col_3`, etc. and `_fields` never contains `None`.


- **`dbtk generate-key` did not print the key** — the key was returned but never printed
  to stdout, leaving users with only the instructional message and no key to copy.

- **`dbtk config-setup` raised an unhelpful error without keyring** — when `keyring` is
  not installed and the user accepted the default option (store in keyring), the command
  silently returned with a print message. It now raises a `RuntimeError` with clear
  instructions on all three paths forward.

- **`export DBTK_ENCRYPTION_KEY='key'` printed literally** — the f-string interpolation
  was missing, so the env var export instruction showed the word `key` instead of the
  actual generated key value.

- **`~` not expanded in logging directory path** — `Path(log_dir)` does not resolve `~`;
  `expanduser()` is now called in both `setup_logging` and `cleanup_old_logs`.

- **Env vars not expanded in `get_setting()`** — `${VAR}` syntax worked in connection
  configs but not in other settings (e.g. `logging.directory`). `get_setting()` now
  recursively expands env var references in all string values and dicts it returns.

- **`dbtk checkup` showed duplicate `usaddress` and listed `polars` on Python < 3.8** —
  `python_version` markers in optional dependency metadata were ignored, so both the
  `< 3.7` and `>= 3.7` variants of `usaddress` appeared and `polars` (which requires
  Python 3.8+) was shown as missing on older Pythons. Markers are now evaluated against
  the running Python version.

- **`setup_logging` produced unhelpful log filenames in interactive sessions** —
  `sys.argv[0]` in `python -c`, ipython, and Jupyter kernels produces an empty or
  meaningless stem (e.g. `ipykernel_12345`), resulting in filenames like
  `_20260616_143022.log`. These are now detected and replaced with `interactive`.

- **`to_csv(cursor)` to stdout printed entire result set** — the 20-row preview cap was
  applied in `BaseWriter.__init__` but `CSVWriter` (and all `BatchWriter` subclasses)
  go through `BatchWriter.__init__` → `_lazy_init()` instead, bypassing the limit. The
  cap is now applied in `_lazy_init` so it works for all input types.

---

## [0.8.7] - 2026-06-04

### Added

- **`encoding='detect'` for all text-based readers** — pass `encoding='detect'` to
  `get_reader()` or `open_file()` to auto-detect file encoding via `charset-normalizer`.
  Reads a 32 KB sample of raw bytes before opening, works transparently through gzip, bz2,
  lzma, and zip decompressors. Falls back to `utf-8-sig` with a warning if
  `charset-normalizer` is not installed. Useful when sources inconsistently export
  UTF-8 vs Windows-1252/latin-1 (e.g. Excel "CSV UTF-8" vs "CSV").

- **`charset-normalizer>=2.0`** added to `dbtk[recommended]` and `dbtk[all]` pip extras.

- **OCI cloud native authentication for Oracle** — `oracledb >= 4.0` connections now support
  Oracle Cloud Infrastructure auth via `extra_auth_params`, eliminating the need for a
  username or password:
  - **Resource Principal** (`auth_type: ResourcePrincipal`) — for code running inside OCI
    (compute instances, functions, containers); identity is provided automatically by the
    OCI runtime.
  - **Session Token** (`auth_type: SecurityToken`) — for code running outside OCI,
    authenticating via OCI IAM; reads token and key from `~/.oci/config` by default.
  - `extra_auth_params` is passed through as a dict directly to `oracledb.connect()`.
    The `oracledb.plugins.oci_tokens` plugin is imported automatically at connect time.
    A clear error is raised if the installed oracledb version is below 4.0.
  - The `user` argument to `dbtk.database.oracle()` is now optional.

### Changed

- **`format_number` renamed to `format_digits`** — the function formats digit strings
  using a `#`-placeholder pattern (phone numbers, SSNs, etc.) and has nothing to do with
  numeric formatting. The old name was misleading and attracted incorrect documentation.

- **`bytes` removed as a cast type from `fn_resolver`** — `bytes(n)` produces n null bytes
  and `bytes(str)` requires an encoding argument that cannot be passed in the shorthand
  syntax. Neither form is useful in an ETL context. Use `int.to_bytes:+n:byteorder` (which
  casts to `int` first) if byte conversion is genuinely needed.

- **`parse_list` removed** — the auto-delimiter detection raised `ValueError` on ambiguous
  input and only covered comma, tab, and pipe. Use the `str.split:delimiter` cast-and-call
  shorthand instead (e.g. `'str.split:|'`).

### Fixed

- **`ExcelWriter` LOB column handling** — `*LOB` columns (cx_Oracle, oracledb) now correctly
  call `.read()` before cell assignment when `preserve_types=True`. Previously openpyxl
  received the raw LOB object and raised an error.

---

## [0.8.6] - 2026-05-18

### Added

- **`fn_resolver` unified shorthand engine** — replaced the 200-line `if startswith(...)` dispatch
  table with a single clean function supporting two dispatch paths:
  - **Direct path** — named functions (`maxlen`, `split_and_get`, `coalesce`, `indicator`,
    `digits`, `nth`, date/time parsers, etc.) called as `fn(value, *params)`.
  - **Cast-and-call path** — `type.method:arg1:arg2` syntax (e.g. `str.upper`,
    `str.rjust:+10:0`, `int.to_bytes:+4:little`, `bytes.hex`). The value is cast to the
    named type and the method is called with the supplied arguments.
  - `_parse_param` handles sentinel strings (`True`/`False`/`None`), non-negative integers
    (`+N`), and negative integers (`-N`), converting them to their Python equivalents before
    dispatch.

- **`ValidationCollector(return_col=...)`** — a single `return_col` parameter replaces the
  separate `desc_field` + `return_desc` pair. Pass `None` (default) to always return the raw
  code; pass a field name (e.g. `'title'`) to extract that field from the lookup result for
  existing codes and return `None` for new codes. This matches `TableLookup.return_col`
  vocabulary and makes FK-column semantics explicit: an unknown code has no description yet.

- **`ValidationCollector` unified storage shape** — `existing` now stores the raw lookup
  result (dict, scalar, or tuple) rather than a pre-extracted description string. Field
  extraction via `_extract_col` happens at call time, preserving all columns from multi-column
  lookups. `added` follows the same convention: `None` until annotated by `collect_new`,
  then the annotation dict.

- **`examples/data_load_ipeds_completions.py`** — new runnable ETL example loading NCES IPEDS
  degree-completion data. Demonstrates `IdentityManager` for UNITID → `institution_id`
  resolution, `ValidationCollector` with `CACHE_PRELOAD` for zero-per-row CIP code validation,
  and — critically — how to retain batched `executemany` throughput even when identity
  resolution forces a row-by-row loop.

- **IPEDS entry in `examples/README.md`** — documents the new example alongside the existing
  IMDB and baseball entries.

- **`polars` in pip extras** — `polars>=1.0` (gated on `python_version>='3.8'`) added to both
  `pip install dbtk[recommended]` and `pip install dbtk[all]`.

### Changed

- **`get_list_item` renamed to `split_and_get`** — more descriptive name that matches the
  shorthand spelling. The function now calls `int(index)` internally so the `+` prefix is not
  required in shorthands: `'fn': 'split_and_get:0'` works without `+0`.

- **`ValidationCollector` comma-separated input with `return_col`** — new codes are dropped
  from the joined output rather than included as bare code strings. Input `'A,NEW,B'` with
  existing codes `A` and `B` returns `'Alpha,Beta'`, not `'Alpha,NEW,Beta'`.

- **`lower`/`upper`/`strip`/`lstrip`/`rstrip` removed from `fn_resolver` direct dict** —
  these are now exclusively cast-and-call: `'str.lower'`, `'str.upper'`, `'str.strip'`, etc.
  The cast form is safer as it coerces the value to `str` before calling the method.

### Fixed

- **`Table` `no_update` attribute ignored in 0.8.5** — `calc_update_excludes` was merging
  onto the existing `_update_excludes` set with `|=` instead of replacing it, so a re-run
  after the first `set_values` call could leave `no_update` columns in UPDATE/MERGE statements.
  The method now rebuilds the full exclusion set from scratch on each call.

- **`column_defs_from_db` — `db_fn` typo generated unusable column config** — the
  auto-timestamp heuristics (columns ending in `_at`, MySQL `created_at`/`updated_at`, SQL
  Server `CreatedDate`/`ModifiedDate`) wrote `{'db_fn': '...'}` into the output. The Table
  class only recognises `db_expr`; `db_fn` was silently ignored. Fixed to `db_expr` across
  all three dialects.

- **`column_defs_from_db` — `numeric`/`decimal` columns with integer scale mapped to `'float'`**
  — PostgreSQL and SQL Server now fetch `numeric_scale` and map `numeric(n,0)` / `decimal(n,0)`
  to `'int'`, matching the Oracle fix from earlier in this release. Unconstrained `numeric` and
  any positive scale remains `'float'`.

- **`column_defs_from_db` — MySQL `tinyint(1)` mapped to `'int'` instead of `'bool'`** —
  MySQL conventionally uses `tinyint(1)` for boolean columns. The query now fetches
  `column_type` (which includes the width) and maps `tinyint(1)` to `'bool'` while other
  tinyint widths remain `'int'`.

- **`ValidationCollector` new-code return value with `return_col`** — new codes now return
  `None` instead of the raw code string when `return_col` is set. This is correct for FK
  columns where an unknown code has no associated description yet.

---

## [0.8.5] - 2026-05-13

### Added

- **`BulkSurge` support for psycopg3** - that uses psycopg3's `cursor.copy()` context-manager API. 
  No background thread or `DequeBuffer` is needed; CSV batches are written directly via `copy.write()`. 
  The psycopg2 path is unchanged.

### Fixed

- **`'field': '*'` columns excluded from updates** — `Table.calc_update_excludes` was treating
  `'*'` as a missing field name and silently dropping these columns from UPDATE/MERGE statements.
  The `'*'` sentinel passes the entire record to the transform function and is always present.

- **`dbtk config-setup` encryption key not usable during wizard** — after generating
  and storing a new key in the system keyring, `has_keyring_key` was not updated, so
  `can_encrypt` remained `False` for the remainder of the wizard and passwords were
  always offered as plaintext even though the key was ready.

- **`dbtk encrypt-config` requires explicit config file argument** — when called
  without an argument the function received `None` and crashed on `open(None)`. It
  now searches the standard config locations (`./dbtk.yml`, `./dbtk.yaml`,
  `~/.config/dbtk.yml`, `~/.config/dbtk.yaml`) and reports a clear message if none
  is found.

- **`~` not expanded in config file paths** — paths containing `~` (e.g.
  `dbtk encrypt-config ~/.config/dbtk.yml`) were not expanded, causing a
  `FileNotFoundError`. Both `encrypt_config_file` and `ConfigManager._find_config_file`
  now call `Path.expanduser()`.

- **`dbtk store-key --force` flag ignored** — `args.force` was not forwarded to
  `store_key()`, so passing `--force` had no effect.

- **`encrypt-config` and `migrate-config` sort keys alphabetically** — `yaml.safe_dump`
  was called without `sort_keys=False` in `encrypt_config_file` and `migrate_config`,
  reordering all keys alphabetically on save. Key order is now preserved (matching the
  behaviour of `setup_config`).

- **`examples/bulk_load_imdb_subset[_pg].py` fails with add_filter call** — An earlier refactor 
  replaced polars `filter` with dbtk's `add_filter`, causing example scripts to fail.
  

---

## [0.8.4] - 2026-05-07

### Added

- **`ExcelWriter` / `LinkedExcelWriter` `formatting` parameter** — a single dict
  controls all worksheet presentation without touching openpyxl directly. Keys:

  - `styles` — named style definitions (`bg_color`, `font`, `number_format`,
    `alignment`). Eight built-in styles are pre-registered on every workbook:
    `date_style`, `datetime_style`, `hyperlink_style`, `bold_style`,
    `header_vert_style` (bold + 90° centred), `currency_style`, `percent_style`,
    `comma_style`. Declaring a reserved name logs a `WARNING`.
  - `columns` — wildcard pattern → properties (`format`, `header_format`, `width`,
    `hidden`). Patterns are matched case-insensitively via `fnmatch`; later rules
    override earlier ones per property, so `resv_*_desc: {hidden: 0}` can
    selectively un-hide columns matched by a broader `resv_*: {hidden: 1}` rule.
    `header_format` styles only the header cell and is excluded from auto-rotation.
  - `rows` — row index → properties (`height`); `0` targets the header row.
    A `'style'` key accepts a callable `lambda rec: style_name | None` for
    data-driven row colouring (alternating rows, conditional highlighting, etc.).
    Row style overrides column `format`; `hyperlink_style` overrides both.
  - `freeze` — cell reference string (e.g. `'D2'`); defaults to `'A2'`, pass
    `None` to disable.
  - `header_auto_rotate` — float ratio or `{'ratio', 'min_length', 'height_factor'}`
    dict. Applies `header_vert_style` to columns where `header_len >= min_length`
    (default 8) **and** `header_len > data_width × ratio` (default 1.5), avoiding
    spurious rotation of short headers like `'OPEN'` over `'Y'`/`'N'` data.
    Auto header-row height is computed from the longest rotated name at 6.5
    pt/character (overridden by explicit `rows[0]['height']`). Auto-rotated columns
    use sampled data width for column sizing; non-rotated columns use
    `max(header_len, data_width)` as before.
  - `min_column_width` — floor for auto-sized columns (default `6`); lower for
    narrow indicator columns.

  Inline format dicts for `style` / `header_style` are deduplicated via
  content-based MD5 `NamedStyle` names. Header and data widths are tracked
  separately; `_finalize_headers()` consolidates all post-write worksheet setup
  across all three write paths (`write()`, `write_batch()`,
  `LinkedExcelWriter.write_batch()`). Documented in `docs/06b-excel.md`.

- **`ExcelWriter.write_batch(headers=None)`** / **`LinkedExcelWriter.write_batch(headers=None)`** —
  optional per-call header override for workbooks where each sheet uses different display
  labels over the same underlying columns. Raises `ValueError` if the supplied list length
  does not match the column count. When omitted, the writer-level `headers=` (or raw field
  names) are used as before.

- **`ExcelWriter` pre-1900 date fallback** — date and datetime values whose year is before
  1900 are written as formatted strings rather than raising an openpyxl error. Excel cannot
  represent dates before 1900-01-01.

- **`examples/formatted_spreadsheet.py`** — runnable multi-sheet workbook using 1927 Lahman
  Baseball data (top 4 finishers in each league). Demonstrates named styles, `group_label`
  merged headers, `header_auto_rotate`, conditional per-cell `style` callable, overlapping
  column rules that compose, column comments, hidden columns, row striping, and the
  underscore-field-name / space-display-label pattern. `output/1927_baseball.parquet` is
  committed to the repo so the example runs without any additional setup.
  `examples/prep_1927_data.py` is provided to rebuild the parquet from the raw Lahman CSVs.

- **`DatabaseDialect` class hierarchy** — dialect-specific SQL generation and schema
  introspection (upsert syntax, MERGE templates, temp table DDL, type mapping,
  `column_defs_from_db`) is now centralised in `dbtk/dialects/`. Adding support for a
  new database engine requires writing one `DatabaseDialect` subclass. `BulkSurge` bulk
  load mechanisms remain database-specific and are unaffected.

- **`'type.method'` cast-and-call shorthand for `fn`** — `fn_resolver` now supports
  `'int.to_bytes'`, `'str.encode'`, `'float.hex'`, `'bytes.hex'`, and any other
  no-argument method on `int`, `float`, `str`, or `bytes`. The value is cast to the
  named type and the method is called with no arguments. Documented in `docs/07-table.md`.

- **`QueryLookup(query=..., filename=..., return_col=..., missing=...)`** — new deferred
  transform for `Table` column pipelines, wrapping `PreparedStatement` for lookups that
  require joins, subqueries, or multi-column keys beyond what the `'lookup:...'` shorthand
  can express. Use with `field='*'` to pass the full source row as bind variables;
  `PreparedStatement` uses only the parameters its SQL declares, ignoring the rest.
  `return_col='*'` returns the full row for downstream pipeline steps; omitting
  `return_col` returns `row[0]`. Exported from `dbtk.etl`. Documented in
  `docs/07-table.md` alongside `TableLookup`/`Lookup`/`Validate`.

- **`FixedWidthRecord.from_line(line, auto_trim=True)`** — classmethod that parses a
  raw fixed-width string into a record instance; the corollary to `to_line()`. Slices
  each field by its declared position and applies the same type conversion (`int`,
  `float`, `date`, `datetime`, `timestamp`, `text`) used by `FixedReader`. Unparseable
  values fall back to a trimmed string. `from_line` added to `_RESERVED`.

- **`FixedReader.add_row_num` default changed to `False`** — fixed-width files have
  explicit column specs, making row numbers less useful than in CSV/Excel. Pass
  `add_row_num=True` to restore the previous behaviour.

- **SQL Server ODBC Driver 18 support** — `pyodbc_sqlserver` (priority 11) now targets
  `ODBC Driver 18 for SQL Server`. A new `pyodbc_sqlserver_17` entry (priority 12)
  provides fallback support for systems with only Driver 17 installed. `pymssql`
  priority bumped to 13.

- **Windows authentication for SQL Server** — `trusted_connection` added as a valid
  alternative required-parameter set (`{host, database, trusted_connection}`) for both
  `pyodbc_sqlserver` and `pyodbc_sqlserver_17`, so `user`/`password` are not required
  when using Windows auth.

### Changed

- **`XLSXReader` renamed to `ExcelReader`** — matches the naming convention of `ExcelWriter`.
  `XLSReader` (legacy `.xls` format) is unchanged.

- **`FixedReader._generate_rows()` / `EDIReader._generate_rows()`** — both now delegate
  to `FixedWidthRecord.from_line()`, eliminating duplicated type-conversion logic.
  `EDIReader` previously only stripped whitespace regardless of `column_type`; it now
  correctly converts `int`, `float`, `date`, and `datetime` columns.

- **`FixedReader.visualize()` / `EDIReader.visualize()`** — simplified to use
  `from_line()` instead of manual positional slicing.

- **`dbtk checkup` output** — package and driver tables now use `fixed_record_factory`
  and `to_line()` for column alignment instead of hand-rolled format strings.

- **ODBC `param_map` values lowercased** — all built-in ODBC drivers now map
  `{'host': 'server', 'user': 'uid', 'password': 'pwd'}`. `_get_odbc_string` uppercases
  keys when building the connection string, so wire behaviour is unchanged.
  `register_user_drivers` now also lowercases `param_map` values from user-defined
  drivers for consistency.

- **Boolean values in ODBC connection strings** — Python `True`/`False` values (e.g.
  from YAML `yes`/`no` without quotes) are now converted to `'yes'`/`'no'` in
  `_get_odbc_string` rather than appearing as `True`/`False`.

### Fixed

- **`ExcelWriter` multi-session sheet truncation** — re-running a script against an existing
  workbook no longer clears sheets that were already written in the current session.
  `_sheets_written_this_session` now guards both `write_batch()` and `_write_data()`.

- **`ExcelWriter` header width calculation** — column auto-sizing now uses the display names
  supplied via `headers=` rather than raw field names, so columns are not over-widened when
  field names (e.g. `home_runs`) differ from their display labels (e.g. `Home Runs`).

- **`ExcelWriter` overlapping column format rules now compose** — when multiple column-range
  patterns match the same column, `format` values are accumulated and merged via
  `_compose_styles()` rather than the later rule replacing the earlier one. A broad range can
  set `bg_color` while a sub-range adds `number_format` without losing the background color.

- **Connection parameter key casing** — `_validate_connection_params` now lowercases
  all incoming parameter keys before validation. Mixed-case kwargs such as
  `TrustServerCertificate='yes'` or `Port=1433` were previously silently ignored.
  `register_user_drivers` similarly lowercases `optional_params` keys from user-defined
  drivers.

- **Unknown connection parameters now logged** — parameters that are not recognised
  for the selected driver now emit a `WARNING` instead of being silently discarded.

- **DSN connections with password** — `_get_odbc_string` correctly reads the `pwd` key
  (lowercase, post-normalisation) when appending the password to a DSN connection string.

- **`Table` pipeline deferred-binding bug** — `'lookup:...'` / `'validate:...'` strings
  inside a list `fn` pipeline had their `bind()` return value discarded; the unbound
  `_DeferredTransform` was appended instead, causing a `RuntimeError` at call time.
  Fixed by switching from `isinstance(_DeferredTransform)` to duck-typing on `bind`,
  which also enables any user-defined deferred transform with a `bind(cursor)` method
  to work in pipelines.

- **`LinkedExcelWriter` duplicate key links** — `LinkSource.cache_record()` now
  preserves the first occurrence of a key rather than overwriting it on each
  subsequent row, so internal hyperlinks point to the first matching row.

---

## [0.8.3] - 2026-04-06

### Added

- **`cursor.prepare_query(query)`** — prepares an inline SQL string for repeated
  execution, mirroring `cursor.prepare_file()` for query strings. Parameter conversion
  is performed once; the returned `PreparedStatement` can be executed many times
  efficiently.

- **`PreparedStatement` top-level export** — now importable directly as `dbtk.PreparedStatement`
  in addition to `dbtk.cursors.PreparedStatement`.

- **Compression support for file writers** — `to_csv()`, `to_json()`, `to_ndjson()`,
  `CSVWriter`, `JSONWriter`, and `NDJSONWriter` now accept a `compression` parameter.
  The default `'infer'` detects the format from the file extension (`.gz` → gzip,
  `.bz2` → bz2, `.xz`/`.lzma` → lzma). Pass an explicit value (`'gzip'`, `'bz2'`,
  `'lzma'`) to override inference, or `None` to write plain text regardless of
  extension. Compression is implemented once in `BaseWriter._open_file_handle()` so
  all writers inherit it automatically, including batch writers.

- **`Record._RESERVED` completeness** — `_RESERVED` is used to ensure normalized field 
  names do not conflict with Record methods and attributes.  It now covers all non-dunder 
  names on `Record` and `FixedWidthRecord`, including  inherited list methods 
  (`count`, `index`, `insert`, `reverse`, `sort`) and classmethods 
  (`set_fields`, `_get_reserved`). A regression test in `test_record.py` asserts 
  `dir(Record)` ⊆ `_RESERVED` so future additions are caught automatically.

- **`cursor.execute(convert_params=True)`** — opt-in query rewriting and paramstyle
  conversion for one-off queries. Accepts a named-parameter dict, rewrites the query
  to the cursor's paramstyle, defaults missing parameters to `None`, and ignores extra
  parameters. Equivalent to what `execute_file()` and `PreparedStatement` do
  automatically.

### Fixed

- **`normalize_field_name` leading underscore handling** — a leading underscore is now
  preserved only if the original field name explicitly started with one. Previously,
  leading characters like `$` or `#` were replaced with `_` by the regex, causing
  `'$Secret_Code'` to normalize to `'_secret_code'` instead of `'secret_code'`. Also
  fixes a long-standing doctest discrepancy where `'#Term Code'` was documented as
  `'term_code'` but actually produced `'_term_code'`.

- **`Record.reverse()`, `Record.sort()`, `Record.insert()` blocked** — these inherited
  `list` methods would silently reorder or shift the underlying value array, breaking
  all field-index mappings. They now raise `TypeError` with a descriptive message.

---

## [0.8.2] - 2026-03-10

### Fixed

- **Python 3.6 compatibility** — additional fixes discovered after 0.8.1:
  - Replace `type[Record]` annotation with `typing.Type[Record]` in `FixedWidthReader`
    (`type[X]` syntax requires Python 3.9+)
  - Replace `add_subparsers(required=True)` with a post-creation attribute assignment in
    `cli.py` (`required=` kwarg was added in Python 3.7)
  - Replace remaining `tuple[...]` / `X | Y` union syntax in docstrings for
    `writers/base.py`, `writers/xml.py`, and `etl/table.py` with `typing` equivalents
- **Import order** — move `readers` and `writers` imports before `etl` in `dbtk/__init__.py`
  to prevent `dbtk/readers/csv.py` from shadowing the stdlib `csv` module during ETL init
- **Package discovery** — add `[tool.setuptools.packages.find]` to `pyproject.toml` so
  setuptools < 61 (shipped with Python 3.6) correctly locates all `dbtk` sub-packages

### Fixed (Documentation)

- Fix two Sphinx errors in `api.rst`: invalid `:undoc-members: TableLookup` directive
  and a mismatched section underline length
- Add missing modules to `api.rst`: `dbtk.record` (`Record`, `FixedWidthRecord`),
  `dbtk.utils` (`ErrorDetail`, `FixedColumn`, `ParamStyle`), `dbtk.readers.data_frame`
  (`DataFrameReader`), and `dbtk.formats.edi` (EDI/ACH layout definitions)
- Reorder `api.rst` sections to match natural workflow:
  Configuration → Database → Cursors → Record → Readers → Writers → ETL → Utilities →
  Logging → CLI → Formats

---

## [0.8.1] - 2026-03-10

### Fixed

- **Python 3.6 compatibility** across the codebase:
  - Replace `str | Path` union syntax with `Union[str, Path]` from `typing` (3.10+ syntax was used)
  - Replace built-in `tuple[...]` type annotations with `Tuple[...]` from `typing` (3.9+ syntax was used)
  - Replace walrus operator `:=` with explicit assignment (3.8+ syntax was used)
  - Replace `subprocess.run(capture_output=True)` with explicit `stdout=PIPE, stderr=PIPE` (3.7+ syntax was used)
  - Pin `usaddress` to `==0.5.10` for Python 3.6; Python 3.7+ continues to use the latest version

---

## [0.8.0] - 2026-03-08

Initial public release of DBTK — Data Benders Toolkit.

### Added

#### Core

- **Universal database connectivity** — unified `Database` class for PostgreSQL, Oracle, MySQL,
  SQL Server, and SQLite with auto-detection of available drivers
- **`connection_name` support** on the `Database` class for named/multi-connection configurations
- **Portable SQL** — named-parameter queries that run unchanged across all supported databases
  regardless of each engine's native parameter style
- **`Record`** — ergonomic row type with the speed of tuples and the flexibility of dicts;
  supports field access by name or index, `copy()`, and mutable/locked schema modes
- **`Table`** — field mapping, transforms, validation, key-column enforcement, and safe
  partial updates (missing source fields are excluded from `UPDATE` rather than written as `NULL`)
- **`TableLookup`** shorthand — declare lookups and validations in a single string;
  supports `preload` hint for pre-caching before pipeline execution

#### ETL — DataSurge / BulkSurge

- **`DataSurge`** — batched insert/upsert/merge engine with configurable batch size,
  progress logging, retry logic, and summary statistics
  - `pass_through` mode restricts to insert-only operations and is automatically disabled
    when columns carry `db_expr` expressions
  - Skip tracking: captures per-reason skip counts and first-occurrence row numbers
    (up to 20 samples per reason) in a `skip_details` dictionary
  - Unique temp table names to prevent collisions in concurrent integrations
- **`BulkSurge`** — direct bulk-load engine targeting database-native loaders for
  maximum throughput:
  - **SQL Server** — BCP with unit-separator (`\x1f`) delimited format and stderr capture
  - **Oracle** — SQL\*Loader with auto-generated control file (`direct_path_load`)
  - **MySQL** — `LOAD DATA` server-side and streaming modes with Windows path handling
    and explicit pre-load `COMMIT`
  - `dump()` writes a delimited flat file and the loader control/format file
  - `load()` accepts a caller-supplied dump location
  - `_resolve_file_path()` consolidates dump path resolution across all loaders
- All writers default to **UTF-8**; readers default to **UTF-8-sig**

#### File Readers & Writers

- **Readers** — CSV, Excel (XLS/XLSX), JSON, NDJSON, XML, DataFrame, Fixed-width, EDI;
  consistent `Record`-returning API across all formats
- **Writers** — CSV, Excel (`ExcelWriter` / `LinkedExcelWriter`), JSON, NDJSON, XML,
  Fixed-width (`FixedWidthWriter`), EDI (`EDIWriter`); all default to UTF-8
- **Transparent compression** — automatic decompression of `.gz`, `.bz2`, `.xz`, and
  `.zip` files with smart member selection on read
- **`FixedColumn`** — column descriptor with `width=`, `align=`, and padding; used by
  both `FixedWidthReader` and `FixedWidthWriter`
- **`FixedWidthRecord`** — fixed-schema `Record` subclass that regenerates a
  properly-formatted fixed-width line via `to_line()` (positional splicing)
  - `pprint()` override with optional `add_comments` parameter (prefixes column
    comments with `# `)
  - `visualize()` — renders a box-drawing ruler with field boundaries for debugging
- **`EDIReader`** / **`EDIWriter`** — read and write EDI and ACH fixed-width formats;
  ACH `immediate_destination` / `immediate_origin` zero-padding corrected
- EDI format definitions moved to `dbtk/formats/edi.py` for format-neutral packaging

#### Developer Experience

- **Zero-config logging** — timestamped log files with auto-cleanup and a global error flag
- **`Table.generate_sql`** made private; `get_sql()` is the public accessor
- **`Record.copy()`** added; field names starting with a digit are prefixed with `'n'`
- Empty strings treated as `NULL`/invalid in `reqs_met` and `Table` validation
- `FixedColumn` parameter renamed from `alignment=` to `align=` for brevity

#### Documentation

- Full [Sphinx](https://www.sphinx-doc.org) documentation published to
  [dbtk.readthedocs.io](https://dbtk.readthedocs.io)
- Separate `readers.md` and `writers.md` reference pages
- `BulkSurge` deep-dive with database-specific loader details
- Performance recommendations for NDJSON, fixed-width, and EDI workloads
- Examples directory with inline callouts (`examples/README.md`)

---

[Unreleased]: https://github.com/scottrbailey/dbtk/compare/v0.8.5...HEAD
[0.8.4]: https://github.com/scottrbailey/dbtk/compare/v0.8.3...v0.8.4
[0.8.3]: https://github.com/scottrbailey/dbtk/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/scottrbailey/dbtk/compare/v0.8.1...v0.8.2
[0.8.1]: https://github.com/scottrbailey/dbtk/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/scottrbailey/dbtk/releases/tag/v0.8.0
