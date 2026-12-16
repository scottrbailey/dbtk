# tests/test_bulk.py
import csv
import threading
import time
import pytest
from pathlib import Path

from dbtk.etl.data_surge import DataSurge
from dbtk.etl.bulk_surge import BulkSurge
from dbtk.etl.table import Table
from dbtk.database import ParamStyle, Database


@pytest.fixture
def sqlite_db():
    """Create in-memory SQLite database."""
    db = Database.create('sqlite', database=':memory:')
    yield db
    db.close()


@pytest.fixture
def cursor(sqlite_db):
    """Get cursor from SQLite database."""
    return sqlite_db.cursor()


@pytest.fixture
def airbender_schema(cursor):
    """Create Air Nomad training table schema."""
    cursor.execute("""
                   CREATE TABLE air_nomad_training
                   (
                       nomad_id         TEXT PRIMARY KEY,
                       name             TEXT NOT NULL,
                       temple           TEXT NOT NULL,
                       airbending_level INTEGER,
                       sky_bison        TEXT,
                       meditation_score REAL
                   )
                   """)
    cursor.connection.commit()
    return 'air_nomad_training'


@pytest.fixture
def fire_nation_schema(cursor):
    """Create Fire Nation army table schema."""
    cursor.execute("""
                   CREATE TABLE fire_nation_army
                   (
                       soldier_id        TEXT PRIMARY KEY,
                       name              TEXT NOT NULL,
                       rank              TEXT NOT NULL,
                       firebending_skill INTEGER
                   )
                   """)
    cursor.connection.commit()
    return 'fire_nation_army'


@pytest.fixture
def earth_kingdom_schema(cursor):
    """Create Earth Kingdom census table schema."""
    cursor.execute("""
                   CREATE TABLE earth_kingdom_census
                   (
                       citizen_id         TEXT PRIMARY KEY,
                       name               TEXT NOT NULL,
                       city               TEXT NOT NULL,
                       earthbending_skill REAL
                   )
                   """)
    cursor.connection.commit()
    return 'earth_kingdom_census'


@pytest.fixture
def airbender_table(cursor, airbender_schema):
    """Table configuration for Air Nomad training records."""
    col_def = {
        'nomad_id': {'field': 'trainee_id', 'primary_key': True},
        'name': {'field': 'monk_name', 'required': True},
        'temple': {'field': 'home_temple', 'nullable': False},
        'airbending_level': {'field': 'mastery_rank', 'fn': lambda x: int(x) if x else 0},
        'sky_bison': {'field': 'bison_companion'},
        'meditation_score': {'field': 'daily_meditation', 'fn': lambda x: float(x) if x else 0.0}
    }
    return Table('air_nomad_training', columns=col_def, cursor=cursor)


@pytest.fixture
def fire_nation_table(cursor, fire_nation_schema):
    """Table configuration for Fire Nation army records."""
    col_def = {
        'soldier_id': {'field': 'recruit_number', 'primary_key': True},
        'name': {'field': 'full_name', 'required': True},
        'rank': {'field': 'military_rank', 'nullable': False},
        'firebending_skill': {'field': 'flame_intensity', 'fn': lambda x: int(x) if x else 0}
    }
    return Table('fire_nation_army', columns=col_def, cursor=cursor)


@pytest.fixture
def earth_kingdom_table(cursor, earth_kingdom_schema):
    """Table configuration for Earth Kingdom census."""
    col_def = {
        'citizen_id': {'field': 'id', 'primary_key': True},
        'name': {'field': 'full_name', 'nullable': False},
        'city': {'field': 'home_city', 'nullable': False},
        'earthbending_skill': {'field': 'boulder_size', 'fn': lambda x: float(x) if x else 0.0}
    }
    return Table('earth_kingdom_census', columns=col_def, cursor=cursor)


@pytest.fixture
def airbender_records():
    """Sample Air Nomad training records."""
    return [
        {
            'trainee_id': 'AANG001',
            'monk_name': 'Aang',
            'home_temple': 'Southern Air Temple',
            'mastery_rank': '4',
            'bison_companion': 'Appa',
            'daily_meditation': '8.5'
        },
        {
            'trainee_id': 'TENZIN001',
            'monk_name': 'Tenzin',
            'home_temple': 'Air Temple Island',
            'mastery_rank': '4',
            'bison_companion': 'Oogi',
            'daily_meditation': '9.0'
        },
        {
            'trainee_id': 'JINORA001',
            'monk_name': 'Jinora',
            'home_temple': 'Air Temple Island',
            'mastery_rank': '3',
            'bison_companion': 'Pepper',
            'daily_meditation': '7.5'
        }
    ]


@pytest.fixture
def fire_nation_records():
    """Sample Fire Nation army records."""
    return [
        {
            'recruit_number': 'ZUKO001',
            'full_name': 'Prince Zuko',
            'military_rank': 'Banished Prince',
            'flame_intensity': '9'
        },
        {
            'recruit_number': 'AZULA001',
            'full_name': 'Princess Azula',
            'military_rank': 'Fire Nation Princess',
            'flame_intensity': '10'
        },
        {
            'recruit_number': 'IROH001',
            'full_name': 'General Iroh',
            'military_rank': 'Dragon of the West',
            'flame_intensity': '10'
        }
    ]


class TestDataSurgeInitialization:
    """Test DataSurge class initialization."""

    def test_initialization_with_table(self, airbender_table):
        """Test DataSurge initialization with Air Nomad table."""
        surge = DataSurge(airbender_table)

        assert surge.table == airbender_table
        assert surge.cursor == airbender_table.cursor
        assert surge.skipped == 0
        assert surge._sql_statements == {}

    def test_cursor_inherited_from_table(self, fire_nation_table):
        """Test that DataSurge uses cursor from Fire Nation table."""
        surge = DataSurge(fire_nation_table)

        assert surge.cursor is fire_nation_table.cursor
        assert surge.cursor.connection.database_type == 'sqlite'


class TestGetSQL:
    """Test get_sql method."""

    def test_get_sql_from_table(self, airbender_table):
        """Test getting SQL from Air Nomad table when not modified."""
        surge = DataSurge(airbender_table)

        sql = surge.get_sql('insert')

        assert 'INSERT INTO air_nomad_training' in sql
        assert surge._sql_statements == {}  # No modifications stored

    def test_get_sql_returns_modified_version(self, airbender_table):
        """Test that modified SQL is returned when stored locally."""
        surge = DataSurge(airbender_table)

        # Store modified SQL
        custom_sql = "SELECT * FROM custom_air_temple"
        surge._sql_statements['select'] = custom_sql

        sql = surge.get_sql('select')

        assert sql == custom_sql
        assert sql != airbender_table.get_sql('select')


class TestInsertOperation:
    """Test bulk insert operations."""

    def test_insert_single_batch(self, airbender_table, airbender_records, cursor):
        """Test inserting Air Nomad records in single batch."""
        surge = DataSurge(airbender_table)
        errors = surge.load(airbender_records, 'insert')

        assert errors == 0
        assert airbender_table.counts['insert'] == 3
        assert surge.skipped == 0
        assert surge.total_read == 3

        cursor.connection.commit()

        # Verify all records inserted
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 3

    def test_total_read_tracks_every_row_seen(self, airbender_table, cursor):
        """total_read must count both loaded and skipped rows - it's meant to
        answer 'how many rows did the source hand us', not just successes."""
        records = [
            {
                'trainee_id': 'AANG001', 'monk_name': 'Aang', 'home_temple': 'Southern Air Temple',
                'mastery_rank': '4', 'bison_companion': 'Appa', 'daily_meditation': '8.5'
            },
            {
                'trainee_id': 'MEELO001', 'monk_name': 'Meelo', 'home_temple': None,  # missing required field
                'mastery_rank': None, 'bison_companion': None, 'daily_meditation': None
            }
        ]
        surge = DataSurge(airbender_table)
        surge.insert(records)

        assert surge.total_read == 2
        assert surge.total_loaded == 1
        assert surge.skipped == 1

    def test_insert_multiple_batches(self, airbender_table, airbender_records, cursor):
        """Test inserting Air Nomad records across multiple batches."""
        surge = DataSurge(airbender_table, batch_size=2)

        errors = surge.insert(airbender_records)

        assert errors == 0
        assert airbender_table.counts['insert'] == 3

        cursor.connection.commit()

        # Verify all records inserted
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 3

    def test_insert_with_missing_requirements(self, airbender_table, cursor):
        """Test inserting Air Nomad records with missing required fields."""
        incomplete_records = [
            {
                'trainee_id': 'MEELO001',
                'monk_name': 'Meelo',
                'home_temple': None,  # Missing required value
                'mastery_rank': None,
                'bison_companion': None,
                'daily_meditation': None
            },
            {
                'trainee_id': 'IKKI001',
                'monk_name': 'Ikki',
                'home_temple': 'Air Temple Island',
                'mastery_rank': '2',
                'bison_companion': None,
                'daily_meditation': None
            }
        ]

        surge = DataSurge(airbender_table)
        errors = surge.insert(incomplete_records)

        assert errors == 0
        assert airbender_table.counts['insert'] == 1  # Only valid record inserted
        assert surge.skipped == 1

        cursor.connection.commit()

        # Verify only valid record was inserted
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 1

    def test_insert_with_duplicate_key_error(self, airbender_table, airbender_records, cursor):
        """Test insert handling duplicate key errors."""
        surge = DataSurge(airbender_table)

        # First insert succeeds
        errors = surge.insert(airbender_records)
        assert errors == 0
        cursor.connection.commit()

        # Second insert with same keys fails
        errors = surge.insert(airbender_records, raise_error=False)

        assert errors == 3  # All 3 records fail due to duplicate keys
        assert airbender_table.counts['insert'] == 3  # Count doesn't increase

    def test_insert_raises_on_error(self, airbender_table, airbender_records, cursor):
        """Test insert raises exception when raise_error=True."""
        surge = DataSurge(airbender_table)

        # First insert
        surge.insert(airbender_records)
        cursor.connection.commit()

        # Second insert should raise
        with pytest.raises(Exception):
            surge.insert(airbender_records, raise_error=True)

    def test_insert_with_transaction(self, airbender_table, airbender_records, cursor):
        """Test insert with transaction wrapping."""
        surge = DataSurge(airbender_table, use_transaction=True)

        errors = surge.insert(airbender_records)

        assert errors == 0
        # Note: Transaction is auto-committed in SQLite when context exits

        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 3


class TestPassThrough:
    """pass_through=True must skip Table.set_values()/transformation entirely
    and hand rows straight to executemany() - the documented use cases are
    raw positional tuples and rows from a source of an identical schema
    (typically another cursor, which yields Record objects)."""

    def test_accepts_raw_positional_tuples(self, airbender_table, cursor):
        # Column order matches air_nomad_training's DDL / columns_config order
        rows = [
            ('AANG001', 'Aang', 'Southern Air Temple', 4, 'Appa', 8.5),
            ('TENZIN001', 'Tenzin', 'Air Temple Island', 4, 'Oogi', 9.0),
        ]
        surge = DataSurge(airbender_table, pass_through=True)
        errors = surge.insert(rows, raise_error=True)

        assert errors == 0
        assert surge.total_read == 2
        assert surge.total_loaded == 2

        cursor.connection.commit()
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 2

    def test_accepts_records_from_a_source_cursor(self, cursor, sqlite_db):
        """The identical-schema db-to-db copy scenario from the class docstring -
        a source cursor yielding Record rows, passed straight through."""
        cursor.execute("""
                        CREATE TABLE air_nomad_training_archive
                        (
                            nomad_id TEXT PRIMARY KEY, name TEXT NOT NULL, temple TEXT NOT NULL,
                            airbending_level INTEGER, sky_bison TEXT, meditation_score REAL
                        )
                        """)
        cursor.execute("""
                        CREATE TABLE air_nomad_training
                        (
                            nomad_id TEXT PRIMARY KEY, name TEXT NOT NULL, temple TEXT NOT NULL,
                            airbending_level INTEGER, sky_bison TEXT, meditation_score REAL
                        )
                        """)
        cursor.execute("INSERT INTO air_nomad_training_archive VALUES "
                        "('KORRA001', 'Korra', 'Southern Water Tribe', 4, NULL, 6.0)")
        cursor.connection.commit()

        target_table = Table('air_nomad_training', {
            'nomad_id': {}, 'name': {'fn': str.upper},  # would prove transforms ran if applied
            'temple': {}, 'airbending_level': {}, 'sky_bison': {}, 'meditation_score': {},
        }, cursor=cursor)
        surge = DataSurge(target_table, pass_through=True)

        source_cursor = sqlite_db.cursor()
        source_cursor.execute("SELECT * FROM air_nomad_training_archive")
        errors = surge.insert(source_cursor, raise_error=True)

        assert errors == 0
        assert surge.total_loaded == 1

        cursor.connection.commit()
        cursor.execute("SELECT name FROM air_nomad_training WHERE nomad_id = 'KORRA001'")
        # 'Korra', not 'KORRA' - proves the fn transform never ran
        assert cursor.fetchone()['name'] == 'Korra'


class TestUpdateOperation:
    """Test bulk update operations."""

    def test_update_single_batch(self, fire_nation_table, fire_nation_records, cursor):
        """Test updating Fire Nation records in single batch."""
        surge = DataSurge(fire_nation_table)

        # Insert records first
        surge.insert(fire_nation_records)
        cursor.connection.commit()

        # Update records
        updated_records = [
            {**rec, 'military_rank': rec['military_rank'] + ' (Updated)'}
            for rec in fire_nation_records
        ]

        errors = surge.update(updated_records)

        assert errors == 0
        assert fire_nation_table.counts['update'] == 3
        assert surge.skipped == 0

        cursor.connection.commit()

        # Verify updates
        cursor.execute("SELECT rank FROM fire_nation_army WHERE soldier_id = 'ZUKO001'")
        assert '(Updated)' in cursor.fetchone()['rank']

    def test_update_multiple_batches(self, fire_nation_table, fire_nation_records, cursor):
        """Test updating Fire Nation records across multiple batches."""
        surge = DataSurge(fire_nation_table, batch_size=1)

        # Insert records first
        surge.insert(fire_nation_records)
        cursor.connection.commit()

        # Update in small batches
        updated_records = [
            {**rec, 'military_rank': rec['military_rank'] + ' (Updated)'}
            for rec in fire_nation_records
        ]

        errors = surge.update(updated_records)

        assert errors == 0
        assert fire_nation_table.counts['update'] == 3

    def test_update_with_missing_requirements(self, fire_nation_table, cursor):
        """Test updating Fire Nation records with missing required fields."""
        surge = DataSurge(fire_nation_table)

        # Insert one valid record first
        valid_record = {
            'recruit_number': 'TYLEE001',
            'full_name': 'Ty Lee',
            'military_rank': 'Acrobat',
            'flame_intensity': '3'
        }
        surge.insert([valid_record])
        cursor.connection.commit()

        incomplete_records = [
            {
                'recruit_number': 'MAI001'
                # Missing required fields
            },
            {
                'recruit_number': 'TYLEE001',
                'full_name': 'Ty Lee Updated',
                'military_rank': 'Kyoshi Warrior'
            }
        ]

        errors = surge.update(incomplete_records)

        assert errors == 0
        assert fire_nation_table.counts['update'] == 1
        assert surge.skipped == 1

    def test_update_with_transaction(self, fire_nation_table, fire_nation_records, cursor):
        """Test update with transaction wrapping."""
        surge = DataSurge(fire_nation_table, use_transaction=True)

        # Insert records first
        surge.insert(fire_nation_records)

        # Update with transaction
        updated_records = [
            {**rec, 'military_rank': rec['military_rank'] + ' (TX)'}
            for rec in fire_nation_records
        ]

        errors = surge.update(updated_records)
        assert errors == 0


class TestDeleteOperation:
    """Test bulk delete operations."""

    def test_delete_single_batch(self, airbender_table, airbender_records, cursor):
        """Test deleting Air Nomad records in single batch."""
        surge = DataSurge(airbender_table)

        # Insert records first
        surge.insert(airbender_records)
        cursor.connection.commit()

        # Delete records
        delete_records = [
            {'trainee_id': rec['trainee_id']}
            for rec in airbender_records
        ]

        errors = surge.delete(delete_records)

        assert errors == 0
        assert airbender_table.counts['delete'] == 3

        cursor.connection.commit()

        # Verify deletion
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 0

    def test_delete_with_missing_keys(self, airbender_table, airbender_records, cursor):
        """Test deleting Air Nomad records with missing key fields."""
        surge = DataSurge(airbender_table)

        # Insert records first
        surge.insert(airbender_records)
        cursor.connection.commit()

        delete_records = [
            {'trainee_id': 'AANG001'},
            {},  # Missing key
            {'trainee_id': 'JINORA001'}
        ]

        errors = surge.delete(delete_records)

        assert errors == 0
        assert airbender_table.counts['delete'] == 2
        assert surge.skipped == 1

        cursor.connection.commit()

        # Verify partial deletion
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 1  # Only TENZIN001 remains

    def test_delete_with_transaction(self, airbender_table, airbender_records, cursor):
        """Test delete with transaction wrapping."""
        surge = DataSurge(airbender_table, use_transaction=True)

        # Insert records first
        surge.insert(airbender_records)
        cursor.connection.commit()

        delete_records = [
            {'trainee_id': rec['trainee_id']}
            for rec in airbender_records[:2]
        ]

        errors = surge.delete(delete_records)

        assert errors == 0


class TestMergeWithUpsert:
    """Test merge operations using upsert syntax."""

    def test_merge_sqlite_uses_upsert(self, airbender_table, airbender_records, cursor):
        """Test that SQLite Air Nomad merge uses INSERT...ON CONFLICT."""
        surge = DataSurge(airbender_table)

        errors = surge.merge(airbender_records)

        assert errors == 0
        assert airbender_table.counts['merge'] == 3

        cursor.connection.commit()

        # Verify inserts
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 3

    def test_merge_inserts_new_records(self, airbender_table, airbender_records, cursor):
        """Test merge inserts new Air Nomad records."""
        surge = DataSurge(airbender_table)

        errors = surge.merge(airbender_records)
        cursor.connection.commit()

        assert errors == 0

        # Verify data
        cursor.execute("SELECT name FROM air_nomad_training WHERE nomad_id = 'AANG001'")
        assert cursor.fetchone()['name'] == 'Aang'

    def test_merge_updates_existing_records(self, airbender_table, airbender_records, cursor):
        """Test merge updates existing Air Nomad records."""
        surge = DataSurge(airbender_table)

        # Initial insert
        surge.insert(airbender_records)
        cursor.connection.commit()

        # Merge with updated data
        updated_records = [
            {**rec, 'monk_name': rec['monk_name'] + ' the Great'}
            for rec in airbender_records
        ]

        errors = surge.merge(updated_records)
        cursor.connection.commit()

        assert errors == 0
        assert airbender_table.counts['merge'] == 3

        # Verify updates (not duplicates)
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 3

        cursor.execute("SELECT name FROM air_nomad_training WHERE nomad_id = 'AANG001'")
        assert cursor.fetchone()['name'] == 'Aang the Great'

    def test_merge_mixed_insert_update(self, fire_nation_table, fire_nation_records, cursor):
        """Test merge handles mix of new and existing Fire Nation records."""
        surge = DataSurge(fire_nation_table)

        # Insert first record
        surge.insert([fire_nation_records[0]])
        cursor.connection.commit()

        # Merge all three (1 update, 2 inserts)
        updated_records = [
            {**fire_nation_records[0], 'military_rank': 'Fire Lord'},
            fire_nation_records[1],
            fire_nation_records[2]
        ]

        errors = surge.merge(updated_records)
        cursor.connection.commit()

        assert errors == 0
        assert fire_nation_table.counts['merge'] == 3

        # Verify total count
        cursor.execute("SELECT COUNT(*) as cnt FROM fire_nation_army")
        assert cursor.fetchone()['cnt'] == 3

        # Verify update
        cursor.execute("SELECT rank FROM fire_nation_army WHERE soldier_id = 'ZUKO001'")
        assert cursor.fetchone()['rank'] == 'Fire Lord'

    def test_merge_with_missing_requirements(self, airbender_table, cursor):
        """Test merge skips Air Nomad records with missing fields."""
        merge_records = [
            {
                'trainee_id': 'ROHAN001',
                'monk_name': 'Rohan',
                'home_temple': 'Air Temple Island',
                'mastery_rank': '1'
            },
            {
                'trainee_id': 'MEELO001'
                # Missing required fields
            }
        ]

        surge = DataSurge(airbender_table)
        errors = surge.merge(merge_records)
        cursor.connection.commit()

        assert errors == 0
        assert airbender_table.counts['merge'] == 1
        assert surge.skipped == 1

        # Verify only valid record merged
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 1


class TestMergeWithTempTable:
    """
    Test the temp-table MERGE fallback (Oracle/SQL Server style dialects
    without native upsert). SQLite always has native upsert, so there's no
    real dialect to exercise this path against - install a fake one that
    implements just enough of the temp-table protocol, and call
    _merge_with_temp_table() directly rather than going through merge()'s
    upsert/native-MERGE branch decision.
    """

    @pytest.fixture
    def temp_merge_dialect(self, cursor):
        from dbtk.dialects.base import DatabaseDialect

        class FakeMergeDialect(DatabaseDialect):
            use_upsert = False  # force Table._create_merge() down the real-MERGE path

            def create_temp_table_ddl(self, table_name, col_info):
                temp_name = f"{table_name}_temp_test"
                cols_sql = ', '.join(f'{name} {sql_type}' for name, _, _, _, _, sql_type in col_info)
                return temp_name, f"CREATE TEMP TABLE {temp_name} ({cols_sql})"

            def cleanup_temp_table_sql(self, temp_name):
                return f"DELETE FROM {temp_name}"

            def merge_sql(self, table_name, all_cols, key_conditions, update_cols):
                # Stats bookkeeping is what's under test here, not SQL
                # correctness - any statement that succeeds will do.
                return "SELECT 1"

        cursor.connection._dialect = FakeMergeDialect()
        return cursor.connection._dialect

    def test_skipped_records_not_counted_as_merged(self, airbender_table, airbender_records, temp_merge_dialect):
        """A row skipped for missing required fields never reaches the temp
        table, so it must not be counted as merged (the len(records_list) -
        errors formula used to count it anyway)."""
        incomplete = {
            'trainee_id': 'MEELO001', 'monk_name': 'Meelo', 'home_temple': None,
            'mastery_rank': None, 'bison_companion': None, 'daily_meditation': None
        }
        records = [airbender_records[0], incomplete]

        surge = DataSurge(airbender_table)
        errors = surge._merge_with_temp_table(records, raise_error=False)

        assert errors == 0
        assert airbender_table.counts['merge'] == 1
        assert surge.total_loaded == 1

    def test_skip_stats_propagate_to_outer_surge(self, airbender_table, airbender_records, temp_merge_dialect):
        """skipped/skip_details used to only exist on the throwaway inner
        temp_surge and vanish when this method returned."""
        incomplete = {
            'trainee_id': 'MEELO001', 'monk_name': 'Meelo', 'home_temple': None,
            'mastery_rank': None, 'bison_companion': None, 'daily_meditation': None
        }
        records = [airbender_records[0], incomplete]

        surge = DataSurge(airbender_table)
        surge._merge_with_temp_table(records, raise_error=False)

        assert surge.skipped == 1
        assert surge.total_read == 2
        assert sum(d['count'] for d in surge.skip_details.values()) == 1


class TestBatchProcessing:
    """Test batch processing logic."""

    def test_respects_batch_size(self, airbender_table, cursor):
        """Test that Air Nomad records are processed in correct batch sizes."""
        # Create 10 records
        records = [
            {
                'trainee_id': f'NOMAD{i:03d}',
                'monk_name': f'Airbender {i}',
                'home_temple': 'Northern Air Temple',
                'mastery_rank': str(i % 4)
            }
            for i in range(10)
        ]

        surge = DataSurge(airbender_table, batch_size=3)
        errors = surge.insert(records)
        cursor.connection.commit()

        assert errors == 0
        assert airbender_table.counts['insert'] == 10

        # Verify all inserted
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 10

    def test_empty_records_list(self, airbender_table):
        """Test handling empty Air Nomad records list."""
        surge = DataSurge(airbender_table)

        errors = surge.insert([])

        assert errors == 0
        assert airbender_table.counts['insert'] == 0

    def test_all_records_skipped(self, airbender_table, cursor):
        """Test when all Air Nomad records are invalid."""
        invalid_records = [
            {
                'trainee_id': 'BAD001',
                'monk_name': None,  # Missing required value
                'home_temple': None,  # Missing required value
                'mastery_rank': None,
                'bison_companion': None,
                'daily_meditation': None
            },
            {
                'trainee_id': 'BAD002',
                'monk_name': None,
                'home_temple': None,
                'mastery_rank': None,
                'bison_companion': None,
                'daily_meditation': None
            },
            {
                'trainee_id': 'BAD003',
                'monk_name': None,
                'home_temple': None,
                'mastery_rank': None,
                'bison_companion': None,
                'daily_meditation': None
            }
        ]

        surge = DataSurge(airbender_table)
        errors = surge.insert(invalid_records)

        assert errors == 0
        assert airbender_table.counts['insert'] == 0
        assert surge.skipped == 3

        # Verify nothing inserted
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 0


class TestErrorHandling:
    """Test error handling across operations."""

    def test_partial_batch_failure(self, fire_nation_table, fire_nation_records, cursor):
        """Test handling when some Fire Nation batches fail."""
        surge = DataSurge(fire_nation_table, batch_size=2)

        # Insert first batch
        surge.insert(fire_nation_records[:2])
        cursor.connection.commit()

        # Try to insert all again (first 2 will fail on duplicate key)
        errors = surge.insert(fire_nation_records, raise_error=False)

        assert errors == 2  # First batch of 2 fails
        # Note: The third one in second batch should succeed
        assert fire_nation_table.counts['insert'] >= 2


class TestTransactionHandling:
    """Test transaction handling."""

    def test_transaction_wraps_all_batches(self, airbender_table, cursor):
        """Test that transaction wraps all Air Nomad batches."""
        records = [
            {
                'trainee_id': f'NOMAD{i:03d}',
                'monk_name': f'Airbender {i}',
                'home_temple': 'Western Air Temple',
                'mastery_rank': str(i % 4)
            }
            for i in range(5)
        ]

        surge = DataSurge(airbender_table, batch_size=2, use_transaction=True)
        errors = surge.insert(records)

        assert errors == 0

        # Verify all committed
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 5

    def test_no_transaction_by_default(self, airbender_table, airbender_records, cursor):
        """Test that transactions are not used by default."""
        surge = DataSurge(airbender_table)

        errors = surge.insert(airbender_records)

        assert errors == 0
        # Manual commit needed without transaction
        cursor.connection.commit()


class TestCountTracking:
    """Test count tracking across operations."""

    def test_counts_accumulate_across_calls(self, airbender_table, airbender_records, cursor):
        """Test that Air Nomad counts accumulate across multiple calls."""
        surge = DataSurge(airbender_table)

        # First insert
        surge.insert(airbender_records[:2])
        cursor.connection.commit()
        assert airbender_table.counts['insert'] == 2

        # Second insert
        surge.insert(airbender_records[2:])
        cursor.connection.commit()
        assert airbender_table.counts['insert'] == 3

    def test_skips_accumulate(self, airbender_table):
        """Test that skipped Air Nomad records accumulate."""
        incomplete_records = [
            {
                'trainee_id': 'BAD001',
                'monk_name': None,
                'home_temple': None,
                'mastery_rank': None,
                'bison_companion': None,
                'daily_meditation': None
            },
            {
                'trainee_id': 'BAD002',
                'monk_name': None,
                'home_temple': None,
                'mastery_rank': None,
                'bison_companion': None,
                'daily_meditation': None
            }
        ]

        surge = DataSurge(airbender_table)

        surge.insert(incomplete_records)
        assert surge.skipped == 2

        surge.update(incomplete_records)
        assert surge.skipped == 4  # Accumulated

    def test_separate_operation_counts(self, airbender_table, airbender_records, cursor):
        """Test that different operations have separate counts."""
        surge = DataSurge(airbender_table)

        surge.insert(airbender_records)
        cursor.connection.commit()

        surge.update(airbender_records)
        cursor.connection.commit()

        surge.delete(airbender_records)
        cursor.connection.commit()

        assert airbender_table.counts['insert'] == 3
        assert airbender_table.counts['update'] == 3
        assert airbender_table.counts['delete'] == 3
        assert airbender_table.counts['merge'] == 0


class TestComplexScenarios:
    """Test complex ETL scenarios."""

    def test_mixed_valid_invalid_records(self, airbender_table, cursor):
        """Test processing mix of valid and invalid Air Nomad records."""
        mixed_records = [
            {
                'trainee_id': 'AANG001',
                'monk_name': 'Aang',
                'home_temple': 'Southern Air Temple',
                'mastery_rank': '4'
            },
            {
                'trainee_id': 'BAD001'
                # Missing required fields
            },
            {
                'trainee_id': 'TENZIN001',
                'monk_name': 'Tenzin',
                'home_temple': 'Air Temple Island',
                'mastery_rank': '4'
            },
            {
                'trainee_id': 'BAD002'
                # Missing required fields
            }
        ]

        surge = DataSurge(airbender_table)
        errors = surge.insert(mixed_records)
        cursor.connection.commit()

        assert errors == 0
        assert airbender_table.counts['insert'] == 2
        assert surge.skipped == 2

        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 2

    def test_large_dataset_multiple_batches(self, fire_nation_table, cursor):
        """Test processing large Fire Nation dataset across many batches."""
        records = [
            {
                'recruit_number': f'SOLDIER{i:05d}',
                'full_name': f'Fire Nation Soldier {i}',
                'military_rank': 'Private',
                'flame_intensity': str((i % 10) + 1)
            }
            for i in range(100)
        ]

        surge = DataSurge(fire_nation_table)
        errors = surge.insert(records)
        cursor.connection.commit()

        assert errors == 0
        assert fire_nation_table.counts['insert'] == 100

        cursor.execute("SELECT COUNT(*) as cnt FROM fire_nation_army")
        assert cursor.fetchone()['cnt'] == 100

    def test_complete_etl_workflow(self, airbender_table, airbender_records, cursor):
        """Test complete Air Nomad ETL workflow."""
        surge = DataSurge(airbender_table)

        # Initial load
        errors = surge.insert(airbender_records)
        cursor.connection.commit()
        assert errors == 0
        assert airbender_table.counts['insert'] == 3

        # Update existing records
        updated_records = [
            {
                **record,
                'mastery_rank': str(int(record['mastery_rank']) + 1)
            }
            for record in airbender_records
        ]

        errors = surge.update(updated_records)
        cursor.connection.commit()
        assert errors == 0
        assert airbender_table.counts['update'] == 3

        # Merge new and existing
        merge_records = airbender_records + [
            {
                'trainee_id': 'ROHAN001',
                'monk_name': 'Rohan',
                'home_temple': 'Air Temple Island',
                'mastery_rank': '1',
                'bison_companion': 'Young Bison',
                'daily_meditation': '5.0'
            }
        ]

        errors = surge.merge(merge_records)
        cursor.connection.commit()
        assert errors == 0
        assert airbender_table.counts['merge'] == 4

        # Verify final state
        cursor.execute("SELECT COUNT(*) as cnt FROM air_nomad_training")
        assert cursor.fetchone()['cnt'] == 4


class TestBulkSurgeExternalLoad:
    """
    The 'external' load methods (_load_oracle_sqlldr, _load_mssql_bcp,
    _load_mysql_external) can't be exercised end-to-end without a real
    Oracle/SQL Server/MySQL install and its CLI tools (sqlldr/bcp) - exactly
    why their dump()-call-site argument bugs went unnoticed. These call the
    real private methods directly (not a hand-copied 'correct' call) and
    stop only at the point that genuinely requires the missing external
    tool/server, proving everything before that - the dump() call included -
    actually works.
    """

    def test_load_oracle_sqlldr_reaches_the_subprocess_call(
        self, airbender_table, airbender_records, monkeypatch, tmp_path
    ):
        import dbtk.etl.bulk_surge as bulk_surge_module

        surge = BulkSurge(airbender_table)
        monkeypatch.setattr(
            surge, '_get_connection_config',
            lambda: {'user': 'u', 'password': 'p', 'database': 'db'}
        )
        # Force the "sqlldr isn't installed" outcome deterministically, rather
        # than counting on it actually being absent from the machine running
        # this test. Anything else (TypeError on dump()'s 'file' kwarg,
        # log_path join blowing up on a None log_dir) means a regression
        # before we ever got that far.
        def fake_run(cmd, **kwargs):
            raise FileNotFoundError(2, "No such file or directory", cmd[0])
        monkeypatch.setattr(bulk_surge_module.subprocess, 'run', fake_run)

        with pytest.raises(FileNotFoundError):
            surge._load_oracle_sqlldr(airbender_records, dump_path=tmp_path)

        assert surge.dump_path is not None
        assert surge.dump_path.exists()
        assert 'Aang' in surge.dump_path.read_text()

    def test_load_mssql_bcp_reaches_the_subprocess_call(
        self, airbender_table, airbender_records, monkeypatch, tmp_path
    ):
        import dbtk.etl.bulk_surge as bulk_surge_module

        surge = BulkSurge(airbender_table)
        monkeypatch.setattr(
            surge, '_get_connection_config',
            lambda: {'user': 'u', 'password': 'p', 'host': 'h', 'database': 'db'}
        )
        # Force the "bcp isn't installed" outcome deterministically - see
        # comment above.
        def fake_run(cmd, **kwargs):
            raise FileNotFoundError(2, "No such file or directory", cmd[0])
        monkeypatch.setattr(bulk_surge_module.subprocess, 'run', fake_run)

        with pytest.raises(FileNotFoundError):
            surge._load_mssql_bcp(airbender_records, dump_path=tmp_path / 'export.csv')

        assert surge.dump_path is not None
        assert surge.dump_path.exists()
        content = surge.dump_path.read_text()
        assert '\x1f' in content
        assert not content.startswith('nomad_id')  # write_headers=False

    def test_load_mysql_external_reaches_the_cursor_execute_call(
        self, airbender_table, airbender_records, tmp_path
    ):
        surge = BulkSurge(airbender_table)

        # sqlite doesn't understand LOAD DATA LOCAL INFILE syntax - that's the
        # *expected* failure. A TypeError instead means dump()'s call site
        # regressed before ever reaching cursor.execute().
        with pytest.raises(Exception) as exc_info:
            surge._load_mysql_external(airbender_records, dump_path=tmp_path)
        assert not isinstance(exc_info.value, TypeError)

        assert surge.dump_path is not None
        assert surge.dump_path.exists()
        assert 'Aang' in surge.dump_path.read_text()

    def test_log_dir_defaults_when_unconfigured(self, airbender_table, monkeypatch):
        """log_dir backs _load_oracle_sqlldr's log_path join - it must never be
        None, or that join blows up before sqlldr is even invoked."""
        import dbtk.etl.base_surge as base_surge_module
        # Simulate a config with no logging.directory key at all - get_setting()
        # falls through to whatever default the caller supplied.
        monkeypatch.setattr(base_surge_module, 'get_setting', lambda key, default=None: default)

        surge = BulkSurge(airbender_table)

        assert surge.log_dir == './logs'


class TestDequeBuffer:
    """DequeBuffer feeds psycopg2's copy_expert() as a file-like object while
    a background thread writes into it. read() retries on an empty queue -
    that retry must be a loop, not recursion, or a writer thread slower than
    the 0.1s poll interval eventually blows the stack on an otherwise-healthy
    load."""

    def test_read_survives_many_empty_polls(self):
        import sys
        from dbtk.etl.bulk_surge import DequeBuffer

        old_limit = sys.getrecursionlimit()
        sys.setrecursionlimit(60)
        try:
            buf = DequeBuffer()

            def delayed_write():
                time.sleep(7)  # ~70 empty 0.1s polls - past the lowered limit
                buf.write('done')
                buf.close()

            thread = threading.Thread(target=delayed_write, daemon=True)
            thread.start()
            assert buf.read() == 'done'
            thread.join()
        finally:
            sys.setrecursionlimit(old_limit)

    def test_read_returns_eof_after_close(self):
        from dbtk.etl.bulk_surge import DequeBuffer

        buf = DequeBuffer()
        buf.write('row1')
        buf.close()

        assert buf.read() == 'row1'
        assert buf.read() == ''  # EOF

    def test_write_unblocks_once_closed_with_nothing_draining_it(self):
        """A writer blocked on a full queue must notice close() and give up,
        rather than blocking forever once nothing's calling read() anymore
        (e.g. copy_expert already returned or raised). Runs the blocking
        write() in a background thread and joins with a bounded timeout, so
        a regression here fails the assertion instead of hanging the suite."""
        from dbtk.etl.bulk_surge import DequeBuffer

        buf = DequeBuffer(max_rows=1)
        buf.write('first')  # fills the queue - nothing will ever drain it

        def closer():
            time.sleep(0.3)
            buf.close()

        threading.Thread(target=closer, daemon=True).start()

        blocked_write = threading.Thread(target=buf.write, args=('second',), daemon=True)
        start = time.monotonic()
        blocked_write.start()
        blocked_write.join(timeout=5)

        assert not blocked_write.is_alive(), "write() did not unblock after close()"
        assert time.monotonic() - start < 5


def _live_postgres_db():
    """A real postgres connection for the rollback test below - this needs an
    actual server (unlike the rest of the suite, which only ever needs
    sqlite), so callers must skip cleanly when one isn't reachable."""
    import psycopg2
    from dbtk.database import postgres
    return postgres(
        user='postgres', password='postgres', database='dbtk_test',
        host='localhost', driver='psycopg2',
    )


@pytest.fixture
def postgres_db():
    try:
        db = _live_postgres_db()
    except Exception as e:
        pytest.skip(f"No live postgres reachable for this test: {e}")
    yield db
    db.close()


class TestBulkSurgePostgresRollback:
    """
    _load_postgres_psycopg2's raw copy_expert() usage doesn't tell postgres
    it should abort on a writer-thread failure the way _load_postgres_psycopg3's
    copy() context manager does automatically - verified against a real
    postgres, since the whole point is what postgres itself does with a COPY
    that ends early without any parse error. Requires PGHOST/local postgres
    with user=postgres/password=postgres reachable; skips otherwise.
    """

    def test_writer_failure_rolls_back_rather_than_partially_committing(self, postgres_db):
        db = postgres_db
        cur = db.cursor()
        cur.execute("DROP TABLE IF EXISTS bulk_rollback_test")
        cur.execute("CREATE TABLE bulk_rollback_test (id INT PRIMARY KEY, name TEXT)")
        db.commit()

        def boom_on_marker(val):
            if val == 'BOOM':
                raise ValueError('transform blew up mid-load')
            return val

        table = Table('bulk_rollback_test', {
            'id': {'field': 'id', 'primary_key': True},
            'name': {'field': 'name', 'fn': boom_on_marker},
        }, cursor=cur)

        # batch_size=1 so each good row is its own completed CSV row/batch
        # before the boom - matching the real "clean early EOF" failure mode.
        records = [
            {'id': 1, 'name': 'Aang'},
            {'id': 2, 'name': 'Katara'},
            {'id': 3, 'name': 'BOOM'},
            {'id': 4, 'name': 'Sokka'},
        ]
        surge = BulkSurge(table, batch_size=1)

        with pytest.raises(ValueError, match='transform blew up'):
            surge.load(records)

        # Simulate unrelated later code on this same connection calling
        # commit() - e.g. a wrapping try/finally, or the next statement in a
        # longer script. Nothing from this load should be there to commit.
        db.commit()

        # Check from an independent connection, not just a second cursor on
        # the same transaction, to rule out same-transaction visibility.
        fresh_db = _live_postgres_db()
        fresh_cur = fresh_db.cursor()
        fresh_cur.execute("SELECT * FROM bulk_rollback_test")
        assert fresh_cur.fetchall() == []
        fresh_db.close()


class TestBulkSurgePostgresNulls:
    """CSVWriter feeds Postgres COPY with null_string='\\N'; NULL and '' must
    stay distinct in a text column, and numbers must still load. Requires a
    live postgres like TestBulkSurgePostgresRollback; skips otherwise."""

    def test_null_and_empty_string_stay_distinct(self, postgres_db):
        db = postgres_db
        cur = db.cursor()
        cur.execute("DROP TABLE IF EXISTS bulk_null_test")
        cur.execute("CREATE TABLE bulk_null_test (id INT PRIMARY KEY, name TEXT, amount NUMERIC(8,2))")
        db.commit()

        table = Table('bulk_null_test', {
            'id': {'field': 'id', 'primary_key': True},
            'name': {'field': 'name'},
            'amount': {'field': 'amount'},
        }, cursor=cur, null_values=())  # Table maps '' to NULL by default

        from decimal import Decimal
        records = [
            {'id': 1, 'name': None, 'amount': Decimal('1.50')},
            {'id': 2, 'name': '', 'amount': None},
            {'id': 3, 'name': 'Toph', 'amount': Decimal('-2.25')},
        ]
        BulkSurge(table).load(records)
        db.commit()

        cur.execute("SELECT id, name IS NULL, name, amount FROM bulk_null_test ORDER BY id")
        rows = [tuple(r) for r in cur.fetchall()]
        assert rows == [
            (1, True, None, Decimal('1.50')),
            (2, False, '', None),
            (3, False, 'Toph', Decimal('-2.25')),
        ]
        cur.execute("DROP TABLE bulk_null_test")
        db.commit()


class TestBulkSurgeOracleDirectTableName:
    """_load_oracle_direct() schema/table parsing, exercised without a live Oracle connection."""

    @staticmethod
    def _fake_surge(table_name: str):
        from unittest.mock import MagicMock
        from dbtk.dialects import OracleDialect
        surge = MagicMock()
        surge.cursor.connection.dialect = OracleDialect()
        surge.table.name = table_name
        surge._get_columns.return_value = ['id', 'name']
        surge.batched.return_value = [[(1, 'Zuko')]]
        surge.batch_size = 1000
        return surge

    def test_schema_and_table_passed_to_direct_path_load(self):
        surge = self._fake_surge('ozai.fire_nation')
        BulkSurge._load_oracle_direct(surge, [])

        kwargs = surge.cursor.connection.direct_path_load.call_args.kwargs
        assert kwargs['schema_name'] == 'ozai'
        assert kwargs['table_name'] == 'fire_nation'

    def test_three_part_name_raises(self):
        # Oracle has no database.schema.table names
        surge = self._fake_surge('caldera.ozai.fire_nation')
        with pytest.raises(ValueError, match='database link'):
            BulkSurge._load_oracle_direct(surge, [])

    def test_unqualified_name_raises(self):
        surge = self._fake_surge('fire_nation')
        with pytest.raises(ValueError, match=r'\[schema\]\.\[table\]'):
            BulkSurge._load_oracle_direct(surge, [])
