"""Tests for cookbook/etl_patterns/."""
from __future__ import annotations

import pathlib  # noqa: TC003

import duckdb
import pytest

from cookbook.etl_patterns.data_quality import (
    DataQualityError,
    assert_query,
    check_freshness,
    check_not_null,
    check_range,
    check_referential_integrity,
    check_regex,
    check_unique,
    run_quality_suite,
)
from cookbook.etl_patterns.incremental_load import (
    cdc_merge,
    incremental_load,
    seed_source_data,
    setup_tables,
    upsert_records,
)
from cookbook.etl_patterns.schema_evolution import (
    demo_add_column,
    demo_parquet_schema_evolution,
    demo_rename_column,
    demo_type_migration,
)

# ---------------------------------------------------------------------------
# incremental_load
# ---------------------------------------------------------------------------


def test_incremental_load_first_run_loads_all() -> None:
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)
    rows = incremental_load(con)
    assert rows == 5  # noqa: PLR2004
    con.close()


def test_incremental_load_second_run_loads_nothing() -> None:
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)
    incremental_load(con)
    rows = incremental_load(con)
    assert rows == 0
    con.close()


def test_incremental_load_picks_up_new_rows() -> None:
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)
    incremental_load(con)
    # Add a new row with a future timestamp
    con.execute("""
        INSERT INTO source_orders VALUES
        (99, 999, 1.00, 'pending', '2099-01-01 00:00:00'::TIMESTAMP, '2099-01-01 00:00:00'::TIMESTAMP)
    """)  # noqa: E501
    rows = incremental_load(con)
    assert rows == 1
    con.close()


def test_upsert_inserts_new_record() -> None:
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)
    incremental_load(con)

    upsert_records(con, [(100, 999, 50.00, "pending", "2024-12-01 09:00:00", "2024-12-01 09:00:00")])  # noqa: E501
    row = con.execute("SELECT order_id FROM orders WHERE order_id = 100").fetchone()
    assert row is not None and row[0] == 100  # noqa: PLR2004
    con.close()


def test_upsert_updates_existing_record() -> None:
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)
    incremental_load(con)

    upsert_records(con, [(1, 100, 250.00, "refunded", "2024-01-01 08:00:00", "2024-06-01 12:00:00")])  # noqa: E501
    row = con.execute("SELECT status FROM orders WHERE order_id = 1").fetchone()
    assert row is not None and row[0] == "refunded"
    con.close()


def test_cdc_merge_applies_all_operations() -> None:
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)
    incremental_load(con)

    con.execute("""
        CREATE OR REPLACE TABLE cdc_staging AS
        SELECT * FROM (VALUES
            ('I', 99, 200, 100.00, 'pending',   '2024-12-01 08:00:00'::TIMESTAMP, '2024-12-01 08:00:00'::TIMESTAMP),
            ('U',  3, 102,  75.00, 'completed', '2024-01-03 11:00:00'::TIMESTAMP, '2024-12-01 09:00:00'::TIMESTAMP),
            ('D',  5, 103,   0.00, 'cancelled', '2024-01-05 16:00:00'::TIMESTAMP, '2024-12-01 10:00:00'::TIMESTAMP)
        ) t(op, order_id, customer_id, amount, status, created_at, updated_at)
    """)  # noqa: E501
    cdc_merge(con)

    # order 99 inserted
    row99 = con.execute("SELECT COUNT(*) FROM orders WHERE order_id = 99").fetchone()
    assert row99 is not None and row99[0] == 1  # noqa: E501
    # order 3 updated
    row3 = con.execute("SELECT status FROM orders WHERE order_id = 3").fetchone()
    assert row3 is not None and row3[0] == "completed"  # noqa: E501
    # order 5 deleted
    row5 = con.execute("SELECT COUNT(*) FROM orders WHERE order_id = 5").fetchone()
    assert row5 is not None and row5[0] == 0  # noqa: E501
    con.close()


# ---------------------------------------------------------------------------
# schema_evolution
# ---------------------------------------------------------------------------


def test_add_column_adds_with_default() -> None:
    con = duckdb.connect(":memory:")
    demo_add_column(con)
    cols = [r[0] for r in con.execute("DESCRIBE products").fetchall()]
    assert "category" in cols
    assert "is_active" in cols
    # Default values applied
    row = con.execute("SELECT category, is_active FROM products LIMIT 1").fetchone()
    assert row is not None and row[0] == "general" and row[1] is True
    con.close()


def test_rename_column() -> None:
    con = duckdb.connect(":memory:")
    demo_add_column(con)
    demo_rename_column(con)
    cols = [r[0] for r in con.execute("DESCRIBE products").fetchall()]
    assert "unit_price" in cols
    assert "price" not in cols
    con.close()


def test_parquet_schema_evolution_union_by_name(tmp_path: pathlib.Path) -> None:
    demo_parquet_schema_evolution(tmp_path)
    con = duckdb.connect(":memory:")
    result = con.execute(f"""
        SELECT COUNT(*) FROM read_parquet('{tmp_path}/*.parquet', union_by_name=true)
    """).fetchone()  # noqa: S608
    assert result is not None and result[0] == 4  # noqa: PLR2004
    con.close()


def test_demo_type_migration() -> None:
    con = duckdb.connect(":memory:")
    demo_type_migration(con)
    # After migration the column should be BIGINT
    schema = con.execute(
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_name = 'metrics' AND column_name = 'value'"
    ).fetchone()
    assert schema is not None
    assert "BIGINT" in schema[0].upper()
    con.close()


# ---------------------------------------------------------------------------
# data_quality
# ---------------------------------------------------------------------------


def test_assert_query_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER)")
    con.execute("INSERT INTO t VALUES (1), (2)")
    failures = assert_query(con, "test pass", "SELECT id FROM t WHERE id > 100")
    assert failures == 0
    con.close()


def test_assert_query_fails() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER)")
    con.execute("INSERT INTO t VALUES (1), (200)")
    with pytest.raises(DataQualityError):
        assert_query(con, "test fail", "SELECT id FROM t WHERE id > 100", max_failures=0)  # noqa: E501
    con.close()


def test_check_not_null_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO t VALUES (1, 'Alice'), (2, 'Bob')")
    check_not_null(con, "t", ["id", "name"])
    con.close()


def test_check_not_null_fails_on_null() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO t VALUES (1, NULL)")
    with pytest.raises(DataQualityError):
        check_not_null(con, "t", ["name"])
    con.close()


def test_check_unique_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER)")
    con.execute("INSERT INTO t VALUES (1), (2), (3)")
    check_unique(con, "t", ["id"])
    con.close()


def test_check_unique_fails_on_duplicate() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (id INTEGER)")
    con.execute("INSERT INTO t VALUES (1), (1)")
    with pytest.raises(DataQualityError):
        check_unique(con, "t", ["id"])
    con.close()


def test_check_range_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (val INTEGER)")
    con.execute("INSERT INTO t VALUES (5), (10), (15)")
    check_range(con, "t", "val", min_val=0, max_val=100)
    con.close()


def test_check_range_fails_below_min() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (val INTEGER)")
    con.execute("INSERT INTO t VALUES (-1), (5)")
    with pytest.raises(DataQualityError):
        check_range(con, "t", "val", min_val=0)
    con.close()


def test_check_referential_integrity_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE parent (id INTEGER)")
    con.execute("INSERT INTO parent VALUES (1), (2), (3)")
    con.execute("CREATE TABLE child (pid INTEGER)")
    con.execute("INSERT INTO child VALUES (1), (2)")
    check_referential_integrity(con, "child", "pid", "parent", "id")
    con.close()


def test_check_referential_integrity_fails() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE parent (id INTEGER)")
    con.execute("INSERT INTO parent VALUES (1), (2)")
    con.execute("CREATE TABLE child (pid INTEGER)")
    con.execute("INSERT INTO child VALUES (1), (999)")
    with pytest.raises(DataQualityError):
        check_referential_integrity(con, "child", "pid", "parent", "id")
    con.close()


def test_check_regex_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (email VARCHAR)")
    con.execute("INSERT INTO t VALUES ('alice@example.com'), ('bob@test.org')")
    check_regex(con, "t", "email", r"^[^@]+@[^@]+\.[^@]+$")
    con.close()


def test_check_regex_fails() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (email VARCHAR)")
    con.execute("INSERT INTO t VALUES ('not-an-email')")
    with pytest.raises(DataQualityError):
        check_regex(con, "t", "email", r"^[^@]+@[^@]+\.[^@]+$")
    con.close()


def test_check_freshness_passes() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (ts TIMESTAMP)")
    con.execute("INSERT INTO t VALUES (now() - INTERVAL 1 HOUR)")
    # Should pass with a 24h window — does not raise
    check_freshness(con, "t", "ts", max_age_hours=24.0)
    con.close()


def test_check_freshness_warns_old_data() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (ts TIMESTAMP)")
    # Insert a timestamp well in the past — freshness will WARN but not raise
    con.execute("INSERT INTO t VALUES ('2000-01-01 00:00:00'::TIMESTAMP)")
    check_freshness(con, "t", "ts", max_age_hours=1.0)
    con.close()


def test_run_quality_suite() -> None:
    con = duckdb.connect(":memory:")
    run_quality_suite(con)
    con.close()
