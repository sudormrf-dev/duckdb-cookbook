"""Tests for cookbook/arrow_integration/."""
from __future__ import annotations

import duckdb
import pyarrow as pa

from cookbook.arrow_integration.arrow_zero_copy import (
    arrow_to_duckdb,
    duckdb_to_arrow,
    round_trip_demo,
    stream_arrow_batches,
)
from cookbook.arrow_integration.pandas_migration import (
    demo_filter_equivalent,
    demo_groupby_equivalent,
    demo_merge_equivalent,
    demo_pandas_roundtrip,
    demo_pivot_equivalent,
)

# ---------------------------------------------------------------------------
# arrow_zero_copy
# ---------------------------------------------------------------------------


def test_duckdb_to_arrow_returns_arrow_table() -> None:
    con = duckdb.connect(":memory:")
    table = duckdb_to_arrow(con)
    assert isinstance(table, pa.Table)
    assert table.num_rows == 5  # noqa: PLR2004
    assert "event_type" in table.schema.names
    con.close()


def test_arrow_to_duckdb_query() -> None:
    con = duckdb.connect(":memory:")
    arrow_table = pa.table(
        {
            "event_type": ["click", "view", "purchase"],
            "value": [10.0, 5.0, 100.0],
        }
    )
    arrow_to_duckdb(con, arrow_table)
    result = con.execute("SELECT COUNT(*) FROM arrow_table").fetchone()
    assert result is not None and result[0] == 3  # noqa: PLR2004
    con.close()


def test_arrow_zero_copy_sum() -> None:
    con = duckdb.connect(":memory:")
    arrow_table = pa.table({"x": [1, 2, 3, 4, 5]})  # noqa: F841
    total = con.execute("SELECT SUM(x) FROM arrow_table").fetchone()
    assert total is not None and total[0] == 15  # noqa: PLR2004
    con.close()


def test_stream_arrow_batches() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE nums AS SELECT range AS id, (random())::DOUBLE AS v FROM range(500)")  # noqa: E501
    stream_arrow_batches(con)
    con.close()


def test_round_trip_demo() -> None:
    con = duckdb.connect(":memory:")
    duckdb_to_arrow(con)  # sets up the `events` table
    round_trip_demo(con)
    con.close()


def test_fetch_arrow_table_schema() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t AS SELECT 1 AS id, 'hello' AS name")
    tbl = con.execute("SELECT * FROM t").to_arrow_table()
    assert set(tbl.schema.names) == {"id", "name"}
    con.close()


# ---------------------------------------------------------------------------
# pandas_migration
# ---------------------------------------------------------------------------


def test_groupby_equivalent() -> None:
    con = duckdb.connect(":memory:")
    demo_groupby_equivalent(con)
    con.close()


def test_merge_equivalent() -> None:
    con = duckdb.connect(":memory:")
    demo_merge_equivalent(con)
    con.close()


def test_filter_equivalent() -> None:
    con = duckdb.connect(":memory:")
    demo_filter_equivalent(con)
    con.close()


def test_pivot_equivalent() -> None:
    con = duckdb.connect(":memory:")
    demo_pivot_equivalent(con)
    con.close()


def test_pandas_roundtrip() -> None:
    con = duckdb.connect(":memory:")
    demo_pandas_roundtrip(con)
    con.close()
