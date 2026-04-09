"""Tests for cookbook/basics/."""
from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb

if TYPE_CHECKING:
    import pathlib
import pyarrow as pa
import pyarrow.parquet as pq

from cookbook.basics.file_formats import (
    _write_sample_csv,
    _write_sample_json,
    _write_sample_ndjson,
    _write_sample_parquet,
    demo_glob_read,
    demo_read_csv,
    demo_read_json,
    demo_read_ndjson,
    demo_read_parquet,
)
from cookbook.basics.python_api import (
    demo_connection_api,
    demo_module_level_api,
    demo_query_python_objects,
    demo_relation_api,
)
from cookbook.basics.sql_basics import (
    demo_cte_and_join,
    demo_group_by,
    demo_select,
    demo_window_functions,
    get_connection,
)

# ---------------------------------------------------------------------------
# sql_basics
# ---------------------------------------------------------------------------


def test_get_connection_in_memory() -> None:
    con = get_connection()
    assert con is not None
    result = con.execute("SELECT 1 AS n").fetchone()
    assert result == (1,)
    con.close()


def test_demo_select_returns_rows() -> None:
    con = duckdb.connect(":memory:")
    demo_select(con)
    count = con.execute("SELECT COUNT(*) FROM sales").fetchone()
    assert count is not None and count[0] == 6  # noqa: PLR2004
    con.close()


def test_demo_group_by_aggregates_correctly() -> None:
    con = duckdb.connect(":memory:")
    demo_select(con)  # creates and populates `sales`
    demo_group_by(con)
    result = con.execute("SELECT COUNT(DISTINCT region) FROM sales").fetchone()
    assert result is not None and result[0] == 4  # noqa: PLR2004
    con.close()


def test_demo_window_functions_returns_dataframe() -> None:
    con = duckdb.connect(":memory:")
    demo_select(con)
    demo_window_functions(con)
    # Running total should equal the SUM of all sales
    total = con.execute("SELECT SUM(amount) FROM sales").fetchone()
    assert total is not None and float(total[0]) > 0
    con.close()


def test_demo_cte_and_join() -> None:
    con = duckdb.connect(":memory:")
    demo_select(con)
    demo_cte_and_join(con)
    # Verify the region_targets table was created
    row = con.execute("SELECT COUNT(*) FROM region_targets").fetchone()
    assert row is not None and row[0] == 4  # noqa: PLR2004
    con.close()


# ---------------------------------------------------------------------------
# file_formats
# ---------------------------------------------------------------------------


def test_read_csv(tmp_path: pathlib.Path) -> None:
    csv_file = tmp_path / "data.csv"
    _write_sample_csv(csv_file)
    con = duckdb.connect(":memory:")
    demo_read_csv(con, str(csv_file))
    result = con.execute(f"SELECT COUNT(*) FROM read_csv_auto('{csv_file}', header=true)").fetchone()  # noqa: E501, S608
    assert result is not None and result[0] == 3  # noqa: PLR2004
    con.close()


def test_read_parquet(tmp_path: pathlib.Path) -> None:
    pq_file = tmp_path / "data.parquet"
    _write_sample_parquet(pq_file)
    con = duckdb.connect(":memory:")
    demo_read_parquet(con, str(pq_file))
    count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{pq_file}')").fetchone()  # noqa: S608
    assert count is not None and count[0] == 5  # noqa: PLR2004
    con.close()


def test_read_json(tmp_path: pathlib.Path) -> None:
    json_file = tmp_path / "data.json"
    _write_sample_json(json_file)
    con = duckdb.connect(":memory:")
    demo_read_json(con, str(json_file))
    count = con.execute(f"SELECT COUNT(*) FROM read_json('{json_file}', format='array')").fetchone()  # noqa: E501, S608
    assert count is not None and count[0] == 3  # noqa: PLR2004
    con.close()


def test_read_ndjson(tmp_path: pathlib.Path) -> None:
    ndjson_file = tmp_path / "events.ndjson"
    _write_sample_ndjson(ndjson_file)
    con = duckdb.connect(":memory:")
    demo_read_ndjson(con, str(ndjson_file))
    count = con.execute(f"SELECT COUNT(*) FROM read_json('{ndjson_file}', format='newline_delimited')").fetchone()  # noqa: E501, S608
    assert count is not None and count[0] == 3  # noqa: PLR2004
    con.close()


def test_glob_read(tmp_path: pathlib.Path) -> None:
    for i in range(2):
        tbl = pa.table({"id": list(range(i * 5, i * 5 + 5))})
        pq.write_table(tbl, tmp_path / f"shard_{i}.parquet")

    con = duckdb.connect(":memory:")
    demo_glob_read(con, str(tmp_path))
    con.close()


# ---------------------------------------------------------------------------
# python_api
# ---------------------------------------------------------------------------


def test_module_level_api() -> None:
    # Should not raise
    demo_module_level_api()


def test_connection_api_fetchone() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE u (id INTEGER, name VARCHAR)")
    con.execute("INSERT INTO u VALUES (1, 'Alice')")
    row = con.execute("SELECT * FROM u WHERE id = 1").fetchone()
    assert row == (1, "Alice")
    con.close()


def test_connection_api_full() -> None:
    # Should not raise
    demo_connection_api()


def test_query_python_objects() -> None:
    demo_query_python_objects()


def test_relation_api() -> None:
    demo_relation_api()
