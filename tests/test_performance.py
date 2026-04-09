"""Tests for cookbook/performance/."""
from __future__ import annotations

import pathlib

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from cookbook.performance.memory_management import (
    chunked_query,
    configure_memory,
    show_memory_usage,
    stream_to_arrow_batches,
)
from cookbook.performance.parallel_execution import (
    benchmark_parallel_aggregation,
    configure_threads,
    demo_parallel_scan,
    get_cpu_count,
)
from cookbook.performance.parquet_optimization import (
    _create_sample_parquet,
    benchmark_compression,
    write_partitioned_parquet,
    write_with_row_group_size,
)

# ---------------------------------------------------------------------------
# memory_management
# ---------------------------------------------------------------------------


def test_configure_memory() -> None:
    con = duckdb.connect(":memory:")
    configure_memory(con, memory_limit="256MB")
    setting = con.execute("SELECT current_setting('memory_limit')").fetchone()
    assert setting is not None
    # DuckDB normalises the limit to its internal unit string (e.g. '244.1 MiB')
    assert setting[0]  # non-empty
    con.close()


def test_configure_memory_with_temp_dir(tmp_path: pathlib.Path) -> None:
    con = duckdb.connect(":memory:")
    configure_memory(con, memory_limit="512MB", temp_dir=str(tmp_path))
    setting = con.execute("SELECT current_setting('memory_limit')").fetchone()
    assert setting is not None and setting[0]
    con.close()


def test_show_memory_usage() -> None:
    con = duckdb.connect(":memory:")
    # Should not raise
    show_memory_usage(con)
    con.close()


def test_chunked_query_covers_all_rows() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t AS SELECT range AS id FROM range(100)")
    all_ids = set()
    for chunk in chunked_query(con, "SELECT id FROM t ORDER BY id", chunk_size=30):
        for row in chunk:
            all_ids.add(row[0])
    assert all_ids == set(range(100))
    con.close()


def test_chunked_query_empty_table() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE empty_t (id INTEGER)")
    chunks = list(chunked_query(con, "SELECT * FROM empty_t", chunk_size=10))
    assert chunks == []
    con.close()


def test_stream_to_arrow_batches() -> None:
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE big AS SELECT range AS id, (random() * 100)::DOUBLE AS v FROM range(5000)")  # noqa: E501
    # Should not raise; just processes all batches
    stream_to_arrow_batches(con, "SELECT * FROM big", batch_size=1000)
    con.close()


# ---------------------------------------------------------------------------
# parallel_execution
# ---------------------------------------------------------------------------


def test_configure_threads() -> None:
    con = duckdb.connect(":memory:")
    configure_threads(con, 2)
    setting = con.execute("SELECT current_setting('threads')").fetchone()
    assert setting is not None and int(setting[0]) == 2  # noqa: PLR2004
    con.close()


def test_get_cpu_count_positive() -> None:
    con = duckdb.connect(":memory:")
    count = get_cpu_count(con)
    assert count >= 1
    con.close()


def test_benchmark_parallel_aggregation_runs() -> None:
    con = duckdb.connect(":memory:")
    # Use a small n_rows so the test stays fast
    benchmark_parallel_aggregation(con, n_rows=10_000)
    # The table should have been created
    result = con.execute("SELECT COUNT(*) FROM perf_data").fetchone()
    assert result is not None and result[0] == 10_000  # noqa: PLR2004
    con.close()


def test_demo_parallel_scan(tmp_path: pathlib.Path) -> None:
    # Write two small parquet shards
    for i in range(2):
        tbl = pa.table({"id": list(range(i * 50, i * 50 + 50))})
        pq.write_table(tbl, tmp_path / f"shard_{i}.parquet")

    con = duckdb.connect(":memory:")
    demo_parallel_scan(con, str(tmp_path / "*.parquet"))
    con.close()


# ---------------------------------------------------------------------------
# parquet_optimization
# ---------------------------------------------------------------------------


def test_write_with_row_group_size(tmp_path: pathlib.Path) -> None:
    con = duckdb.connect(":memory:")
    source = tmp_path / "source.parquet"
    _create_sample_parquet(source, n_rows=10_000)

    out = tmp_path / "out.parquet"
    write_with_row_group_size(con, str(source), str(out), row_group_size=5_000)

    # Verify the file was written and has content
    assert out.exists()
    count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out}')").fetchone()  # noqa: S608
    assert count is not None and count[0] == 10_000  # noqa: PLR2004
    con.close()


def test_write_partitioned_parquet(tmp_path: pathlib.Path) -> None:
    con = duckdb.connect(":memory:")
    source = tmp_path / "source.parquet"
    _create_sample_parquet(source, n_rows=1_000)

    out_dir = str(tmp_path / "partitioned")
    write_partitioned_parquet(con, str(source), out_dir, partition_cols=["region"])

    # Verify partition directories were created
    partitioned_path = pathlib.Path(out_dir)
    region_dirs = [d for d in partitioned_path.iterdir() if d.is_dir()]
    assert len(region_dirs) >= 1

    # Verify total row count
    query = (
        f"SELECT COUNT(*) FROM read_parquet("  # noqa: S608
        f"'{out_dir}/**/*.parquet', hive_partitioning=true)"
    )
    total = con.execute(query).fetchone()  # noqa: RUF100, S608
    assert total is not None and total[0] == 1_000  # noqa: PLR2004
    con.close()


def test_benchmark_compression_runs(tmp_path: pathlib.Path) -> None:
    con = duckdb.connect(":memory:")
    source = tmp_path / "source.parquet"
    _create_sample_parquet(source, n_rows=5_000)
    # Should not raise
    benchmark_compression(con, str(source), tmp_path)
    con.close()
