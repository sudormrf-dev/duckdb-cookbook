"""
Recipe: Parallel Execution in DuckDB

Use case: Saturating all CPU cores for heavy aggregations, joins, and scans.
Key insight: DuckDB is parallel by default.  ``SET threads = N`` gives you
             explicit control, and the query optimizer selects a parallel
             plan automatically.  No code changes required.
"""
from __future__ import annotations

import os
import time

import duckdb

# ---------------------------------------------------------------------------
# Thread configuration
# ---------------------------------------------------------------------------


def configure_threads(con: duckdb.DuckDBPyConnection, n_threads: int) -> None:
    """Set the number of threads DuckDB uses for query execution.

    DuckDB defaults to the number of logical CPU cores.  Reducing threads
    can be useful when sharing a machine, and increasing beyond core count
    rarely helps (and can hurt due to context-switching).

    Args:
        con: Active DuckDB connection.
        n_threads: Number of threads to use.

    Example::

        configure_threads(con, n_threads=8)  # production: all cores
        configure_threads(con, n_threads=2)  # testing: limit contention
    """
    con.execute(f"SET threads = {n_threads}")
    actual = con.execute("SELECT current_setting('threads')").fetchone()
    print(f"=== Threads set to: {actual[0]} ===")  # type: ignore[index]  # noqa: T201


def get_cpu_count(con: duckdb.DuckDBPyConnection) -> int:
    """Return the number of logical CPUs available to DuckDB.

    Args:
        con: Active DuckDB connection.

    Returns:
        Number of logical CPU cores on the current machine.
    """
    result = con.execute("SELECT current_setting('threads')").fetchone()
    return int(result[0])  # type: ignore[index]


# ---------------------------------------------------------------------------
# Parallel aggregation benchmark
# ---------------------------------------------------------------------------


def benchmark_parallel_aggregation(
    con: duckdb.DuckDBPyConnection,
    n_rows: int = 5_000_000,
) -> None:
    """Compare aggregation speed at 1 vs N threads.

    This creates a large in-memory table and runs a multi-group aggregation
    twice -- once single-threaded to show the baseline, once with all cores.

    Args:
        con: Active DuckDB connection.
        n_rows: Number of synthetic rows to generate.
    """
    # Build the dataset inside DuckDB (no Python loop needed)
    con.execute(f"""
        CREATE OR REPLACE TABLE perf_data AS
        SELECT
            range                                    AS id,
            (range % 1000)::INTEGER                  AS group_id,
            (random() * 10_000)::DOUBLE              AS amount,
            chr(65 + (range % 26)::INTEGER)          AS category
        FROM range({n_rows})
    """)  # noqa: S608

    query = """
        SELECT
            group_id,
            category,
            COUNT(*)       AS cnt,
            SUM(amount)    AS total,
            AVG(amount)    AS avg_val,
            STDDEV(amount) AS std_val
        FROM   perf_data
        GROUP  BY group_id, category
        ORDER  BY total DESC
        LIMIT  10
    """

    # Single-threaded baseline
    con.execute("SET threads = 1")
    t0 = time.perf_counter()
    con.execute(query).fetchall()
    single_ms = (time.perf_counter() - t0) * 1000

    # All cores
    n_cores = os.cpu_count() or 4
    con.execute(f"SET threads = {n_cores}")
    t0 = time.perf_counter()
    con.execute(query).fetchall()
    multi_ms = (time.perf_counter() - t0) * 1000

    speedup = single_ms / multi_ms if multi_ms > 0 else 1.0
    print(f"\n=== Parallel aggregation ({n_rows:,} rows) ===")  # noqa: T201
    print(f"  1 thread   : {single_ms:7.1f} ms")  # noqa: T201
    print(f"  {n_cores} threads : {multi_ms:7.1f} ms")  # noqa: T201
    print(f"  Speedup    : {speedup:.2f}x")  # noqa: T201


# ---------------------------------------------------------------------------
# Parallel file scan
# ---------------------------------------------------------------------------


def demo_parallel_scan(con: duckdb.DuckDBPyConnection, parquet_glob: str) -> None:
    """Demonstrate parallel file scanning across multiple Parquet files.

    When reading multiple files via a glob pattern, DuckDB distributes
    file reads across threads automatically.  Each thread processes an
    independent set of row groups, so throughput scales linearly with
    the number of files (up to the thread count).

    Args:
        con: Active DuckDB connection.
        parquet_glob: Glob pattern matching multiple Parquet files,
                      e.g. ``'/data/events/*.parquet'``.
    """
    t0 = time.perf_counter()
    result = con.execute(f"""
        SELECT COUNT(*) AS total_rows
        FROM read_parquet('{parquet_glob}')
    """).fetchone()  # noqa: S608
    elapsed_ms = (time.perf_counter() - t0) * 1000

    print(f"\n=== Parallel scan: {result[0]:,} rows in {elapsed_ms:.1f} ms ===")  # type: ignore[index]  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all parallel execution demonstrations."""
    con = duckdb.connect(":memory:")
    configure_threads(con, os.cpu_count() or 4)
    benchmark_parallel_aggregation(con, n_rows=500_000)
    con.close()
    print("\n✓ parallel_execution demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
