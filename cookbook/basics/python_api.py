"""
Recipe: DuckDB Python API vs SQL API

Use case: Understanding when to use duckdb.sql() (quick scripts) vs
          duckdb.connect() (applications), and how DuckDB integrates
          with Python objects -- lists, dicts, DataFrames, and Arrow tables.
Key insight: DuckDB can query Python objects *directly* by name from the
             calling scope -- no COPY or INSERT step needed.
"""
from __future__ import annotations

import duckdb
import pandas as pd
import pyarrow as pa

# ---------------------------------------------------------------------------
# Module-level SQL API (duckdb.sql)
# ---------------------------------------------------------------------------


def demo_module_level_api() -> None:
    """Show the module-level ``duckdb.sql()`` shortcut.

    Best for: scripts, notebooks, one-off queries.
    DuckDB maintains a thread-local default connection under the hood.
    """
    # Query a literal table expression
    result = duckdb.sql("SELECT 42 AS answer, 'hello' AS greeting").fetchone()
    print(f"=== Module-level API: {result} ===")  # noqa: T201

    # Query a Python list via VALUES -- explicit and version-safe
    result_df = duckdb.sql("""
        SELECT * FROM (VALUES
            (1, 'Alice', 85.5),
            (2, 'Bob',   92.0),
            (3, 'Carol', 78.3)
        ) t(id, name, score)
    """).fetchdf()
    print("\n=== Query Python list directly ===")  # noqa: T201
    print(result_df.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Connection-based API (recommended for applications)
# ---------------------------------------------------------------------------


def demo_connection_api() -> None:
    """Show the explicit connection API.

    Best for: applications, long-lived processes, multi-threaded code.
    Each connection has its own transaction and configuration namespace.
    """
    con = duckdb.connect(":memory:")

    # Parameterised queries -- always use these to avoid SQL injection
    con.execute("CREATE TABLE users (id INTEGER, name VARCHAR, score DOUBLE)")
    con.executemany(
        "INSERT INTO users VALUES (?, ?, ?)",
        [(1, "Alice", 85.5), (2, "Bob", 92.0), (3, "Carol", 78.3)],
    )

    # fetchone, fetchmany, fetchall, fetchdf, fetchnumpy, fetch_arrow_table
    row = con.execute("SELECT * FROM users WHERE id = ?", [1]).fetchone()
    print(f"\n=== fetchone: {row} ===")  # noqa: T201

    df = con.execute("SELECT * FROM users ORDER BY score DESC").fetchdf()
    print("\n=== fetchdf ===")  # noqa: T201
    print(df.to_string(index=False))  # noqa: T201

    con.close()


# ---------------------------------------------------------------------------
# Querying Python objects by name
# ---------------------------------------------------------------------------


def demo_query_python_objects() -> None:
    """Query Python dicts, lists, and Arrow tables by variable name.

    DuckDB resolves names in the *caller's local scope*, which makes
    this pattern feel magical. No registration step required.
    """
    con = duckdb.connect(":memory:")

    # Query a pandas DataFrame directly (scope-based, zero-copy)
    records = pd.DataFrame({  # noqa: F841
        "product": ["Widget A", "Widget B", "Widget C"],
        "revenue": [1200, 850, 2100],
    })
    top = con.execute(
        "SELECT product, revenue FROM records ORDER BY revenue DESC LIMIT 2"
    ).fetchall()
    print(f"\n=== Query pandas DataFrame: {top} ===")  # noqa: T201

    # Query an Arrow table in-place
    arrow_tbl = pa.table({"x": [1, 2, 3, 4, 5], "y": [10, 20, 30, 40, 50]})  # noqa: F841
    total = con.execute("SELECT SUM(y) AS total FROM arrow_tbl").fetchone()
    print(f"\n=== Query Arrow table: SUM(y) = {total[0]} ===")  # type: ignore[index]  # noqa: T201

    con.close()


# ---------------------------------------------------------------------------
# Relation API -- programmatic query building
# ---------------------------------------------------------------------------


def demo_relation_api() -> None:
    """Use the Relation API to build queries programmatically.

    The Relation API wraps SQL in a lazy, chainable Python interface
    similar to Polars' LazyFrame or SQLAlchemy Core.  DuckDB compiles
    the whole chain into a single optimised query plan.
    """
    con = duckdb.connect(":memory:")
    con.execute("""
        CREATE TABLE events AS
        SELECT * FROM (VALUES
            (1, 'click',    '2024-01-01'),
            (2, 'view',     '2024-01-01'),
            (3, 'purchase', '2024-01-02'),
            (4, 'click',    '2024-01-02'),
            (5, 'click',    '2024-01-03')
        ) t(id, event_type, event_date)
    """)

    rel = (
        con.table("events")
        .filter("event_type = 'click'")
        .aggregate("event_date, COUNT(*) AS clicks", "event_date")
        .order("event_date")
    )

    print("\n=== Relation API (click counts by date) ===")  # noqa: T201
    print(rel.fetchdf().to_string(index=False))  # noqa: T201
    # (rel.explain() shows the query plan in DuckDB 1.x)
    print("\nSQL plan available via: rel.explain()")  # noqa: T201

    con.close()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all Python API demonstrations."""
    demo_module_level_api()
    demo_connection_api()
    demo_query_python_objects()
    demo_relation_api()
    print("\n✓ python_api demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
