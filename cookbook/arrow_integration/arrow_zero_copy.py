"""
Recipe: Arrow Zero-Copy Integration

Use case: Moving data between DuckDB and PyArrow (and any Arrow-aware library)
          without serialisation overhead — no Python loops, no copies.
Key insight: DuckDB and PyArrow share an in-process Arrow memory buffer.
             ``fetch_arrow_table()`` returns a view of DuckDB's memory;
             ``duckdb.arrow(table)`` registers an Arrow table as a
             virtual DuckDB relation — both directions are O(1) in memory.
"""
from __future__ import annotations

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

# ---------------------------------------------------------------------------
# DuckDB → Arrow (fetch_arrow_table)
# ---------------------------------------------------------------------------


def duckdb_to_arrow(con: duckdb.DuckDBPyConnection) -> pa.Table:
    """Run a DuckDB query and return results as an Arrow Table (zero-copy).

    ``fetch_arrow_table()`` transfers data via the Arrow IPC format shared
    in the same process — no serialisation, no copies on most platforms.

    Args:
        con: Active DuckDB connection.

    Returns:
        An Arrow Table containing the query results.
    """
    con.execute("""
        CREATE OR REPLACE TABLE events AS
        SELECT * FROM (VALUES
            (1, 'click',    120.5, '2024-01-01'),
            (2, 'purchase', 350.0, '2024-01-01'),
            (3, 'view',      15.0, '2024-01-02'),
            (4, 'click',     80.0, '2024-01-02'),
            (5, 'purchase', 620.0, '2024-01-03')
        ) t(id, event_type, value, event_date)
    """)

    arrow_table = con.execute("SELECT * FROM events ORDER BY id").to_arrow_table()

    print("=== DuckDB → Arrow (fetch_arrow_table) ===")  # noqa: T201
    print(f"  Type    : {type(arrow_table).__name__}")  # noqa: T201
    print(f"  Rows    : {arrow_table.num_rows}")  # noqa: T201
    print(f"  Schema  : {arrow_table.schema}")  # noqa: T201
    return arrow_table


# ---------------------------------------------------------------------------
# Arrow → DuckDB (duckdb.arrow / register)
# ---------------------------------------------------------------------------


def arrow_to_duckdb(
    con: duckdb.DuckDBPyConnection,
    arrow_table: pa.Table,
) -> None:
    """Query an Arrow Table directly from DuckDB without copying data.

    The Arrow table is registered as a virtual relation.  DuckDB's
    vectorised engine reads directly from Arrow's columnar buffers.

    Args:
        con: Active DuckDB connection.
        arrow_table: An Arrow Table to query.
    """
    # Option 1: query by variable name (scope-based)
    result = con.execute("SELECT event_type, SUM(value) AS total FROM arrow_table GROUP BY event_type").fetchdf()  # noqa: E501

    print("\n=== Arrow → DuckDB (query by variable name) ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201

    # Option 2: explicit registration (useful in functions / classes)
    con.register("my_arrow_view", arrow_table)
    count = con.execute("SELECT COUNT(*) FROM my_arrow_view").fetchone()
    print(f"\n=== Arrow → DuckDB (explicit register): {count[0]} rows ===")  # type: ignore[index]  # noqa: T201


# ---------------------------------------------------------------------------
# RecordBatchReader streaming
# ---------------------------------------------------------------------------


def stream_arrow_batches(con: duckdb.DuckDBPyConnection) -> None:
    """Stream DuckDB results as Arrow RecordBatches without materialising all rows.

    Use this when the full result is larger than RAM, or when you need to
    pipeline DuckDB output into an Arrow sink (e.g., Parquet writer, Flight RPC).

    Args:
        con: Active DuckDB connection.
    """
    # Create larger dataset
    con.execute("""
        CREATE OR REPLACE TABLE big_events AS
        SELECT
            range           AS id,
            (random() * 1000)::DOUBLE AS value
        FROM range(100_000)
    """)

    reader = con.execute("SELECT * FROM big_events").to_arrow_reader(10_000)

    total = 0
    batches = 0
    for batch in reader:
        # Each batch is a pa.RecordBatch — process in place
        col_sum = pc.sum(batch.column("value")).as_py()
        total += col_sum
        batches += 1

    print(f"\n=== RecordBatchReader: {batches} batches, sum(value) = {total:,.2f} ===")  # noqa: T201


# ---------------------------------------------------------------------------
# Round-trip: DuckDB → Arrow → DuckDB
# ---------------------------------------------------------------------------


def round_trip_demo(con: duckdb.DuckDBPyConnection) -> None:
    """Demonstrate a full round-trip: DuckDB → transform in Arrow → back to DuckDB.

    This pattern lets you use Arrow compute functions (string ops, date math)
    in the middle of a DuckDB pipeline without any data copies.

    Args:
        con: Active DuckDB connection.
    """
    # Step 1: DuckDB → Arrow
    arrow_tbl = con.execute("SELECT * FROM events").to_arrow_table()

    # Step 2: Transform in Arrow (e.g., cast / compute)
    new_col = pc.multiply(arrow_tbl.column("value"), pa.scalar(1.1))
    arrow_tbl = arrow_tbl.append_column("value_with_tax", new_col)

    # Step 3: Arrow → DuckDB (zero-copy)
    con.register("enriched", arrow_tbl)
    result = con.execute("""
        SELECT event_type, ROUND(AVG(value_with_tax), 2) AS avg_with_tax
        FROM   enriched
        GROUP  BY event_type
        ORDER  BY avg_with_tax DESC
    """).fetchdf()

    print("\n=== Round-trip (DuckDB → Arrow → DuckDB) ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all Arrow zero-copy demonstrations."""
    con = duckdb.connect(":memory:")
    arrow_table = duckdb_to_arrow(con)
    arrow_to_duckdb(con, arrow_table)
    stream_arrow_batches(con)
    round_trip_demo(con)
    con.close()
    print("\n✓ arrow_zero_copy demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
