"""
Recipe: Incremental Load Patterns

Use case: Loading only new or changed records into a DuckDB table,
          avoiding full reloads that are expensive for large datasets.
Key insight: DuckDB's SQL INSERT/UPDATE/DELETE makes it trivial to implement
             timestamp-based, watermark-based, and upsert (INSERT OR REPLACE)
             incremental patterns entirely in SQL -- no Spark, no Airflow needed
             for moderate-scale data.
"""
from __future__ import annotations

import datetime

import duckdb

# ---------------------------------------------------------------------------
# Timestamp-based incremental load
# ---------------------------------------------------------------------------

_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)  # noqa: UP017


def setup_tables(con: duckdb.DuckDBPyConnection) -> None:
    """Create the target table and watermark tracking table.

    Args:
        con: Active DuckDB connection.
    """
    con.execute("""
        CREATE OR REPLACE TABLE orders (
            order_id    INTEGER PRIMARY KEY,
            customer_id INTEGER,
            amount      DECIMAL(10, 2),
            status      VARCHAR,
            created_at  TIMESTAMP,
            updated_at  TIMESTAMP
        )
    """)

    con.execute("""
        CREATE OR REPLACE TABLE etl_watermarks (
            table_name  VARCHAR PRIMARY KEY,
            last_loaded TIMESTAMP NOT NULL
        )
    """)

    # Initialise watermark to epoch zero so the first run loads everything
    con.execute("""
        INSERT OR REPLACE INTO etl_watermarks VALUES ('orders', '1970-01-01 00:00:00')
    """)


def seed_source_data(con: duckdb.DuckDBPyConnection) -> None:
    """Populate a fake source table with historical orders.

    Args:
        con: Active DuckDB connection.
    """
    con.execute("""
        CREATE OR REPLACE TABLE source_orders AS
        SELECT * FROM (VALUES
            (1,  100, 250.00, 'completed',
             '2024-01-01 08:00:00'::TIMESTAMP, '2024-01-01 08:00:00'::TIMESTAMP),
            (2,  101, 180.50, 'completed',
             '2024-01-02 09:30:00'::TIMESTAMP, '2024-01-02 09:30:00'::TIMESTAMP),
            (3,  102,  75.00, 'pending',
             '2024-01-03 11:00:00'::TIMESTAMP, '2024-01-03 11:00:00'::TIMESTAMP),
            (4,  100, 320.00, 'completed',
             '2024-01-04 14:00:00'::TIMESTAMP, '2024-01-04 14:00:00'::TIMESTAMP),
            (5,  103,  95.00, 'cancelled',
             '2024-01-05 16:00:00'::TIMESTAMP, '2024-01-05 16:00:00'::TIMESTAMP)
        ) t(order_id, customer_id, amount, status, created_at, updated_at)
    """)


def incremental_load(
    con: duckdb.DuckDBPyConnection,
    source_table: str = "source_orders",
) -> int:
    """Load only records updated after the stored watermark.

    This implements the classic "high-watermark" pattern:
    1. Read the last-loaded timestamp from ``etl_watermarks``.
    2. SELECT only rows from the source with ``updated_at > watermark``.
    3. INSERT OR REPLACE those rows into the target.
    4. Advance the watermark to ``MAX(updated_at)`` of the loaded batch.

    Args:
        con: Active DuckDB connection.
        source_table: Name of the source table to load from.

    Returns:
        Number of rows loaded in this run.
    """
    watermark = con.execute(
        "SELECT last_loaded FROM etl_watermarks WHERE table_name = 'orders'"
    ).fetchone()
    last_loaded = watermark[0] if watermark else _EPOCH

    # Load new / updated records
    before = con.execute("SELECT COUNT(*) FROM orders").fetchone()[0]  # type: ignore[index]
    con.execute(
        f"""
        INSERT OR REPLACE INTO orders
        SELECT * FROM {source_table}
        WHERE  updated_at > ?
        """,  # noqa: S608
        [last_loaded],
    )
    after = con.execute("SELECT COUNT(*) FROM orders").fetchone()[0]  # type: ignore[index]
    rows_loaded = int(after) - int(before)

    # Advance watermark
    con.execute("""
        UPDATE etl_watermarks
        SET    last_loaded = (SELECT MAX(updated_at) FROM orders)
        WHERE  table_name = 'orders'
    """)

    new_watermark = con.execute(
        "SELECT last_loaded FROM etl_watermarks WHERE table_name = 'orders'"
    ).fetchone()
    print(  # noqa: T201
        f"  Loaded {rows_loaded} rows | watermark -> {new_watermark[0]}"  # type: ignore[index]
    )
    return rows_loaded


# ---------------------------------------------------------------------------
# Upsert (INSERT OR REPLACE) pattern
# ---------------------------------------------------------------------------


def upsert_records(
    con: duckdb.DuckDBPyConnection,
    records: list[tuple[object, ...]],
) -> None:
    """Upsert a batch of records into the orders table.

    ``INSERT OR REPLACE`` updates an existing row if the PRIMARY KEY already
    exists, otherwise inserts a new row -- the standard upsert pattern.

    Args:
        con: Active DuckDB connection.
        records: List of tuples matching the orders table schema
                 (order_id, customer_id, amount, status, created_at, updated_at).
    """
    con.executemany("""
        INSERT OR REPLACE INTO orders
            (order_id, customer_id, amount, status, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
    """, records)

    print(f"  Upserted {len(records)} records")  # noqa: T201


# ---------------------------------------------------------------------------
# CDC (Change Data Capture) merge pattern
# ---------------------------------------------------------------------------


def cdc_merge(
    con: duckdb.DuckDBPyConnection,
    staging_table: str = "cdc_staging",
) -> None:
    """Merge a CDC staging table into the target using INSERT OR REPLACE + DELETE.

    This simulates a CDC pipeline where the staging table contains:
    - ``op = 'U'`` (update) or ``op = 'I'`` (insert) -- upsert into target
    - ``op = 'D'`` (delete) -- delete from target

    Args:
        con: Active DuckDB connection.
        staging_table: Name of the CDC staging table.
    """
    # Step 1: Apply inserts and updates
    con.execute(f"""
        INSERT OR REPLACE INTO orders
        SELECT order_id, customer_id, amount, status, created_at, updated_at
        FROM   {staging_table}
        WHERE  op IN ('I', 'U')
    """)  # noqa: S608

    # Step 2: Apply deletes
    con.execute(f"""
        DELETE FROM orders
        WHERE  order_id IN (
            SELECT order_id FROM {staging_table} WHERE op = 'D'
        )
    """)  # noqa: S608

    stats = con.execute(
        f"SELECT op, COUNT(*) AS cnt FROM {staging_table} GROUP BY op"  # noqa: S608
    ).fetchall()
    print(f"  CDC merge applied: {dict(stats)}")  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all incremental load demonstrations."""
    con = duckdb.connect(":memory:")
    setup_tables(con)
    seed_source_data(con)

    print("=== Incremental load (run 1 - loads all 5 rows) ===")  # noqa: T201
    incremental_load(con)

    print("\n=== Incremental load (run 2 - no new rows) ===")  # noqa: T201
    incremental_load(con)

    # Simulate new data arriving
    con.execute("""
        INSERT INTO source_orders VALUES
            (6, 104, 410.00, 'completed',
             '2024-01-06 10:00:00'::TIMESTAMP, '2024-01-06 10:00:00'::TIMESTAMP),
            (3, 102,  75.00, 'completed',
             '2024-01-06 11:00:00'::TIMESTAMP, '2024-01-06 11:00:00'::TIMESTAMP)
    """)

    print("\n=== Incremental load (run 3 - 2 new/updated rows) ===")  # noqa: T201
    incremental_load(con)

    print("\n=== Upsert demo ===")  # noqa: T201
    upsert_records(
        con,
        [
            (7, 105, 500.00, "pending", "2024-01-07 09:00:00", "2024-01-07 09:00:00"),
            (1, 100, 250.00, "refunded", "2024-01-01 08:00:00", "2024-01-07 12:00:00"),
        ],
    )

    # CDC demo
    con.execute("""
        CREATE OR REPLACE TABLE cdc_staging AS
        SELECT * FROM (VALUES
            ('I', 8, 200, 300.00, 'pending',
             '2024-01-08 08:00:00'::TIMESTAMP, '2024-01-08 08:00:00'::TIMESTAMP),
            ('U', 2, 101, 200.00, 'returned',
             '2024-01-02 09:30:00'::TIMESTAMP, '2024-01-08 09:00:00'::TIMESTAMP),
            ('D', 5, 103,   0.00, 'cancelled',
             '2024-01-05 16:00:00'::TIMESTAMP, '2024-01-08 10:00:00'::TIMESTAMP)
        ) t(op, order_id, customer_id, amount, status, created_at, updated_at)
    """)

    print("\n=== CDC merge demo ===")  # noqa: T201
    cdc_merge(con)

    final_count = con.execute("SELECT COUNT(*) FROM orders").fetchone()
    print(f"\n=== Final orders table: {final_count[0]} rows ===")  # type: ignore[index]  # noqa: T201
    print(  # noqa: T201
        con.execute("SELECT * FROM orders ORDER BY order_id").fetchdf().to_string(
            index=False
        )
    )

    con.close()
    print("\n✓ incremental_load demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
