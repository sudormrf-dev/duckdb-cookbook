"""
Recipe: Schema Evolution in DuckDB

Use case: Handling table schema changes (adding columns, changing types,
          renaming) without breaking existing queries or losing data.
Key insight: DuckDB supports ALTER TABLE natively and can read Parquet files
             with mismatched schemas via ``union_by_name=true`` — making
             schema evolution a first-class concern.
"""
from __future__ import annotations

import pathlib
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Add column (non-breaking)
# ---------------------------------------------------------------------------


def demo_add_column(con: duckdb.DuckDBPyConnection) -> None:
    """Add a new column with a default value without breaking existing queries.

    Args:
        con: Active DuckDB connection.
    """
    con.execute("""
        CREATE OR REPLACE TABLE products (
            id    INTEGER,
            name  VARCHAR,
            price DECIMAL(10, 2)
        )
    """)
    con.execute("""
        INSERT INTO products VALUES (1, 'Widget A', 9.99), (2, 'Widget B', 19.99)
    """)

    # Add column — existing rows get the default value
    con.execute("ALTER TABLE products ADD COLUMN category VARCHAR DEFAULT 'general'")
    con.execute("ALTER TABLE products ADD COLUMN is_active BOOLEAN DEFAULT true")

    result = con.execute("SELECT * FROM products").fetchdf()
    print("=== After ADD COLUMN ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Rename column
# ---------------------------------------------------------------------------


def demo_rename_column(con: duckdb.DuckDBPyConnection) -> None:
    """Rename a column without losing data.

    Args:
        con: Active DuckDB connection.
    """
    con.execute("ALTER TABLE products RENAME COLUMN price TO unit_price")
    result = con.execute("SELECT id, name, unit_price FROM products").fetchdf()
    print("\n=== After RENAME COLUMN ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Type casting / migration
# ---------------------------------------------------------------------------


def demo_type_migration(con: duckdb.DuckDBPyConnection) -> None:
    """Migrate a column to a wider type (e.g., INTEGER → BIGINT).

    DuckDB doesn't support ALTER COLUMN type directly (as of 1.0), so
    the standard approach is CREATE TABLE AS SELECT with explicit casts.

    Args:
        con: Active DuckDB connection.
    """
    # Simulate a column that needs widening
    con.execute("""
        CREATE OR REPLACE TABLE metrics (
            event_id INTEGER,
            value    INTEGER   -- too narrow; we need BIGINT
        )
    """)
    con.execute("INSERT INTO metrics VALUES (1, 2147483647)")

    # Pattern: CREATE new table, DROP old, RENAME
    con.execute("""
        CREATE OR REPLACE TABLE metrics_v2 AS
        SELECT
            event_id,
            CAST(value AS BIGINT) AS value
        FROM metrics
    """)
    con.execute("DROP TABLE metrics")
    con.execute("ALTER TABLE metrics_v2 RENAME TO metrics")

    schema = con.execute("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'metrics'").fetchdf()  # noqa: E501
    print("\n=== After type migration to BIGINT ===")  # noqa: T201
    print(schema.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Parquet schema evolution: union_by_name
# ---------------------------------------------------------------------------


def demo_parquet_schema_evolution(tmp_dir: pathlib.Path) -> None:
    """Read Parquet files with different schemas using union_by_name.

    When Parquet files written at different times have different columns
    (e.g., new columns were added in a later batch), ``union_by_name=true``
    merges them by column name rather than position, filling missing
    columns with NULL.

    Args:
        tmp_dir: Temporary directory for sample Parquet files.
    """
    # v1 schema: id, name
    v1 = pa.table({"id": [1, 2], "name": ["Alice", "Bob"]})
    pq.write_table(v1, tmp_dir / "v1.parquet")

    # v2 schema: id, name, email (new column)
    v2 = pa.table({"id": [3, 4], "name": ["Carol", "Dave"], "email": ["c@x.com", "d@x.com"]})  # noqa: E501
    pq.write_table(v2, tmp_dir / "v2.parquet")

    con = duckdb.connect(":memory:")

    # Without union_by_name — would fail or mis-align columns
    # With union_by_name — NULL fills missing columns
    result = con.execute(f"""
        SELECT *
        FROM   read_parquet('{tmp_dir}/*.parquet', union_by_name=true)
        ORDER  BY id
    """).fetchdf()  # noqa: S608

    print("\n=== Parquet union_by_name (schema evolution) ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201

    con.close()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all schema evolution demonstrations."""
    con = duckdb.connect(":memory:")
    demo_add_column(con)
    demo_rename_column(con)
    demo_type_migration(con)
    con.close()

    with tempfile.TemporaryDirectory() as tmpdir:
        demo_parquet_schema_evolution(pathlib.Path(tmpdir))

    print("\n✓ schema_evolution demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
