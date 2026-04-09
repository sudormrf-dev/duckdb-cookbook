"""
Recipe: Persistent DuckDB Databases

Use case: Storing DuckDB data permanently on disk — multi-session analytics,
          checkpointing long pipelines, and serving BI tools like Metabase
          or Superset directly from a ``.duckdb`` file.
Key insight: A persistent DuckDB database is a single file.  You can copy,
             version-control (for small files), or ship it as an artifact.
             Multiple readers can attach a database read-only in parallel.
"""
from __future__ import annotations

import pathlib
import tempfile

import duckdb

# ---------------------------------------------------------------------------
# Create and populate a persistent database
# ---------------------------------------------------------------------------


def create_persistent_db(db_path: str) -> None:
    """Create a persistent DuckDB database with sample analytics tables.

    Args:
        db_path: File path for the DuckDB database (e.g. ``analytics.duckdb``).
    """
    con = duckdb.connect(db_path)
    con.execute("""
        CREATE OR REPLACE TABLE daily_metrics (
            date        DATE,
            region      VARCHAR,
            page_views  INTEGER,
            conversions INTEGER,
            revenue     DECIMAL(12, 2)
        )
    """)

    con.execute("""
        INSERT INTO daily_metrics
        SELECT
            (DATE '2024-01-01' + INTERVAL (i) DAY)::DATE AS date,
            CASE (i % 4)
                WHEN 0 THEN 'North'
                WHEN 1 THEN 'South'
                WHEN 2 THEN 'East'
                ELSE        'West'
            END                                            AS region,
            (random() * 5000 + 500)::INTEGER               AS page_views,
            (random() * 200  +  10)::INTEGER               AS conversions,
            ROUND((random() * 10000 + 500)::DOUBLE, 2)     AS revenue
        FROM range(90) t(i)
    """)

    # Always checkpoint explicitly before closing to flush WAL
    con.execute("CHECKPOINT")
    row_count = con.execute("SELECT COUNT(*) FROM daily_metrics").fetchone()
    print(f"=== Created persistent DB at {db_path}: {row_count[0]} rows ===")  # type: ignore[index]  # noqa: T201
    con.close()


# ---------------------------------------------------------------------------
# Read-only attach (multiple readers)
# ---------------------------------------------------------------------------


def read_only_query(db_path: str) -> None:
    """Open a persistent database in read-only mode and run a query.

    Read-only mode allows multiple processes to query the same file
    simultaneously — useful for BI tools reading a shared analytics database.

    Args:
        db_path: Path to an existing DuckDB database file.
    """
    con = duckdb.connect(db_path, read_only=True)

    result = con.execute("""
        SELECT
            region,
            SUM(revenue)                     AS total_revenue,
            AVG(conversions)                 AS avg_daily_conversions,
            SUM(page_views)                  AS total_page_views
        FROM daily_metrics
        GROUP BY region
        ORDER BY total_revenue DESC
    """).fetchdf()

    print("\n=== Read-only query result ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201
    con.close()


# ---------------------------------------------------------------------------
# ATTACH multiple databases
# ---------------------------------------------------------------------------


def demo_attach_databases(primary_path: str, secondary_path: str) -> None:
    """Show how to ATTACH a second database and query across both.

    ATTACH makes tables in another ``.duckdb`` file accessible via a
    schema alias.  This enables cross-database JOINs without any ETL.

    Args:
        primary_path: Path to the primary DuckDB database.
        secondary_path: Path to a second DuckDB database to attach.
    """
    # Create a secondary database
    sec = duckdb.connect(secondary_path)
    sec.execute("""
        CREATE OR REPLACE TABLE region_budgets (
            region VARCHAR,
            budget DECIMAL(12, 2)
        )
    """)
    sec.execute("""
        INSERT INTO region_budgets VALUES
            ('North', 500000.00),
            ('South', 400000.00),
            ('East',  600000.00),
            ('West',  450000.00)
    """)
    sec.execute("CHECKPOINT")
    sec.close()

    # Open primary and attach secondary
    con = duckdb.connect(primary_path)
    con.execute(f"ATTACH '{secondary_path}' AS budget_db (READ_ONLY)")

    result = con.execute("""
        SELECT
            m.region,
            SUM(m.revenue)            AS actual_revenue,
            b.budget,
            ROUND(SUM(m.revenue) / b.budget * 100, 1) AS pct_of_budget
        FROM      daily_metrics         m
        JOIN      budget_db.region_budgets b USING (region)
        GROUP BY  m.region, b.budget
        ORDER BY  pct_of_budget DESC
    """).fetchdf()

    print("\n=== Cross-database JOIN (primary + attached) ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201
    con.close()


# ---------------------------------------------------------------------------
# Export / backup patterns
# ---------------------------------------------------------------------------


def demo_export(db_path: str, export_dir: str) -> None:
    """Export the database to Parquet files for backup or migration.

    ``EXPORT DATABASE`` writes each table as a Parquet file plus a
    ``load_db.sql`` restore script.  The exported directory is portable
    across DuckDB versions and operating systems.

    Args:
        db_path: Path to the source DuckDB database.
        export_dir: Directory where exported files will be written.
    """
    con = duckdb.connect(db_path, read_only=True)
    con.execute(f"EXPORT DATABASE '{export_dir}' (FORMAT PARQUET)")
    con.close()

    exported = list(pathlib.Path(export_dir).glob("**/*"))
    print(f"\n=== Export: {len(exported)} files written to {export_dir} ===")  # noqa: T201
    for f in exported:
        print(f"  {f.name} ({f.stat().st_size:,} bytes)")  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all persistent database demonstrations."""
    with tempfile.TemporaryDirectory() as tmpdir:
        base = pathlib.Path(tmpdir)
        primary_db = str(base / "analytics.duckdb")
        secondary_db = str(base / "budgets.duckdb")
        export_dir = str(base / "export")

        create_persistent_db(primary_db)
        read_only_query(primary_db)
        demo_attach_databases(primary_db, secondary_db)
        demo_export(primary_db, export_dir)

    print("\n✓ persistent_db demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
