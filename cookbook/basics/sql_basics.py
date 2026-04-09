"""
Recipe: SQL Basics with DuckDB

Use case: Getting started with DuckDB's SQL dialect — connections, SELECT, GROUP BY,
          window functions, CTEs, and JOINs, all running in-process at native speed.
Key insight: DuckDB speaks standard SQL (PostgreSQL dialect) with zero setup.
             No server, no config — just connect and query.
"""
from __future__ import annotations

import duckdb

# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------


def get_connection(path: str = ":memory:") -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection.

    Args:
        path: File path for a persistent database, or ``:memory:`` (default)
              for a pure in-memory database that vanishes when the connection closes.

    Returns:
        An open DuckDB connection ready for queries.

    Example::

        con = get_connection()          # ephemeral
        con = get_connection("my.db")   # persistent
    """
    return duckdb.connect(path)


# ---------------------------------------------------------------------------
# Basic SELECT patterns
# ---------------------------------------------------------------------------


def demo_select(con: duckdb.DuckDBPyConnection) -> None:
    """Demonstrate SELECT, filtering, and ordering.

    DuckDB can query Python objects (dicts, lists) directly via
    ``duckdb.sql()`` or a connection — no loading step required.

    Args:
        con: Active DuckDB connection.
    """
    con.execute("""
        CREATE OR REPLACE TABLE sales (
            id      INTEGER,
            region  VARCHAR,
            product VARCHAR,
            amount  DECIMAL(10, 2),
            sale_ts TIMESTAMP
        )
    """)

    con.execute("""
        INSERT INTO sales VALUES
            (1, 'North', 'Widget A', 120.50, '2024-01-15 09:00:00'),
            (2, 'South', 'Widget B',  89.99, '2024-01-15 10:30:00'),
            (3, 'North', 'Widget A', 240.00, '2024-01-16 11:00:00'),
            (4, 'East',  'Widget C', 310.75, '2024-01-16 14:00:00'),
            (5, 'South', 'Widget A',  75.25, '2024-01-17 08:45:00'),
            (6, 'West',  'Widget B', 199.00, '2024-01-17 16:00:00')
    """)

    # Simple filter + order
    top_sales = con.execute("""
        SELECT region, product, amount
        FROM   sales
        WHERE  amount > 100
        ORDER  BY amount DESC
    """).fetchall()

    print("=== Top sales (amount > 100) ===")  # noqa: T201
    for row in top_sales:
        print(f"  {row[0]:<8} {row[1]:<12} ${row[2]:.2f}")  # noqa: T201


def demo_group_by(con: duckdb.DuckDBPyConnection) -> None:
    """Demonstrate GROUP BY with aggregations.

    DuckDB's vectorised aggregation engine is dramatically faster than
    Pandas groupby for large datasets.

    Args:
        con: Active DuckDB connection (must contain the ``sales`` table).
    """
    result = con.execute("""
        SELECT
            region,
            COUNT(*)                        AS num_sales,
            SUM(amount)                     AS total_revenue,
            AVG(amount)                     AS avg_sale,
            MAX(amount)                     AS best_sale
        FROM   sales
        GROUP  BY region
        ORDER  BY total_revenue DESC
    """).fetchdf()

    print("\n=== Revenue by region ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


def demo_window_functions(con: duckdb.DuckDBPyConnection) -> None:
    """Demonstrate window functions (RANK, LAG, running totals).

    Window functions in DuckDB follow the SQL standard and run efficiently
    without materialising intermediate DataFrames.

    Args:
        con: Active DuckDB connection (must contain the ``sales`` table).
    """
    result = con.execute("""
        SELECT
            region,
            product,
            amount,
            RANK() OVER (PARTITION BY region ORDER BY amount DESC) AS rank_in_region,
            SUM(amount)
                OVER (ORDER BY sale_ts ROWS UNBOUNDED PRECEDING) AS running_total,
            LAG(amount, 1, 0.0) OVER (ORDER BY sale_ts) AS prev_sale
        FROM   sales
        ORDER  BY sale_ts
    """).fetchdf()

    print("\n=== Window functions ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


def demo_cte_and_join(con: duckdb.DuckDBPyConnection) -> None:
    """Demonstrate CTEs and JOINs.

    DuckDB fully supports recursive and non-recursive CTEs, as well as
    all standard JOIN types including ASOF JOIN (time-series matching).

    Args:
        con: Active DuckDB connection.
    """
    # Create a lookup table
    con.execute("""
        CREATE OR REPLACE TABLE region_targets (
            region VARCHAR,
            target DECIMAL(10, 2)
        )
    """)
    con.execute("""
        INSERT INTO region_targets VALUES
            ('North', 300.00),
            ('South', 200.00),
            ('East',  400.00),
            ('West',  250.00)
    """)

    result = con.execute("""
        WITH regional_totals AS (
            SELECT region, SUM(amount) AS total
            FROM   sales
            GROUP  BY region
        )
        SELECT
            rt.region,
            rt.total              AS actual,
            tgt.target,
            rt.total - tgt.target AS variance,
            ROUND(rt.total / tgt.target * 100, 1) AS pct_of_target
        FROM   regional_totals rt
        JOIN   region_targets   tgt USING (region)
        ORDER  BY pct_of_target DESC
    """).fetchdf()

    print("\n=== CTE + JOIN: actual vs target ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all SQL basics demonstrations."""
    con = get_connection()
    demo_select(con)
    demo_group_by(con)
    demo_window_functions(con)
    demo_cte_and_join(con)
    con.close()
    print("\n✓ sql_basics demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
