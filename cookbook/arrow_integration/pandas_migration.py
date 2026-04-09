"""
Recipe: Pandas → DuckDB Migration Guide

Use case: Replace common Pandas patterns with DuckDB equivalents for better
          performance on large datasets.  DuckDB uses ~5x less memory than
          Pandas for the same aggregation workload and is typically 10-50x
          faster on datasets that don't fit in L3 cache.
Key insight: Every Pandas operation has a SQL equivalent.  Once you know
             the mapping, migration is mechanical — and the payoff is huge
             on datasets above ~100 MB.
"""
from __future__ import annotations

import duckdb
import pandas as pd

# ---------------------------------------------------------------------------
# Pandas → DuckDB: common operation mapping
# ---------------------------------------------------------------------------


def demo_groupby_equivalent(con: duckdb.DuckDBPyConnection) -> None:
    """Show df.groupby() → DuckDB GROUP BY equivalence.

    Args:
        con: Active DuckDB connection.
    """
    # Pandas style
    df = pd.DataFrame(
        {
            "region": ["North", "South", "North", "East", "South", "East"],
            "product": ["A", "B", "A", "C", "A", "B"],
            "revenue": [120.0, 80.0, 200.0, 310.0, 95.0, 145.0],
        }
    )

    pandas_result = (
        df.groupby("region")["revenue"]
        .agg(["sum", "mean", "count"])
        .rename(columns={"sum": "total", "mean": "avg", "count": "num_sales"})
        .reset_index()
        .sort_values("total", ascending=False)
    )

    # DuckDB style — same result, typically faster for large DataFrames
    duckdb_result = con.execute("""
        SELECT
            region,
            SUM(revenue)   AS total,
            AVG(revenue)   AS avg,
            COUNT(*)       AS num_sales
        FROM df
        GROUP BY region
        ORDER BY total DESC
    """).fetchdf()

    print("=== Pandas groupby ===")  # noqa: T201
    print(pandas_result.to_string(index=False))  # noqa: T201
    print("\n=== DuckDB GROUP BY ===")  # noqa: T201
    print(duckdb_result.to_string(index=False))  # noqa: T201


def demo_merge_equivalent(con: duckdb.DuckDBPyConnection) -> None:
    """Show df.merge() → DuckDB JOIN equivalence.

    Args:
        con: Active DuckDB connection.
    """
    orders = pd.DataFrame({"order_id": [1, 2, 3, 4], "customer_id": [10, 20, 10, 30], "amount": [100, 200, 150, 300]})  # noqa: E501
    customers = pd.DataFrame({"customer_id": [10, 20, 30], "name": ["Alice", "Bob", "Carol"], "tier": ["Gold", "Silver", "Gold"]})  # noqa: E501

    # Pandas style
    pandas_result = orders.merge(customers, on="customer_id", how="left")[["order_id", "name", "tier", "amount"]]  # noqa: E501

    # DuckDB style
    duckdb_result = con.execute("""
        SELECT o.order_id, c.name, c.tier, o.amount
        FROM   orders   o
        LEFT   JOIN customers c USING (customer_id)
        ORDER  BY o.order_id
    """).fetchdf()

    print("\n=== Pandas merge ===")  # noqa: T201
    print(pandas_result.to_string(index=False))  # noqa: T201
    print("\n=== DuckDB JOIN ===")  # noqa: T201
    print(duckdb_result.to_string(index=False))  # noqa: T201


def demo_filter_equivalent(con: duckdb.DuckDBPyConnection) -> None:
    """Show boolean indexing → DuckDB WHERE clause equivalence.

    Args:
        con: Active DuckDB connection.
    """
    df = pd.DataFrame(
        {
            "id": range(1, 9),
            "score": [85, 42, 91, 67, 55, 88, 73, 39],
            "grade": ["B", "F", "A", "C", "D", "B", "C", "F"],
        }
    )

    # Pandas style
    pandas_result = df[(df["score"] >= 70) & (df["grade"] != "F")].sort_values("score", ascending=False)  # noqa: E501, PLR2004

    # DuckDB style
    duckdb_result = con.execute("""
        SELECT * FROM df
        WHERE score >= 70 AND grade != 'F'
        ORDER BY score DESC
    """).fetchdf()

    print("\n=== Pandas boolean indexing ===")  # noqa: T201
    print(pandas_result.to_string(index=False))  # noqa: T201
    print("\n=== DuckDB WHERE ===")  # noqa: T201
    print(duckdb_result.to_string(index=False))  # noqa: T201


def demo_pivot_equivalent(con: duckdb.DuckDBPyConnection) -> None:
    """Show df.pivot_table() → DuckDB PIVOT equivalence.

    DuckDB 0.8+ has a native PIVOT clause.  For earlier versions
    or dynamic pivots, use conditional aggregation.

    Args:
        con: Active DuckDB connection.
    """
    df = pd.DataFrame(
        {
            "month": ["Jan", "Jan", "Feb", "Feb", "Mar", "Mar"],
            "region": ["North", "South", "North", "South", "North", "South"],
            "revenue": [100, 80, 130, 95, 120, 110],
        }
    )

    # Pandas pivot
    pandas_result = df.pivot_table(index="region", columns="month", values="revenue", aggfunc="sum")  # noqa: E501

    # DuckDB conditional aggregation (equivalent, works in all versions)
    duckdb_result = con.execute("""
        SELECT
            region,
            SUM(CASE WHEN month = 'Jan' THEN revenue END) AS Jan,
            SUM(CASE WHEN month = 'Feb' THEN revenue END) AS Feb,
            SUM(CASE WHEN month = 'Mar' THEN revenue END) AS Mar
        FROM df
        GROUP BY region
        ORDER BY region
    """).fetchdf()

    print("\n=== Pandas pivot_table ===")  # noqa: T201
    print(pandas_result.to_string())  # noqa: T201
    print("\n=== DuckDB conditional aggregation ===")  # noqa: T201
    print(duckdb_result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Pandas DataFrame ↔ DuckDB round-trip
# ---------------------------------------------------------------------------


def demo_pandas_roundtrip(con: duckdb.DuckDBPyConnection) -> None:
    """Show how to pass a Pandas DataFrame to DuckDB and get one back.

    DuckDB reads Pandas DataFrames via their Arrow representation (zero-copy
    for numeric columns, one copy for object/string columns backed by Python
    objects).  The result can be retrieved as a Pandas DataFrame with
    ``fetchdf()`` or ``df()``.

    Args:
        con: Active DuckDB connection.
    """
    df = pd.DataFrame({"x": range(5), "y": [i**2 for i in range(5)]})  # noqa: F841

    # Query the Pandas DataFrame directly
    result_df = con.execute("""
        SELECT x, y, y * 2 AS y_doubled
        FROM df
        ORDER BY x
    """).fetchdf()

    print("\n=== Pandas DataFrame round-trip ===")  # noqa: T201
    print(result_df.to_string(index=False))  # noqa: T201

    # Convert DuckDB Arrow result back to Pandas efficiently
    arrow_table = con.execute("SELECT * FROM df").to_arrow_table()
    back_to_pandas = arrow_table.to_pandas()
    print(f"\n=== Arrow → Pandas: shape {back_to_pandas.shape} ===")  # noqa: T201


# ---------------------------------------------------------------------------
# Cheat sheet: Pandas → DuckDB quick reference
# ---------------------------------------------------------------------------


PANDAS_TO_DUCKDB: dict[str, str] = {
    "df.head(10)": "SELECT * FROM df LIMIT 10",
    "df.shape[0]": "SELECT COUNT(*) FROM df",
    "df.dtypes": "DESCRIBE df  (or  SELECT * FROM pragma_table_info('df'))",
    "df.describe()": "SUMMARIZE df",
    "df.groupby('col').agg({'val': 'sum'})": "SELECT col, SUM(val) FROM df GROUP BY col",  # noqa: E501
    "df.sort_values('col', ascending=False)": "SELECT * FROM df ORDER BY col DESC",
    "df[df['col'] > 5]": "SELECT * FROM df WHERE col > 5",
    "df.drop_duplicates('col')": "SELECT DISTINCT col FROM df",
    "df.merge(df2, on='key')": "SELECT * FROM df JOIN df2 USING (key)",
    "df.fillna(0)": "SELECT COALESCE(col, 0) AS col FROM df",
    "df['col'].str.upper()": "SELECT UPPER(col) FROM df",
    "df.rename(columns={'a': 'b'})": "SELECT a AS b, ... FROM df",
    "df.assign(new=df.a + df.b)": "SELECT *, a + b AS new FROM df",
    "df.rolling(7).mean()": "SELECT AVG(col) OVER (ROWS 6 PRECEDING) FROM df",
    "df.cumsum()": "SELECT SUM(col) OVER (ROWS UNBOUNDED PRECEDING) FROM df",
}


def print_cheat_sheet() -> None:
    """Print the Pandas → DuckDB quick-reference table."""
    print("\n=== Pandas → DuckDB Cheat Sheet ===")  # noqa: T201
    for pandas_op, duckdb_op in PANDAS_TO_DUCKDB.items():
        print(f"\n  Pandas : {pandas_op}")  # noqa: T201
        print(f"  DuckDB : {duckdb_op}")  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all Pandas migration demonstrations."""
    con = duckdb.connect(":memory:")
    demo_groupby_equivalent(con)
    demo_merge_equivalent(con)
    demo_filter_equivalent(con)
    demo_pivot_equivalent(con)
    demo_pandas_roundtrip(con)
    print_cheat_sheet()
    con.close()
    print("\n✓ pandas_migration demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
