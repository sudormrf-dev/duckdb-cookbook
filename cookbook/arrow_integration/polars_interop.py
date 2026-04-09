"""
Recipe: DuckDB + Polars Interoperability

Use case: Combine DuckDB's SQL expressiveness with Polars' lazy DataFrame API —
          use DuckDB for complex SQL (window functions, CTEs, recursive queries)
          and Polars for type-safe DataFrame transformations.
Key insight: Both DuckDB and Polars use Apache Arrow as their in-memory format.
             Passing data between them is zero-copy — no serialisation at all.

Note: Install polars with ``pip install polars`` to run this recipe.
"""
from __future__ import annotations

import duckdb

try:
    import polars as pl

    POLARS_AVAILABLE = True
except ImportError:
    POLARS_AVAILABLE = False


# ---------------------------------------------------------------------------
# Polars DataFrame → DuckDB query
# ---------------------------------------------------------------------------


def query_polars_dataframe(con: duckdb.DuckDBPyConnection) -> None:
    """Run a DuckDB SQL query on a Polars DataFrame.

    DuckDB reads the Polars DataFrame's Arrow buffers directly —
    no copy, no conversion step.

    Args:
        con: Active DuckDB connection.
    """
    if not POLARS_AVAILABLE:
        print("polars not installed — skipping DataFrame demo")  # noqa: T201
        return

    df = pl.DataFrame(  # noqa: F841
        {
            "product_id": [1, 2, 3, 4, 5, 1, 2, 3],
            "category": ["A", "B", "A", "C", "B", "A", "C", "B"],
            "sales": [100, 200, 150, 300, 80, 120, 90, 210],
            "month": ["Jan", "Jan", "Jan", "Jan", "Jan", "Feb", "Feb", "Feb"],
        }
    )

    # Query the Polars DataFrame directly — DuckDB sees it as a relation
    result = con.execute("""
        SELECT
            category,
            month,
            SUM(sales) AS total_sales,
            RANK() OVER (PARTITION BY month ORDER BY SUM(sales) DESC) AS rank_in_month
        FROM df
        GROUP BY category, month
        ORDER BY month, rank_in_month
    """).fetchdf()

    print("=== DuckDB query on Polars DataFrame ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Polars LazyFrame → DuckDB
# ---------------------------------------------------------------------------


def query_polars_lazyframe(con: duckdb.DuckDBPyConnection) -> None:
    """Run a DuckDB SQL query on a Polars LazyFrame.

    Collect the LazyFrame first, then pass to DuckDB.  This lets you
    use Polars' lazy optimiser for the preparation steps and DuckDB's
    SQL engine for the final analytics query.

    Args:
        con: Active DuckDB connection.
    """
    if not POLARS_AVAILABLE:
        print("polars not installed — skipping LazyFrame demo")  # noqa: T201
        return

    lazy_df = (
        pl.LazyFrame(
            {
                "user_id": list(range(1, 11)),
                "country": ["US", "UK", "DE", "US", "FR", "US", "UK", "DE", "JP", "US"],
                "spend": [120.0, 80.0, 200.0, 95.0, 60.0, 310.0, 45.0, 175.0, 88.0, 420.0],  # noqa: E501
            }
        )
        .filter(pl.col("spend") > 70)  # noqa: PLR2004
        .with_columns(pl.col("spend").cast(pl.Float64))
    )

    # Collect the LazyFrame to get a DataFrame with Arrow backing
    collected = lazy_df.collect()  # noqa: F841

    result = con.execute("""
        SELECT
            country,
            COUNT(*)             AS users,
            ROUND(SUM(spend), 2) AS total_spend,
            ROUND(AVG(spend), 2) AS avg_spend
        FROM collected
        GROUP BY country
        ORDER BY total_spend DESC
    """).fetchdf()

    print("\n=== DuckDB query on collected Polars LazyFrame ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# DuckDB result → Polars DataFrame
# ---------------------------------------------------------------------------


def duckdb_result_to_polars(con: duckdb.DuckDBPyConnection) -> None:
    """Convert a DuckDB query result into a Polars DataFrame (zero-copy).

    ``pl.from_arrow()`` accepts an Arrow Table, and ``fetch_arrow_table()``
    returns one — making the transfer zero-copy end-to-end.

    Args:
        con: Active DuckDB connection.
    """
    if not POLARS_AVAILABLE:
        print("polars not installed — skipping result→Polars demo")  # noqa: T201
        return

    con.execute("""
        CREATE OR REPLACE TABLE transactions AS
        SELECT * FROM (VALUES
            (1, 'credit_card', 250.00, '2024-03-01'),
            (2, 'debit_card',   89.50, '2024-03-01'),
            (3, 'credit_card', 410.00, '2024-03-02'),
            (4, 'paypal',       33.00, '2024-03-02'),
            (5, 'credit_card', 185.50, '2024-03-03')
        ) t(id, method, amount, txn_date)
    """)

    # fetch_arrow_table() → zero-copy Arrow → pl.from_arrow()
    arrow_result = con.execute("""
        SELECT method, SUM(amount) AS total FROM transactions GROUP BY method
    """).fetch_arrow_table()

    polars_df = pl.from_arrow(arrow_result)

    print("\n=== DuckDB result → Polars DataFrame (zero-copy) ===")  # noqa: T201
    print(polars_df)  # noqa: T201

    # Continue processing in Polars
    enriched = polars_df.with_columns(  # type: ignore[union-attr]
        (pl.col("total") / polars_df["total"].sum() * 100).round(1).alias("pct_of_total")  # type: ignore[index]  # noqa: E501
    ).sort("total", descending=True)

    print("\n=== Enriched in Polars ===")  # noqa: T201
    print(enriched)  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all Polars interoperability demonstrations."""
    if not POLARS_AVAILABLE:
        print("Install polars to run this demo: pip install polars")  # noqa: T201
        return

    con = duckdb.connect(":memory:")
    query_polars_dataframe(con)
    query_polars_lazyframe(con)
    duckdb_result_to_polars(con)
    con.close()
    print("\n✓ polars_interop demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
