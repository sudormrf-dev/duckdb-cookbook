"""
Recipe: Data Quality Checks with DuckDB

Use case: Validate data at load time using SQL assertions -- catch NULL values,
          duplicate keys, referential integrity violations, range breaches,
          and format errors before they corrupt your analytics tables.
Key insight: SQL assertions are orders of magnitude faster than Pandas-based
             validators because DuckDB evaluates them in its vectorised engine
             without materialising Python objects.
"""
from __future__ import annotations

import duckdb

# ---------------------------------------------------------------------------
# Assertion helper
# ---------------------------------------------------------------------------


class DataQualityError(Exception):
    """Raised when a data quality assertion fails."""


def assert_query(
    con: duckdb.DuckDBPyConnection,
    check_name: str,
    failing_rows_query: str,
    max_failures: int = 0,
) -> int:
    """Run a SQL query that returns *failing* rows and assert the count is acceptable.

    Args:
        con: Active DuckDB connection.
        check_name: Human-readable name for the check (used in error messages).
        failing_rows_query: SQL query that returns rows that *fail* the check.
                            An empty result means the check passes.
        max_failures: Maximum allowed failing rows (default 0 = strict).

    Returns:
        Number of failing rows found.

    Raises:
        DataQualityError: If the number of failing rows exceeds ``max_failures``.
    """
    result = con.execute(
        f"SELECT COUNT(*) FROM ({failing_rows_query}) t"  # noqa: S608
    ).fetchone()
    n_failures = result[0] if result else 0

    status = "PASS" if n_failures <= max_failures else "FAIL"
    print(  # noqa: T201
        f"  [{status}] {check_name}: {n_failures} failing rows (max={max_failures})"
    )

    if n_failures > max_failures:
        # Fetch a sample of failing rows for debugging
        samples = con.execute(f"{failing_rows_query} LIMIT 5").fetchall()
        msg = f"Check '{check_name}' failed: {n_failures} rows. Sample: {samples}"
        raise DataQualityError(msg)

    return n_failures


# ---------------------------------------------------------------------------
# Individual checks
# ---------------------------------------------------------------------------


def check_not_null(
    con: duckdb.DuckDBPyConnection,
    table: str,
    columns: list[str],
) -> None:
    """Assert that specified columns have no NULL values.

    Args:
        con: Active DuckDB connection.
        table: Table name to check.
        columns: List of column names that must be non-NULL.
    """
    for col in columns:
        assert_query(
            con,
            f"NOT NULL: {table}.{col}",
            f"SELECT * FROM {table} WHERE {col} IS NULL",  # noqa: S608
        )


def check_unique(
    con: duckdb.DuckDBPyConnection,
    table: str,
    columns: list[str],
) -> None:
    """Assert that the combination of columns is unique (no duplicate keys).

    Args:
        con: Active DuckDB connection.
        table: Table name to check.
        columns: List of columns that together form a unique key.
    """
    col_list = ", ".join(columns)
    assert_query(
        con,
        f"UNIQUE: {table}({col_list})",
        f"""
        SELECT {col_list}, COUNT(*) AS cnt
        FROM   {table}
        GROUP  BY {col_list}
        HAVING COUNT(*) > 1
        """,  # noqa: S608
    )


def check_range(
    con: duckdb.DuckDBPyConnection,
    table: str,
    column: str,
    min_val: float | None = None,
    max_val: float | None = None,
) -> None:
    """Assert that a numeric column's values fall within [min_val, max_val].

    Args:
        con: Active DuckDB connection.
        table: Table name to check.
        column: Column name to validate.
        min_val: Inclusive minimum value (None = no lower bound).
        max_val: Inclusive maximum value (None = no upper bound).
    """
    conditions = []
    if min_val is not None:
        conditions.append(f"{column} < {min_val}")
    if max_val is not None:
        conditions.append(f"{column} > {max_val}")

    if not conditions:
        return

    where_clause = " OR ".join(conditions)
    assert_query(
        con,
        f"RANGE: {table}.{column} in [{min_val}, {max_val}]",
        f"SELECT * FROM {table} WHERE {where_clause}",  # noqa: S608
    )


def check_referential_integrity(
    con: duckdb.DuckDBPyConnection,
    child_table: str,
    child_col: str,
    parent_table: str,
    parent_col: str,
) -> None:
    """Assert that all FK values in child_table exist in parent_table.

    Args:
        con: Active DuckDB connection.
        child_table: Table with the foreign key column.
        child_col: Foreign key column name in child_table.
        parent_table: Table with the referenced primary key.
        parent_col: Primary key column name in parent_table.
    """
    assert_query(
        con,
        f"FK: {child_table}.{child_col} -> {parent_table}.{parent_col}",
        f"""
        SELECT DISTINCT c.{child_col}
        FROM   {child_table} c
        LEFT   JOIN {parent_table} p ON c.{child_col} = p.{parent_col}
        WHERE  p.{parent_col} IS NULL
          AND  c.{child_col} IS NOT NULL
        """,  # noqa: S608
    )


def check_regex(
    con: duckdb.DuckDBPyConnection,
    table: str,
    column: str,
    pattern: str,
) -> None:
    """Assert that all non-NULL values in a column match the given regex.

    Args:
        con: Active DuckDB connection.
        table: Table name to check.
        column: Column name containing string values.
        pattern: POSIX regular expression that valid values must match.
    """
    assert_query(
        con,
        f"REGEX: {table}.{column} ~ '{pattern}'",
        f"""
        SELECT * FROM {table}
        WHERE {column} IS NOT NULL
          AND NOT regexp_matches({column}, '{pattern}')
        """,  # noqa: S608
    )


def check_freshness(
    con: duckdb.DuckDBPyConnection,
    table: str,
    timestamp_col: str,
    max_age_hours: float = 24.0,
) -> None:
    """Assert that the most recent record is not older than max_age_hours.

    Args:
        con: Active DuckDB connection.
        table: Table name to check.
        timestamp_col: Timestamp column to check for freshness.
        max_age_hours: Maximum acceptable age of the newest record in hours.
    """
    result = con.execute(  # noqa: RUF100, S608
        f"SELECT"  # noqa: S608
        f" MAX({timestamp_col}) AS latest,"
        f" now() - MAX({timestamp_col}) AS age,"
        f" EXTRACT(epoch FROM (now() - MAX({timestamp_col}))) / 3600.0 AS age_hours"
        f" FROM {table}"
    ).fetchone()

    age_hours = result[2] if result and result[2] is not None else float("inf")
    status = "PASS" if age_hours <= max_age_hours else "WARN"
    print(  # noqa: T201
        f"  [{status}] FRESHNESS: {table}.{timestamp_col} "
        f"latest={result[0]}, age={age_hours:.1f}h "  # type: ignore[index]
        f"(max={max_age_hours}h)"
    )


# ---------------------------------------------------------------------------
# Full pipeline: run a suite of checks
# ---------------------------------------------------------------------------


def run_quality_suite(con: duckdb.DuckDBPyConnection) -> None:
    """Run a complete data quality suite on sample tables.

    Args:
        con: Active DuckDB connection.
    """
    # Seed sample data
    con.execute("""
        CREATE OR REPLACE TABLE customers (
            customer_id INTEGER,
            email       VARCHAR,
            age         INTEGER,
            country     VARCHAR,
            created_at  TIMESTAMP
        )
    """)
    con.execute("""
        INSERT INTO customers VALUES
            (1, 'alice@example.com', 30, 'US', now() - INTERVAL 1 HOUR),
            (2, 'bob@example.com',   25, 'UK', now() - INTERVAL 2 HOUR),
            (3, 'carol@example.com', 42, 'DE', now() - INTERVAL 3 HOUR)
    """)

    con.execute("""
        CREATE OR REPLACE TABLE orders (
            order_id    INTEGER,
            customer_id INTEGER,
            amount      DECIMAL(10, 2),
            status      VARCHAR
        )
    """)
    con.execute("""
        INSERT INTO orders VALUES
            (1001, 1, 250.00, 'completed'),
            (1002, 2,  80.50, 'pending'),
            (1003, 1, 310.00, 'completed')
    """)

    print("=== Data Quality Suite ===")  # noqa: T201

    check_not_null(con, "customers", ["customer_id", "email"])
    check_unique(con, "customers", ["customer_id"])
    check_unique(con, "customers", ["email"])
    check_range(con, "customers", "age", min_val=0, max_val=150)
    check_regex(con, "customers", "email", r"^[^@]+@[^@]+\.[^@]+$")
    check_referential_integrity(con, "orders", "customer_id", "customers", "customer_id")  # noqa: E501
    check_range(con, "orders", "amount", min_val=0.0)
    check_freshness(con, "customers", "created_at", max_age_hours=24.0)

    print("\n  All checks passed")  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all data quality check demonstrations."""
    con = duckdb.connect(":memory:")
    run_quality_suite(con)
    con.close()
    print("\n✓ data_quality demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
