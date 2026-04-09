"""
Recipe: DuckDB Extensions

Use case: Extend DuckDB's capabilities with first-party extensions for
          remote file access (httpfs), JSON processing, and spatial data.
Key insight: DuckDB extensions are single-file bundles that load in milliseconds.
             ``INSTALL`` downloads once; ``LOAD`` activates per session.
             Most bundled extensions (json, parquet) auto-load on first use.
"""
from __future__ import annotations

import pathlib
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Extension management
# ---------------------------------------------------------------------------


def list_installed_extensions(con: duckdb.DuckDBPyConnection) -> None:
    """Show all installed and loaded extensions.

    Args:
        con: Active DuckDB connection.
    """
    result = con.execute("""
        SELECT extension_name, loaded, installed, description
        FROM   duckdb_extensions()
        WHERE  installed = true
        ORDER  BY extension_name
    """).fetchdf()

    print("=== Installed DuckDB extensions ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


def install_and_load(con: duckdb.DuckDBPyConnection, extension: str) -> bool:
    """Install and load a DuckDB extension, returning True on success.

    Extensions are installed to ``~/.duckdb/extensions/`` and cached
    between sessions.  Subsequent calls to INSTALL are no-ops.

    Args:
        con: Active DuckDB connection.
        extension: Extension name, e.g. ``'httpfs'``, ``'json'``, ``'spatial'``.

    Returns:
        True if the extension is now loaded, False if installation failed.
    """
    try:
        con.execute(f"INSTALL '{extension}'")
        con.execute(f"LOAD '{extension}'")
    except duckdb.Error as exc:
        print(f"  [SKIP] Extension '{extension}' not available: {exc}")  # noqa: T201
        return False
    else:
        print(f"  [OK] Extension '{extension}' loaded")  # noqa: T201
        return True


# ---------------------------------------------------------------------------
# JSON extension
# ---------------------------------------------------------------------------


def demo_json_extension(con: duckdb.DuckDBPyConnection) -> None:
    """Show DuckDB's JSON functions for extracting and transforming JSON data.

    The ``json`` extension is bundled and loads automatically.  DuckDB's
    JSON functions cover extraction, path queries (JSONPath), casting,
    and aggregation.

    Args:
        con: Active DuckDB connection.
    """
    con.execute("""
        CREATE OR REPLACE TABLE events (
            id      INTEGER,
            payload JSON
        )
    """)
    con.execute(
        "INSERT INTO events VALUES"
        " (1, '{\"user\": \"alice\", \"action\": \"click\","
        " \"meta\": {\"page\": \"/home\", \"ms\": 120}}'),"
        " (2, '{\"user\": \"bob\", \"action\": \"purchase\","
        " \"meta\": {\"page\": \"/cart\", \"ms\": 450}}'),"
        " (3, '{\"user\": \"alice\", \"action\": \"view\","
        " \"meta\": {\"page\": \"/products\", \"ms\": 80}}')"
    )

    result = con.execute("""
        SELECT
            id,
            payload->>'user'         AS user_name,
            payload->>'action'       AS action,
            (payload->'meta'->>'ms')::INTEGER AS latency_ms
        FROM events
        ORDER BY latency_ms DESC
    """).fetchdf()

    print("\n=== JSON extraction ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201

    # JSON aggregation - build a JSON array of actions per user
    agg = con.execute("""
        SELECT
            payload->>'user'       AS user_name,
            json_group_array(payload->>'action') AS actions
        FROM events
        GROUP BY user_name
    """).fetchdf()

    print("\n=== JSON aggregation ===")  # noqa: T201
    print(agg.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Parquet extension (auto-loaded)
# ---------------------------------------------------------------------------


def demo_parquet_extension(con: duckdb.DuckDBPyConnection) -> None:
    """Show Parquet metadata introspection functions.

    The ``parquet`` extension is bundled and auto-loads.

    Args:
        con: Active DuckDB connection.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        path = pathlib.Path(tmpdir) / "sample.parquet"
        pq.write_table(
            pa.table({"id": list(range(1000)), "v": list(range(1000))}), path
        )

        schema = con.execute(
            f"SELECT * FROM parquet_schema('{path}')"  # noqa: S608
        ).fetchdf()
        print("\n=== Parquet schema introspection ===")  # noqa: T201
        print(schema[["name", "type", "converted_type"]].to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# httpfs extension (remote file access)
# ---------------------------------------------------------------------------


def demo_httpfs_extension(con: duckdb.DuckDBPyConnection) -> None:
    """Show how httpfs enables querying files on S3 and HTTPS directly.

    ``httpfs`` lets DuckDB read Parquet/CSV/JSON directly from S3,
    GCS, Azure Blob, or any HTTPS URL without downloading the whole file.
    Predicate pushdown and column pruning work transparently.

    Note: This demo shows the configuration pattern; actual network
    access requires a valid S3 bucket and credentials.

    Args:
        con: Active DuckDB connection.
    """
    print("\n=== httpfs: S3 configuration pattern ===")  # noqa: T201
    print("""  # noqa: T201
    -- Configure S3 credentials (or use IAM roles on EC2/Lambda):
    SET s3_region     = 'us-east-1';
    SET s3_access_key = 'AKIAIOSFODNN7EXAMPLE';
    SET s3_secret_key = 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY';

    -- Query a Parquet file on S3 - only touched columns/rows are downloaded:
    SELECT region, SUM(amount) AS total
    FROM   read_parquet('s3://my-bucket/sales/year=2024/**/*.parquet',
                        hive_partitioning=true)
    GROUP  BY region;

    -- Or configure once and query the bucket like a filesystem:
    ATTACH 's3://my-bucket' AS s3_bucket (TYPE s3);
    SELECT * FROM s3_bucket.sales LIMIT 10;
    """)  # noqa: T201

    # Verify httpfs is available (don't make a real network call in tests)
    extensions = con.execute("""
        SELECT extension_name, loaded FROM duckdb_extensions()
        WHERE extension_name = 'httpfs'
    """).fetchone()

    if extensions:
        print(f"  httpfs installed: {extensions[1]}")  # noqa: T201


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all extension demonstrations."""
    con = duckdb.connect(":memory:")
    list_installed_extensions(con)
    demo_json_extension(con)
    demo_parquet_extension(con)
    demo_httpfs_extension(con)
    con.close()
    print("\n✓ extensions demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
