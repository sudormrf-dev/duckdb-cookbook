"""
Recipe: Reading File Formats with DuckDB

Use case: Ingest CSV, Parquet, JSON, and NDJSON files using DuckDB's
          built-in reader functions — no external libraries needed.
Key insight: DuckDB reads files *lazily*; only the columns and rows
             you SELECT are decoded, which is much faster than loading
             an entire file into a DataFrame first.
"""
from __future__ import annotations

import json
import pathlib
import tempfile

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# CSV
# ---------------------------------------------------------------------------


def demo_read_csv(con: duckdb.DuckDBPyConnection, csv_path: str) -> None:
    """Read a CSV file with auto-detected schema.

    DuckDB samples the file to infer column types automatically.
    Override with ``columns={'col': 'TYPE'}`` when needed.

    Args:
        con: Active DuckDB connection.
        csv_path: Path to the CSV file to read.
    """
    result = con.execute(f"""
        SELECT *
        FROM   read_csv_auto('{csv_path}', header=true)
        LIMIT  5
    """).fetchdf()  # noqa: S608

    print("=== CSV (auto schema detection) ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201

    # Explicit schema override for full control
    result2 = con.execute(f"""
        SELECT
            id,
            name,
            CAST(value AS DOUBLE) AS value
        FROM   read_csv(
                   '{csv_path}',
                   header = true,
                   columns = {{'id': 'INTEGER', 'name': 'VARCHAR', 'value': 'VARCHAR'}}
               )
        LIMIT  3
    """).fetchdf()  # noqa: S608

    print("\n=== CSV (explicit schema) ===")  # noqa: T201
    print(result2.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Parquet
# ---------------------------------------------------------------------------


def demo_read_parquet(con: duckdb.DuckDBPyConnection, parquet_path: str) -> None:
    """Read a Parquet file with column pruning and predicate pushdown.

    DuckDB pushes WHERE clauses into the Parquet reader so only
    matching row groups are decompressed — critical for performance
    on large files.

    Args:
        con: Active DuckDB connection.
        parquet_path: Path to the Parquet file to read.
    """
    # Column pruning: only 'id' and 'name' are decoded from disk
    result = con.execute(f"""
        SELECT id, name
        FROM   read_parquet('{parquet_path}')
        WHERE  id > 2
    """).fetchdf()  # noqa: S608

    print("\n=== Parquet (column pruning + predicate pushdown) ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201

    # Inspect Parquet metadata without reading data
    meta = con.execute(f"""
        SELECT file_name, row_group_id, row_group_num_rows, total_compressed_size
        FROM   parquet_metadata('{parquet_path}')
    """).fetchdf()  # noqa: S608

    print("\n=== Parquet metadata ===")  # noqa: T201
    print(meta.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# JSON / NDJSON
# ---------------------------------------------------------------------------


def demo_read_json(con: duckdb.DuckDBPyConnection, json_path: str) -> None:
    """Read a JSON array file.

    DuckDB supports both JSON arrays and NDJSON (newline-delimited JSON).
    Use ``format='array'`` for ``[{...}, {...}]`` and ``format='newline_delimited'``
    for one JSON object per line.

    Args:
        con: Active DuckDB connection.
        json_path: Path to a JSON array file.
    """
    result = con.execute(f"""
        SELECT *
        FROM   read_json('{json_path}', format='array')
    """).fetchdf()  # noqa: S608

    print("\n=== JSON array ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


def demo_read_ndjson(con: duckdb.DuckDBPyConnection, ndjson_path: str) -> None:
    """Read an NDJSON (newline-delimited JSON) file.

    NDJSON is the streaming format used by most log pipelines and APIs.
    DuckDB reads it efficiently without buffering the whole file.

    Args:
        con: Active DuckDB connection.
        ndjson_path: Path to an NDJSON file.
    """
    result = con.execute(f"""
        SELECT *
        FROM   read_json('{ndjson_path}', format='newline_delimited')
    """).fetchdf()  # noqa: S608

    print("\n=== NDJSON ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Glob patterns — query multiple files at once
# ---------------------------------------------------------------------------


def demo_glob_read(con: duckdb.DuckDBPyConnection, dir_path: str) -> None:
    """Read multiple Parquet files matching a glob pattern.

    DuckDB merges the files automatically, making it trivial to query
    partitioned datasets stored across hundreds of files.

    Args:
        con: Active DuckDB connection.
        dir_path: Directory containing ``*.parquet`` files.
    """
    result = con.execute(f"""
        SELECT COUNT(*) AS total_rows, MIN(id) AS min_id, MAX(id) AS max_id
        FROM   read_parquet('{dir_path}/*.parquet')
    """).fetchone()  # noqa: S608

    print(f"\n=== Glob read: {result[0]} rows, id range [{result[1]}, {result[2]}] ===")  # type: ignore[index]  # noqa: T201


# ---------------------------------------------------------------------------
# Helpers to create sample files
# ---------------------------------------------------------------------------


def _write_sample_csv(path: pathlib.Path) -> None:
    path.write_text("id,name,value\n1,Alice,10.5\n2,Bob,20.0\n3,Carol,30.75\n")


def _write_sample_parquet(path: pathlib.Path) -> None:
    table = pa.table({"id": [1, 2, 3, 4, 5], "name": ["Alice", "Bob", "Carol", "Dave", "Eve"]})  # noqa: E501
    pq.write_table(table, path)


def _write_sample_json(path: pathlib.Path) -> None:
    data = [{"id": 1, "city": "New York"}, {"id": 2, "city": "London"}, {"id": 3, "city": "Tokyo"}]  # noqa: E501
    path.write_text(json.dumps(data))


def _write_sample_ndjson(path: pathlib.Path) -> None:
    lines = ['{"id": 1, "event": "click"}', '{"id": 2, "event": "view"}', '{"id": 3, "event": "purchase"}']  # noqa: E501
    path.write_text("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all file format demonstrations using temporary files."""
    con = duckdb.connect(":memory:")

    with tempfile.TemporaryDirectory() as tmpdir:
        base = pathlib.Path(tmpdir)

        csv_path = base / "data.csv"
        parquet_path = base / "data.parquet"
        json_path = base / "data.json"
        ndjson_path = base / "events.ndjson"

        _write_sample_csv(csv_path)
        _write_sample_parquet(parquet_path)
        _write_sample_json(json_path)
        _write_sample_ndjson(ndjson_path)

        demo_read_csv(con, str(csv_path))
        demo_read_parquet(con, str(parquet_path))
        demo_read_json(con, str(json_path))
        demo_read_ndjson(con, str(ndjson_path))

        # Write two parquet shards for glob demo
        for shard in range(2):
            shard_table = pa.table({"id": list(range(shard * 10, shard * 10 + 10))})
            pq.write_table(shard_table, base / f"shard_{shard}.parquet")

        demo_glob_read(con, tmpdir)

    con.close()
    print("\n✓ file_formats demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
