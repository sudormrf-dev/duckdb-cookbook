"""
Recipe: Parquet Optimization with DuckDB

Use case: Writing Parquet files that DuckDB (and other engines) can read
          as fast as possible -- correct compression, row-group sizing,
          column ordering, and partitioned datasets.
Key insight: The Parquet files you *write* today determine the query speed
             of every future read.  Spending 5 minutes on write settings
             can yield 10-100x read speedups on large datasets.
"""
from __future__ import annotations

import pathlib
import random
import string
import tempfile
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

# ---------------------------------------------------------------------------
# Compression codecs
# ---------------------------------------------------------------------------


COMPRESSION_CODECS = ["snappy", "zstd", "gzip", "lz4"]


def benchmark_compression(
    con: duckdb.DuckDBPyConnection,
    source_path: str,
    output_dir: pathlib.Path,
) -> None:
    """Write the same dataset with different compression codecs and compare.

    Rule of thumb:
    - ``zstd`` (level 3): best balance -- ~40% smaller than snappy, similar speed.
    - ``snappy``: fastest decompression, modest compression ratio.
    - ``gzip``: best ratio for cold storage, slower to read.
    - ``lz4``: fastest overall, least compression.

    Args:
        con: Active DuckDB connection.
        source_path: Path to an input Parquet file to re-compress.
        output_dir: Directory to write compressed variants into.
    """
    print("=== Compression codec comparison ===")  # noqa: T201
    print(  # noqa: T201
        f"{'Codec':<10} {'File size (KB)':>16} {'Write (ms)':>12} {'Read (ms)':>11}"
    )
    print("-" * 55)  # noqa: T201

    for codec in COMPRESSION_CODECS:
        out_path = output_dir / f"data_{codec}.parquet"

        t0 = time.perf_counter()
        con.execute(f"""
            COPY (SELECT * FROM read_parquet('{source_path}'))
            TO '{out_path}'
            (FORMAT PARQUET, COMPRESSION {codec.upper()})
        """)  # noqa: S608
        write_ms = (time.perf_counter() - t0) * 1000

        t0 = time.perf_counter()
        con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{out_path}')"  # noqa: S608
        ).fetchone()
        read_ms = (time.perf_counter() - t0) * 1000

        size_kb = out_path.stat().st_size / 1024
        print(f"{codec:<10} {size_kb:>16.1f} {write_ms:>12.1f} {read_ms:>11.1f}")  # noqa: T201


# ---------------------------------------------------------------------------
# Row group sizing
# ---------------------------------------------------------------------------


def write_with_row_group_size(
    con: duckdb.DuckDBPyConnection,
    source_path: str,
    output_path: str,
    row_group_size: int = 122_880,
) -> None:
    """Write a Parquet file with a specific row group size.

    Row group size trades off:
    - **Larger groups** (>=128K rows): better compression, better full-scan speed.
    - **Smaller groups** (<=10K rows): faster predicate pushdown on point lookups.

    DuckDB's default (122 880 rows ~= 120K) is a good general-purpose value.
    For append-heavy workloads with many small writes, consider 65 536.

    Args:
        con: Active DuckDB connection.
        source_path: Source Parquet file path.
        output_path: Destination Parquet file path.
        row_group_size: Number of rows per row group.
    """
    con.execute(f"""
        COPY (SELECT * FROM read_parquet('{source_path}'))
        TO '{output_path}'
        (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE {row_group_size})
    """)  # noqa: S608

    meta = con.execute(f"""
        SELECT
            COUNT(DISTINCT row_group_id) AS num_row_groups,
            AVG(row_group_num_rows)      AS avg_rows_per_group,
            SUM(total_compressed_size)  AS total_bytes
        FROM parquet_metadata('{output_path}')
    """).fetchone()  # noqa: S608

    print(f"\n=== Row group size={row_group_size} ===")  # noqa: T201
    print(f"  Row groups   : {meta[0]}")  # type: ignore[index]  # noqa: T201
    print(f"  Avg rows/grp : {meta[1]:.0f}")  # type: ignore[index]  # noqa: T201
    print(f"  Total bytes  : {meta[2]:,}")  # type: ignore[index]  # noqa: T201


# ---------------------------------------------------------------------------
# Partitioned Parquet (Hive partitioning)
# ---------------------------------------------------------------------------


def write_partitioned_parquet(
    con: duckdb.DuckDBPyConnection,
    source_path: str,
    output_dir: str,
    partition_cols: list[str] | None = None,
) -> None:
    """Write a Hive-partitioned Parquet dataset.

    Partitioning creates a directory tree like::

        output_dir/
          region=North/data_0.parquet
          region=South/data_0.parquet

    DuckDB's reader understands Hive partitioning automatically, enabling
    partition pruning (``WHERE region = 'North'`` skips all other files).

    Args:
        con: Active DuckDB connection.
        source_path: Input Parquet file path.
        output_dir: Root directory for the partitioned dataset.
        partition_cols: Column(s) to partition by. Defaults to ``['region']``.
    """
    if partition_cols is None:
        partition_cols = ["region"]

    partition_by = ", ".join(partition_cols)

    con.execute(f"""
        COPY (SELECT * FROM read_parquet('{source_path}'))
        TO '{output_dir}'
        (FORMAT PARQUET, PARTITION_BY ({partition_by}), OVERWRITE_OR_IGNORE true)
    """)  # noqa: S608

    # Read back with partition pruning
    result = con.execute(f"""
        SELECT region, COUNT(*) AS rows
        FROM   read_parquet('{output_dir}/**/*.parquet', hive_partitioning=true)
        GROUP  BY region
        ORDER  BY rows DESC
    """).fetchdf()  # noqa: S608

    print("\n=== Partitioned Parquet - rows by partition ===")  # noqa: T201
    print(result.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _create_sample_parquet(path: pathlib.Path, n_rows: int = 50_000) -> None:
    """Write a sample Parquet file for benchmarking."""
    rng = random.SystemRandom()
    regions = ["North", "South", "East", "West"]
    table = pa.table(
        {
            "id": list(range(n_rows)),
            "region": [rng.choice(regions) for _ in range(n_rows)],
            "value": [round(rng.uniform(10, 1000), 2) for _ in range(n_rows)],
            "label": [
                "".join(rng.choices(string.ascii_lowercase, k=8))
                for _ in range(n_rows)
            ],
        }
    )
    pq.write_table(table, path)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all Parquet optimisation demonstrations."""
    con = duckdb.connect(":memory:")

    with tempfile.TemporaryDirectory() as tmpdir:
        base = pathlib.Path(tmpdir)
        source = base / "source.parquet"
        _create_sample_parquet(source, n_rows=50_000)

        benchmark_compression(con, str(source), base)
        write_with_row_group_size(
            con, str(source), str(base / "rg_small.parquet"), row_group_size=10_000
        )
        write_with_row_group_size(
            con, str(source), str(base / "rg_large.parquet"), row_group_size=50_000
        )
        write_partitioned_parquet(con, str(source), str(base / "partitioned"))

    con.close()
    print("\n✓ parquet_optimization demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
