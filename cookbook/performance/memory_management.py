"""
Recipe: Memory Management in DuckDB

Use case: Processing datasets larger than available RAM by controlling
          DuckDB's memory budget and using chunked streaming queries.
Key insight: DuckDB has a built-in spill-to-disk mechanism -- set
             ``memory_limit`` and it automatically pages to a temp directory
             rather than crashing with OOM errors.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb

if TYPE_CHECKING:
    from collections.abc import Iterator

# ---------------------------------------------------------------------------
# Memory limit configuration
# ---------------------------------------------------------------------------


def configure_memory(
    con: duckdb.DuckDBPyConnection,
    memory_limit: str = "1GB",
    temp_dir: str | None = None,
) -> None:
    """Configure DuckDB's memory budget and temp spill directory.

    DuckDB respects ``memory_limit`` as a soft ceiling.  When a query
    would exceed it, DuckDB spills intermediate state to ``temp_directory``
    instead of crashing.

    Args:
        con: Active DuckDB connection.
        memory_limit: Memory budget string, e.g. ``'512MB'``, ``'4GB'``.
                      Use ``'80%'`` to claim 80% of available RAM.
        temp_dir: Path for spill files.  Defaults to the OS temp directory.

    Example::

        configure_memory(con, memory_limit="2GB", temp_dir="/fast/nvme/tmp")
    """
    con.execute(f"SET memory_limit = '{memory_limit}'")

    if temp_dir is not None:
        con.execute(f"SET temp_directory = '{temp_dir}'")

    # Confirm the settings took effect
    limit = con.execute("SELECT current_setting('memory_limit')").fetchone()
    print(f"=== Memory limit set to: {limit[0]} ===")  # type: ignore[index]  # noqa: T201


def show_memory_usage(con: duckdb.DuckDBPyConnection) -> None:
    """Display current memory usage from DuckDB's internal stats.

    Args:
        con: Active DuckDB connection.
    """
    # DuckDB 1.x renamed columns: memory_usage_bytes / temporary_storage_bytes
    stats = con.execute("SELECT * FROM duckdb_memory()").fetchdf()

    print("\n=== Current memory usage ===")  # noqa: T201
    print(stats.to_string(index=False))  # noqa: T201


# ---------------------------------------------------------------------------
# Chunked processing with LIMIT / OFFSET
# ---------------------------------------------------------------------------


def chunked_query(
    con: duckdb.DuckDBPyConnection,
    query: str,
    chunk_size: int = 10_000,
) -> Iterator[list[tuple[object, ...]]]:
    """Stream a large query result in fixed-size chunks.

    Use this pattern when the full result set would exceed available
    memory or when you need to process rows incrementally (e.g., write
    to an external sink row by row).

    Args:
        con: Active DuckDB connection.
        query: The base SQL query (without LIMIT/OFFSET).
        chunk_size: Number of rows per chunk.

    Yields:
        A list of row tuples for each chunk.  The last chunk may be
        smaller than ``chunk_size``.

    Example::

        for chunk in chunked_query(con, "SELECT * FROM big_table", chunk_size=5_000):
            process(chunk)
    """
    offset = 0
    while True:
        rows = con.execute(
            f"{query} LIMIT {chunk_size} OFFSET {offset}"
        ).fetchall()
        if not rows:
            break
        yield rows
        if len(rows) < chunk_size:
            break
        offset += chunk_size


# ---------------------------------------------------------------------------
# Streaming with to_arrow_reader and RecordBatchReader
# ---------------------------------------------------------------------------


def stream_to_arrow_batches(
    con: duckdb.DuckDBPyConnection,
    query: str,
    batch_size: int = 65_536,
) -> None:
    """Stream query results as Arrow RecordBatches.

    This is the most memory-efficient way to consume large results --
    each batch is processed and discarded before the next one is fetched.
    Arrow RecordBatches are zero-copy with downstream Arrow-aware libraries.

    Args:
        con: Active DuckDB connection.
        query: SQL query to stream.
        batch_size: Target rows per Arrow batch.
    """
    reader = con.execute(query).to_arrow_reader(batch_size)

    total_rows = 0
    batch_count = 0
    for batch in reader:
        total_rows += len(batch)
        batch_count += 1

    print(  # noqa: T201
        f"\n=== Arrow streaming: {total_rows:,} rows in {batch_count} batches ==="
    )


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def run_demo() -> None:
    """Run all memory management demonstrations."""
    con = duckdb.connect(":memory:")

    # Limit to 512 MB for this demo
    configure_memory(con, memory_limit="512MB")
    show_memory_usage(con)

    # Create a sample table with 100K rows
    con.execute("""
        CREATE TABLE big_table AS
        SELECT
            range                                       AS id,
            (random() * 1000)::INTEGER                  AS value,
            chr(65 + (random() * 25)::INTEGER)          AS category
        FROM range(100_000)
    """)

    # Chunked iteration
    total = 0
    for i, chunk in enumerate(
        chunked_query(con, "SELECT * FROM big_table ORDER BY id", chunk_size=25_000)
    ):
        total += len(chunk)
        print(f"  Chunk {i}: {len(chunk):,} rows (running total: {total:,})")  # noqa: T201

    print(f"\n=== Chunked query: processed {total:,} rows total ===")  # noqa: T201

    # Arrow batch streaming
    stream_to_arrow_batches(con, "SELECT * FROM big_table", batch_size=10_000)

    con.close()
    print("\n✓ memory_management demo complete")  # noqa: T201


if __name__ == "__main__":
    run_demo()
