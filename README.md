# DuckDB Cookbook 🦆

[![CI](https://github.com/YOUR_USERNAME/duckdb-cookbook/actions/workflows/ci.yml/badge.svg)](https://github.com/YOUR_USERNAME/duckdb-cookbook/actions/workflows/ci.yml)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![DuckDB 0.10+](https://img.shields.io/badge/duckdb-0.10+-orange.svg)](https://duckdb.org)

---

**DuckDB is replacing Pandas for analytics. 47M downloads/month and still no production cookbook. Until now.**

This repository is the missing guide — not a link list, not a toy demo. Real patterns, real code, real benchmarks for the engineers shipping data pipelines in 2024.

---

## Why DuckDB?

DuckDB runs complex analytical SQL in-process, in milliseconds, on your laptop — with no server, no cluster, and no configuration. It reads Parquet, CSV, JSON, and Arrow natively. It shares memory with Pandas and Polars without copying. It runs on a Raspberry Pi and a 64-core server alike.

### Benchmark: 10M Row Aggregation

The numbers below are representative of real-world aggregation workloads (GROUP BY on 10M rows, 4 cores, 16 GB RAM). Individual results vary with hardware and data shape.

| Engine | Time | Memory | Notes |
|--------|------|--------|-------|
| **DuckDB 1.0** | **0.8 s** | **~400 MB** | Vectorised, parallel, spill-to-disk |
| Polars 0.20 | 1.4 s | ~600 MB | Lazy eval, Arrow-native |
| Pandas 2.1 | 18 s | ~3.2 GB | Single-threaded, row-oriented |
| SQLite 3.43 | 95 s | ~200 MB | Not columnar |

> Source: Based on benchmarks from [DuckDB publications](https://duckdb.org/2021/05/14/sql-on-pandas.html) and the [H2O.ai DB benchmark](https://h2oai.github.io/db-benchmark/). Exact numbers depend on hardware and data.

---

## Quick Start: Analyse 1 GB CSV in 3 Lines

```python
import duckdb

result = duckdb.sql("SELECT region, SUM(revenue) FROM 'sales_1gb.csv' GROUP BY region ORDER BY 2 DESC").fetchdf()
print(result)
```

DuckDB reads only the `region` and `revenue` columns (column pruning), in parallel across all cores. No loading step. No intermediate DataFrame.

---

## Data Pipeline Architecture

```mermaid
graph LR
    subgraph Sources
        CSV[CSV Files]
        PQ[Parquet]
        S3[S3 / HTTPS]
        PD[Pandas DF]
        AR[Arrow Table]
    end

    subgraph DuckDB Engine
        direction TB
        SCAN[Vectorised Scanner]
        OPT[Query Optimizer]
        EXEC[Parallel Executor]
        SCAN --> OPT --> EXEC
    end

    subgraph Outputs
        DF[Pandas / Polars]
        PARQ[Parquet Export]
        DB[.duckdb File]
        ARROW[Arrow IPC]
    end

    CSV --> SCAN
    PQ  --> SCAN
    S3  --> SCAN
    PD  --> SCAN
    AR  --> SCAN

    EXEC --> DF
    EXEC --> PARQ
    EXEC --> DB
    EXEC --> ARROW
```

---

## What's in This Cookbook

### Chapter 1 — Basics (`cookbook/01_basics/`)

| File | What you'll learn |
|------|-------------------|
| `sql_basics.py` | SELECT, GROUP BY, window functions, CTEs, JOINs |
| `file_formats.py` | read_csv, read_parquet, read_json, NDJSON, glob patterns |
| `python_api.py` | module-level API vs connection API, Relation API, querying Python objects |

### Chapter 2 — Performance (`cookbook/02_performance/`)

| File | What you'll learn |
|------|-------------------|
| `parquet_optimization.py` | Compression codecs (zstd/snappy/gzip), row group sizing, Hive partitioning |
| `memory_management.py` | SET memory_limit, spill-to-disk, chunked LIMIT/OFFSET, RecordBatchReader |
| `parallel_execution.py` | SET threads, parallel aggregation benchmarks, parallel file scans |

### Chapter 3 — Arrow Integration (`cookbook/03_arrow_integration/`)

| File | What you'll learn |
|------|-------------------|
| `arrow_zero_copy.py` | fetch_arrow_table(), duckdb.arrow(), RecordBatchReader streaming |
| `polars_interop.py` | Query Polars DataFrames and LazyFrames, DuckDB result → Polars |
| `pandas_migration.py` | Pandas → DuckDB pattern mapping, groupby/merge/pivot equivalents |

### Chapter 4 — ETL Patterns (`cookbook/04_etl_patterns/`)

| File | What you'll learn |
|------|-------------------|
| `incremental_load.py` | Timestamp watermarks, INSERT OR REPLACE upserts, CDC merge |
| `schema_evolution.py` | ALTER TABLE ADD/RENAME, type migration, Parquet union_by_name |
| `data_quality.py` | SQL assertions: NOT NULL, UNIQUE, range, regex, referential integrity |

### Chapter 5 — Advanced (`cookbook/05_advanced/`)

| File | What you'll learn |
|------|-------------------|
| `extensions.py` | INSTALL/LOAD, JSON functions, httpfs for S3/HTTPS, Parquet metadata |
| `persistent_db.py` | Persistent .duckdb files, read-only mode, ATTACH, EXPORT DATABASE |

### Cheatsheets (`cheatsheets/`)

- `sql_vs_pandas.md` — Complete Pandas → DuckDB operation mapping (reading, filtering, groupby, joins, window functions, strings, dates)

---

## Installation

```bash
git clone https://github.com/YOUR_USERNAME/duckdb-cookbook
cd duckdb-cookbook
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

**Requirements:** Python 3.11+, duckdb >= 0.10, pyarrow >= 14, pandas >= 2.0

Optional: `pip install polars` for Chapter 3 Polars interop recipes.

---

## Running the Recipes

Each recipe file is runnable as a script:

```bash
python -m cookbook.01_basics.sql_basics
python -m cookbook.02_performance.parquet_optimization
python -m cookbook.03_arrow_integration.arrow_zero_copy
python -m cookbook.04_etl_patterns.incremental_load
python -m cookbook.05_advanced.persistent_db
```

---

## Running Tests

```bash
pytest --cov=cookbook -q
```

The test suite runs entirely in-memory — no files created, no network calls, no external services.

---

## Key Patterns at a Glance

### Zero-Copy Arrow Transfer

```python
import duckdb, pyarrow as pa

con = duckdb.connect(":memory:")

# DuckDB → Arrow (zero-copy)
arrow_table = con.execute("SELECT * FROM my_table").fetch_arrow_table()

# Arrow → DuckDB (zero-copy: DuckDB reads Arrow buffers directly)
result = con.execute("SELECT SUM(amount) FROM arrow_table").fetchone()
```

### Incremental Load with Watermark

```python
# Load only rows updated since the last run
rows_loaded = con.execute("""
    INSERT OR REPLACE INTO target
    SELECT * FROM source
    WHERE  updated_at > (SELECT last_loaded FROM etl_watermarks WHERE table_name = 'target')
""").rowcount

# Advance watermark
con.execute("UPDATE etl_watermarks SET last_loaded = now() WHERE table_name = 'target'")
```

### Parquet Optimisation

```python
# Write production-quality Parquet
con.execute("""
    COPY (SELECT * FROM my_table)
    TO 'output/'
    (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 122880,
     PARTITION_BY (year, region), OVERWRITE_OR_IGNORE true)
""")

# Read with predicate pushdown and Hive partition pruning
con.execute("""
    SELECT region, SUM(revenue)
    FROM   read_parquet('output/**/*.parquet', hive_partitioning=true)
    WHERE  year = 2024 AND region = 'North'
    GROUP  BY region
""")
```

### Memory-Safe Large Dataset Processing

```python
# Set memory budget — DuckDB spills to disk automatically
con.execute("SET memory_limit = '4GB'")

# Stream results as Arrow batches (never materialise the full result)
reader = con.execute("SELECT * FROM billion_row_table").fetch_record_batch(rows_per_batch=65_536)
for batch in reader:
    process_batch(batch)  # each batch is freed before the next is fetched
```

### SQL Data Quality Assertions

```python
def assert_no_nulls(con, table, col):
    n = con.execute(f"SELECT COUNT(*) FROM {table} WHERE {col} IS NULL").fetchone()[0]
    if n > 0:
        raise ValueError(f"{table}.{col} has {n} NULL values")

def assert_unique(con, table, col):
    n = con.execute(f"""
        SELECT COUNT(*) FROM (
            SELECT {col} FROM {table} GROUP BY {col} HAVING COUNT(*) > 1
        )
    """).fetchone()[0]
    if n > 0:
        raise ValueError(f"{table}.{col} has {n} duplicate values")
```

---

## Pandas → DuckDB: The 20 Most Common Patterns

| Pandas | DuckDB |
|--------|--------|
| `df.groupby('a')['b'].sum()` | `SELECT a, SUM(b) FROM df GROUP BY a` |
| `df.merge(df2, on='key')` | `SELECT * FROM df JOIN df2 USING (key)` |
| `df[df.col > 5]` | `SELECT * FROM df WHERE col > 5` |
| `df.describe()` | `SUMMARIZE df` |
| `df.sort_values('col', ascending=False)` | `SELECT * FROM df ORDER BY col DESC` |
| `df.drop_duplicates()` | `SELECT DISTINCT * FROM df` |
| `df['b'].rolling(7).mean()` | `SELECT AVG(b) OVER (ROWS 6 PRECEDING)` |
| `df['b'].cumsum()` | `SELECT SUM(b) OVER (ROWS UNBOUNDED PRECEDING)` |
| `df.fillna(0)` | `SELECT COALESCE(col, 0)` |
| `pd.concat([df1, df2])` | `SELECT * FROM df1 UNION ALL SELECT * FROM df2` |
| `df.assign(new=df.a + df.b)` | `SELECT *, a + b AS new FROM df` |
| `df.pivot_table(...)` | `PIVOT df ON col USING AGG(val) GROUP BY key` |
| `df.to_parquet('file.parquet')` | `COPY table TO 'file.parquet' (FORMAT PARQUET)` |
| `pd.read_parquet('file.parquet')` | `SELECT * FROM read_parquet('file.parquet')` |
| `df.head(10)` | `SELECT * FROM df LIMIT 10` |

See `cheatsheets/sql_vs_pandas.md` for the full 60+ operation reference.

---

## When to Use DuckDB vs Others

| Scenario | Best Choice |
|----------|------------|
| Analytical queries on local files (CSV/Parquet) | **DuckDB** |
| In-process analytics in Python/R | **DuckDB** |
| Datasets 1 MB – 500 GB on one machine | **DuckDB** |
| Real-time row-level transactional writes | PostgreSQL / SQLite |
| Distributed queries across petabytes | Spark / Trino |
| Streaming / event processing | Flink / Kafka |
| Small DataFrames with pandas-style API | Polars or Pandas |

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). All PRs welcome — new recipes, performance improvements, and additional cheatsheets are especially valued.

---

## License

MIT — see [LICENSE](LICENSE).
