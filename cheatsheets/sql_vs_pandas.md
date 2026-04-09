# DuckDB SQL vs Pandas — Quick Reference

A side-by-side reference for data engineers migrating from Pandas to DuckDB SQL.

---

## Reading Data

| Pandas | DuckDB SQL |
|--------|-----------|
| `pd.read_csv('file.csv')` | `SELECT * FROM read_csv_auto('file.csv')` |
| `pd.read_parquet('file.parquet')` | `SELECT * FROM read_parquet('file.parquet')` |
| `pd.read_json('file.json')` | `SELECT * FROM read_json('file.json', format='array')` |
| `pd.read_parquet('dir/*.parquet')` | `SELECT * FROM read_parquet('dir/*.parquet')` |
| `pd.read_csv(glob)` | `SELECT * FROM read_csv_auto('dir/*.csv')` |

---

## Inspection

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.head(10)` | `SELECT * FROM df LIMIT 10` |
| `df.tail(10)` | `SELECT * FROM df ORDER BY rowid DESC LIMIT 10` |
| `df.shape` | `SELECT COUNT(*) FROM df` + `DESCRIBE df` |
| `df.dtypes` | `DESCRIBE df` |
| `df.describe()` | `SUMMARIZE df` |
| `df.info()` | `PRAGMA table_info('df')` |
| `df.columns` | `SELECT column_name FROM information_schema.columns WHERE table_name='df'` |
| `df.nunique()` | `SELECT COUNT(DISTINCT col) FROM df` |

---

## Filtering

| Pandas | DuckDB SQL |
|--------|-----------|
| `df[df.col > 5]` | `SELECT * FROM df WHERE col > 5` |
| `df[(df.a > 5) & (df.b < 10)]` | `SELECT * FROM df WHERE a > 5 AND b < 10` |
| `df[df.col.isin([1, 2, 3])]` | `SELECT * FROM df WHERE col IN (1, 2, 3)` |
| `df[df.col.notna()]` | `SELECT * FROM df WHERE col IS NOT NULL` |
| `df[df.col.isna()]` | `SELECT * FROM df WHERE col IS NULL` |
| `df[df.col.str.contains('x')]` | `SELECT * FROM df WHERE col LIKE '%x%'` |
| `df[df.col.between(1, 10)]` | `SELECT * FROM df WHERE col BETWEEN 1 AND 10` |
| `df.query("col > 5")` | `SELECT * FROM df WHERE col > 5` |

---

## Selecting Columns

| Pandas | DuckDB SQL |
|--------|-----------|
| `df[['a', 'b']]` | `SELECT a, b FROM df` |
| `df.drop('col', axis=1)` | `SELECT * EXCLUDE (col) FROM df` |
| `df.rename(columns={'a': 'b'})` | `SELECT a AS b, ... FROM df` |
| `df.assign(new=df.a + df.b)` | `SELECT *, a + b AS new FROM df` |

---

## Sorting

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.sort_values('col')` | `SELECT * FROM df ORDER BY col` |
| `df.sort_values('col', ascending=False)` | `SELECT * FROM df ORDER BY col DESC` |
| `df.sort_values(['a','b'], ascending=[True,False])` | `SELECT * FROM df ORDER BY a ASC, b DESC` |
| `df.nlargest(10, 'col')` | `SELECT * FROM df ORDER BY col DESC LIMIT 10` |
| `df.nsmallest(10, 'col')` | `SELECT * FROM df ORDER BY col ASC LIMIT 10` |

---

## Aggregation

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.groupby('a')['b'].sum()` | `SELECT a, SUM(b) FROM df GROUP BY a` |
| `df.groupby('a').agg({'b': ['sum','mean']})` | `SELECT a, SUM(b), AVG(b) FROM df GROUP BY a` |
| `df.groupby('a').size()` | `SELECT a, COUNT(*) FROM df GROUP BY a` |
| `df.groupby('a')['b'].nunique()` | `SELECT a, COUNT(DISTINCT b) FROM df GROUP BY a` |
| `df.groupby('a')['b'].cumsum()` | `SELECT a, SUM(b) OVER (PARTITION BY a ORDER BY rowid) FROM df` |
| `df.pivot_table(index='a', columns='b', values='c')` | `PIVOT df ON b USING SUM(c) GROUP BY a` |
| `df['col'].value_counts()` | `SELECT col, COUNT(*) AS n FROM df GROUP BY col ORDER BY n DESC` |

---

## Joins / Merges

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.merge(df2, on='key')` | `SELECT * FROM df JOIN df2 USING (key)` |
| `df.merge(df2, on='key', how='left')` | `SELECT * FROM df LEFT JOIN df2 USING (key)` |
| `df.merge(df2, on='key', how='right')` | `SELECT * FROM df RIGHT JOIN df2 USING (key)` |
| `df.merge(df2, on='key', how='outer')` | `SELECT * FROM df FULL OUTER JOIN df2 USING (key)` |
| `pd.concat([df1, df2])` | `SELECT * FROM df1 UNION ALL SELECT * FROM df2` |
| `df.merge(df2, left_on='a', right_on='b')` | `SELECT * FROM df JOIN df2 ON df.a = df2.b` |

---

## Window Functions

| Pandas | DuckDB SQL |
|--------|-----------|
| `df['b'].cumsum()` | `SELECT SUM(b) OVER (ORDER BY rowid ROWS UNBOUNDED PRECEDING)` |
| `df.groupby('a')['b'].cumsum()` | `SELECT SUM(b) OVER (PARTITION BY a ORDER BY rowid)` |
| `df['b'].rolling(7).mean()` | `SELECT AVG(b) OVER (ORDER BY date ROWS 6 PRECEDING)` |
| `df.groupby('a')['b'].rank()` | `SELECT RANK() OVER (PARTITION BY a ORDER BY b)` |
| `df['b'].shift(1)` | `SELECT LAG(b, 1) OVER (ORDER BY rowid)` |
| `df['b'].shift(-1)` | `SELECT LEAD(b, 1) OVER (ORDER BY rowid)` |
| `df['b'].expanding().sum()` | `SELECT SUM(b) OVER (ROWS UNBOUNDED PRECEDING)` |

---

## String Operations

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.col.str.upper()` | `SELECT UPPER(col)` |
| `df.col.str.lower()` | `SELECT LOWER(col)` |
| `df.col.str.strip()` | `SELECT TRIM(col)` |
| `df.col.str.replace('a','b')` | `SELECT REPLACE(col, 'a', 'b')` |
| `df.col.str.split(',')` | `SELECT STRING_SPLIT(col, ',')` |
| `df.col.str.startswith('x')` | `SELECT col LIKE 'x%'` |
| `df.col.str.endswith('x')` | `SELECT col LIKE '%x'` |
| `df.col.str.len()` | `SELECT LENGTH(col)` |
| `df.col.str.extract(r'(\d+)')` | `SELECT regexp_extract(col, '(\d+)', 1)` |

---

## Date / Time Operations

| Pandas | DuckDB SQL |
|--------|-----------|
| `pd.Timestamp.now()` | `SELECT now()` |
| `df.date.dt.year` | `SELECT EXTRACT(year FROM date)` |
| `df.date.dt.month` | `SELECT EXTRACT(month FROM date)` |
| `df.date.dt.day` | `SELECT EXTRACT(day FROM date)` |
| `df.date.dt.dayofweek` | `SELECT DAYOFWEEK(date)` |
| `df.date.dt.floor('D')` | `SELECT date_trunc('day', date)` |
| `df.date.dt.to_period('M')` | `SELECT date_trunc('month', date)` |
| `df.date + pd.Timedelta('1D')` | `SELECT date + INTERVAL 1 DAY` |
| `(df.end - df.start).dt.days` | `SELECT DATEDIFF('day', start, end)` |

---

## Missing Values

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.fillna(0)` | `SELECT COALESCE(col, 0)` |
| `df.fillna(method='ffill')` | `SELECT LAST_VALUE(col IGNORE NULLS) OVER (ORDER BY rowid)` |
| `df.dropna()` | `SELECT * FROM df WHERE col IS NOT NULL` |
| `df.isna().sum()` | `SELECT COUNT(*) - COUNT(col) FROM df` |

---

## Deduplication

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.drop_duplicates()` | `SELECT DISTINCT * FROM df` |
| `df.drop_duplicates('col')` | `SELECT DISTINCT col FROM df` |
| `df.drop_duplicates('key', keep='first')` | `SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY key ORDER BY rowid) AS rn FROM df) WHERE rn = 1` |

---

## Writing Data

| Pandas | DuckDB SQL |
|--------|-----------|
| `df.to_csv('out.csv')` | `COPY table TO 'out.csv' (HEADER)` |
| `df.to_parquet('out.parquet')` | `COPY table TO 'out.parquet' (FORMAT PARQUET)` |
| `df.to_parquet(compression='zstd')` | `COPY table TO 'out.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)` |

---

## Performance Tips

1. **Use Parquet, not CSV** — DuckDB pushes predicates into Parquet row groups.
2. **Let DuckDB manage threading** — `SET threads = N` defaults to all cores.
3. **Avoid Python loops** — SQL aggregations are 100× faster than row iteration.
4. **Use `SUMMARIZE`** — faster than `df.describe()` for large tables.
5. **Column pruning** — `SELECT a, b` reads only those columns from Parquet.
6. **Partition by date/region** — `WHERE date = '2024-01-01'` skips other partitions.
7. **Set memory limit** — `SET memory_limit = '4GB'` enables spill-to-disk.
8. **Use `fetch_arrow_table()`** — zero-copy transfer to PyArrow / Polars.
