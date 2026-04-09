# Contributing to duckdb-cookbook

Thank you for helping make DuckDB more accessible to the community!

## Ways to Contribute

- **New recipes**: Add practical patterns not yet covered
- **Bug fixes**: Correct code that doesn't run or produces wrong results
- **Performance improvements**: Faster or more memory-efficient approaches
- **Documentation**: Improve docstrings, comments, or the README
- **Tests**: Increase coverage or add edge cases

## Development Setup

```bash
git clone https://github.com/YOUR_USERNAME/duckdb-cookbook
cd duckdb-cookbook
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

## Code Standards

All contributions must pass:

```bash
ruff check .          # Linting
mypy cookbook/        # Type checking
bandit -r cookbook/ -ll  # Security scan
pytest --cov=cookbook # Tests (aim for 90%+ coverage)
```

Run all checks at once:

```bash
ruff check . && mypy cookbook/ && bandit -r cookbook/ -ll && pytest --cov=cookbook -q
```

## Recipe Guidelines

Each recipe file should:

1. Start with `from __future__ import annotations`
2. Have a module-level docstring explaining the use case
3. Export a `run_demo()` function that can be called independently
4. Use only in-memory DuckDB (`:memory:`) unless demonstrating persistence
5. Include type annotations on all public functions
6. Provide meaningful comments explaining *why*, not just *what*

### Example Recipe Structure

```python
"""
Recipe: <Title>

Use case: <When would someone reach for this pattern?>
Key insight: <What makes DuckDB particularly good here?>
"""
from __future__ import annotations

import duckdb


def demonstrate_pattern(con: duckdb.DuckDBPyConnection) -> None:
    """Show the pattern with a realistic example.

    Args:
        con: An active DuckDB connection (use :memory: in tests).
    """
    # ... code ...


def run_demo() -> None:
    """Entry point for running this recipe standalone."""
    con = duckdb.connect(":memory:")
    demonstrate_pattern(con)
    con.close()


if __name__ == "__main__":
    run_demo()
```

## Pull Request Process

1. Fork the repository
2. Create a branch: `git checkout -b recipe/your-feature-name`
3. Write code and tests
4. Run all quality checks (see above)
5. Open a PR with a clear description of what the recipe demonstrates

## Commit Messages

Use conventional commits:
- `feat: add recipe for spatial extensions`
- `fix: correct memory_limit syntax for DuckDB 1.0`
- `docs: improve Arrow zero-copy explanation`
- `test: add edge cases for schema evolution`

## Questions?

Open a GitHub Discussion — questions are welcome!
