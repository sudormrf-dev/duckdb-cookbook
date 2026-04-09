"""Tests for cookbook/advanced/."""
from __future__ import annotations

import pathlib

import duckdb
import pytest

from cookbook.advanced.extensions import (
    demo_httpfs_extension,
    demo_json_extension,
    demo_parquet_extension,
    install_and_load,
    list_installed_extensions,
)
from cookbook.advanced.persistent_db import (
    create_persistent_db,
    demo_attach_databases,
    demo_export,
    read_only_query,
)

# ---------------------------------------------------------------------------
# extensions
# ---------------------------------------------------------------------------


def test_list_installed_extensions() -> None:
    con = duckdb.connect(":memory:")
    list_installed_extensions(con)
    con.close()


def test_demo_json_extension() -> None:
    con = duckdb.connect(":memory:")
    demo_json_extension(con)
    result = con.execute("SELECT COUNT(*) FROM events").fetchone()
    assert result is not None and result[0] == 3  # noqa: PLR2004
    con.close()


def test_demo_parquet_extension(tmp_path: pathlib.Path) -> None:
    con = duckdb.connect(":memory:")
    demo_parquet_extension(con)
    con.close()


def test_json_extraction_correctness() -> None:
    con = duckdb.connect(":memory:")
    con.execute("""
        CREATE TABLE j AS
        SELECT '{"user": "alice", "score": 95}'::JSON AS payload
    """)
    row = con.execute("SELECT payload->>'user', (payload->>'score')::INTEGER FROM j").fetchone()  # noqa: E501
    assert row is not None
    assert row[0] == "alice"
    assert row[1] == 95  # noqa: PLR2004
    con.close()


def test_install_and_load_json_extension() -> None:
    con = duckdb.connect(":memory:")
    # json is a bundled extension and should always succeed
    result = install_and_load(con, "json")
    assert result is True
    con.close()


def test_install_and_load_unknown_extension_returns_false() -> None:
    con = duckdb.connect(":memory:")
    result = install_and_load(con, "nonexistent_extension_xyz_abc")
    assert result is False
    con.close()


def test_demo_httpfs_extension_runs() -> None:
    con = duckdb.connect(":memory:")
    # Should not raise — only prints configuration pattern
    demo_httpfs_extension(con)
    con.close()


# ---------------------------------------------------------------------------
# persistent_db
# ---------------------------------------------------------------------------


def test_create_and_read_persistent_db(tmp_path: pathlib.Path) -> None:
    db_path = str(tmp_path / "test.duckdb")
    create_persistent_db(db_path)

    assert pathlib.Path(db_path).exists()

    con = duckdb.connect(db_path, read_only=True)
    count = con.execute("SELECT COUNT(*) FROM daily_metrics").fetchone()
    assert count is not None and count[0] == 90  # noqa: PLR2004
    con.close()


def test_read_only_mode_prevents_writes(tmp_path: pathlib.Path) -> None:
    db_path = str(tmp_path / "readonly.duckdb")
    create_persistent_db(db_path)

    con = duckdb.connect(db_path, read_only=True)
    with pytest.raises(Exception):  # noqa: B017
        con.execute("INSERT INTO daily_metrics VALUES ('2024-01-01', 'North', 1, 1, 1.0)")  # noqa: E501
    con.close()


def test_read_only_query(tmp_path: pathlib.Path) -> None:
    db_path = str(tmp_path / "q.duckdb")
    create_persistent_db(db_path)
    read_only_query(db_path)


def test_attach_databases(tmp_path: pathlib.Path) -> None:
    primary = str(tmp_path / "primary.duckdb")
    secondary = str(tmp_path / "secondary.duckdb")
    create_persistent_db(primary)
    demo_attach_databases(primary, secondary)

    con = duckdb.connect(secondary, read_only=True)
    count = con.execute("SELECT COUNT(*) FROM region_budgets").fetchone()
    assert count is not None and count[0] == 4  # noqa: PLR2004
    con.close()


def test_export_database(tmp_path: pathlib.Path) -> None:
    db_path = str(tmp_path / "export_src.duckdb")
    export_dir = str(tmp_path / "export_out")
    create_persistent_db(db_path)
    demo_export(db_path, export_dir)

    exported_files = list(pathlib.Path(export_dir).glob("**/*"))
    assert len(exported_files) > 0
