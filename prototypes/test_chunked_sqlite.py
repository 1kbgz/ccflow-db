"""Regression checks for the experimental SQLite sink."""

from contextlib import closing

import pytest
from chunked_sqlite import write_batches

from ccflow_db.base import SQLiteConfig


@pytest.fixture
def db(tmp_path):
    return SQLiteConfig(path=tmp_path / "sink.db")


def test_nan_does_not_become_sql_null(db):
    schema = {"value": "REAL"}
    write_batches(db, "samples", [{"value": None}], schema=schema, batch_size=1)
    with pytest.raises(ValueError, match="NaN"):
        write_batches(db, "samples", [{"value": 1.0}, {"value": float("nan")}], schema=schema, batch_size=1)
    with closing(db.connect()) as connection:
        assert [row[0] for row in connection.execute("SELECT value FROM samples")] == [None]


@pytest.mark.parametrize("kind,initial", [("INTEGER", 7), ("TEXT", "seven")])
def test_null_upsert_key_rolls_back_earlier_batches(db, kind, initial):
    options = {"schema": {"id": kind, "value": "INTEGER"}, "batch_size": 1, "primary_key": ["id"]}
    write_batches(db, "samples", [{"id": initial, "value": 1}], **options)
    with pytest.raises(ValueError, match="primary key"):
        write_batches(db, "samples", [{"id": initial, "value": 2}, {"id": None, "value": 3}], mode="upsert", **options)
    with closing(db.connect()) as connection:
        assert [tuple(r) for r in connection.execute("SELECT id, value FROM samples")] == [(initial, 1)]


@pytest.mark.parametrize("existing,requested", [([], ["id"]), (["id"], []), (["id", "site"], ["site", "id"])])
def test_append_rejects_different_primary_key(db, existing, requested):
    schema = {"site": "TEXT", "id": "INTEGER"}
    write_batches(db, "samples", [{"id": 1, "site": "a"}], schema=schema, batch_size=1, primary_key=existing)
    with pytest.raises(ValueError, match="primary key"):
        write_batches(db, "samples", [{"id": 2, "site": "b"}], schema=schema, batch_size=1, primary_key=requested)
    with closing(db.connect()) as connection:
        assert connection.execute("SELECT count(*) FROM samples").fetchone()[0] == 1


def test_composite_key_uses_declared_order_and_rejects_partial_null(db):
    options = {"schema": {"site": "TEXT", "id": "INTEGER", "v": "INTEGER"}, "primary_key": ["id", "site"], "batch_size": 1}
    write_batches(db, "samples", [{"id": 1, "site": "a", "v": 1}], **options)
    write_batches(db, "samples", [{"id": 1, "site": "a", "v": 2}], mode="upsert", **options)
    with pytest.raises(ValueError, match="primary key"):
        write_batches(db, "samples", [{"id": 2, "site": None, "v": 3}], **options)
    with closing(db.connect()) as connection:
        assert [tuple(r) for r in connection.execute("SELECT * FROM samples")] == [("a", 1, 2)]
