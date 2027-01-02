"""Throwaway SQLite sink experiment. Run with python prototypes/chunked_sqlite.py."""

import sqlite3
from collections.abc import Sequence
from contextlib import closing
from itertools import islice
from math import isnan
from pathlib import Path
from tempfile import TemporaryDirectory

from ccflow_db.base import SQLiteConfig, _create_table_sql, _insert_sql, _quote_identifier, _sqlite_value

TYPES = {"INTEGER": int, "REAL": float, "TEXT": str, "BLOB": bytes}


def typed_row(row, schema, primary_key):
    if row.keys() != schema.keys():
        raise ValueError("Row columns do not match the declared schema")
    values = []
    for column, kind in schema.items():
        value = _sqlite_value(row[column])
        if value is None and column in primary_key:
            raise ValueError(f"NULL primary key: {column}")
        if value is not None and not isinstance(value, TYPES[kind]):
            raise ValueError(f"{column} requires {kind}")
        if isinstance(value, float) and isnan(value):
            raise ValueError(f"SQLite would store NaN as NULL in {column}")
        values.append(value)
    return tuple(values)


def write_batches(config, table, rows, *, schema, batch_size, mode="append", primary_key: Sequence[str] = ()):
    """Require a fixed schema across all batches. Commit the whole stream or roll it back."""
    if batch_size < 1 or mode not in {"append", "replace", "upsert"}:
        raise ValueError("Expected a positive batch size and append, replace or upsert")
    if not schema or any(kind not in TYPES for kind in schema.values()):
        raise ValueError("Expected INTEGER, REAL, TEXT or BLOB columns")
    stream = iter(rows)
    batch = list(islice(stream, batch_size))
    if not batch:
        return 0
    columns = list(schema)
    primary_key = list(primary_key)
    sql = _insert_sql(table, columns, mode, primary_key)
    count = 0
    with closing(config.connect()) as connection, connection:
        # Start before DDL so a failed replacement restores the original table too.
        connection.execute("BEGIN")
        if mode == "replace":
            connection.execute(f"DROP TABLE IF EXISTS {_quote_identifier(table)}")
        connection.execute(_create_table_sql(table, columns, schema, primary_key))
        info = connection.execute(f"PRAGMA table_info({_quote_identifier(table)})").fetchall()
        if {r["name"]: r["type"] for r in info} != schema:
            raise ValueError("Existing table does not match the declared schema")
        actual_key = [r["name"] for r in sorted(info, key=lambda r: r["pk"]) if r["pk"]]
        if actual_key != primary_key:
            raise ValueError("Existing table does not match the declared primary key")
        while batch:
            connection.executemany(sql, (typed_row(row, schema, primary_key) for row in batch))
            count += len(batch)
            batch = list(islice(stream, batch_size))
    return count


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        db = SQLiteConfig(path=Path(directory) / "sink.db")
        schema = {"id": "INTEGER", "value": "INTEGER"}
        rows = ({"id": i, "value": i} for i in range(1001))
        count = write_batches(db, "samples", rows, schema=schema, batch_size=100, primary_key=["id"])
        assert count == 1001
        write_batches(db, "samples", [{"id": 2, "value": -1}], schema=schema, mode="upsert", primary_key=["id"], batch_size=1)
        try:
            write_batches(db, "samples", ({"id": i} for i in [1, 2, 1]), schema={"id": "INTEGER"}, mode="replace", primary_key=["id"], batch_size=2)
        except sqlite3.IntegrityError:
            pass
        else:
            raise AssertionError("Expected a duplicate key in the second batch")
        with closing(db.connect()) as connection:
            assert tuple(connection.execute("SELECT count(*), min(value) FROM samples").fetchone()) == (1001, -1)
        values = ({"id": i, "value": value} for i, value in enumerate([None, 9, 10]))
        write_batches(db, "samples", values, schema=schema, mode="replace", batch_size=1, primary_key=["id"])
        with closing(db.connect()) as connection:
            assert tuple(connection.execute("SELECT count(*), max(value) FROM samples").fetchone()) == (3, 10)
        try:
            write_batches(db, "samples", [{"id": 3, "value": 1}, {"id": 4, "value": "007"}], schema=schema, primary_key=["id"], batch_size=1)
        except ValueError:
            pass
        else:
            raise AssertionError("Expected a type mismatch instead of silent coercion")
        with closing(db.connect()) as connection:
            assert connection.execute("SELECT count(*) FROM samples").fetchone()[0] == 3
        print("SQLite: inserts, upsert, replace, integer affinity and late-batch rollbacks verified")
