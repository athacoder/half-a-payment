"""The same copies as real Iceberg tables, and a check that only looks at their rows."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from halfpay.copy import Save
from halfpay.source import OPENING, TABLES, Source

Rows = dict[int, dict[str, Any]]
SCHEMAS = {
    "wallets": pa.schema([("key", pa.int64()), ("balance", pa.int64())]),
    "merchants": pa.schema([("key", pa.int64()), ("balance", pa.int64())]),
    "payments": pa.schema(
        [
            ("key", pa.int64()),
            ("wallet", pa.int64()),
            ("merchant", pa.int64()),
            ("amount", pa.int64()),
            ("status", pa.string()),
        ]
    ),
}


def opening(source: Source) -> dict[str, Rows]:
    return {
        "wallets": {w: {"balance": OPENING} for w in range(source.wallets)},
        "merchants": {m: {"balance": 0} for m in range(source.merchants)},
        "payments": {},
    }


def digest(rows: Rows) -> int:
    """The same for the same rows in any order, and cheap to update by one row."""
    return sum(_one(k, r) for k, r in rows.items()) % 2**128


def _one(key: int, row: dict[str, Any]) -> int:
    text = json.dumps([key, row], sort_keys=True)
    return int.from_bytes(hashlib.blake2b(text.encode(), digest_size=16).digest())


def moments_by_digest(source: Source) -> dict[str, dict[int, list[int]]]:
    """For each table, every moment at which it had each digest. Built from the source alone."""
    now = opening(source)
    sums = {t: digest(now[t]) for t in TABLES}
    out: dict[str, dict[int, list[int]]] = {t: {sums[t]: [0]} for t in TABLES}
    for p, some in enumerate(source.changes, start=1):
        for c in some:
            old = now[c.table].get(c.key)
            sums[c.table] += _one(c.key, c.row) - (_one(c.key, old) if old else 0)
            now[c.table][c.key] = c.row
        for t in TABLES:
            out[t].setdefault(sums[t] % 2**128, []).append(p)
    return out


class Lake:
    def __init__(self, folder: Path):
        folder.mkdir(parents=True)
        self.catalog = SqlCatalog(
            "lake",
            uri=f"sqlite:///{(folder / 'catalog.db').as_posix()}",
            warehouse=(folder / "tables").resolve().as_uri(),
            # The default file reader does not understand Windows drive letters.
            **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
        )
        self.catalog.create_namespace("bank")
        for t in TABLES:
            self.catalog.create_table(f"bank.{t}", schema=SCHEMAS[t])

    def fill(self, source: Source, kept: dict[str, list[Save]]) -> dict[str, list[int]]:
        """Write every save as a snapshot. Returns the snapshot ids, in the order of `kept`."""
        ids: dict[str, list[int]] = {}
        for t in TABLES:
            rows, done = opening(source)[t], 0
            queue = [c for some in source.changes for c in some if c.table == t]
            table = self.catalog.load_table(f"bank.{t}")
            ids[t] = []
            for s in kept[t]:
                for c in queue[done : s.applied]:
                    rows[c.key] = c.row
                done = s.applied
                data = [{"key": k, **r} for k, r in rows.items()]
                table.overwrite(
                    pa.Table.from_pylist(data, schema=SCHEMAS[t]),
                    snapshot_properties={"position": str(s.complete)},
                )
                snapshot = table.current_snapshot()
                assert snapshot
                ids[t].append(snapshot.snapshot_id)
        return ids

    def rows(self, table: str, snapshot: int) -> Rows:
        got = self.catalog.load_table(f"bank.{table}").scan(snapshot_id=snapshot).to_arrow()
        return {r.pop("key"): r for r in got.to_pylist()}
