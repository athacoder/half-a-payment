"""What a reader pays to leave out newer rows: the last row per key, against a finished table."""

import json
import random
import tempfile
import time
from pathlib import Path
from statistics import median

import duckdb
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

SHARED = """SELECT count(*), sum(row.amount) FROM (
    SELECT max_by({'amount': amount}, position) AS row FROM changes
    WHERE position <= ? GROUP BY key)"""


def make(changes: int, seed: int = 0) -> tuple[pa.Table, pa.Table]:
    """A history where three in ten changes update an earlier payment, and its finished table."""
    rng = random.Random(seed)
    keys, amounts, last = [], [], {}
    for _ in range(changes):
        old = bool(last) and rng.random() < 0.3
        key = rng.randrange(len(last)) if old else len(last)
        amount = last[key] if old else rng.randint(100, 50_000)
        last[key] = amount
        keys.append(key)
        amounts.append(amount)
    history = pa.table({"key": keys, "amount": amounts, "position": range(1, changes + 1)})
    return history, pa.table({"key": list(last), "amount": list(last.values())})


def main() -> None:
    out = []
    for changes in (100_000, 1_000_000, 3_000_000):
        history, finished = make(changes)
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
            catalog = SqlCatalog(
                "cost",
                uri=f"sqlite:///{Path(folder, 'c.db').as_posix()}",
                warehouse=Path(folder, "t").resolve().as_uri(),
                **{"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
            )
            catalog.create_namespace("bank")
            for name, rows in (("history", history), ("finished", finished)):
                catalog.create_table(f"bank.{name}", schema=rows.schema).append(rows)
            times: dict[str, list[float]] = {"finished": [], "shared": []}
            answers = set()
            for _ in range(5):
                start = time.perf_counter()
                done = (
                    catalog.load_table("bank.finished").scan(selected_fields=("amount",)).to_arrow()
                )
                answers.add(duckdb.sql("SELECT count(*), sum(amount) FROM done").fetchall()[0])
                times["finished"].append(time.perf_counter() - start)
                start = time.perf_counter()
                changes_seen = catalog.load_table("bank.history").scan().to_arrow()
                db = duckdb.connect()
                db.register("changes", changes_seen)
                answers.add(db.execute(SHARED, [changes]).fetchone())
                times["shared"].append(time.perf_counter() - start)
                db.close()
                del done
            assert len(answers) == 1, answers
        out.append({"changes": changes} | {k: round(median(v), 4) for k, v in times.items()})
        print(out[-1], flush=True)
    Path("results/cost.json").write_text(json.dumps(out, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
