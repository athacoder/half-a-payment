"""What the real Iceberg connector saved: which saves split a payment, and which reader copes."""

from __future__ import annotations

import json
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.table import StaticTable

from halfpay.source import TABLES

COMMIT = "kafka.connect.commit-id"


@dataclass(frozen=True)
class Row:
    tx: int
    lsn: int
    before: int  # log position of the last commit before this row's transaction


@dataclass(frozen=True)
class Snap:
    at: int  # ms
    commit: str
    rows: tuple[Row, ...]


class Moved(PyArrowFileIO):
    """Finds files written as file:/tmp/warehouse inside the container in a local copy."""

    def _here(self, location: str) -> str:
        return self.properties["here"] + location.split("/tmp/warehouse", 1)[-1]

    def new_input(self, location: str):
        return super().new_input(self._here(location))


def load(folder: Path) -> dict[str, list[Snap]]:
    out = {}
    io = {"py-io-impl": "halfpay.saved.Moved", "here": folder.resolve().as_posix()}
    fields = ("source.txId", "source.lsn", "source.sequence")
    for name in TABLES:
        files = (folder / "bank" / name / "metadata").glob("v*.metadata.json")
        meta = max(files, key=lambda p: int(p.name[1:].split(".")[0]))
        table = StaticTable.from_metadata(f"/tmp/warehouse/bank/{name}/metadata/{meta.name}", io)
        snaps = []
        for snap in table.metadata.snapshots:
            scan = table.scan(snapshot_id=snap.snapshot_id, selected_fields=fields)
            rows = tuple(
                Row(s["txId"], s["lsn"], int(json.loads(s["sequence"])[0] or 0))
                for s in scan.to_arrow()["source"].to_pylist()
            )
            snaps.append(Snap(snap.timestamp_ms, snap.summary[COMMIT], rows))
        out[name] = sorted(snaps, key=lambda s: s.at)
    return out


View = dict[str, tuple[Row, ...]]
Seen = dict[str, Counter[int]]  # rows per transaction that a reader gets from each table


def newest(view: View) -> Seen:
    return {t: Counter(r.tx for r in rows) for t, rows in view.items()}


def by_row_position(view: View) -> Seen:
    """Stop at the newest row position that every table has reached."""
    stop = min(max((r.lsn for r in rows), default=0) for rows in view.values())
    return {t: Counter(r.tx for r in rows if r.lsn <= stop) for t, rows in view.items()}


def by_transaction(view: View) -> Seen:
    """Stop before the newest transaction that every table has reached: it may not be whole.

    After a crash Debezium sends some rows again, so a log position counts once."""
    stop = min(max((r.before for r in rows), default=0) for rows in view.values())
    return {t: Counter(r.tx for r in set(rows) if r.before < stop) for t, rows in view.items()}


READERS = {"newest": newest, "row position": by_row_position, "whole transactions": by_transaction}


def queued(file: Path) -> Seen:
    """Rows per transaction in each Kafka topic, as the stand-in reader saw them.

    Crash runs hold rows sent twice. There every payment has one row per table, so count one."""
    out: Seen = {t: Counter() for t in TABLES}
    for line in file.read_text().splitlines():
        task, _, _, _, table, tx = line.strip().split(",")
        if task == "all" and table != "-":
            out[table][int(tx)] += 1
    if file.stem.startswith("kill"):
        return {t: Counter(dict.fromkeys(seen, 1)) for t, seen in out.items()}
    return out


def analyse(tables: dict[str, list[Snap]], sent: Seen | None = None) -> dict[str, float]:
    """A view is bad if it holds a transaction without all of its rows, or with one of them twice.

    How many rows each should have comes from the queue (`sent`), or, for the few payments made
    before anything listened to it, from the last save."""
    every = sorted((s for snaps in tables.values() for s in snaps), key=lambda s: s.at)
    commits = list(dict.fromkeys(s.commit for s in every))
    by_commit = {t: {s.commit: s.rows for s in snaps} for t, snaps in tables.items()}
    bad = dict.fromkeys(READERS, 0)
    view: View = dict.fromkeys(tables, ())
    end = {t: snaps[-1].rows for t, snaps in tables.items()}
    whole = {t: Counter(r.tx for r in set(rows)) for t, rows in end.items()}
    if sent:
        heard = set().union(*sent.values())
        whole = {
            t: Counter({tx: n for tx, n in rows.items() if tx not in heard}) + sent[t]
            for t, rows in whole.items()
        }
    for c in commits:
        view |= {t: saved[c] for t, saved in by_commit.items() if c in saved}
        for name, reader in READERS.items():
            seen = reader(view)
            some = set().union(*seen.values())
            bad[name] += any(seen[t][tx] != whole[t][tx] for t in tables for tx in some)
    times = [[s.at for s in every if s.commit == c] for c in commits]
    between = [max(x) - min(x) for x in times if len(x) == len(TABLES)]
    return {
        "saves": len(commits),
        **{f"bad, {name}": n / len(commits) for name, n in bad.items()},
        "ms between first and last table": sum(between) / len(between) if between else 0.0,
        "payments": len(set().union(*whole.values())),
        "rows never saved": sum((whole[t] - Counter(r.tx for r in end[t])).total() for t in tables),
        "rows saved twice": sum(len(rows) - len(set(rows)) for rows in end.values()),
    }


def main() -> None:
    path = Path("results/saved.json")
    out = json.loads(path.read_text()) if path.exists() else {}
    for f in sys.argv[1:]:
        out[Path(f).name] = analyse(load(Path(f)), queued(Path("data", Path(f).name + ".csv")))
        print(Path(f).name, {k: round(v, 3) for k, v in out[Path(f).name].items()})
    path.write_text(json.dumps(out, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
