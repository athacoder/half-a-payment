"""Writes site/data.js: a few real saves, payment by payment, and the measured shares."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from halfpay.saved import READERS, Snap, View, load

SHOWN = 7  # newest payments drawn per save


def saves(tables: dict[str, list[Snap]], most: int = 12) -> list[dict]:
    """Every save as the page draws it. Payments are numbered in the order they were committed."""
    every = sorted((s for snaps in tables.values() for s in snaps), key=lambda s: s.at)
    place: dict[int, tuple[int, int]] = {}
    for s in every:
        for r in s.rows:
            place[r.tx] = min(place.get(r.tx, (r.before, r.lsn)), (r.before, r.lsn))
    number = {tx: n for n, tx in enumerate(sorted(place, key=place.__getitem__), 1)}
    view: View = dict.fromkeys(tables, ())
    out = []
    for c in dict.fromkeys(s.commit for s in every):
        view |= {t: s.rows for t, snaps in tables.items() for s in snaps if s.commit == c}
        seen = {name: reader(view) for name, reader in READERS.items()}
        stored = {number[r.tx] for rows in view.values() for r in rows}
        newest = sorted(stored)[-SHOWN:]
        out.append(
            {
                "newest": newest,
                "stored": {t: [n for n in newest if n in {number[r.tx] for r in rows}]
                           for t, rows in view.items()},
                "read": {name: {t: [n for n in newest if n in {number[x] for x in txs}]
                                for t, txs in got.items()} for name, got in seen.items()},
            }
        )  # fmt: skip
    return out[:most]


def main() -> None:
    folder = Path(sys.argv[1])
    data = {
        "saves": saves(load(folder)),
        "saved": json.loads(Path("results/saved.json").read_text()),
        "stand_in": json.loads(Path("results/real.json").read_text()),
        "money": json.loads(Path("results/money.json").read_text()),
        "cost": json.loads(Path("results/cost.json").read_text()),
    }
    Path("site/data.js").write_text(f"const DATA = {json.dumps(data)};\n", encoding="utf-8")


if __name__ == "__main__":
    main()
