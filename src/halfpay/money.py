"""How far the real copies are out of step, in paise: python -m halfpay.money data/lake/c*"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from statistics import fmean

import pyarrow.parquet as pq

from halfpay.saved import Snap, load


def amounts(folder: Path) -> dict[int, int]:
    """The amount of each payment, by its transaction."""
    out = {}
    for file in (folder / "bank/payments/data").glob("*.parquet"):
        for r in pq.ParquetFile(file).read(columns=["source", "after"]).to_pylist():
            out[r["source"]["txId"]] = r["after"]["amount"]
    return out


def gaps(tables: dict[str, list[Snap]], paid: dict[int, int]) -> list[int]:
    """After each save: money that has left a wallet and reached no merchant, or the reverse."""
    every = sorted((s for snaps in tables.values() for s in snaps), key=lambda s: s.at)
    seen: dict[str, set[int]] = {name: set() for name in tables}
    out = []
    for commit in dict.fromkeys(s.commit for s in every):
        for name, snaps in tables.items():
            for s in snaps:
                if s.commit == commit:
                    seen[name] = {r.tx for r in s.rows}
        left, came = seen["wallets"], seen["merchants"]
        out.append(abs(sum(paid[x] for x in left - came) - sum(paid[x] for x in came - left)))
    return out


def main() -> None:
    out = {}
    for folder in map(Path, sys.argv[1:]):
        got = gaps(load(folder), amounts(folder))
        out[folder.name] = {
            "saves": len(got),
            "out of step": sum(x > 0 for x in got),
            "average": round(fmean(got)),
            "largest": max(got),
        }
        print(folder.name, out[folder.name])
    Path("results/money.json").write_text(json.dumps(out, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
