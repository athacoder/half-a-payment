"""Every setting, five made-up databases each. Writes results/sweep.json."""

import json
import sys
from concurrent.futures import ProcessPoolExecutor
from itertools import product
from pathlib import Path
from statistics import fmean

from halfpay.copy import Setup, measure
from halfpay.source import generate

RATES = (0.01, 0.1, 1.0, 10.0)
EVERY = (10.0, 60.0, 300.0)
LAGS = (0.0, 0.05, 0.5, 5.0)
WRITERS = ("separate", "together", "marked")
READERS = ("newest", "same time", "shared position")
SEEDS = range(5)


def one(job: tuple[float, float, int]) -> list[dict]:
    rate, every, seed = job
    seconds = every * 60
    source = generate(rate, seconds, seed)
    out = []
    for lag, writer, reader in product(LAGS, WRITERS, READERS):
        got = measure(source, Setup(writer, every, lag), reader, seconds, 2000, seed + 100)
        out.append(dict(rate=rate, every=every, lag=lag, writer=writer, reader=reader, **vars(got)))
    return out


def main() -> None:
    jobs = sorted(product(RATES, EVERY, SEEDS), key=lambda j: -j[0] * j[1])
    with ProcessPoolExecutor(6) as pool:
        rows = [r for some in pool.map(one, jobs) for r in some]
    keys = ("rate", "every", "lag", "writer", "reader")
    groups: dict[tuple, list[dict]] = {}
    for r in rows:
        groups.setdefault(tuple(r[k] for k in keys), []).append(r)
    out = []
    for key, some in sorted(groups.items()):
        bad = [r["bad"] for r in some]
        out.append(
            dict(zip(keys, key, strict=True))
            | {"bad": fmean(bad), "lowest": min(bad), "highest": max(bad)}
            | {k: fmean(r[k] for r in some) for k in ("gap", "behind")}
        )
    Path("results").mkdir(exist_ok=True)
    Path("results/sweep.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    print(len(out), "settings", file=sys.stderr)
