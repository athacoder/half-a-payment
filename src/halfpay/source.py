"""A made-up source database: its change log, and which moments a table's state belongs to."""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Any

TABLES = ("wallets", "merchants", "payments")
OPENING = 1_000_000  # paise in every wallet at the start; merchants start with nothing


@dataclass(frozen=True)
class Change:
    table: str
    key: int
    row: dict[str, Any]


@dataclass
class Source:
    """Moment p is the database after its first p transactions; moment 0 is the start."""

    wallets: int
    merchants: int
    times: list[float]
    changes: list[list[Change]]
    amounts: list[int]

    def __post_init__(self) -> None:
        # For each table, the transactions that touched it, counted from 1.
        self.touched: dict[str, list[int]] = {t: [] for t in TABLES}
        for p, some in enumerate(self.changes, start=1):
            for c in some:
                self.touched[c.table].append(p)

    def moments(self, table: str, applied: int) -> tuple[int, int]:
        """First and last moment at which `table` looked as it does after `applied` changes."""
        hits = self.touched[table]
        first = hits[applied - 1] if applied else 0
        last = hits[applied] - 1 if applied < len(hits) else len(self.changes)
        return first, last

    def matching(self, applied: dict[str, int]) -> int | None:
        """The newest moment that fits every table, or None if the database was never like this."""
        spans = [self.moments(t, k) for t, k in applied.items()]
        first, last = max(a for a, _ in spans), min(b for _, b in spans)
        return last if first <= last else None


def generate(
    rate: float, seconds: float, seed: int, wallets: int = 200, merchants: int = 20
) -> Source:
    """`rate` transactions a second. Three in ten only mark an earlier payment as settled."""
    rng = random.Random(seed)
    cash = dict.fromkeys(range(wallets), OPENING)
    till = dict.fromkeys(range(merchants), 0)
    times: list[float] = []
    changes: list[list[Change]] = []
    amounts: list[int] = []
    open_payments: list[Change] = []
    now, number = rng.expovariate(rate), 0
    while now < seconds:
        if open_payments and rng.random() < 0.3:
            old = open_payments.pop(rng.randrange(len(open_payments)))
            changes.append([Change("payments", old.key, {**old.row, "status": "settled"})])
            amounts.append(0)
        else:
            w, m, amount = (
                rng.randrange(wallets),
                rng.randrange(merchants),
                rng.randint(100, 50_000),
            )
            cash[w] -= amount
            till[m] += amount
            paid = {"wallet": w, "merchant": m, "amount": amount, "status": "open"}
            changes.append(
                [
                    Change("wallets", w, {"balance": cash[w]}),
                    Change("merchants", m, {"balance": till[m]}),
                    Change("payments", number, paid),
                ]
            )
            open_payments.append(changes[-1][2])
            amounts.append(amount)
            number += 1
        times.append(now)
        now += rng.expovariate(rate)
    return Source(wallets, merchants, times, changes, amounts)
