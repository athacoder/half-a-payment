"""Three ways to copy the tables and three ways to read the copy, in simulated time."""

from __future__ import annotations

import random
from bisect import bisect_right
from dataclasses import dataclass
from itertools import accumulate
from typing import Literal

from halfpay.source import TABLES, Source

Writer = Literal["separate", "together", "marked"]
Reader = Literal["newest", "same time", "shared position"]
AGO = 60.0  # seconds that the "same time" reader looks back


@dataclass(frozen=True)
class Save:
    at: float  # when readers can see it
    applied: int  # changes of this table in it
    complete: int  # every transaction up to this one is in it, as far as this table goes


@dataclass(frozen=True)
class Setup:
    writer: Writer
    every: float  # seconds between saves
    lag: float = 0.05  # average seconds a table's queue is behind
    save: float = 1.0  # seconds one table takes to save


@dataclass(frozen=True)
class Read:
    at: float
    applied: dict[str, int]


def saves(source: Source, how: Setup, seconds: float, seed: int) -> dict[str, list[Save]]:
    rng = random.Random(seed)
    out: dict[str, list[Save]] = {t: [Save(0.0, 0, 0)] for t in TABLES}
    shift = {t: rng.uniform(0, how.every) if how.writer == "separate" else 0.0 for t in TABLES}
    lag = lambda: rng.expovariate(1 / how.lag) if how.lag else 0.0  # noqa: E731
    turn = 1
    while turn * how.every < seconds:
        behind = {t: lag() for t in TABLES}
        if how.writer == "marked":
            behind = dict.fromkeys(TABLES, max(behind.values()))
        done = turn * how.every
        for t in rng.sample(TABLES, len(TABLES)):
            cut = turn * how.every + shift[t]
            done = (cut if how.writer == "separate" else done) + how.save
            upto = bisect_right(source.times, cut - behind[t])
            upto = max(upto, out[t][-1].complete)  # a queue never runs backwards
            out[t].append(Save(done, bisect_right(source.touched[t], upto), upto))
        turn += 1
    return out


def read(source: Source, kept: dict[str, list[Save]], how: Reader, at: float) -> Read:
    """What a reader sees at clock time `at`."""

    def newest(t: str, when: float) -> Save:
        return kept[t][bisect_right(kept[t], when, key=lambda s: s.at) - 1]

    if how == "newest":
        return Read(at, {t: newest(t, at).applied for t in TABLES})
    if how == "same time":
        # Time travel to a moment in the past, the same for every table.
        when = max(0.0, at - AGO)
        return Read(at, {t: newest(t, when).applied for t in TABLES})
    # Needs rows that carry their position, so newer ones can be left out.
    shared = min(newest(t, at).complete for t in TABLES)
    return Read(at, {t: bisect_right(source.touched[t], shared) for t in TABLES})


@dataclass(frozen=True)
class Outcome:
    bad: float  # share of reads that match no moment
    gap: float  # average money missing or invented across all reads, in paise
    behind: float  # average seconds between the read and the newest change every table has


def measure(
    source: Source, how: Setup, reader: Reader, seconds: float, reads: int, seed: int
) -> Outcome:
    kept = saves(source, how, seconds, seed)
    paid = [0, *accumulate(source.amounts)]
    rng = random.Random(seed + 1)
    first, last = 2 * how.every + 3 * how.save, seconds - how.every
    bad = gap = behind = 0.0
    for _ in range(reads):
        got = read(source, kept, reader, rng.uniform(first, last))
        bad += source.matching(got.applied) is None
        left = paid[source.moments("wallets", got.applied["wallets"])[0]]
        came = paid[source.moments("merchants", got.applied["merchants"])[0]]
        gap += abs(left - came)
        oldest = min(source.moments(t, k)[1] for t, k in got.applied.items())
        # Fresh until the first change it lacks.
        lacks = source.times[oldest] if oldest < len(source.times) else got.at
        behind += max(0.0, got.at - lacks)
    return Outcome(bad / reads, gap / reads, behind / reads)
