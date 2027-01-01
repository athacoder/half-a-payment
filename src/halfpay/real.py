"""Bad cuts in a real pipeline, from the files that pipeline/Cuts.java prints."""

from __future__ import annotations

import json
import random
import sys
from bisect import bisect_left
from collections import defaultdict
from pathlib import Path
from statistics import fmean, median

from halfpay.source import TABLES

Poll = tuple[int, dict[str, int]]  # when it returned, and the last transaction per table so far


def polls_of(lines: list[str]) -> tuple[dict[str, list[Poll]], dict[int, dict[str, int]]]:
    """Each task's polls, and when each transaction's rows were sent to Kafka."""
    tasks: dict[str, list[Poll]] = defaultdict(list)
    sent: dict[int, dict[str, int]] = defaultdict(dict)
    for line in lines:
        task, _, now, when, table, tx = line.strip().split(",")
        if table == "-":
            tasks[task].append((int(now), dict(tasks[task][-1][1]) if tasks[task] else {}))
            continue
        tasks[task][-1][1][table] = int(tx)
        if task == "all":
            sent[int(tx)][table] = int(when)
    return tasks, sent


def same_order(lines: list[str]) -> bool:
    """Whether every table's topic holds the same transactions in the same order. If so, a reader
    can stop all tables at one position."""
    seen: dict[str, list[str]] = {t: [] for t in TABLES}
    for line in lines:
        task, _, _, _, table, tx = line.strip().split(",")
        if task == "all" and table != "-":
            seen[table].append(tx)
    first, *rest = seen.values()
    return bool(first) and all(other == first for other in rest)


def bad_share(
    tasks: list[list[Poll]], start: int, end: int, wait: bool = True, tries: int = 20_000
) -> float:
    """A save is asked for at a random moment. With `wait`, each task cuts when its running poll
    returns, new rows included; without, it cuts at once, with what it already has.
    Every transaction here touches every table, so a good cut has one last transaction."""
    rng = random.Random(0)
    bad = 0
    for _ in range(tries):
        at = rng.uniform(start, end)
        cut: dict[str, int] = {}
        for polls in tasks:
            n = bisect_left(polls, at, key=lambda p: p[0]) - (not wait)
            cut |= polls[min(max(n, 0), len(polls) - 1)][1]
        bad += len(set(cut.values())) > 1
    return bad / tries


def analyse(lines: list[str]) -> dict[str, float]:
    tasks, sent = polls_of(lines)
    whole = [s for s in sent.values() if len(s) == len(TABLES)]
    if not whole:
        raise ValueError("no whole transaction was read")
    spread = [max(s.values()) - min(s.values()) for s in whole]
    # Leave out the first and last second, when tasks join and leave.
    start = min(min(s.values()) for s in whole) + 1000
    end = max(max(s.values()) for s in whole) - 1000
    return {
        "transactions": len(sent),
        "missing a table": len(sent) - len(whole),
        "same order": same_order(lines),
        "rate": round(1000 * len(sent) / (end - start + 2000), 1),
        "spread ms, average": fmean(spread),
        "spread ms, middle": median(spread),
        "spread ms, highest": max(spread),
    } | {
        f"bad, {name}, {when}": bad_share(some, start, end, wait)
        for name, some in (
            ("one task", [tasks["all"]]),
            ("three tasks", [tasks[t] for t in TABLES]),
        )
        for when, wait in (("next poll", True), ("at once", False))
    }


def main() -> None:
    out = {Path(f).stem: analyse(Path(f).read_text().splitlines()) for f in sys.argv[1:]}
    Path("results/real.json").write_text(json.dumps(out, indent=1), encoding="utf-8")
    for name, got in out.items():
        print(name, {k: round(v, 4) for k, v in got.items()})


if __name__ == "__main__":
    main()
