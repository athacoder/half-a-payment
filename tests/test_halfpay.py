import math
from bisect import bisect_right

import pytest

from halfpay.copy import Setup, measure, read, saves
from halfpay.lake import Lake, digest, moments_by_digest, opening
from halfpay.source import OPENING, TABLES, generate


def test_money_is_never_made_or_lost_in_the_source():
    source = generate(rate=5, seconds=100, seed=1)
    now = opening(source)
    for some in source.changes:
        for c in some:
            now[c.table][c.key] = c.row
        held = sum(r["balance"] for t in ("wallets", "merchants") for r in now[t].values())
        assert held == OPENING * source.wallets


def test_every_real_moment_matches_and_a_half_applied_payment_does_not():
    source = generate(rate=5, seconds=60, seed=2)
    for p in range(len(source.changes) + 1):
        whole = {t: bisect_right(source.touched[t], p) for t in TABLES}
        assert source.matching(whole) == p
        if p < len(source.changes) and len(source.changes[p]) == 3:
            assert source.matching({**whole, "wallets": whole["wallets"] + 1}) is None


@pytest.mark.parametrize("writer", ["separate", "together", "marked"])
def test_the_model_agrees_with_real_iceberg_tables(tmp_path, writer):
    """The verdict from rows alone must equal the verdict from the model, read by read."""
    source = generate(rate=0.4, seconds=120, seed=3, wallets=15, merchants=4)
    kept = saves(source, Setup(writer, every=10, lag=2.0), 120, seed=4)
    lake = Lake(tmp_path / "lake")
    ids = lake.fill(source, kept)
    known = moments_by_digest(source)
    seen = {(t, n): digest(lake.rows(t, i)) for t in TABLES for n, i in enumerate(ids[t])}
    verdicts = []
    for tick in range(1, 480):
        at = tick / 4
        which = {t: bisect_right(kept[t], at, key=lambda s: s.at) - 1 for t in TABLES}
        fits = set.intersection(*(set(known[t][seen[t, which[t]]]) for t in TABLES))
        got = source.matching(read(source, kept, "newest", at).applied)
        assert (max(fits) if fits else None) == got
        verdicts.append(got is None)
    assert any(verdicts) and not all(verdicts)


def test_the_fixes_are_never_wrong():
    source = generate(rate=10, seconds=3000, seed=5)
    for writer in ("separate", "together", "marked"):
        assert measure(source, Setup(writer, 60), "shared position", 3000, 2000, 6).bad == 0
    assert measure(source, Setup("marked", 60), "newest", 3000, 2000, 6).bad > 0


def test_saving_one_table_after_another_is_wrong_for_as_long_as_it_takes():
    """No lag, many payments: only the time between the first and last save is bad."""
    source = generate(rate=10, seconds=20_000, seed=7)
    got = measure(source, Setup("together", 100, lag=0, save=2), "newest", 20_000, 20_000, 8)
    assert math.isclose(got.bad, 2 * 2 / 100, abs_tol=0.006)


def test_the_marked_writer_cuts_every_table_at_the_same_payment():
    source = generate(rate=10, seconds=3000, seed=11)
    bad = {
        w: measure(source, Setup(w, 60, lag=5, save=0), "newest", 3000, 2000, 12).bad
        for w in ("together", "marked")
    }
    assert bad["marked"] == 0 and bad["together"] > 0.9


def test_time_travel_to_one_moment_is_as_wrong_as_reading_the_newest():
    source = generate(rate=10, seconds=20_000, seed=9)
    how = Setup("together", 100)
    a = measure(source, how, "newest", 20_000, 20_000, 10).bad
    b = measure(source, how, "same time", 20_000, 20_000, 10).bad
    assert a > 0.2 and abs(a - b) < 0.03
