from collections import Counter

from halfpay.money import gaps
from halfpay.page import saves
from halfpay.saved import Row, Snap, analyse


def rows(table: int, *txs: int) -> tuple[Row, ...]:
    # Transaction n writes at positions 10n+1, 10n+2 and 10n+3, one per table.
    return tuple(Row(tx, 10 * tx + table, 10 * (tx - 1)) for tx in txs)


def test_only_the_whole_transaction_reader_survives_both_kinds_of_cut():
    tables = {
        "wallets": [Snap(1, "a", rows(1, 1, 2)), Snap(4, "b", rows(1, 1, 2, 3, 4))],
        "merchants": [Snap(2, "a", rows(2, 1, 2)), Snap(5, "b", rows(2, 1, 2, 3))],
        "payments": [Snap(3, "a", rows(3, 1, 2)), Snap(6, "b", rows(3, 1, 2, 3))],
    }
    last = {t: Snap(9, "c", rows(n, 1, 2, 3, 4)) for n, t in enumerate(tables, 1)}
    got = analyse({t: [*snaps, last[t]] for t, snaps in tables.items()})
    assert got["saves"] == 3 and got["ms between first and last table"] == 4 / 3
    assert got["bad, newest"] == 1 / 3
    # After save "a" the wallets row of payment 2 sits before the other two, which get left out.
    assert got["bad, row position"] == 1
    assert got["bad, whole transactions"] == 0


def test_a_table_left_out_of_a_save_keeps_its_older_rows():
    tables = {
        "wallets": [Snap(1, "a", rows(1, 1)), Snap(4, "b", rows(1, 1, 2))],
        "merchants": [Snap(2, "a", rows(2, 1)), Snap(5, "b", rows(2, 1, 2))],
        "payments": [Snap(3, "a", rows(3, 1)), Snap(9, "c", rows(3, 1, 2))],
    }
    assert analyse(tables)["bad, newest"] == 1 / 3


def test_half_of_a_large_transaction_and_a_repeated_row_are_both_seen():
    big = tuple(Row(7, 100 + n, 90) for n in range(4))
    after = (Row(8, 200, 190),)
    half = {
        "payments": [Snap(1, "a", big[:2]), Snap(3, "b", big + after)],
        "wallets": [Snap(2, "a", ()), Snap(4, "b", after)],
    }
    got = analyse(half)
    assert got["bad, newest"] == 0.5 and got["bad, whole transactions"] == 0
    # Judged against the queue, a run that ends too early is still caught.
    cut = {t: snaps[:1] for t, snaps in half.items()}
    sent = {"payments": Counter({7: 4}), "wallets": Counter()}
    assert analyse(cut)["bad, newest"] == 0
    assert analyse(cut, sent)["bad, newest"] == 1 and analyse(cut, sent)["rows never saved"] == 2
    twice = {"payments": [Snap(1, "a", big + big[:1] + after)], "wallets": [Snap(2, "a", after)]}
    got = analyse(twice)
    assert got["rows saved twice"] == 1 and got["bad, newest"] == 1
    assert got["bad, whole transactions"] == 0


def test_the_page_draws_what_each_reader_sees():
    tables = {
        "wallets": [Snap(1, "a", rows(1, 1, 2, 3))],
        "merchants": [Snap(2, "a", rows(2, 1, 2, 3))],
        "payments": [Snap(3, "a", rows(3, 1, 2))],
    }
    (save,) = saves(tables)
    assert save["newest"] == [1, 2, 3]
    assert save["stored"] == {"wallets": [1, 2, 3], "merchants": [1, 2, 3], "payments": [1, 2]}
    assert save["read"]["newest"] == save["stored"]
    assert {tuple(v) for v in save["read"]["whole transactions"].values()} == {(1,)}


def test_money_out_of_step_counts_only_what_one_table_lacks():
    tables = {
        "wallets": [Snap(1, "a", rows(1, 1, 2)), Snap(4, "b", rows(1, 1, 2))],
        "merchants": [Snap(2, "a", rows(2, 1)), Snap(5, "b", rows(2, 1, 2))],
        "payments": [Snap(3, "a", rows(3, 1)), Snap(6, "b", rows(3, 1, 1))],  # one row twice
    }
    assert gaps(tables, {1: 100, 2: 30}) == [30, 0]
