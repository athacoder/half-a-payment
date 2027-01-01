from halfpay.real import bad_share, polls_of, same_order


def test_a_cut_between_the_tables_of_one_payment_is_bad():
    lines = """all,0,1000,0,-,0
all,0,1000,990,wallets,7
all,0,1000,990,merchants,7
all,0,1000,991,payments,7
all,1,2000,0,-,0
all,1,2000,1990,wallets,8
all,2,2500,0,-,0
all,2,2500,2490,merchants,8
all,2,2500,2491,payments,8
all,3,4000,0,-,0""".splitlines()
    tasks, sent = polls_of(lines)
    assert sent[8] == {"wallets": 1990, "merchants": 2490, "payments": 2491}
    # Asked for between 1000 and 2000, the save falls after poll 1, which saw only the wallet.
    assert bad_share([tasks["all"]], 1001, 1999) == 1
    assert bad_share([tasks["all"]], 2001, 3999) == bad_share([tasks["all"]], 2001, 2499)
    assert bad_share([tasks["all"]], 2001, 2499) == 0
    # Cut at once, the state after poll 1 is bad and the one after poll 0 is not.
    assert bad_share([tasks["all"]], 2001, 2499, wait=False) == 1
    assert bad_share([tasks["all"]], 1001, 1999, wait=False) == 0


def test_tasks_that_poll_at_different_moments_disagree():
    fast = [(t, {"wallets": t}) for t in range(0, 1000, 10)]
    slow = [(t, {"payments": t}) for t in range(0, 1000, 10)]
    late = [(t + 5, {"payments": t}) for t in range(0, 1000, 10)]
    assert bad_share([fast, slow], 100, 900) == 0
    assert 0.4 < bad_share([fast, late], 100, 900) < 0.6


def test_order_is_compared_across_tables():
    def rows(*pairs):
        return [f"all,0,1,1,{table},{tx}" for table, tx in pairs]

    good = rows(("wallets", 1), ("merchants", 1), ("payments", 1), ("payments", 2), ("wallets", 2))
    assert not same_order(good)
    assert same_order([*good, *rows(("merchants", 2))])
    swapped = rows(("wallets", 1), ("wallets", 2), ("merchants", 2), ("merchants", 1))
    assert not same_order([*swapped, *rows(("payments", 1), ("payments", 2))])
