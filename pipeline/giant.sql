-- One pay day: 4,000 payments in a single transaction.
BEGIN;
UPDATE wallets SET balance = balance - 1000;
UPDATE merchants SET balance = balance + 10000;
INSERT INTO payments (wallet, merchant, amount) SELECT i % 200, i % 20, 50 FROM generate_series(1, 4000) i;
COMMIT;
