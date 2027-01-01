\set w random(0, 199)
\set m random(0, 19)
\set amount random(100, 50000)
BEGIN;
UPDATE wallets SET balance = balance - :amount WHERE key = :w;
UPDATE merchants SET balance = balance + :amount WHERE key = :m;
INSERT INTO payments (wallet, merchant, amount) VALUES (:w, :m, :amount);
COMMIT;
