\set w random(0, 199)
\set m random(0, 19)
\set amount random(100, 50000)
\set kind random(1, 3)
\if :kind = 1
UPDATE merchants SET balance = balance + :amount WHERE key = :m;
\elif :kind = 2
BEGIN;
UPDATE wallets SET balance = balance - :amount WHERE key = :w;
INSERT INTO payments (wallet, merchant, amount) VALUES (:w, :m, :amount);
COMMIT;
\else
BEGIN;
UPDATE wallets SET balance = balance - :amount WHERE key = :w;
UPDATE merchants SET balance = balance + :amount WHERE key = :m;
INSERT INTO payments (wallet, merchant, amount) VALUES (:w, :m, :amount);
COMMIT;
\endif
