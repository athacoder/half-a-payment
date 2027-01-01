CREATE TABLE wallets (key int PRIMARY KEY, balance bigint NOT NULL);
CREATE TABLE merchants (key int PRIMARY KEY, balance bigint NOT NULL);
CREATE TABLE payments (key bigserial PRIMARY KEY, wallet int, merchant int, amount int, status text DEFAULT 'open');
INSERT INTO wallets SELECT i, 1000000 FROM generate_series(0, 199) i;
INSERT INTO merchants SELECT i, 0 FROM generate_series(0, 19) i;
