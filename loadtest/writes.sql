-- One order for one of :users users, picked at random: pgbench runs it at
-- the rate run.sh sets, each run of it a transaction.
\set u random(1, :users)
INSERT INTO loadtest_orders (user_id, item, amount) VALUES ('user-' || :u, 'item', 1);
