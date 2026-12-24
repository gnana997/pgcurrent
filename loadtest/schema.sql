-- The table load tests write to, and its publication: separate from the
-- application's tables, so a run neither touches nor is skewed by them.
-- loadtest/run.sh creates them for a run and drops them after it.
CREATE TABLE loadtest_orders (
    id         bigserial PRIMARY KEY,
    user_id    text NOT NULL,
    item       text NOT NULL,
    amount     numeric(10, 2) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX ON loadtest_orders (user_id);
-- The mine channel filters on user_id, which needs whole old rows.
ALTER TABLE loadtest_orders REPLICA IDENTITY FULL;
GRANT SELECT ON loadtest_orders TO pgcurrent;
CREATE PUBLICATION pgcurrent_loadtest FOR TABLE loadtest_orders;
