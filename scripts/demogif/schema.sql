-- The demo's own orders, apart from the application's: a recording neither
-- touches nor shows other rows. demogif creates them for a recording and
-- drops them after it.
DROP PUBLICATION IF EXISTS pgcurrent_demo;
DROP SCHEMA IF EXISTS pgcurrent_demo CASCADE;
CREATE SCHEMA pgcurrent_demo;
CREATE TABLE pgcurrent_demo.orders (
    id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id text NOT NULL,
    item    text NOT NULL,
    status  text NOT NULL DEFAULT 'pending',
    amount  numeric(10, 2) NOT NULL
);
-- The channel filters on user_id, which needs whole old rows.
ALTER TABLE pgcurrent_demo.orders REPLICA IDENTITY FULL;
INSERT INTO pgcurrent_demo.orders (user_id, item, status, amount) VALUES
    ('alice', 'Mechanical keyboard', 'shipped', 89.00),
    ('alice', 'USB-C hub', 'delivered', 35.50),
    ('bob', 'Monitor arm', 'pending', 49.99);
GRANT USAGE ON SCHEMA pgcurrent_demo TO pgcurrent;
GRANT SELECT ON pgcurrent_demo.orders TO pgcurrent;
CREATE PUBLICATION pgcurrent_demo FOR TABLE pgcurrent_demo.orders;
