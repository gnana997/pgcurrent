-- Development database schema and sample data.
-- Runs once, when the Postgres container starts with an empty data volume.

CREATE TABLE orders (
    id         bigserial     PRIMARY KEY,
    user_id    text          NOT NULL,
    item       text          NOT NULL,
    status     text          NOT NULL DEFAULT 'pending',
    amount     numeric(10,2) NOT NULL,
    updated_at timestamptz   NOT NULL DEFAULT now()
);

-- Controls which old-row values UPDATE and DELETE messages carry.
-- DEFAULT sends only the primary key; FULL sends the entire old row.
ALTER TABLE orders REPLICA IDENTITY DEFAULT;

INSERT INTO orders (user_id, item, status, amount) VALUES
    ('alice', 'Mechanical keyboard', 'pending',   89.00),
    ('alice', 'USB-C hub',           'shipped',   35.50),
    ('bob',   'Monitor arm',         'pending',   49.99),
    ('bob',   'Desk lamp',           'delivered', 22.00);

-- Tables streamed by pgcurrent.
CREATE PUBLICATION pgcurrent FOR TABLE orders;

-- Least-privilege role for pgcurrent: replication and read access only.
-- On Amazon RDS, grant the rds_replication role instead of REPLICATION.
CREATE ROLE pgcurrent WITH LOGIN REPLICATION PASSWORD 'pgcurrent';
GRANT SELECT ON orders TO pgcurrent;
