CREATE SCHEMA app;
CREATE ROLE shop LOGIN;
CREATE ROLE solid_engine LOGIN;

CREATE TABLE app.products (id integer PRIMARY KEY, name text NOT NULL, stock integer NOT NULL CHECK (stock >= 0));
CREATE TABLE app.orders (
  id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  product_id integer     NOT NULL REFERENCES app.products,
  quantity   integer     NOT NULL CHECK (quantity > 0),
  email      text        NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
-- One receipt for each order: the job can run several times, this key makes its effect unique.
CREATE TABLE app.receipts (
  order_id bigint      PRIMARY KEY REFERENCES app.orders,
  text     text        NOT NULL,
  sent_at  timestamptz NOT NULL DEFAULT now()
);
-- Every execution, to see those that came again.
CREATE TABLE app.executions (order_id bigint NOT NULL, at timestamptz NOT NULL DEFAULT now());

INSERT INTO app.products VALUES (1, 'Notebook', 1000000), (2, 'Fountain pen', 3);

SET search_path = app;
\ir postgresql.sql.included

GRANT USAGE ON SCHEMA app TO shop, solid_engine;
GRANT SELECT, UPDATE ON products TO shop;
GRANT SELECT, INSERT ON orders, receipts, executions TO shop;
GRANT INSERT (id, channel, partition_key, payload, priority, max_attempts, run_at) ON solid_engine_outbox TO shop;
GRANT SELECT, UPDATE (state, mark, delivered_at, refusal) ON solid_engine_outbox TO solid_engine;
GRANT SELECT, UPDATE (state, engine_id, link, marks, last_mark, last_count, finished, marked_at) ON solid_engine_outbox_source TO solid_engine;
GRANT INSERT ON solid_engine_outbox_log TO solid_engine;
