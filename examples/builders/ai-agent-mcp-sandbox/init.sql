CREATE ROLE helios_memory LOGIN PASSWORD 'memory-dev-pw';
GRANT CREATE ON SCHEMA public TO helios_memory;

CREATE TABLE IF NOT EXISTS customers (
  id SERIAL PRIMARY KEY,
  name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
  id SERIAL PRIMARY KEY,
  customer_id INT NOT NULL REFERENCES customers(id),
  total_cents INT NOT NULL
);

INSERT INTO customers (name) VALUES ('Acme Corp') ON CONFLICT DO NOTHING;
INSERT INTO orders (customer_id, total_cents) VALUES (1, 4200) ON CONFLICT DO NOTHING;
