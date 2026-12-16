CREATE TABLE IF NOT EXISTS currencies (
  code TEXT PRIMARY KEY,
  rate_usd NUMERIC(10, 4) NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
  order_id BIGINT NOT NULL,
  tenant_id TEXT NOT NULL,
  currency TEXT NOT NULL,
  amount_cents BIGINT NOT NULL,
  PRIMARY KEY (tenant_id, order_id)
);

INSERT INTO currencies (code, rate_usd) VALUES
  ('USD', 1.0000),
  ('EUR', 1.0850)
ON CONFLICT (code) DO NOTHING;
