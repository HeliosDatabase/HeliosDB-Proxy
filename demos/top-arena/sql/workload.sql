\set tid random(1, 24)
\set aid random(1, 10)
\set delta random(-250, 250)
\set eid random(100000, 900000000000000)
\set do_agg random(1, 20)

SELECT rate_usd FROM currencies WHERE code = 'USD';
SELECT balance, currency FROM accounts WHERE tenant_id = :tid AND account_id = :aid;
SELECT balance FROM accounts WHERE tenant_id = :tid AND account_id = 1;
UPDATE accounts SET balance = balance + :delta, updated_at = updated_at + 1 WHERE tenant_id = :tid AND account_id = :aid;
INSERT INTO ledger_entries (tenant_id, entry_id, account_id, amount_cents, kind) VALUES (:tid, :eid, :aid, :delta, 'xfer');
\if :do_agg = 1
SELECT COUNT(*), COALESCE(SUM(balance), 0) FROM accounts;
\endif
