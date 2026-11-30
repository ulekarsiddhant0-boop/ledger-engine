WITH posted AS (
    SELECT e.account_id, e.shard,
           SUM(CASE WHEN e.side = a.normal THEN e.amount::numeric ELSE -e.amount::numeric END) AS amount
    FROM ledger_entries e
    JOIN ledger_transactions t ON t.id = e.transaction_id AND t.state = 'POSTED'
    JOIN accounts a ON a.id = e.account_id
    GROUP BY e.account_id, e.shard
), reserved AS (
    SELECT account_id, shard, SUM(amount) AS amount FROM reservations GROUP BY account_id, shard
), balance_checks AS (
    SELECT s.account_id, s.shard, a.currency, s.capacity, a.overdraft,
           b.account_id IS NOT NULL AS has_balance, b.posted, b.reserved,
           COALESCE(p.amount, 0) AS expected_posted, COALESCE(r.amount, 0) AS expected_reserved
    FROM account_shards s
    JOIN accounts a ON a.id = s.account_id
    LEFT JOIN account_balances b USING (account_id, shard)
    LEFT JOIN posted p USING (account_id, shard)
    LEFT JOIN reserved r USING (account_id, shard)
), journal_currency AS (
    SELECT transaction_id, currency,
           SUM(CASE side WHEN 'debit' THEN amount::numeric ELSE -amount::numeric END) AS net
    FROM ledger_entries GROUP BY transaction_id, currency
), journal_counts AS (
    SELECT transaction_id, COUNT(*) AS entry_count, MIN(entry_no) AS first_entry, MAX(entry_no) AS last_entry
    FROM ledger_entries GROUP BY transaction_id
), reservation_totals AS (
    SELECT transfer_id, SUM(amount) AS amount FROM reservations GROUP BY transfer_id
), transfer_checks AS (
    SELECT t.id, t.currency, t.state, t.amount, t.ledger_transaction_id, j.state AS journal_state,
           COALESCE(r.amount, 0) AS reserved,
           CASE WHEN t.state = 'PENDING' THEN t.amount ELSE 0 END AS expected_reserved
    FROM transfers t
    LEFT JOIN reservation_totals r ON r.transfer_id = t.id
    LEFT JOIN ledger_transactions j ON j.id = t.ledger_transaction_id
), findings (code, account_id, shard, transaction_id, transfer_id, currency, expected, actual) AS (
    SELECT 'missing_balance', account_id, shard, '', '', currency, 'present', 'missing'
    FROM balance_checks WHERE NOT has_balance
    UNION ALL
    SELECT 'posted_mismatch', account_id, shard, '', '', currency, expected_posted::text, posted::text
    FROM balance_checks WHERE has_balance AND expected_posted <> posted
    UNION ALL
    SELECT 'reserved_mismatch', account_id, shard, '', '', currency, expected_reserved::text, reserved::text
    FROM balance_checks WHERE has_balance AND expected_reserved <> reserved
    UNION ALL
    SELECT 'shard_capacity_exceeded', account_id, shard, '', '', currency, capacity::text, posted::text
    FROM balance_checks WHERE posted > capacity
    UNION ALL
    SELECT 'available_below_overdraft', account_id, shard, '', '', currency,
           (-overdraft::numeric)::text, (posted::numeric - reserved::numeric)::text
    FROM balance_checks WHERE posted::numeric - reserved::numeric < -overdraft::numeric
    UNION ALL
    SELECT 'missing_shard', a.id, n.shard, '', '', a.currency, 'present', 'missing'
    FROM accounts a CROSS JOIN LATERAL generate_series(0, a.shard_count - 1) AS n(shard)
    LEFT JOIN account_shards s ON s.account_id = a.id AND s.shard = n.shard
    WHERE s.account_id IS NULL
    UNION ALL
    SELECT 'unexpected_shard', a.id, s.shard, '', '', a.currency, 'absent', 'present'
    FROM account_shards s JOIN accounts a ON a.id = s.account_id WHERE s.shard >= a.shard_count
    UNION ALL
    SELECT 'unposted_transaction', '', NULL, id, '', '', 'POSTED', state
    FROM ledger_transactions WHERE state <> 'POSTED'
    UNION ALL
    SELECT 'entry_count_mismatch', '', NULL, t.id, '', '', t.entry_count::text, COALESCE(c.entry_count, 0)::text
    FROM ledger_transactions t LEFT JOIN journal_counts c ON c.transaction_id = t.id
    WHERE t.entry_count <> COALESCE(c.entry_count, 0)
    UNION ALL
    SELECT 'insufficient_entries', '', NULL, t.id, '', '', '2', COALESCE(c.entry_count, 0)::text
    FROM ledger_transactions t LEFT JOIN journal_counts c ON c.transaction_id = t.id
    WHERE t.state = 'POSTED' AND COALESCE(c.entry_count, 0) < 2
    UNION ALL
    SELECT 'noncontiguous_entries', '', NULL, transaction_id, '', '', NULL, NULL
    FROM journal_counts WHERE first_entry <> 1 OR last_entry <> entry_count
    UNION ALL
    SELECT 'unbalanced_currency', '', NULL, transaction_id, '', currency, '0', net::text
    FROM journal_currency WHERE net <> 0
    UNION ALL
    SELECT 'reservation_total_mismatch', '', NULL, '', id, currency, expected_reserved::text, reserved::text
    FROM transfer_checks WHERE expected_reserved <> reserved
    UNION ALL
    SELECT 'reservation_owner_mismatch', r.account_id, r.shard, '', t.id, t.currency, t.source_account_id, r.account_id
    FROM reservations r JOIN transfers t ON t.id = r.transfer_id WHERE r.account_id <> t.source_account_id
    UNION ALL
    SELECT 'transfer_journal_mismatch', '', NULL, COALESCE(ledger_transaction_id, ''), id, currency,
           CASE WHEN state = 'POSTED' THEN 'POSTED' ELSE 'absent' END, COALESCE(journal_state, 'absent')
    FROM transfer_checks
    WHERE (state = 'POSTED' AND journal_state IS DISTINCT FROM 'POSTED')
       OR (state <> 'POSTED' AND ledger_transaction_id IS NOT NULL)
)
SELECT code, account_id, shard, transaction_id, transfer_id, currency, expected, actual, COUNT(*) OVER ()
FROM findings
ORDER BY code COLLATE "C", account_id COLLATE "C", shard, transaction_id COLLATE "C",
         transfer_id COLLATE "C", currency COLLATE "C"
LIMIT $1;
