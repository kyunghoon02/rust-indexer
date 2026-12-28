-- What the other tools compute in their handlers. The balances only add up
-- because the project indexes the token from its first block.
CREATE OR REPLACE VIEW accounts AS
SELECT address, sum(amount) AS balance
FROM (
    SELECT to_address AS address, amount FROM transfer
    UNION ALL
    SELECT from_address, -amount FROM transfer
) AS changes
GROUP BY address;

-- The indexer reads the name, symbol and decimals of the contract itself.
CREATE OR REPLACE VIEW token AS
SELECT address, name, symbol, decimals
FROM _indexer_contracts
WHERE table_name = 'transfer';
