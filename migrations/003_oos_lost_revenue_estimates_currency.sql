-- Store currency (ISO 4217, e.g. INR, USD) of every amount in oos_lost_revenue_estimates.
-- For tables created by 001 before the currency column existed. Run in each brand database.
-- The service does the same itself (oos_lost_revenue.ensure_table) and fills the column
-- from shopify_orders.currency on its next run. Safe to re-run.

SET @has_column := (
    SELECT COUNT(*)
    FROM information_schema.columns
    WHERE table_schema = DATABASE() AND table_name = 'oos_lost_revenue_estimates'
      AND column_name = 'currency'
);
SET @statement := IF(
    @has_column = 0,
    'ALTER TABLE oos_lost_revenue_estimates ADD COLUMN currency CHAR(3) NULL AFTER estimated_lost_revenue',
    'SELECT ''currency column already present'' AS note'
);
PREPARE add_column FROM @statement;
EXECUTE add_column;
DEALLOCATE PREPARE add_column;

-- Rollback:
--   ALTER TABLE oos_lost_revenue_estimates DROP COLUMN currency;
