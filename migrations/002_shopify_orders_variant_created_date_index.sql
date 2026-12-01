-- Index for the revenue-at-risk order lookup (variant_id IN (...) + created_date range).
-- Run in each brand database, or: python oos_lost_revenue.py --ensure-index
-- Safe to re-run: does nothing if an index already starts with (variant_id, created_date).
-- Assumes VARCHAR columns; --ensure-index also handles TEXT columns.

SET @has_index := (
    SELECT COUNT(*)
    FROM information_schema.statistics a
    JOIN information_schema.statistics b
      ON b.table_schema = a.table_schema AND b.table_name = a.table_name
     AND b.index_name = a.index_name AND b.seq_in_index = 2
    WHERE a.table_schema = DATABASE() AND a.table_name = 'shopify_orders'
      AND a.seq_in_index = 1 AND a.column_name = 'variant_id' AND b.column_name = 'created_date'
);
SET @statement := IF(
    @has_index = 0,
    'CREATE INDEX idx_shopify_orders_variant_created_date ON shopify_orders (variant_id, created_date) ALGORITHM=INPLACE LOCK=NONE',
    'SELECT ''index already present'' AS note'
);
PREPARE add_index FROM @statement;
EXECUTE add_index;
DEALLOCATE PREPARE add_index;

-- Rollback:
--   DROP INDEX idx_shopify_orders_variant_created_date ON shopify_orders;
