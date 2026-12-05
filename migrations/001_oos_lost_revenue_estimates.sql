-- Estimated revenue at risk from variant stockouts. Run in each brand database.
-- This repository has no migration runner: the service also runs the same statement itself
-- (oos_lost_revenue.ensure_table). All DATETIME values are UTC.

CREATE TABLE IF NOT EXISTS oos_lost_revenue_estimates (
    id BIGINT NOT NULL AUTO_INCREMENT,
    oos_period_id BIGINT NOT NULL,
    calc_version VARCHAR(16) NOT NULL,
    product_id BIGINT NULL,
    variant_id BIGINT NULL,
    oos_started_at DATETIME NULL,
    effective_end_at DATETIME NULL,
    is_open TINYINT(1) NOT NULL DEFAULT 0,
    baseline_started_at DATETIME NULL,
    baseline_ended_at DATETIME NULL,
    baseline_duration_hours DECIMAL(10,4) NULL,
    baseline_orders INT NULL,
    baseline_units INT NULL,
    baseline_revenue DECIMAL(16,2) NULL,
    baseline_revenue_rate DECIMAL(18,6) NULL,
    estimated_lost_units DECIMAL(14,2) NULL,
    estimated_lost_revenue DECIMAL(16,2) NULL,
    currency CHAR(3) NULL,
    calculation_status VARCHAR(20) NOT NULL,
    quality_flags VARCHAR(255) NOT NULL DEFAULT '',
    status_reason VARCHAR(255) NULL,
    calculated_at DATETIME NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uq_oos_period_version (oos_period_id, calc_version),
    KEY idx_variant_started (variant_id, oos_started_at),
    KEY idx_status (calculation_status)
);

-- The order lookup index is in 002_shopify_orders_variant_created_date_index.sql.

-- Rollback:
--   DROP TABLE IF EXISTS oos_lost_revenue_estimates;
