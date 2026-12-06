-- Idempotent migration for existing PostgreSQL databases created before
-- schema hardening (adds NOT NULL, CHECK constraints, composite UNIQUE key
-- including asset_type on analytics.daily_market_summary, and query indexes).
--
-- Usage (against Docker container):
--   Get-Content sql/migrations/001_harden_constraints.sql |
--     docker compose exec -T postgres psql -U postgres -d vn_market_db -v ON_ERROR_STOP=1

BEGIN;

-- Backfill NULL audit timestamps before adding NOT NULL.
UPDATE raw.stock_prices SET ingested_at = NOW() WHERE ingested_at IS NULL;
UPDATE raw.crypto_prices SET ingested_at = NOW() WHERE ingested_at IS NULL;
UPDATE raw.exchange_rates SET ingested_at = NOW() WHERE ingested_at IS NULL;
UPDATE staging.stock_prices SET processed_at = NOW() WHERE processed_at IS NULL;
UPDATE staging.crypto_prices SET processed_at = NOW() WHERE processed_at IS NULL;
UPDATE staging.exchange_rates SET processed_at = NOW() WHERE processed_at IS NULL;
UPDATE analytics.daily_market_summary SET created_at = NOW() WHERE created_at IS NULL;

-- NOT NULL constraints on business keys and required numeric columns.
ALTER TABLE raw.stock_prices
    ALTER COLUMN symbol SET NOT NULL,
    ALTER COLUMN time SET NOT NULL,
    ALTER COLUMN open SET NOT NULL,
    ALTER COLUMN high SET NOT NULL,
    ALTER COLUMN low SET NOT NULL,
    ALTER COLUMN close SET NOT NULL,
    ALTER COLUMN volume SET NOT NULL,
    ALTER COLUMN ingested_at SET NOT NULL;

ALTER TABLE raw.crypto_prices
    ALTER COLUMN symbol SET NOT NULL,
    ALTER COLUMN timestamp_ms SET NOT NULL,
    ALTER COLUMN price_usd SET NOT NULL,
    ALTER COLUMN ingested_at SET NOT NULL;

ALTER TABLE raw.exchange_rates
    ALTER COLUMN base SET NOT NULL,
    ALTER COLUMN target SET NOT NULL,
    ALTER COLUMN rate SET NOT NULL,
    ALTER COLUMN date SET NOT NULL,
    ALTER COLUMN ingested_at SET NOT NULL;

ALTER TABLE staging.stock_prices
    ALTER COLUMN symbol SET NOT NULL,
    ALTER COLUMN date SET NOT NULL,
    ALTER COLUMN open SET NOT NULL,
    ALTER COLUMN high SET NOT NULL,
    ALTER COLUMN low SET NOT NULL,
    ALTER COLUMN close SET NOT NULL,
    ALTER COLUMN volume SET NOT NULL,
    ALTER COLUMN processed_at SET NOT NULL;

ALTER TABLE staging.crypto_prices
    ALTER COLUMN symbol SET NOT NULL,
    ALTER COLUMN date SET NOT NULL,
    ALTER COLUMN hour SET NOT NULL,
    ALTER COLUMN price_usd SET NOT NULL,
    ALTER COLUMN processed_at SET NOT NULL;

ALTER TABLE staging.exchange_rates
    ALTER COLUMN base SET NOT NULL,
    ALTER COLUMN target SET NOT NULL,
    ALTER COLUMN rate SET NOT NULL,
    ALTER COLUMN date SET NOT NULL,
    ALTER COLUMN processed_at SET NOT NULL;

ALTER TABLE analytics.daily_market_summary
    ALTER COLUMN date SET NOT NULL,
    ALTER COLUMN symbol SET NOT NULL,
    ALTER COLUMN asset_type SET NOT NULL,
    ALTER COLUMN close_price SET NOT NULL,
    ALTER COLUMN created_at SET NOT NULL;

-- Upgrade analytics UNIQUE key from (date, symbol) to (date, asset_type, symbol).
ALTER TABLE analytics.daily_market_summary
    DROP CONSTRAINT IF EXISTS uq_summary_date;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'uq_summary_date_asset_symbol'
          AND conrelid = 'analytics.daily_market_summary'::regclass
    ) THEN
        ALTER TABLE analytics.daily_market_summary
            ADD CONSTRAINT uq_summary_date_asset_symbol UNIQUE (date, asset_type, symbol);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_raw_stock_positive_prices') THEN
        ALTER TABLE raw.stock_prices
            ADD CONSTRAINT chk_raw_stock_positive_prices
            CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_raw_stock_ohlc_bounds') THEN
        ALTER TABLE raw.stock_prices
            ADD CONSTRAINT chk_raw_stock_ohlc_bounds
            CHECK (high >= low AND high >= open AND high >= close AND low <= open AND low <= close);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_raw_stock_volume_non_negative') THEN
        ALTER TABLE raw.stock_prices
            ADD CONSTRAINT chk_raw_stock_volume_non_negative CHECK (volume >= 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_raw_crypto_ts_non_negative') THEN
        ALTER TABLE raw.crypto_prices
            ADD CONSTRAINT chk_raw_crypto_ts_non_negative CHECK (timestamp_ms >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_raw_crypto_positive_price') THEN
        ALTER TABLE raw.crypto_prices
            ADD CONSTRAINT chk_raw_crypto_positive_price CHECK (price_usd > 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_raw_fx_positive_rate') THEN
        ALTER TABLE raw.exchange_rates
            ADD CONSTRAINT chk_raw_fx_positive_rate CHECK (rate > 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_stock_positive_prices') THEN
        ALTER TABLE staging.stock_prices
            ADD CONSTRAINT chk_staging_stock_positive_prices
            CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_stock_ohlc_bounds') THEN
        ALTER TABLE staging.stock_prices
            ADD CONSTRAINT chk_staging_stock_ohlc_bounds
            CHECK (high >= low AND high >= open AND high >= close AND low <= open AND low <= close);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_stock_volume_non_negative') THEN
        ALTER TABLE staging.stock_prices
            ADD CONSTRAINT chk_staging_stock_volume_non_negative CHECK (volume >= 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_crypto_hour_range') THEN
        ALTER TABLE staging.crypto_prices
            ADD CONSTRAINT chk_staging_crypto_hour_range CHECK (hour BETWEEN 0 AND 23);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_crypto_positive_usd') THEN
        ALTER TABLE staging.crypto_prices
            ADD CONSTRAINT chk_staging_crypto_positive_usd CHECK (price_usd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_crypto_positive_vnd') THEN
        ALTER TABLE staging.crypto_prices
            ADD CONSTRAINT chk_staging_crypto_positive_vnd
            CHECK (price_vnd IS NULL OR price_vnd > 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_staging_fx_positive_rate') THEN
        ALTER TABLE staging.exchange_rates
            ADD CONSTRAINT chk_staging_fx_positive_rate CHECK (rate > 0);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_summary_asset_type') THEN
        ALTER TABLE analytics.daily_market_summary
            ADD CONSTRAINT chk_summary_asset_type CHECK (asset_type IN ('stock', 'crypto'));
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_summary_positive_close') THEN
        ALTER TABLE analytics.daily_market_summary
            ADD CONSTRAINT chk_summary_positive_close CHECK (close_price > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_summary_positive_close_vnd') THEN
        ALTER TABLE analytics.daily_market_summary
            ADD CONSTRAINT chk_summary_positive_close_vnd
            CHECK (close_price_vnd IS NULL OR close_price_vnd > 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'chk_summary_volume_non_negative') THEN
        ALTER TABLE analytics.daily_market_summary
            ADD CONSTRAINT chk_summary_volume_non_negative CHECK (volume IS NULL OR volume >= 0);
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_summary_asset_symbol_date
    ON analytics.daily_market_summary (asset_type, symbol, date);
CREATE INDEX IF NOT EXISTS idx_staging_crypto_symbol_date_hour
    ON staging.crypto_prices (symbol, date, hour DESC);

COMMIT;
