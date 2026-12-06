-- Idempotent DDL for fresh database initialization (safe to re-run).
-- For existing databases created with an earlier schema version, run:
--   sql/migrations/001_harden_constraints.sql

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- RAW LAYER: dữ liệu thô từ nguồn ngoài / CSV
CREATE TABLE IF NOT EXISTS raw.stock_prices (
    id          SERIAL PRIMARY KEY,
    symbol      VARCHAR(10) NOT NULL,
    time        DATE        NOT NULL,
    open        NUMERIC     NOT NULL,
    high        NUMERIC     NOT NULL,
    low         NUMERIC     NOT NULL,
    close       NUMERIC     NOT NULL,
    volume      BIGINT      NOT NULL,
    ingested_at TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_stock_symbol_time UNIQUE (symbol, time),
    CONSTRAINT chk_raw_stock_positive_prices
        CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0),
    CONSTRAINT chk_raw_stock_ohlc_bounds
        CHECK (high >= low AND high >= open AND high >= close AND low <= open AND low <= close),
    CONSTRAINT chk_raw_stock_volume_non_negative CHECK (volume >= 0)
);

CREATE TABLE IF NOT EXISTS raw.crypto_prices (
    id           SERIAL PRIMARY KEY,
    symbol       VARCHAR(20) NOT NULL,
    timestamp_ms BIGINT      NOT NULL,  -- timestamp gốc (ms UTC) từ CoinGecko
    price_usd    NUMERIC     NOT NULL,
    ingested_at  TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_crypto_symbol_ts UNIQUE (symbol, timestamp_ms),
    CONSTRAINT chk_raw_crypto_ts_non_negative CHECK (timestamp_ms >= 0),
    CONSTRAINT chk_raw_crypto_positive_price CHECK (price_usd > 0)
);

CREATE TABLE IF NOT EXISTS raw.exchange_rates (
    id          SERIAL PRIMARY KEY,
    base        VARCHAR(10) NOT NULL,   -- USD
    target      VARCHAR(10) NOT NULL,   -- VND, EUR, JPY
    rate        NUMERIC     NOT NULL,
    date        DATE        NOT NULL,
    ingested_at TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fx_base_target_date UNIQUE (base, target, date),
    CONSTRAINT chk_raw_fx_positive_rate CHECK (rate > 0)
);

-- STAGING LAYER: dữ liệu đã chuẩn hóa và làm sạch
CREATE TABLE IF NOT EXISTS staging.stock_prices (
    id           SERIAL PRIMARY KEY,
    symbol       VARCHAR(10) NOT NULL,
    date         DATE        NOT NULL,
    open         NUMERIC     NOT NULL,
    high         NUMERIC     NOT NULL,
    low          NUMERIC     NOT NULL,
    close        NUMERIC     NOT NULL,
    volume       BIGINT      NOT NULL,
    processed_at TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_staging_stock_symbol_date UNIQUE (symbol, date),
    CONSTRAINT chk_staging_stock_positive_prices
        CHECK (open > 0 AND high > 0 AND low > 0 AND close > 0),
    CONSTRAINT chk_staging_stock_ohlc_bounds
        CHECK (high >= low AND high >= open AND high >= close AND low <= open AND low <= close),
    CONSTRAINT chk_staging_stock_volume_non_negative CHECK (volume >= 0)
);

CREATE TABLE IF NOT EXISTS staging.crypto_prices (
    id           SERIAL PRIMARY KEY,
    symbol       VARCHAR(20) NOT NULL,
    date         DATE        NOT NULL,  -- UTC date quy đổi từ timestamp_ms
    hour         INT         NOT NULL,  -- giờ UTC (0..23)
    price_usd    NUMERIC     NOT NULL,
    price_vnd    NUMERIC,               -- NULL khi chưa có tỷ giá USD/VND cùng ngày
    processed_at TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_staging_crypto_symbol_date_hour UNIQUE (symbol, date, hour),
    CONSTRAINT chk_staging_crypto_hour_range CHECK (hour BETWEEN 0 AND 23),
    CONSTRAINT chk_staging_crypto_positive_usd CHECK (price_usd > 0),
    CONSTRAINT chk_staging_crypto_positive_vnd CHECK (price_vnd IS NULL OR price_vnd > 0)
);

CREATE TABLE IF NOT EXISTS staging.exchange_rates (
    id           SERIAL PRIMARY KEY,
    base         VARCHAR(10) NOT NULL,
    target       VARCHAR(10) NOT NULL,
    rate         NUMERIC     NOT NULL,
    date         DATE        NOT NULL,
    processed_at TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_staging_fx_base_target_date UNIQUE (base, target, date),
    CONSTRAINT chk_staging_fx_positive_rate CHECK (rate > 0)
);

-- ANALYTICS LAYER: bảng tổng hợp phục vụ phân tích / dashboard
CREATE TABLE IF NOT EXISTS analytics.daily_market_summary (
    id               SERIAL PRIMARY KEY,
    date             DATE        NOT NULL,
    symbol           VARCHAR(20) NOT NULL,
    asset_type       VARCHAR(10) NOT NULL,  -- 'stock' hoặc 'crypto'
    close_price      NUMERIC     NOT NULL,
    close_price_vnd  NUMERIC,               -- NULL nếu crypto thiếu tỷ giá USD/VND cùng ngày
    volume           BIGINT,                -- NULL với crypto
    price_change_pct NUMERIC,               -- % thay đổi so với phiên/ngày trước
    created_at       TIMESTAMP   NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_summary_date_asset_symbol UNIQUE (date, asset_type, symbol),
    CONSTRAINT chk_summary_asset_type CHECK (asset_type IN ('stock', 'crypto')),
    CONSTRAINT chk_summary_positive_close CHECK (close_price > 0),
    CONSTRAINT chk_summary_positive_close_vnd
        CHECK (close_price_vnd IS NULL OR close_price_vnd > 0),
    CONSTRAINT chk_summary_volume_non_negative CHECK (volume IS NULL OR volume >= 0)
);

CREATE INDEX IF NOT EXISTS idx_summary_asset_symbol_date
    ON analytics.daily_market_summary (asset_type, symbol, date);
CREATE INDEX IF NOT EXISTS idx_staging_crypto_symbol_date_hour
    ON staging.crypto_prices (symbol, date, hour DESC);
