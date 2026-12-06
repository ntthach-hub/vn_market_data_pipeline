# Data model / ERD

Sơ đồ mô tả cấu trúc trong [sql/create_table.sql](../sql/create_table.sql) (DDL idempotent, chạy lại nhiều lần không lỗi). Với database đã khởi tạo từ phiên bản schema cũ, áp dụng migration [sql/migrations/001_harden_constraints.sql](../sql/migrations/001_harden_constraints.sql) để nâng cấp mà không mất dữ liệu.

## Grain và business key

| Bảng | Một dòng đại diện cho | Primary key | UNIQUE constraint |
|---|---|---|---|
| `raw.stock_prices` | Một cổ phiếu trong một ngày | `id` | `(symbol, time)` (`uq_stock_symbol_time`) |
| `raw.crypto_prices` | Một quan sát giá crypto tại một timestamp milliseconds | `id` | `(symbol, timestamp_ms)` (`uq_crypto_symbol_ts`) |
| `raw.exchange_rates` | Một cặp tiền tệ trong một ngày | `id` | `(base, target, date)` (`uq_fx_base_target_date`) |
| `staging.stock_prices` | Một cổ phiếu trong một ngày | `id` | `(symbol, date)` (`uq_staging_stock_symbol_date`) |
| `staging.crypto_prices` | Một crypto trong một giờ UTC của một ngày | `id` | `(symbol, date, hour)` (`uq_staging_crypto_symbol_date_hour`) |
| `staging.exchange_rates` | Một cặp tiền tệ trong một ngày | `id` | `(base, target, date)` (`uq_staging_fx_base_target_date`) |
| `analytics.daily_market_summary` | Một tài sản (`asset_type`, `symbol`) trong một ngày | `id` | `(date, asset_type, symbol)` (`uq_summary_date_asset_symbol`) |

### Ràng buộc & Index chính

- **Không dùng foreign key giữa 3 tầng:** Các lớp tách biệt để dễ backfill/reprocess; `id` ở mỗi bảng là khóa nội bộ độc lập, không dùng để join giữa các schema. Quan hệ biến đổi nằm trong [data flow](data-flow.md).
- **`NOT NULL`:** Toàn bộ cột business key, cột giá/tỷ giá bắt buộc và cột audit timestamp (`ingested_at`, `processed_at`, `created_at`) đều có `NOT NULL` để ngăn `UNIQUE` cho phép bản ghi `NULL` trùng nhau.
- **`CHECK` constraints:**
  - Stock (`raw` & `staging`): `open, high, low, close > 0`, `high >= low/open/close`, `low <= open/close`, `volume >= 0`.
  - Crypto: `timestamp_ms >= 0` (`raw`), `hour BETWEEN 0 AND 23` (`staging`), `price_usd > 0`, `price_vnd IS NULL OR price_vnd > 0`.
  - Exchange rates: `rate > 0`.
  - Analytics: `asset_type IN ('stock', 'crypto')`, `close_price > 0`, `close_price_vnd IS NULL OR close_price_vnd > 0`, `volume IS NULL OR volume >= 0`.
- **Indexes bổ sung:**
  - `idx_summary_asset_symbol_date` trên `analytics.daily_market_summary (asset_type, symbol, date)`.
  - `idx_staging_crypto_symbol_date_hour` trên `staging.crypto_prices (symbol, date, hour DESC)`.

## ERD

```mermaid
erDiagram
    RAW_STOCK_PRICES {
        serial id PK
        varchar symbol "NOT NULL"
        date time "NOT NULL"
        numeric open "NOT NULL"
        numeric high "NOT NULL"
        numeric low "NOT NULL"
        numeric close "NOT NULL"
        bigint volume "NOT NULL"
        timestamp ingested_at "NOT NULL"
    }
    RAW_CRYPTO_PRICES {
        serial id PK
        varchar symbol "NOT NULL"
        bigint timestamp_ms "NOT NULL"
        numeric price_usd "NOT NULL"
        timestamp ingested_at "NOT NULL"
    }
    RAW_EXCHANGE_RATES {
        serial id PK
        varchar base "NOT NULL"
        varchar target "NOT NULL"
        numeric rate "NOT NULL"
        date date "NOT NULL"
        timestamp ingested_at "NOT NULL"
    }
    STAGING_STOCK_PRICES {
        serial id PK
        varchar symbol "NOT NULL"
        date date "NOT NULL"
        numeric open "NOT NULL"
        numeric high "NOT NULL"
        numeric low "NOT NULL"
        numeric close "NOT NULL"
        bigint volume "NOT NULL"
        timestamp processed_at "NOT NULL"
    }
    STAGING_CRYPTO_PRICES {
        serial id PK
        varchar symbol "NOT NULL"
        date date "NOT NULL"
        int hour "NOT NULL"
        numeric price_usd "NOT NULL"
        numeric price_vnd "NULLABLE"
        timestamp processed_at "NOT NULL"
    }
    STAGING_EXCHANGE_RATES {
        serial id PK
        varchar base "NOT NULL"
        varchar target "NOT NULL"
        numeric rate "NOT NULL"
        date date "NOT NULL"
        timestamp processed_at "NOT NULL"
    }
    ANALYTICS_DAILY_MARKET_SUMMARY {
        serial id PK
        date date "NOT NULL"
        varchar symbol "NOT NULL"
        varchar asset_type "NOT NULL"
        numeric close_price "NOT NULL"
        numeric close_price_vnd "NULLABLE"
        bigint volume "NULLABLE"
        numeric price_change_pct "NULLABLE"
        timestamp created_at "NOT NULL"
    }
```

Tên entity dùng dấu gạch dưới để dễ đọc sơ đồ: ví dụ `RAW_STOCK_PRICES` là `raw.stock_prices`.

## Dùng cùng sơ đồ từ PostgreSQL

Có thể giữ cả Mermaid trong Git và ảnh xuất từ pgAdmin/DBeaver. Mermaid giúp review thay đổi qua Git; ảnh từ database giúp đối chiếu schema thực tế. Khi xuất ảnh, chọn đủ 7 bảng trong 3 schema, ghi rõ database và ngày xuất, lưu tại `docs/images/erd-postgres.png` rồi dẫn link tại đây (hiện chưa có ảnh xuất trong repo).
