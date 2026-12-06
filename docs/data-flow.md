# Data flow

Sơ đồ phản ánh code hiện tại; mũi tên là luồng dữ liệu, không phải foreign key.

```mermaid
flowchart TD
    EASY[EasyStock JSON: VNM, VCB, FPT] --> EE[Incremental >= MAX time]
    CSV[Historical stock CSV: VNM, VCB, FPT] --> CS[Read and validate all files]
    VN[Vnstock 6 Open API: VNM, VCB, FPT] --> ES[Incremental >= MAX time]
    CG[CoinGecko: BTC, ETH] --> EC[Rolling 30 days, dedupe ts]
    FX[ExchangeRate-API: USD to VND, EUR, JPY] --> EF[Latest FX snapshot]

    subgraph RAW[PostgreSQL raw]
        RS[stock_prices]
        RC[crypto_prices]
        RF[exchange_rates]
    end
    EE -->|Batch UPSERT symbol, time| RS
    CS -->|Batch UPSERT symbol, time| RS
    ES -->|Batch UPSERT symbol, time| RS
    EC -->|Batch UPSERT symbol, timestamp_ms| RC
    EF -->|Batch UPSERT base, target, date| RF

    RS --> TS[Normalize, sort by ingested_at, dedupe keep last, OHLC check]
    RC --> TC[UTC date/hour, latest sample per hour]
    RF -->|Same-day USD/VND| TC
    RF --> TF[Normalize, sort by ingested_at, dedupe keep last]

    subgraph STAGING[PostgreSQL staging]
        SS[stock_prices]
        SC[crypto_prices]
        SF[exchange_rates]
    end
    TS -->|Batch UPSERT symbol, date| SS
    TC -->|Batch UPSERT symbol, date, hour| SC
    TF -->|Batch UPSERT base, target, date| SF

    SS --> LS[Daily stock close & volume; VND via STOCK_PRICE_UNIT]
    SC --> LC[Last observed hourly price per UTC day]
    LS --> MERGE[Concat; group by asset_type, symbol; pct_change]
    LC --> MERGE
    MERGE -->|Batch UPSERT date, asset_type, symbol| A[analytics.daily_market_summary]
    A --> V[Validate: 6 automated checks]
    RAW -.-> V
    STAGING -.-> V
```

## Thứ tự chạy

- **CLI ([main.py](../main.py)):** `run_extract()` → `run_transform()` → `run_load()` → `run_validate()`, đóng connection pool sạch trong khối `finally` (`dispose_engine()`).
- **Airflow ([dags/vn_market_pipeline_dag.py](../dags/vn_market_pipeline_dag.py)):** 3 task extract chạy song song (`extract_stocks`, `extract_crypto`, `extract_fx`) → `transform` → `load` → `validate`.

### Chi tiết từng bước

- **Extract (`pipelines/extract.py`):**
  - Cổ phiếu chọn theo thứ tự ưu tiên `STOCK_SOURCE=easystock` → `STOCK_CSV_DIR` → `VNSTOCK_SOURCE` (giá trị `STOCK_SOURCE` lạ sẽ báo lỗi ngay).
  - `easystock` và `vnstock` lấy incremental từ `MAX(time)` mỗi mã (hoặc 365 ngày gần nhất nếu bảng trống). Với `easystock`, bản ghi được lọc `time >= start_date` trước khi validate chặt giá/OHLC để tránh lỗi dữ liệu quá khứ cũ không nạp.
  - Validate fail-fast trước khi ghi DB: giá `> 0`, hữu hạn, đúng quan hệ OHLC (`low <= open/close <= high`), `volume` là số nguyên không âm trong phạm vi `BIGINT`. Với `STOCK_CSV_DIR`, kiểm tra đủ cả 3 file trước khi ghi bất kỳ dòng nào.
  - Crypto kéo cửa sổ 30 ngày từ CoinGecko, kiểm tra giá `> 0` và loại trùng `timestamp_ms` trong cùng batch để tránh lỗi `CardinalityViolation` khi UPSERT.
  - FX lấy snapshot mới nhất từ ExchangeRate-API và kiểm tra `rate > 0`.
  - Mọi HTTP request dùng `timeout=(5, 20)` giây, retry tối đa 2 lần (tổng 3 lần thử, backoff 1s → 2s) cho `Timeout`, `ConnectionError` và HTTP `500, 502, 503, 504`. Lỗi 4xx (gồm `429`) dừng ngay và báo rõ nguồn lỗi.
- **Transform (`pipelines/transform.py`):**
  - Đọc toàn bộ `raw`, chuẩn hóa chữ hoa/khoảng trắng, sắp xếp xác định theo `(ingested_at, id)` rồi giữ bản ghi mới nhất (`keep="last"`).
  - Kiểm tra NULL (ném `ValueError`, không dùng `assert`), giá `> 0`, và quan hệ OHLC trước khi ghi `staging`.
  - Crypto quy đổi `timestamp_ms` sang ngày/giờ UTC, giữ mẫu có `timestamp_ms` lớn nhất mỗi giờ, ép kiểu số (`pd.to_numeric`) tránh xung đột `Decimal * float`, ghép tỷ giá `USD/VND` đúng ngày (thiếu tỷ giá lưu SQL `NULL`).
- **Load (`pipelines/load.py`):**
  - Đọc `staging`, quy đổi giá cổ phiếu sang VND theo `STOCK_PRICE_UNIT` (`thousand_vnd` mặc định `× 1000`, `vnd` là `× 1`; ghi `WARNING` nếu `close_price >= 1000` khi dùng `thousand_vnd`).
  - Chọn mẫu giờ lớn nhất mỗi ngày UTC cho crypto.
  - Gộp stock + crypto, tính `price_change_pct` theo từng nhóm `(asset_type, symbol)` để tránh trùng mã giữa cổ phiếu và coin, rồi batch UPSERT theo khóa `(date, asset_type, symbol)`.
- **Validate (`pipelines/validate.py`) — 6 kiểm tra:**
  1. `check_row_counts`: cả 7 bảng đều có dữ liệu (`> 0`).
  2. `check_nulls`: không có `NULL` ở các cột khóa và cột số bắt buộc.
  3. `check_valid_values`: giá/tỷ giá `> 0`, OHLC hợp lệ, `volume >= 0`, `hour` trong `0..23`, `symbol` thuộc danh sách cấu hình dùng chung (`pipelines/config.py`).
  4. `check_expected_symbols`: đảm bảo có đủ tất cả mã cổ phiếu (`VNM`, `VCB`, `FPT`), crypto (`BTC`, `ETH`) và cặp tỷ giá (`VND`, `EUR`, `JPY`).
  5. `check_row_consistency`: đối chiếu business key hai chiều (`EXCEPT`) cho `raw ↔ staging` (stock, crypto theo giờ UTC dùng phép chia nguyên `timestamp_ms / 1000`, FX) và `staging ↔ analytics` (stock, crypto).
  6. `check_freshness`: kiểm tra tuổi dữ liệu mới nhất; cảnh báo `WARNING` mặc định và fail khi `STRICT_FRESHNESS=true`.

Mỗi lệnh `upsert_dataframe` chạy trong một transaction riêng (chia chunk 1.000 dòng/batch để không chạm giới hạn tham số bind của PostgreSQL); toàn bộ pipeline không bọc chung 1 transaction duy nhất.

## Giới hạn hiện tại

1. Incremental áp dụng ở bước fetch cổ phiếu; Transform/Load tính lại toàn bảng (phù hợp với quy mô vài nghìn dòng vì đảm bảo `price_change_pct` luôn chính xác khi backfill ngày cũ).
2. Giá crypto cuối ngày dựa trên mẫu thu được; ngày UTC đang diễn ra có thể thay đổi ở lượt chạy tiếp theo.
3. Nguồn tỷ giá miễn phí chỉ trả snapshot mới nhất, tích lũy dần qua các lượt chạy nên những ngày lịch sử chưa có tỷ giá sẽ để `close_price_vnd = NULL`.
4. Airflow runtime chưa đóng gói trong `docker-compose.yml` (mới có DAG file và unit test kiểm tra cấu trúc/wiring).
5. Chưa có bảng audit log (`pipeline_runs`) hay tool migration tự động như Alembic (hiện quản lý bằng SQL migration idempotent trong `sql/migrations/`).
