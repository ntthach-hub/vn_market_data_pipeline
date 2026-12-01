# Data flow

Sơ đồ phản ánh code hiện tại; mũi tên là luồng dữ liệu, không phải foreign key.

```mermaid
flowchart TD
    VN[VNStock: VNM, VCB, FPT] --> ES[Extract stock: MAX time per symbol]
    CSV[Historical stock CSV: VNM, VCB, FPT] --> CS[Read and validate stock files]
    CG[CoinGecko: BTC, ETH] --> EC[Extract crypto: rolling 30 days]
    FX[ExchangeRate API: USD to VND, EUR, JPY] --> EF[Extract latest exchange rates]

    subgraph RAW[PostgreSQL raw]
        RS[stock_prices]
        RC[crypto_prices]
        RF[exchange_rates]
    end
    ES -->|UPSERT symbol, time| RS
    CS -->|UPSERT symbol, time| RS
    EC -->|UPSERT symbol, timestamp_ms| RC
    EF -->|UPSERT base, target, date| RF

    RS --> TS[Normalize date and symbol; deduplicate]
    RC --> TC[UTC date and hour; latest sample per hour]
    RF -->|USD/VND for the same date| TC
    RF --> TF[Normalize date and currency codes; deduplicate]

    subgraph STAGING[PostgreSQL staging]
        SS[stock_prices]
        SC[crypto_prices]
        SF[exchange_rates]
    end
    TS -->|UPSERT symbol, date| SS
    TC -->|UPSERT symbol, date, hour| SC
    TF -->|UPSERT base, target, date| SF

    SS --> LS[Daily stock close and volume; VND = close x 1000]
    SC --> LC[Last observed price per UTC day]
    LS --> MERGE[Concatenate; sort by symbol/date; calculate pct_change]
    LC --> MERGE
    MERGE -->|UPSERT date, symbol| A[analytics.daily_market_summary]
    A --> V[Validate after loading]
    RAW -.-> V
    STAGING -.-> V
```

## Thứ tự chạy

`main.py`: `run_extract()` → `run_transform()` → `run_load()` → `run_validate()`.

- Extract: stock qua API lấy từ ngày cuối đã có, hoặc 365 ngày khi chưa có dữ liệu. Nếu đặt `STOCK_CSV_DIR`, stock đọc lại toàn bộ các CSV và UPSERT theo mã/ngày. Crypto lấy lại 30 ngày. FX lấy snapshot mới nhất. Với CoinGecko và ExchangeRate-API, mỗi yêu cầu có timeout kết nối 5 giây và timeout đọc 20 giây. Lỗi kết nối, timeout và HTTP 500, 502, 503, 504 được thử lại tối đa hai lần. HTTP 429 và các lỗi 4xx khác dừng và báo nguồn lỗi.
- Transform: đọc toàn bộ raw, giữ mẫu crypto có timestamp lớn nhất trong mỗi giờ UTC và ghép tỷ giá USD/VND đúng ngày. Khi thiếu tỷ giá, giá USD được giữ và giá VND lưu SQL `NULL`. UPSERT kết quả sang staging.
- Load: đọc toàn bộ staging, chọn giá crypto của mẫu cuối đã thu thập trong mỗi ngày UTC, tính thay đổi giá theo mã rồi UPSERT sang analytics.
- Validate: yêu cầu 7 bảng không rỗng; kiểm tra một số cột NULL, giá trị và symbol; so khớp business key cổ phiếu raw/staging theo hai chiều.

Các bước ghi theo transaction từng lần UPSERT; toàn bộ pipeline chưa phải một transaction. Validation chạy sau khi ghi nên lỗi validation không tự rollback những dữ liệu đã commit.

## Giới hạn hiện tại cần cải thiện

1. Incremental chỉ áp dụng khi fetch stock; Transform/Load vẫn xử lý toàn bộ dữ liệu.
2. Giá crypto cuối ngày dựa trên mẫu thu được. Ngày UTC đang diễn ra có thể chưa đủ mẫu và giá sẽ thay đổi khi có quan sát mới.
3. Nguồn tỷ giá hiện cung cấp snapshot mới nhất. Dữ liệu tỷ giá tích lũy qua các lượt nạp, nên những ngày chưa có tỷ giá sẽ thiếu giá VND.
4. Validation chưa kiểm tra freshness, đủ symbol, consistency crypto/FX/analytics hoặc toàn bộ tính hợp lệ OHLC.
5. Chưa có scheduler, run history hay migration runner.

Các giới hạn trên được ghi lại để tránh mô tả rộng hơn hành vi thực tế khi đưa project vào CV.
