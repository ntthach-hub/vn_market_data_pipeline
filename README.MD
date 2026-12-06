# VN Market Data Pipeline

[![CI](https://github.com/ntthach-hub/vn_market_data_pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ntthach-hub/vn_market_data_pipeline/actions/workflows/ci.yml)

Batch ETL với Python 3.12, Pandas, SQLAlchemy, PostgreSQL 15, Docker Compose, Airflow DAG và GitHub Actions CI. Pipeline nạp giá cổ phiếu Việt Nam (`VNM`, `VCB`, `FPT`), giá crypto (`BTC`, `ETH`) và tỷ giá (`USD` → `VND`, `EUR`, `JPY`) vào 7 bảng trong 3 schema.

```text
(EasyStock JSON / OHLCV CSV / Vnstock 6) + CoinGecko + ExchangeRate-API
    → Extract → raw → Transform → staging → Load → analytics → Validate
```

[ERD và khóa của 7 bảng](docs/data-model.md) · [Luồng dữ liệu, logic và giới hạn](docs/data-flow.md) · [Nhật ký phát triển](docs/development-log.md)

## Chạy nhanh với Docker Compose

Pipeline hỗ trợ 3 nguồn cổ phiếu theo thứ tự ưu tiên: `STOCK_SOURCE=easystock` → `STOCK_CSV_DIR` → `VNSTOCK_SOURCE`. BTC, ETH (CoinGecko) và tỷ giá (ExchangeRate-API) lấy qua API công khai, không cần API key.

1. Mở Docker Desktop. Nếu chưa có `.env`, chạy `Copy-Item .env.example .env` trên PowerShell và điền `DB_PASSWORD`.
2. Chọn 1 cách nạp cổ phiếu trong `.env`:
   - **Cách A — Tự động qua EasyStock JSON (khuyên dùng, không cần API key):** đặt `STOCK_SOURCE=easystock`. Pipeline tự nạp incremental từ `MAX(time)` của từng mã (hoặc 365 ngày gần nhất nếu bảng còn trống).
   - **Cách B — Từ file CSV lịch sử (tái lập offline cho cổ phiếu):** để `STOCK_SOURCE=` trống, đặt `STOCK_CSV_DIR=data/stocks`, và lưu `FPT.csv`, `VCB.csv`, `VNM.csv` (ví dụ từ [EasyStock](https://easystock.vn/easystock-download.html)) với tiêu đề `Ticker,Date,Open,High,Low,Close,Volume`, ngày `YYYY-MM-DD`, giá tính theo nghìn đồng. Thư mục `data/` được Git bỏ qua và chỉ mount read-only vào container.
3. Chạy database và pipeline:

```powershell
docker compose up -d --wait postgres
docker compose run --rm --build pipeline
```

> **Lưu ý khi nâng cấp database cũ:** `sql/create_table.sql` chỉ chạy khi khởi tạo Docker volume lần đầu. Nếu bạn đã có volume `postgres_data` cũ (dùng khóa `uq_summary_date`), chạy migration an toàn không mất dữ liệu trước khi chạy pipeline mới:
>
> ```powershell
> Get-Content sql/migrations/001_harden_constraints.sql | docker compose exec -T postgres psql -U postgres -d vn_market_db -v ON_ERROR_STOP=1
> ```

Mặc định `postgres` mở port `5434` ra máy host (`DB_HOST_PORT=5434`) để kết nối từ pgAdmin/DBeaver. Nếu chạy `python main.py` trực tiếp ngoài Docker, đặt `DB_HOST=localhost` và `DB_PORT=5434`.

Khi log báo `Pipeline complete`, kiểm tra dữ liệu tổng hợp trong `vn_market_db`:

```sql
SELECT asset_type, symbol, COUNT(*) AS rows,
       MIN(date) AS first_date, MAX(date) AS last_date
FROM analytics.daily_market_summary
GROUP BY asset_type, symbol
ORDER BY asset_type, symbol;
```

### Quy ước dữ liệu & cấu hình bổ sung

- **Đơn vị giá cổ phiếu:** Mặc định `STOCK_PRICE_UNIT=thousand_vnd` (`close_price_vnd = close_price * 1000`). Nếu dùng nguồn Open API trả thẳng VND, đặt `STOCK_PRICE_UNIT=vnd`. Pipeline ghi cảnh báo `WARNING` nếu phát hiện `close_price >= 1000` khi đang dùng `thousand_vnd`.
- **Giá crypto & tỷ giá:** Giá crypto theo ngày là mẫu cuối cùng thu thập được trong ngày UTC. `close_price_vnd` chỉ được quy đổi khi có tỷ giá `USD/VND` đúng ngày; ngày thiếu tỷ giá giữ giá USD và lưu `NULL` ở `close_price_vnd`.
- **Kiểm tra độ mới dữ liệu (`freshness`):** Mặc định ghi `WARNING` khi dữ liệu cũ hơn ngưỡng (để không làm lỗi các snapshot CSV lịch sử). Đặt `STRICT_FRESHNESS=true` khi chạy định kỳ để fail bước Validate nếu dữ liệu quá cũ.
- **Logging:** Dùng module `logging` chuẩn của Python (tùy chỉnh qua `LOG_LEVEL`, mặc định `INFO`).

## Orchestration (Airflow DAG)

File [dags/vn_market_pipeline_dag.py](dags/vn_market_pipeline_dag.py) định nghĩa DAG `vn_market_data_pipeline` chạy hằng ngày lúc `11:00 UTC` (`18:00 Asia/Ho_Chi_Minh`, `catchup=False`, `max_active_runs=1`, `retries=2`, `execution_timeout=30m`), tương thích import của cả Airflow 2.x và 3.x:

```text
extract_stocks ─┐
extract_crypto ─┼─► transform ─► load ─► validate
extract_fx     ─┘
```

Airflow runtime không được đóng gói sẵn trong `docker-compose.yml` để giữ môi trường chạy nhẹ; cấu trúc và wiring của DAG được kiểm tra tự động trong [tests/test_dag_structure.py](tests/test_dag_structure.py).

## Kiểm thử và CI

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) chạy tự động 2 job trên mỗi push/PR vào `main`/`master`:

1. **`unit-and-lint`:** `compileall`, `ruff` static check (`E9,F63,F7,F82,F401,B006`), bộ unit/regression test (mock + SQLite, cô lập biến môi trường qua `tests/conftest.py`), và `docker compose config`.
2. **`postgres-integration`:** Dựng service `postgres:15`, chạy [tests/test_postgres_integration.py](tests/test_postgres_integration.py) kiểm tra `create_table.sql` idempotent, migration `001_harden_constraints.sql` từ schema cũ, batch UPSERT idempotency qua 2 lượt chạy, giữ nguyên `created_at` khi update, và `CHECK` constraints thực tế.

Chạy test cục bộ (sau khi cài `pip install -r requirements-dev.txt`):

```powershell
# Unit & regression tests (không cần PostgreSQL, không gọi API thật)
python -m pytest tests -v -m "not integration"

# Smoke test thủ công 3 nguồn dữ liệu (không ghi DB)
python scripts/smoke_test_apis.py
```

### Kết quả kiểm chứng dữ liệu thật (snapshot 20/11/2026)

Luồng CSV kết hợp API đã chạy thành công hai lần liên tiếp trong dự án Compose kiểm thử riêng `vietnam-stock-verify`:

| Đầu ra | Lượt 1 | Lượt 2 |
|---|---:|---:|
| Giá cổ phiếu trong `raw` và `staging` | 747 | 747 |
| Quan sát crypto trong `raw` | 1.442 | 1.443 |
| Bản ghi crypto theo giờ trong `staging` | 1.440 | 1.440 |
| Cặp tỷ giá trong `raw` và `staging` | 3 | 3 |
| Dòng tổng hợp trong `analytics` | 809 | 809 |

- Cổ phiếu có 249 dòng mỗi mã (`20/11/2025` → `20/11/2026`), crypto có 62 dòng theo ngày cho BTC và ETH, 0 khóa trùng sau lượt 2.
- Cả 62 dòng crypto khớp mẫu cuối ngày UTC; 2 dòng có tỷ giá đúng ngày được quy đổi sang VND và 60 dòng còn lại giữ `NULL` ở cột `close_price_vnd`.
- Nhánh Open API qua Vnstock 6 vẫn cần API key để xác minh thực tế.

<details>
<summary>Tùy chọn lấy cổ phiếu qua Open API (Vnstock 6)</summary>

Để trống `STOCK_SOURCE` và `STOCK_CSV_DIR`, đặt `VNSTOCK_SOURCE` (`ssi`, `dnse`, `fhsc`, hoặc `tcbs`) cùng các khóa tương ứng trong `.env`. TCBS cần phiên OTP. Nhánh này nạp incremental từ ngày mới nhất đã lưu theo từng mã; nếu nguồn trả giá theo đơn vị VND (không phải nghìn đồng), đặt thêm `STOCK_PRICE_UNIT=vnd`. [Hướng dẫn thiết lập khóa Vnstock 6](https://vnstocks.com/docs/vnstock/v6/cai-dat).

</details>
