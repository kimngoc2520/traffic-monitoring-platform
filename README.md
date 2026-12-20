# Traffic Monitoring Platform

Hệ thống giám sát giao thông và dự đoán ùn tắc tại TP. Hồ Chí Minh. Đây là nền tảng chuẩn bị cho pipeline Big Data. Các module thu thập, xử lý streaming, phục vụ và học máy vẫn là skeleton, chưa chạy nghiệp vụ.

## Technology stack

- Python 3.11 cho ingestion và application logic. Spark 3.5.5 không dùng Python 3.13.
- TomTom Traffic API cho Track A.
- Apache Kafka 3.9.1 cho streaming.
- Apache Spark 3.5.5 Structured Streaming cho xử lý phân tán.
- MinIO cho Data Lake (Bronze, Silver, Gold).
- Elasticsearch 8.17.3 cho serving và Kibana 8.17.3 cho dashboard.
- Docker Compose cho hạ tầng local.
- Pytest và Ruff cho kiểm thử và lint.

Track B (computer vision) là phần mở rộng tùy chọn. Track A không phụ thuộc Track B.

## Architecture decisions

- Thu thập tại 4 địa điểm, polling 10 phút.
- Mục tiêu dự đoán là `speed_ratio`, horizon 10, 20 và 30 phút.
- Phát hiện ùn tắc gồm threshold và EWMA. Ngưỡng số chưa có trong tài liệu, nên đang để trống.
- Medallion: Bronze, Silver, Gold trên MinIO. Elasticsearch là serving layer.
- Timestamp lưu UTC: `scheduled_ts`, `event_ts`, `fetched_ts`, `ingest_ts`.
- Spark checkpoint nằm trên Docker volume `spark_checkpoints`, không ghi vào MinIO.
- MVP không thêm Airflow, PostgreSQL hoặc Cassandra.

Bốn location của dataset `hcmc-traffic-v2` nằm trong `configs/locations.yaml`; tọa độ TomTom, camera, hướng và đoạn đường cần xác minh thực tế. Cloud collector và hướng dẫn vận hành nằm tại `infra/cloudflare/collector/README.md`.

## Repository structure

```text
configs/                 Cấu hình ứng dụng, địa điểm, TomTom
src/common/              Config, timestamp, validation, logging, threshold rule
src/ingestion/tomtom/    Skeleton collector (chưa triển khai)
src/streaming/           Skeleton Bronze / Silver / Gold (chưa triển khai)
src/analytics/           Skeleton dự đoán (chưa triển khai)
src/serving/             Skeleton Elasticsearch (chưa triển khai)
src/vision/              Skeleton Track B, không bắt buộc
infra/docker/            Image collector, Spark app, analytics; vision là tùy chọn
tests/unit/              Kiểm thử nền tảng
tests/integration/       Kiểm thử nạp cấu hình thật
.github/workflows/       CI: Ruff và pytest, không cần API key
```

## Prerequisites

- Python 3.11 (không dùng 3.13 cho phần sẽ chạy cùng Spark).
- Docker Desktop với Docker Compose v2.
- Tài khoản TomTom khi bắt đầu thu thập. Chưa cần key để chạy test.

Máy hiện tại có thể chỉ có Python 3.13. Phần nền tảng (config, test, lint) chạy được trên 3.13. Image ứng dụng và CI dùng 3.11.

## Environment setup

```powershell
copy .env.example .env
```

Sửa `.env` trên máy local. Không commit file này. `TOMTOM_API_KEY=YOUR_TOMTOM_API_KEY` là placeholder và bị từ chối khi code yêu cầu key thật.

Kafka trên máy host dùng `localhost:29092`. Process trong Docker network dùng `kafka:9092`.

`MINIO_ROOT_USER` và `MINIO_ROOT_PASSWORD` trong `.env.example` là mật khẩu local mặc định của Compose, không phải credential production.

## Installation

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Nếu chưa cài Python 3.11, có thể cài dependency và chạy pytest bằng Python 3.13 cho riêng giai đoạn nền tảng này.

## Docker startup

Hạ tầng Track A:

```powershell
docker compose up -d
docker compose ps
```

Các cổng local:

| Service | URL hoặc cổng |
| --- | --- |
| Kafka (từ máy host) | `localhost:29092` |
| MinIO API | http://localhost:9000 |
| MinIO console | http://localhost:9001 |
| Elasticsearch | http://localhost:9200 |
| Kibana | http://localhost:5601 |
| Spark master UI | http://localhost:8080 |
| Spark worker UI | http://localhost:8081 |

Dừng hạ tầng:

```powershell
docker compose down
```

Image `collector`, `spark-app` và `analytics` nằm trong profile `application`. Chúng chỉ kiểm tra runtime nền tảng, chưa chạy pipeline. Không cần bật profile này để dùng Kafka, MinIO, Elasticsearch, Kibana và Spark.

```powershell
docker compose --profile application up --build collector
```

`infra/docker/Dockerfile.vision` không được Compose khởi động.

Elasticsearch trên Linux có thể cần `vm.max_map_count=262144` trên host. Điều này chưa được kiểm tra trên máy Windows trong giai đoạn chuẩn bị.

## Testing

```powershell
ruff check src tests
ruff format --check src tests
pytest
```

CI làm cùng các bước trên Python 3.11 và không gọi TomTom, Kafka, MinIO hay Elasticsearch.

## Implementation roadmap

1. Nền tảng: package, cấu hình, Docker, test, CI. Giai đoạn này dừng ở đây.
2. Module 1: TomTom collector, Kafka producer, lịch 10 phút. Cần tọa độ thật và API key.
3. Module 2: Spark Structured Streaming, Bronze, Silver, Gold, checkpoint trên volume `spark_checkpoints`.
4. Module 3: threshold và EWMA, feature `speed_ratio`, horizon 10/20/30 phút.
5. Module 4: ghi Elasticsearch và dashboard Kibana.
6. Track B: vision, chỉ khi Track A đã chạy độc lập.

`scripts/` vẫn là scaffold và chưa được dùng làm lệnh vận hành.
