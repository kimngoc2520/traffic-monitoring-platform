# Bàn giao Silver TomTom & Weather

## 1. Mục tiêu và phạm vi

Nhánh `mth/silver-r2-kafka`: triển khai pipeline Silver dùng chung cho TomTom và
Weather, chạy local WSL hoặc Docker Desktop; chuẩn bị điểm tích hợp Camera/Gold.
Trong lượt dọn dẹp này không đổi schema, data contract, logic nghiệp vụ hoặc
cấu hình tài nguyên; không chạy pipeline, truy cập R2/Kafka hay thay đổi volumes.

Git tại thời điểm review: HEAD `6e6f372`, trùng tracking ref
`origin/mth/silver-r2-kafka` đang có ở local. So với merge-base với `origin/main`
có 79 file thay đổi qua 3 commits, gồm cả Raw → Bronze của teammate. Chưa fetch
remote nên đây không phải xác nhận trạng thái server mới nhất. Working tree còn
các thay đổi triển khai chưa commit; không checkout, commit, push hoặc merge.

Dọn cache Python/pytest/Ruff; giữ checkpoints local, dữ liệu, môi trường Python,
collector, Bronze Worker, Camera và các scaffold của teammate. Không gộp module:
reader, producer, capture, quality và sink có trách nhiệm khác nhau. Các dependency
trong requirements đều còn được code/notebook/tooling sử dụng nên được giữ lại.
`env.sample` là file cấu hình local có credentials, được ignore cùng `env.*`;
không thay nội dung. Chỉ `.env.example` là template cấu hình được chia sẻ.

## 2. Kiến trúc và luồng xử lý

```text
R2 Bronze: data.jsonl + _SUCCESS.json
 → bronze_reader: readiness, paginator, đọc JSONL có pin ETag
 → bronze: Kafka producer, key event_id, chờ toàn bộ ACK
 → Kafka → kafka_source: Spark Structured Streaming, availableNow
 → R2 checkpoint: immutable batch attempts + receipts
 → processor + quality: validation, normalization, dedup toàn ngày, features
 → S3A Parquet staging → validation → create-only publish → read-back
 → schema metadata + quality report + processing log → _SUCCESS.json cuối cùng
```

`silver.py` điều phối chung cho CLI, Docker và notebook pipeline. Không cần
MinIO, Elasticsearch hoặc Spark master/worker cho Silver local hiện tại; các
service/volume legacy vẫn được giữ cho thành phần khác.

## 3. Cây thư mục rút gọn

```text
Makefile / docker-compose.yml / requirements.txt / pyproject.toml
infra/docker/Dockerfile.spark
configs/{app,locations}.yaml
src/storage/{r2_client,r2_storage}.py
src/streaming/
  silver.py / bronze.py / kafka_source.py
  common/{bronze_reader,keys,quality,sink}.py
  processors/{tomtom,weather}_processor.py
  schema/{common,tomtom,weather,traffic_count}_schema.py
notebooks/{bronze_to_silver,explore_silver}.ipynb
tests/test_{schema,deduplication}.py
tests/unit/test_silver_{schema_contract,tomtom,weather}.py
docs/architecture/data_contract.md
```

Raw → Bronze nằm trong `bronze-worker/`; collector ở `src/ingestion/` và
`infra/cloudflare/collector/`; Camera ở `src/vision/`. Giữ nguyên các thành phần này.

## 4. Các file quan trọng

Các đường dẫn dưới `streaming/` trong bảng đều có tiền tố `src/`.

| File | Trách nhiệm | Input | Output |
| --- | --- | --- | --- |
| `src/storage/r2_client.py` | Khởi tạo boto3 từ runtime env | Cấu hình R2 local | S3 client, không tự gọi API |
| `src/common/config.py` | Load/validate cấu hình dùng chung | YAML và env | Settings/runtime env |
| `streaming/silver.py` | CLI, chọn ngày/source/env, điều phối, identity/retry/recovery | Bronze, config, checkpoint | Trạng thái từng partition, Silver và metadata khi bật write |
| `streaming/common/bronze_reader.py` | Discovery/readiness, streaming JSONL và integrity | Bronze marker + data.jsonl | BronzeObject, fingerprint, iterator bytes |
| `streaming/bronze.py` | Kiểm tra topic/cluster, produce và chờ ACK | Bronze iterator + event_id | Kafka messages, offsets và metrics |
| `streaming/kafka_source.py` | readStream và capture availableNow | Topic + frozen offsets | raw_json DataFrame, batch receipts và metrics |
| `streaming/common/keys.py` | Khai báo event_id và join key | Quy ước contract | Constants; helper join_key tùy chọn, không thêm cột Silver |
| `streaming/common/quality.py` | Parse envelope, validation/dedup, coverage/read-back | DataFrame + rules/schema | Valid/quarantine, thống kê và lỗi validation |
| `streaming/processors/tomtom_processor.py` | Parse flow, cleaning và speed_ratio | raw_json + data_mode | Valid, quarantine, duplicate count |
| `streaming/processors/weather_processor.py` | Parse thời tiết, chuẩn hóa đơn vị, features UTC | raw_json + data_mode | Valid, quarantine, duplicate count |
| `streaming/schema/common_schema.py` | Kiểu envelope metadata/content | Contract Bronze | StructType cho parser |
| `streaming/schema/tomtom_schema.py` | Contract Silver TomTom | Quy ước schema | 22 cột theo thứ tự cố định |
| `streaming/schema/weather_schema.py` | Contract Silver Weather | 48 cột + 3 lineage + bronze_schema_version | 52 cột theo thứ tự cố định |
| `streaming/common/sink.py` | Lock, metadata, S3A write, create-only publish | DataFrame/staged files/JSON | Parquet, inventory, JSON; local adapter cho tests |
| `infra/docker/Dockerfile.spark` | Đóng gói Python/Java/connectors và src/configs | requirements + source | Image spark-app |
| `docker-compose.yml` | Cấu hình network, Kafka và profile silver | Runtime env | Các service local |
| `Makefile` | Validate tham số, chờ Kafka healthy, gọi CLI | DATE hoặc START/END, SOURCE, ENV | Logs trực tiếp và exit status |
| `notebooks/bronze_to_silver.ipynb` | Kiểm tra từng công đoạn bằng module chung | Config và Bronze/Silver | Preview/metrics; write phải bật flags rõ ràng |
| `notebooks/explore_silver.ipynb` | Khám phá Parquet read-only trong RAM | R2 marker/Parquet/metadata | Bảng DQ, coverage, chẩn đoán join, biểu đồ tùy chọn |

`src/storage/r2_storage.py` vẫn phục vụ tiện ích storage khác; không gộp vào
sink dành riêng cho Silver. `traffic_count_schema.py` còn là scaffold Camera.

## 5. Cơ chế kỹ thuật

- **Keys:** Kafka key và dedup key là `event_id`, bắt buộc chuỗi nonblank, mã hóa
  UTF-8. Join key là `data_mode + dataset_id + mapping_version + location_id +
  scheduled_ts`. Không thêm cột string join_key/observation_id vào Silver.
  Contract ba trường cũ thiếu data_mode/mapping_version; code hiện dùng năm
  trường như `docs/architecture/data_contract.md`, không đổi trong lượt này.
- **Timestamp/schema:** giữ timestamp UTC và scheduled_ts gốc, kể cả giây khác 0;
  slot tạm chỉ dùng coverage/chẩn đoán. Không impute event_ts TomTom bị thiếu.
  Nullability Parquet có thể rộng hơn schema logic; validator kiểm tra tên,
  thứ tự, data types và null thực tế của các cột bắt buộc.
- **Validation/cleaning:** schema/type, metadata, source/env, timestamp, finite
  numbers, ranges và units. TomTom cho phép free_flow_speed null/0 và trả ratio
  null. Weather đổi inch → mm, m/s → km/h khi có nhãn; đơn vị không hỗ trợ bị
  quarantine. `is_raining = rain > 0`; các time features dùng UTC.
- **Dedup:** chạy trên toàn ngày sau khi capture hết các batches. Event_id trùng
  cùng parsed envelope được loại lặp; khác nội dung bị quarantine. Xung đột
  composite key cũng bị quarantine. Các giá trị thời tiết bằng nhau ở hai thời
  điểm khác nhau không tự bị coi là duplicate. Input = valid + invalid + removed.
- **Checkpoint/recovery:** query identity ổn định theo env/source/ngày, fingerprint
  ETag+size, versions và config; bootstrap host/container không làm đổi identity.
  Khi resume kiểm tra cluster ID. Chỉ đọc batch attempts được receipt tham chiếu;
  batch replay có receipt không append lại. Không xóa orphan attempts tự động.
- **Locks:** conditional create theo source/ngày, không tự steal theo TTL. Stale
  lock cần operator xác nhận writer đã dừng rồi dùng `--recover-lock-owner`
  với owner chính xác và `--write`. Recovery đọc owner và ETag từ cùng GET rồi
  conditional DELETE; không tự kiểm tra process liveness.
- **Idempotency:** complete partition có marker/inventory/fingerprint/report/schema
  hợp lệ được skip. Không overwrite output lạ, input đã đổi hoặc metadata mâu
  thuẫn. Publisher dùng conditional create từng object, không giả định rename
  directory atomic. Marker cuối chỉ được tạo sau capture commit và read-back.
  Không tuyên bố exactly-once cho mọi tình huống lỗi.
- **Lineage:** raw_uri, bronze_uri, processed_at, processing_run_id, schema_version;
  Weather có thêm bronze_schema_version. Workload/run ID ổn định khi retry;
  log ghi input fingerprint và output inventory. Migration legacy yêu cầu bằng
  chứng progress log thực tế, không dựng lại checkpoint lịch sử.

## 6. Output R2

```text
{sample-traffic|real-traffic}/
  bronze/<source>/date=YYYY-MM-DD/{data.jsonl,_SUCCESS.json}  # chỉ đọc
  silver/
    <source>/date=YYYY-MM-DD/{part-*.snappy.parquet,_SUCCESS.json}
    _metadata/
      schema/<source>_schema.json
      quality_reports/<source>/date=YYYY-MM-DD/quality_report.json
      processing_logs/<source>/date=YYYY-MM-DD/run_*.json
      processing_logs/checkpoints/<source>/date=YYYY-MM-DD/
        lock.json
        <query_id>/
          workload.json / start_offsets.json / produced.json
          spark/{metadata,offsets/,commits/,sources/}
          batch_data/<batch>/<attempt>/part-*.parquet
          batches/<batch>.json
          output_attempts/<attempt>/part-*.snappy.parquet
          output_intent.json / publication.json
          quarantine/<attempt>/  # nếu có invalid records
```

Không partition riêng theo location. `_SUCCESS.json` có chín trường: source,
date, batches, records, images, bytes, publishedAt, processing_run_id,
schema_version. TomTom/Weather images=0. `_SUCCESS` legacy có thể còn tồn tại;
không coi marker cũ tương đương marker JSON hợp lệ. Test namespace của API nằm
riêng dưới checkpoints/<source>/tests/<test_id>/, không phải output chính thức.

## 7. Cách sử dụng

Tạo `.env` theo `.env.example`, cài requirements và optional dev tools nếu dùng
notebook (`pip install -r requirements.txt` và `pip install -e '.[dev]'`).
Không đưa credentials vào source, notebook output hoặc image.

```bash
make help
make silver-build                         # chỉ build khi cần
make silver-dry DATE=2026-12-17            # chỉ đọc R2 để lập kế hoạch
make silver START=2026-12-17 END=2026-12-22 # write; hai đầu mốc inclusive
make silver DATE=2026-12-17 SOURCE=tomtom
make silver DATE=2026-12-17 SOURCE=weather ENV=sample
make status
make logs
make kafka-stop                           # giữ volume
```

Mặc định SOURCE=all (TomTom/Weather), ENV=sample. Chỉ đổi ENV=real có chủ ý.
`make silver` khởi động/chờ Kafka healthy, không tự rebuild, giữ Kafka sau run;
container spark-app tự xóa bằng --rm, hiển thị log và tổng thời gian qua `time`.
GNU Make trả lỗi recipe bằng exit 2 và in mã lỗi Docker gốc. Make mặc định là help;
thiếu ngày bị từ chối. Dry-run không tạo SparkSession/produce/write nhưng cần R2
read access. Compose vẫn yêu cầu MINIO_ROOT_PASSWORD khi parse service legacy.

Spark UI: http://localhost:4040 khi SparkSession đang chạy; override host port bằng
`UI_PORT=4041`. Make publish `127.0.0.1:<UI_PORT>:4040`; Spark UI enabled/port 4040
trong builder. Compose dùng SPARK_LOCAL_IP=0.0.0.0 cho listener, giữ driver RPC
loopback khi local. Dry-run hoặc skip trước Spark không có UI.

Pipeline notebook: `TEST_WRITE=False`, `ENABLE_PRODUCER=False` mặc định;
preview dùng module chung. Explorer: chọn SOURCE, START_DATE/END_DATE,
LOCATION_ID, DISPLAY_COLUMNS, LIMIT; chỉ boto3 → BytesIO → Pandas/PyArrow, không
Spark/Java/Kafka/Docker hoặc Parquet local. REQUIRE_SUCCESS=True mặc định bỏ qua
partition chưa hoàn tất/legacy; MAX_DOWNLOAD_MB giới hạn tổng bytes tải vào RAM,
LIMIT chỉ giới hạn hiển thị. Có hỗ trợ đọc Camera metadata/detections thực tế nếu
có, không tạo dữ liệu giả; slot join trong explorer chỉ là chẩn đoán, không đổi key.

## 8. Kiểm thử, giới hạn và bước tiếp theo

**Đã chạy trong lượt cleanup:**

- 35 tests passed trong 6,39 s: reader/paginator/ETag/truncated body, mock Kafka
  event_id/ACK, identity host/container, locks/recovery/race, schema contract,
  common config/timestamp/validation/logger và project config. Không gọi
  SparkSession, R2 hoặc Kafka thật; nhóm project config không là integration E2E.
- GNU Make 4.3: 10 trường hợp tham số sai bị từ chối trước Docker; Docker mock
  xác nhận ngày/range/source/env/UI, dry-run không khởi động Kafka, lỗi Docker
  được truyền về Make. Tám targets qua make -n và bash -n; help/default an toàn.
- Docker Compose profile silver config --quiet hợp lệ, không tạo containers.
- Ruff check toàn bộ src/tests đạt; format check 32 file liên quan đạt;
  pip check không có dependency bị thiếu/xung đột, git diff --check đạt.
  Import 16 module Silver/config/storage với network bị chặn và không có Spark
  context; internal import paths trong 57 file source đều tồn tại.
- Hai notebooks parse thành công: Bronze 25 code cells, Explorer 34 code cells.
  Không execute notebook trong lượt này; Explorer mở rộng chưa được Run All.

Báo cáo triển khai trước đây ghi nhận E2E sample ngày 13–15/12 và thử recovery
cô lập. Các raw logs `/tmp/phase2-*.log` được dẫn trước đây không còn trong môi
trường review này; lượt cleanup không đọc R2 để đối chiếu lại. Vì vậy không giữ
các bảng số đo hoặc tuyên bố E2E được xác minh mới trong báo cáo bàn giao này.
Khi cần xác nhận tình trạng dữ liệu hiện tại, đối chiếu marker, quality report,
processing log và inventory trên R2 trong một lượt kiểm tra được cho phép riêng.
Smoke HTTP 200 Spark UI cũng không được chạy lại trong lượt cleanup.

Baseline từ code: Kafka 3.9.1, 1 broker, topic mặc định 1 partition/RF=1;
Spark 3.5.5, Java 17, Hadoop AWS 3.3.4, local[2], shuffle=2, availableNow,
maxOffsets chưa đặt, output coalesce tối đa 1 file Snappy. Không đo lại input
partitions, latency, throughput, CPU/RAM hoặc benchmark trong lượt này.
Processing log có startup Spark riêng; E2E từng partition kết thúc sau Parquet
read-back, trước PUT metadata/marker, không gồm startup. R2 read nằm trong produce
wall; capture gồm batch staging. Không cộng các khoảng lồng nhau thành tổng.

Giới hạn và kế hoạch:

- Publisher giữ mỗi file trong RAM, mặc định tối đa 128 MiB/file; chưa có retention
  Kafka/staging/checkpoints. Không dọn những dữ liệu này như cache local.
- Hard kill cần stale-lock recovery thủ công; chưa có bằng chứng hiện tại cho
  kill -9, mọi lỗi mạng/object corruption hoặc host↔Docker failover query dở dang.
  Normal lock release còn kiểm tra owner rồi DELETE riêng; cần giữ điều kiện
  operator không recover writer đang hoạt động, tránh race với writer mới.
- Các cảnh báo BlockManager/heartbeater từng được ghi trong báo cáo cũ chưa được
  tái hiện/chẩn đoán ở đây. Không coi cleanup là đã sửa cảnh báo runtime đó.
- Camera: teammate chốt schema/processor và đăng ký SOURCES, validation, tests;
  dùng image vision riêng. SOURCE=all hiện chưa chạy Camera.
- Gold: cần thống nhất semantics timestamp/coverage và cardinality join trên năm
  trường trước khi triển khai; không tự thay scheduled_ts bằng slot để tăng match.
- Orchestration: gọi lại CLI/exit code/lock/retry hiện có; chưa cài scheduler.
- Cloud/distributed và benchmark nhiều cấu hình chưa triển khai. Có sẵn env
  SPARK_MASTER, SPARK_SHUFFLE_PARTITIONS, MAX_OFFSETS_PER_TRIGGER,
  SILVER_OUTPUT_FILES, KAFKA_NUM_PARTITIONS/KAFKA_REPLICATION_FACTOR để thử sau;
  không tự repartition topic đang tồn tại hoặc đổi config khi resume workload.
