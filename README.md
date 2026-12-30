# Traffic Monitoring Platform

Pipeline Silver Phase 2 chạy local WSL hoặc Docker Desktop:

`R2 Bronze → Python streaming reader → Kafka → Spark Structured Streaming → R2 Silver`

TomTom, Weather và Camera Metadata dùng hợp đồng Silver/Gold có schema, quality,
checkpoint, publication và recovery. Camera detections được giữ trong Gold theo
observation; chạy Silver Camera cần image/YOLO dependencies riêng. Cloudflare Collector
được giữ theo thay đổi từ main; chưa có scheduler hoặc cloud deployment.

Xem [báo cáo kiểm thử Phase 2](docs/report/SILVER_IMPLEMENTATION_NOTES.md) và
[data contract](docs/architecture/data_contract.md) để review kết quả và giới hạn.

## Chuẩn bị WSL

Python 3.11/3.12, Java 17, Docker Desktop và virtualenv:

```bash
sudo apt-get update
sudo apt-get install -y openjdk-17-jre-headless
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -e '.[dev]'
```

Mapping version 2 của bốn location thuộc dataset `hcmc-traffic-v2` nằm trong
`configs/locations.yaml`; tọa độ, camera, hướng và đoạn đường cần xác minh thực tế.
Cloud collector và hướng dẫn vận hành nằm tại
`infra/cloudflare/collector/README.md`. Gold hỗ trợ mapping version 1 cho sample
lịch sử và version 2 cho cấu hình real; xem [Gold implementation notes](docs/report/GOLD_IMPLEMENTATION_NOTES.md).

Copy `.env.example` thành `.env` nếu chưa có. Tái sử dụng `.env` hiện tại, không
commit hoặc in credentials. Cần R2 endpoint/access key/secret key, hai bucket lake
và Kafka bootstrap. `DATASET_ENV=sample` chọn `sample-traffic`; `real` chọn
`real-traffic`. Host dùng `localhost:29092`, container dùng `kafka:9092`.

```bash
docker compose up -d --no-recreate kafka
docker compose ps kafka
```

Pipeline mới không cần MinIO, Elasticsearch, Kibana hoặc Spark cluster. Các
service/volume cũ còn trong Compose để không ảnh hưởng phần khác; chỉ khởi động
service cần dùng. Không dùng `down -v` để sửa lỗi pipeline.

Spark 3.5.5 dùng Scala 2.12, Kafka connector 3.5.5 và hadoop-aws 3.3.4 (AWS SDK
bundle 1.12.262). Trên WSL Spark tải Maven lần đầu; cần Internet và Ivy cache có
quyền ghi. Có thể đặt `SPARK_CONNECTOR_JARS` là danh sách JAR phân cách dấu phẩy
hoặc thư mục chứa các connector đã cài để chạy offline. Docker cài JAR khi build.
Không dùng Java giải nén tạm từ Phase 1.

## CLI: backfill và incremental

Mặc định dry-run: chỉ discover/HEAD/GET R2, không tạo SparkSession, produce Kafka,
ghi R2 hoặc checkpoint. `--source all` hiện chỉ gồm TomTom và Weather.

```bash
python -m src.streaming.silver --source tomtom --date 2026-12-14 --env sample
python -m src.streaming.silver --source all --start-date 2026-12-14 --end-date 2026-12-15 --env sample --write
python -m src.streaming.silver --source all --all-dates --env sample --dry-run
```

Khoảng ngày inclusive. `--all-dates` dùng paginator và kiểm tra cả `data.jsonl`
và Bronze `_SUCCESS.json`. Kết quả từng partition có status planned/success/
skipped/failed. Exit code 1 nếu có partition failed, 0 nếu không có lỗi.
SparkSession được dùng lại giữa các ngày/nguồn trong cùng CLI invocation.

Sau khi review, người dùng có thể tự chạy 16–22/12:

```bash
python -m src.streaming.silver --source all --start-date 2026-12-16 --end-date 2026-12-22 --env sample --dry-run
# Chỉ tự bật sau khi kiểm tra kế hoạch:
python -m src.streaming.silver --source all --start-date 2026-12-16 --end-date 2026-12-22 --env sample --write
```

Trong lượt triển khai Phase 2, agent chỉ được phép produce/write các ngày
13–15/12/2026 trên sample-traffic; không chạy all-dates write hoặc real write.
Không có giới hạn ngày hardcode trong implementation để cản backfill sau này.

## Dữ liệu và metadata

```text
bronze/<source>/date=YYYY-MM-DD/{data.jsonl,_SUCCESS.json}
silver/<source>/date=YYYY-MM-DD/{part-*.snappy.parquet,_SUCCESS.json}
silver/_metadata/schema/<source>_schema.json
silver/_metadata/quality_reports/<source>/date=YYYY-MM-DD/quality_report.json
silver/_metadata/processing_logs/<source>/date=YYYY-MM-DD/run_<run_id>.json
silver/_metadata/processing_logs/checkpoints/<source>/date=YYYY-MM-DD/<query_id>/
```

Checkpoint prefix chứa Spark checkpoint, topic/start/end offsets, workload,
immutable micro-batch attempts và receipts, output intent và publication evidence.
Chỉ các file được receipt tham chiếu mới được đọc. Quarantine nằm trong logical
query prefix, không lẫn vào output chính thức. Không đọc Bronze `_checkpoint/`.
Các attempt bị gián đoạn được giữ lại để điều tra, không tự động xóa.

Producer dùng event_id UTF-8 làm Kafka key và đợi mọi ACK. Retry gửi lại vào cùng
topic/query; dedup theo event_id trên toàn bộ ngày sau khi capture hết tất cả
micro-batches. Conflict cùng event_id khác nội dung được quarantine với lý do;
composite key conflict cũng được báo. Weather bằng giá trị ở hai scheduled_ts
khác nhau vẫn là hai observation.

Primary/dedup/Kafka key: `event_id`. Composite join key đã chốt:
`data_mode + dataset_id + mapping_version + location_id + scheduled_ts`.
Không thêm string join_key vào Silver. `scheduled_ts` giữ nguyên UTC và giây;
`event_ts` nullable. Coverage chỉ dùng slot tạm theo polling interval trong
`configs/app.yaml`, báo thiếu slot/duplicate slot/partial-day riêng; không ép
mọi ngày phải đủ 576 dòng. Cột schema và source features giữ trong `schema/`
và `processors/`; không thêm feature Gold/ML.

`_SUCCESS.json` được tạo sau khi tất cả batches đã capture, Parquet đã ghi/đọc
lại và kiểm tra schema, uniqueness, lineage, quality, report, log. Marker gồm
source/date/batches/records/images/bytes/publishedAt/processing_run_id/schema_version.
Schema cùng nội dung được dùng lại giữa các ngày.

## Recovery và concurrency

Topic/query ID ổn định theo env/source/date, input fingerprint ETag+size,
processing/schema version và cấu hình. Retry phải dùng cùng cấu hình để tiếp tục
checkpoint. Không tự đổi partition của topic cũ. Đổi config sau khi đã bắt đầu
một ngày tạo logical query mới; không được dùng để ghi đè partition đang có.

- Output + marker + inventory/fingerprint hợp lệ: skip, không produce lại.
- Marker thiếu Parquet hoặc metadata không nhất quán: fail, không overwrite.
- Parquet thiếu marker nhưng có intent/receipts cùng workload: kiểm tra rồi hoàn
  thiện publish; unknown output bị chặn.
- Crash giữa batch write và Spark commit: receipt ngăn append trùng; attempt chưa
  có receipt không được đọc, replay tạo attempt mới và giữ evidence cũ.
- Publish không dùng directory rename: tạo từng object có điều kiện, kiểm tra
  lại, ghi metadata và marker sau cùng. Marker ngày luôn sau Spark checkpoint
  commit của capture, nên không có cửa sổ marker ngày trước capture commit.
- Bronze thay đổi: không skip hoặc tự overwrite; báo changed_input để review.

Lock object source/ngày tạo bằng conditional PUT. Lock luôn được nhả khi xử lý
exception bình thường. Hard kill có thể để stale lock: hệ thống fail closed,
không tự steal lock theo timeout từ một Spark job có thể vẫn đang chạy. Operator
phải xác nhận không còn writer và xử lý đúng lock owner trước khi resume; không
xóa Spark checkpoint hoặc output để vượt lỗi. Chưa khẳng định exactly-once.

Publisher create-only có giới hạn RAM mỗi file (mặc định 128 MiB,
`MAX_PUBLISH_FILE_BYTES`). Với file lớn hơn, tăng số output file hoặc review
multipart publisher trước khi chạy. Không tải Bronze về disk hoặc giữ cả JSONL
trong driver. Có thêm chi phí lưu Kafka batches/staging và GET/PUT trên R2.

Legacy Phase 1: giữ Parquet và `_SUCCESS`. Migration cần so sánh dữ liệu hiện có
với Bronze đã transform và log/lineage thật. `--legacy-evidence /path/progress.log`
chỉ dùng progress thực tế để chứng minh số batch lịch sử; thiếu bằng chứng thì
không bịa run ID/batches hoặc checkpoint. Marker JSON bổ sung không xóa marker cũ.

## Docker local

Có thể dùng GNU Make trong WSL Ubuntu (`sudo apt-get install make` nếu thiếu).
Chạy tại thư mục gốc, với Docker Desktop WSL integration đang bật và `.env`
hiện có. `make` hoặc `make help` chỉ hiển thị hướng dẫn.

```bash
make silver-build # Chỉ cần khi chưa có image hoặc source/dependencies thay đổi.
make silver-dry START=2026-12-17 END=2026-12-22
# Sau khi tự kiểm tra kế hoạch, chạy để ghi Silver:
make silver START=2026-12-17 END=2026-12-22
make silver DATE=2026-12-17 SOURCE=tomtom
make silver DATE=2026-12-17 SOURCE=weather UI_PORT=4041
make status
make logs
make kafka-stop
```

Mặc định `SOURCE=all`, `ENV=sample`, `UI_PORT=4040`, `KAFKA_TIMEOUT=240` giây;
có thể override trên dòng lệnh. Dùng `DATE` hoặc cả `START` và `END` (inclusive),
không kết hợp; thiếu ngày hoặc tham số không hợp lệ bị chặn trước khi gọi Docker.
`silver` tự khởi động Kafka bằng `--no-recreate`, chờ healthy có timeout rồi chạy
app với `--rm --no-deps`, giữ Kafka hoạt động sau khi kết thúc. `make kafka-up`
cũng dùng cùng cơ chế chờ; `kafka-stop` chỉ dừng, giữ container và volume.
Image phải tồn tại trước khi chạy; Makefile không tự build hoặc đổi cấu hình Spark,
Kafka, checkpoint hay publication. `silver-dry` chỉ gọi CLI `--dry-run`, không
khởi động Kafka/Spark hoặc produce/ghi R2; khi người dùng chạy, CLI vẫn đọc R2
để lập kế hoạch. `time` đo từ kiểm tra image đến khi app kết thúc, gồm chờ Kafka
đối với `silver`; log hiển thị trực tiếp. Lỗi Docker được giữ ở recipe (GNU Make
trả exit code 2 khi recipe thất bại và hiển thị mã lỗi gốc).

Spark Web UI được bật trên cổng 4040 cho cả WSL local và Docker. `make silver`
publish `127.0.0.1:${UI_PORT}:4040` và in URL; mở <http://localhost:4040> sau khi
SparkSession khởi động, trong thời gian job đang chạy. `UI_PORT=4041` chỉ đổi
cổng host thành <http://localhost:4041>; cổng Spark bên trong vẫn là 4040.
UI dừng cùng SparkSession; dry-run hoặc ngày đã hoàn tất được skip trước khi tạo
SparkSession sẽ không có UI. Giữ cổng 4040 rảnh cho Spark; khi chạy local với
nhiều SparkSession, Spark có thể tự chọn cổng kế tiếp và log URL thực tế.
Compose đặt `SPARK_LOCAL_IP=0.0.0.0` để UI nhận kết nối qua port mapping trong
container; driver RPC của Spark local vẫn bind loopback, cổng host chỉ bind 127.0.0.1.

Các lệnh Docker tương ứng vẫn dùng được:

```bash
docker compose --profile silver build spark-app
docker compose --profile silver run --rm spark-app --source all --date 2026-12-14 --env sample --dry-run
docker compose --profile silver run --rm --no-deps -p 127.0.0.1:4040:4040 spark-app --source all --date 2026-12-14 --env sample --write
```

Image Python 3.12 + Java 17 + Spark 3.5.5, không có YOLO/PyTorch/OpenCV. Env được
inject runtime; `.dockerignore` loại credentials và data khỏi build context.
App xử lý producer và Spark trong cùng container, master `local[2]`, RAM app
2200 MiB. Kafka có healthcheck và mạng `traffic-monitoring` dùng chung.
Không cần spark-master/spark-worker cho pipeline này.

Silver Camera dùng image/dependencies riêng và cùng Kafka network; Gold đọc Camera
Metadata như một nguồn observation, không đọc bảng YOLO detections riêng. Giữ
`event_id`, envelope/schema, environment và checkpoint conventions của Silver. Không
cài vision dependencies vào image TomTom/Weather.

## Notebook

```bash
python -m ipykernel install --user --name traffic-phase2
jupyter notebook notebooks/bronze_to_silver.ipynb
```

Chọn kernel `traffic-phase2`, sửa config rồi Run All. Mặc định `TEST_WRITE=False`
và `ENABLE_PRODUCER=False`. Preview bounded và transformations dùng chung module;
cell Writer gọi chính `run_silver`, không có business logic copy riêng.
Metrics runtime trong module không tính thời gian dừng giữa cell.
`notebooks/explore_silver.ipynb` đọc Parquet trực tiếp bằng Pandas/boto3/PyArrow,
không cần Spark/Kafka/Java/Docker; chỉ đọc, không lưu Parquet xuống disk. Nhận cả
marker JSON mới và nhận diện legacy marker; mặc định chỉ đọc partition có
`_SUCCESS.json` hợp lệ (`REQUIRE_SUCCESS=True`). Chọn `SOURCE`, `START_DATE`,
`END_DATE`, `LOCATION_ID`, `DISPLAY_COLUMNS` và `LIMIT` trong cell cấu hình.
Notebook khám phá riêng TomTom, Weather, Camera metadata/detections nếu có;
kiểm tra schema, keys, coverage và so sánh join timestamp gốc với slot chẩn đoán.
`scheduled_ts` giữ nguyên; slot không thay thế join key của pipeline. `LIMIT`
chỉ giới hạn hiển thị; `MAX_DOWNLOAD_MB` giới hạn tổng dung lượng Parquet tải
vào RAM. Bản notebook mở rộng hiện mới được kiểm tra tĩnh, chưa chạy Run All.

## Metrics và tham số hóa

Mặc định: KAFKA_NUM_PARTITIONS=1, KAFKA_REPLICATION_FACTOR=1,
KAFKA_PARTITION_KEY=event_id, SPARK_MASTER=local[2],
SPARK_SHUFFLE_PARTITIONS=2, SPARK_TRIGGER=availableNow, SILVER_OUTPUT_FILES=1.
MAX_OFFSETS_PER_TRIGGER không đặt mặc định. Có thể thay env cho các run benchmark
sau này; không tự repartition topic hiện có. Topic test có namespace riêng.
`SILVER_OUTPUT_FILES` dùng coalesce nên là trần số file; cần đặt input/shuffle
partitions phù hợp khi muốn nhiều file. Benchmark một ngày đã hoàn tất cần gọi
API `run_silver(..., config=..., test_id='benchmark-name', write=True)` trong
prefix test riêng; CLI vận hành sẽ skip output hợp lệ. Chưa chạy benchmark này.

Log ghi configuration, producer ACK/distribution, input bytes/hash/fingerprint,
R2 iteration wait, produce wall time (bao gồm đọc R2), capture time (bao gồm ghi
batch staging), Spark startup riêng, transform/quality time, Parquet write,
read-back validation, end-to-end từ lúc chạy partition tới sau read-back
(chưa gồm các PUT metadata/marker cuối và không bao gồm startup SparkSession
trước đó), throughput output/end-to-end, invalid/duplicate rates.
Các khoảng lồng nhau không được cộng lại làm tổng latency. ETag/inventory dùng
để phát hiện đổi input/output; không coi chúng là bằng chứng mật mã.
CPU/RAM nếu lấy mẫu ngoài tiến trình phải ghi rõ là snapshot, không phải peak.
Phase 1 giữ làm reference, không phải benchmark nhiều cấu hình.

## Tests và scheduler sau này

```bash
pytest tests/unit tests/test_schema.py tests/test_deduplication.py tests/integration
ruff check src/streaming tests/unit/test_silver* tests/test_schema.py tests/test_deduplication.py
```

Unit tests dùng local fixtures và transport adapter, không ghi R2/Kafka thật.
Integration thủ công phải chỉ dùng ngày/prefix test được cho phép, không failure
inject vào output chính thức. Spark tests cần Java và socket loopback.

Scheduler sau này chỉ gọi CLI; ví dụ job hằng ngày có thể gọi `--all-dates` dry-run
rồi `--all-dates --write` sau khi được operator duyệt. Dùng exit code, bounded
retry cùng config/topic/query, log và lock để tránh chạy đồng thời. Hiện chưa tạo
cron, chưa kích hoạt scheduler và chưa cài Dagster.

Nếu một process đã bị hard kill, chỉ sau khi xác nhận nó đã dừng mới dùng
`--recover-lock-owner <owner-token>` cùng `--write` để nhả đúng lock cũ và resume.
Không dùng flag này để vượt qua một writer còn hoạt động. CLI hỗ trợ
`--retries 0..3` (mặc định 0) cho retry có giới hạn, giữ topic/query ổn định.

### Gold traffic_base v2

Gold v2 dùng Spark Batch đọc Silver R2 qua S3A, FULL JOIN theo composite key Silver
năm trường, sau đó tạo lưới 10 phút theo ngày Việt Nam. Output sample dùng
`gold/traffic_base_v2`; Gold legacy `gold/traffic_base` được giữ nguyên. Schema 47 cột
và các quy tắc nằm trong `src/gold/schema.py` và `docs/architecture/data_contract.md`.

`notebooks/silver_to_gold.ipynb` từng cell sau khi cấu hình R2; `LOCATION_ID` và
`LIMIT` chỉ lọc preview, `TEST_WRITE` mặc định là False.

```bash
make gold-build
make gold-dry DATE=2026-12-20 ENV=sample
make gold DATE=2026-12-20 ENV=sample
make gold START=2026-12-13 END=2026-12-23 ENV=sample
```

`gold-dry` chỉ đọc metadata để lập kế hoạch. Các lệnh dùng image Spark hiện có,
không khởi động Kafka; Spark UI ở `localhost:4040` khi chạy job. Mapping được
resolve theo đầy đủ `data_mode`, `dataset_id` và `mapping_version`: sample lịch sử
dùng `configs/locations_v1.yaml`, real dùng `configs/locations.yaml`. Hai mode có
thể dùng cùng dataset ID. Lưới dùng bốn location của mapping đã resolve, kể cả
location thiếu cả hai nguồn. Job từ chối input không khớp mapping; khi không có
record nào, cần xác định dataset identity trước khi tạo partition. Partition đã có
marker hợp lệ không bị ghi đè; nếu input thay đổi, job báo cần xử lý lại. Lần ghi
bị gián đoạn có thể để lại Parquet không có marker và sẽ bị từ chối ghi tiếp cho đến
khi người vận hành xác minh và xử lý thủ công.

Sample mặc định collection `[2026-12-13T00:00:00Z, 2026-12-23T00:00:00Z)`;
Gold vẫn có 576 dòng/ngày, nhưng expected collection slots là 408 ngày 13/12 và
168 ngày 23/12. Quality report phân biệt expected slots, observed slots và coverage.
Ngày UTC ngoài collection được phép thiếu; partition trong collection vẫn phải có
marker và Parquet hợp lệ. Để xử lý dataset khác (bắt buộc với `ENV=real`), truyền
cả `GOLD_COLLECTION_START_UTC` và `GOLD_COLLECTION_END_UTC` theo ISO 8601 có múi
giờ, căn mốc 10 phút; END là exclusive. Các biến này áp dụng cho dataset trong lần
chạy, cần thay khi chuyển dataset; job từ chối áp dụng chung một khoảng collection
cho nhiều dataset identity trong cùng ngày. Ví dụ:

```bash
make gold-dry START=2026-12-13 END=2026-12-23 ENV=sample
make gold START=2026-12-13 END=2026-12-23 ENV=sample
make gold DATE=2026-12-20 ENV=real GOLD_COLLECTION_START_UTC=2026-12-01T00:00:00Z GOLD_COLLECTION_END_UTC=2027-01-01T00:00:00Z
```

Notebook mặc định `TEST_WRITE=False`. Section Explore đọc Gold đã publish độc lập
với cell ghi; sửa `GOLD_DATE`, `LOCATION_ID`, `LIMIT` để kiểm tra partition.
