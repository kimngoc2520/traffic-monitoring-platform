Tài liệu bàn giao tích hợp Camera vào tầng Gold
Trạng thái: READY FOR MERGE — SAMPLE VALIDATED
Ngày nghiệm thu: 30/12/2026
Ngày cập nhật: 31/12/2026
Nhánh tích hợp: feature/gold-camera-integration
Đường dẫn dữ liệu sample hiện tại: r2://sample-traffic/gold/traffic_base_v2/
1. Mục tiêu và phạm vi
Tầng Gold traffic_base tích hợp dữ liệu TomTom, Weather và Camera Metadata
từ Silver thành một bảng giao thông dùng chung với độ phân giải 10 phút.
Camera Detections ở cấp bounding box vẫn là tập dữ liệu riêng tại Silver,
không JOIN trực tiếp vào Gold. Hệ thống sử dụng Apache Spark Batch,
Cloudflare R2, schema Gold chung gồm 47 cột và cơ chế xuất bản theo vùng
lưu trữ tạm (staging) có khả năng tiếp tục khi gián đoạn (resume).

Tài liệu này bàn giao kết quả trên dữ liệu sample/giả lập, chưa phải dữ liệu
giao thông thực tế. Toàn bộ 11 phân vùng theo ngày Việt Nam từ 13/12 đến
23/12/2026 đã được publish và đọc lại để nghiệm thu thành công.
gold/traffic_base_v2 là đầu vào đang sử dụng cho các bước Analytics và ML
trên môi trường sample. Phiên bản cũ gold/traffic_base được giữ nguyên
để đối chiếu và phục vụ quay lại phiên bản trước (rollback).
Việc di chuyển hoặc xóa dữ liệu cũ nằm ngoài phạm vi bàn giao.
Hậu tố v2 là phiên bản đường dẫn lưu trữ, không phải thay đổi schema Gold
đang ở phiên bản 1.0.

Phạm vi công việc là Silver → Gold traffic_base. Tổng hợp theo giờ/ngày,
xây dựng đặc trưng và nhãn dự báo cho ML, cùng tích hợp Dagster toàn hệ
thống là các công việc ở bước tiếp theo.
2. Kiến trúc và luồng xử lý
Cloudflare R2 — Silver (phân vùng UTC)
  tomtom/date=YYYY-MM-DD/
  weather/date=YYYY-MM-DD/
  camera/metadata/date=YYYY-MM-DD/
                  |
                  v
  Tìm và kiểm tra marker, danh sách file, schema, lineage, khóa
                  |
                  v
  Đọc phân vùng UTC giao với ngày Việt Nam cần xử lý
  và khoảng thời gian thu thập đã cấu hình
                  |
                  v
  FULL OUTER JOIN theo 5 trường định danh chính xác
  (giữ quan sát riêng của từng nguồn và event ID)
                  |
                  v
  Time slot 10 phút theo UTC + lưới 144 mốc/vị trí/ngày Việt Nam
                  |
                  v
  Chuyển đổi sang schema Gold 47 cột
  + báo cáo chất lượng + lineage
                  |
                  v
  Lưu vào staging theo fingerprint, kiểm tra và đọc lại
                  |
                  v
  Publish phiên bản mới theo cơ chế chỉ tạo mới (create-only)
  Kiểm tra đầu ra, ghi metadata và ghi _SUCCESS.json cuối cùng
                  |
                  v
  sample-traffic/gold/traffic_base_v2/date=YYYY-MM-DD/
                  |
                  +--> Notebook / Analytics / ML
Đợt backfill Gold này không cần xử lý lại Bronze hoặc Silver, chạy lại YOLO,
phát lại Kafka hay tạo một bảng Gold riêng cho Camera.
3. Cấu trúc repository và trách nhiệm của các file
traffic-monitoring-platform/
  configs/
    locations.yaml
    locations_v1.yaml
    location_mappings.yaml
  src/
    common/location_mapping.py
    gold/
      schema.py
      traffic_base.py
    streaming/
      silver.py
      common/
        keys.py
        quality.py
        sink.py
      processors/camera_processor.py
      schema/camera_schema.py
  notebooks/
    bronze_to_silver.ipynb
    explore_silver.ipynb
    silver_to_gold.ipynb
  tests/unit/
    conftest.py
    test_gold_traffic_base.py
    test_silver_camera.py
    test_silver_tomtom.py
    test_silver_weather.py
    test_config.py
  infra/docker/Dockerfile.spark
  docker-compose.yml
  Makefile
  docs/
    architecture/data_contract.md
    report/GOLD_IMPLEMENTATION_NOTES.md
File	Trách nhiệm	Đầu vào	Đầu ra
src/gold/traffic_base.py	Tìm dữ liệu, xác thực nguồn, JOIN chính xác, tạo lưới thời gian, chuyển đổi, báo cáo chất lượng, fingerprint, staging, recovery, publish và CLI	Marker, danh sách file và Parquet của Silver	Bản ghi, phân vùng và metadata Gold
src/gold/schema.py	Định nghĩa thứ tự các cột, khóa chính và phiên bản schema Gold	Giá trị từ các nguồn và metadata xử lý	Bản ghi Gold 47 trường đúng kiểu dữ liệu
src/streaming/common/sink.py	Quản lý lock dùng chung, retry có giới hạn khi R2 gặp lỗi tạm thời, kiểm tra inventory và publish chỉ tạo mới	Kho đối tượng R2 hoặc thư mục test cục bộ	Đối tượng và metadata đã xác thực
src/streaming/common/keys.py	Định nghĩa khóa sự kiện, khóa JOIN và định danh nguồn Camera	Hợp đồng dữ liệu Silver	Các định nghĩa khóa
src/streaming/common/quality.py	Cung cấp hàm kiểm tra chất lượng dữ liệu nguồn dùng chung	Bản ghi nguồn và contract	Kết quả xác thực nguồn
src/streaming/processors/camera_processor.py, src/streaming/schema/camera_schema.py	Xử lý Camera Silver và schema hiện có	Quan sát Camera	Camera Metadata và Detections
configs/locations.yaml, configs/locations_v1.yaml, configs/location_mappings.yaml	Giữ mapping v2 từ main, mapping v1 lịch sử và catalog các context	Cấu hình dự án	Mapping version phù hợp với dataset identity
src/common/location_mapping.py, src/streaming/silver.py	Resolve và kiểm tra identity/location/Camera ID dùng chung cho Silver và Gold	Dataset identity, bảng mapping, observation	Mapping đã xác thực; từ chối dữ liệu không khớp
tests/unit/test_gold_traffic_base.py	Kiểm thử Gold, Camera, lưới thời gian và publish	Spark fixture và mock cục bộ	Kiểm tra contract và khả năng recovery
tests/unit/test_silver_camera.py, tests/unit/conftest.py, tests/unit/test_silver_tomtom.py, tests/unit/test_silver_weather.py	Kiểm thử Silver và quản lý vòng đời Spark dùng chung; fixture tương thích mapping	Dữ liệu kiểm thử	Kiểm tra hồi quy ba nguồn
infra/docker/Dockerfile.spark, docker-compose.yml, Makefile	Đóng gói và vận hành hệ thống Spark dùng chung	Source code, cấu hình, môi trường chạy	Docker image và các điểm chạy CLI
notebooks/silver_to_gold.ipynb	Minh họa pipeline chỉ đọc và nghiệm thu Gold đã publish	Gold API dùng chung và dữ liệu R2 sample	Bảng kết quả thực thi và bốn biểu đồ SVG tổng hợp
docs/architecture/data_contract.md	Hợp đồng dữ liệu kỹ thuật chính thức	Quy tắc Silver/Gold đã thống nhất	Contract kiến trúc được duy trì
Notebook explore_silver.ipynb hiện đã hỗ trợ khảo sát Camera Metadata và
Detections riêng biệt. bronze_to_silver.ipynb phụ trách minh họa quá trình
nhập và xử lý Silver. Hai notebook này không cần chỉnh sửa trong lần cập
nhật Gold cuối cùng.
4. Hợp đồng dữ liệu kỹ thuật (Data Contract)
4.1 Khóa định danh và quy tắc chuyển đổi
- Khóa định danh sự kiện và loại trùng Silver: event_id.
- Khóa riêng của nguồn Camera: khóa JOIN tổng hợp chính xác cộng thêm
  camera_id.
- Khóa JOIN chính xác gồm data_mode, dataset_id, mapping_version,
  location_id, scheduled_ts.
- Khóa chính Gold gồm bốn trường định danh đầu tiên và time_slot theo UTC.
- Giữ nguyên scheduled_ts chính xác, kể cả giây khác 0.
  Không JOIN theo timestamp gần nhất hoặc mốc thời gian đã làm tròn.
- FULL OUTER JOIN giữ lại cả quan sát chỉ xuất hiện ở một hoặc hai nguồn.
  Lưới thời gian vẫn chứa các mốc chưa có quan sát. Hệ thống từ chối quan sát
  trùng khóa chính xác hoặc nhiều quan sát khác nhau cùng rơi vào một Gold slot.
- Mỗi địa điểm được cấu hình có 144 time slot/ngày Việt Nam (mỗi mốc cách nhau
  10 phút); bốn địa điểm tạo 576 bản ghi cho mỗi ngày và mỗi định danh dataset.
- Sample sử dụng mapping version 1, mỗi địa điểm có một Camera ứng viên
  được cấu hình. Không thực hiện phép tổng hợp tùy ý giữa nhiều Camera khi
  chưa có quy tắc được xác minh.
4.2 Múi giờ và biên của khoảng thu thập dữ liệu
Trường hoặc khái niệm	Quy ước
Múi giờ Spark session	UTC
Ngày phân vùng Silver	UTC
scheduled_ts	Timestamp UTC chính xác; null nếu mốc lưới không có quan sát
time_slot	Timestamp UTC, làm tròn xuống mốc 10 phút
processed_at, current_time	Timestamp UTC
local_ts	TIMESTAMP_NTZ, giờ Việt Nam theo Asia/Ho_Chi_Minh (UTC+7)
local_date, ngày phân vùng Gold	Ngày Việt Nam
Khoảng thời gian thu thập sample được xác định theo khoảng đóng bên trái,
mở bên phải (bao gồm đầu mốc, không bao gồm cuối mốc):
[2026-12-13T00:00:00Z, 2026-12-23T00:00:00Z)
Theo giờ Việt Nam, đây là từ 07:00 ngày 13/12/2026 đến trước 07:00 ngày
23/12/2026. Vì vậy, 10 ngày dữ liệu đầu vào theo UTC trải trên 11 ngày
Gold theo giờ Việt Nam.
- Phân vùng ngày 13/12 có 168 bản ghi trước thời gian thu thập và 408 bản ghi trong khoảng thu thập.
- Phân vùng ngày 23/12 có 168 bản ghi trong khoảng thu thập và 408 bản ghi sau thời gian thu thập.
- Mỗi phân vùng vẫn có đầy đủ 576 dòng lưới. Mốc giờ Việt Nam cuối cùng
  thuộc khoảng thu thập là 06:50 ngày 23/12.
Lần backfill ban đầu chạy từ 13 đến 22/12. Sau đó, ngày 23/12 được publish
bổ sung để không bỏ sót phần dữ liệu UTC còn lại sau khi đổi múi giờ.
Không thay đổi khoảng thu thập dữ liệu ban đầu.
4.3 Schema và quy tắc xử lý dữ liệu thiếu
Schema Gold ở phiên bản 1.0, gồm 47 cột có thứ tự cố định. Định nghĩa
đầy đủ các kiểu dữ liệu nằm trong src/gold/schema.py.
Nhóm	Các trường
Định danh và xử lý	data_mode, dataset_id, mapping_version, location_id, processing_run_id, schema_version
Thời gian	time_slot, processed_at, local_ts, local_date, scheduled_ts, current_time
Trạng thái sẵn có của nguồn	tomtom_missing, weather_missing, camera_missing
Định danh và chất lượng Camera	camera_id, stale_indicator, image_uri, avg_confidence
Truy xuất nguồn gốc sự kiện (lineage)	tomtom_event_id, weather_event_id, camera_event_id
TomTom	frc, current_speed, free_flow_speed, current_travel_time, free_flow_travel_time, traffic_confidence, speed_ratio, speed_difference, travel_time_ratio, road_closure
Weather	temperature_2m, relative_humidity_2m, precipitation, rain, wind_speed_10m, weather_observation_age_seconds, current_interval, weather_code, is_raining
Số phương tiện Camera phát hiện	car_count, motorcycle_count, bus_count, truck_count, total_vehicles
Ngữ cảnh bổ sung	is_construction
Schema vật lý đọc lại từ Parquet báo cáo các trường cho phép null (kể cả
các cột khóa). Điều này không loại bỏ ràng buộc bắt buộc về mặt logic:
Gold validator kiểm tra giá trị thực tế của khóa, các trường bắt buộc,
tên cột và kiểu dữ liệu. Chi tiết kiểu timestamp và nullable được hiển
thị tại Section 12 của notebook.

Camera Metadata chuyển event_id sang camera_event_id trong Gold.
Trạng thái	Quy tắc
Có ảnh Camera hợp lệ nhưng không phát hiện phương tiện	Các count bằng 0, camera_missing=false; avg_confidence có thể null
Thiếu quan sát Camera	Các count và trường riêng của Camera giữ null, camera_missing=true
Có phương tiện được phát hiện	Số phương tiện theo bốn loại không âm và tổng phải bằng total_vehicles
Các giá trị count biểu diễn số đối tượng phát hiện trên ảnh, không phải
số phương tiện duy nhất hay số lượt xe đi qua đường trong một khoảng thời
gian. Không tự tạo giá trị is_construction nếu không có nguồn xác nhận.

Báo cáo chất lượng Gold giữ nguyên ý nghĩa của matched, missing_both
và join_coverage đã dùng cho TomTom/Weather. Các chỉ số bổ sung gồm
mức độ sẵn có của Camera, số slot có đủ ba nguồn hoặc chỉ có một/hai/không
có nguồn, độ phủ trong và ngoài khoảng thu thập, số liệu theo địa điểm,
số bản ghi đầu vào lọc theo ngày, các biên timestamp và chỉ số chất lượng
Camera. Inventory đầu vào, URI và event ID giúp truy xuất nguồn gốc mà
không mở rộng schema Gold.
4.4 Tương thích mapping version 1 và 2
main đưa mapping địa điểm/Camera version 2 vào configs/locations.yaml, trong
khi các Silver và Gold sample đã nghiệm thu được tạo bằng mapping version 1. Hai
mapping có thể dùng cùng dataset_id; vì vậy việc chọn cấu hình phải khớp chính
xác (data_mode, dataset_id, mapping_version), không dựa riêng vào dataset ID
hoặc location ID.

Mapping version 1 được khôi phục nguyên trạng từ commit 2590722 tại
configs/locations_v1.yaml. configs/location_mappings.yaml đăng ký hai context
được hỗ trợ: sample / hcmc-traffic-v2 / 1 và real / hcmc-traffic-v2 / 2.
src/common/location_mapping.py resolve theo bộ ba chính xác, kiểm tra version
trong file, bốn location và bốn Camera ID duy nhất. Gold xác thực identity và
location cho cả ba nguồn, xác thực camera_id, rồi truyền cùng mapping đã resolve
qua Camera validation và build_grid. Silver chọn danh sách location theo mode
cho coverage. Notebook Silver → Gold gọi resolver chung, kiểm tra các frame trước
JOIN và truyền mapping đó cho JOIN/grid. Identity không được đăng ký hoặc Camera ID
không khớp sẽ fail closed trước khi publish.

Fingerprint sample giữ nguyên payload và thứ tự dữ liệu của implementation trước
merge: cùng input inventory, schema, version, location list, Camera mapping,
collection window, transform và output prefix sẽ giữ fingerprint cũ. Không thêm
selector/context mới vào payload và không tăng transform version. Test contract
mới dựng payload baseline cũ cho một full-day partition để kiểm tra tương thích;
partial collection vẫn nằm trong fingerprint như trước. Gold marker, run ID,
Parquet và metadata đã publish không được sửa.
Context	Cấu hình
sample / hcmc-traffic-v2 / 1	configs/locations_v1.yaml
real / hcmc-traffic-v2 / 2	configs/locations.yaml
Mapping real v2 đã được kiểm thử ở cấp unit test; chưa nghiệm thu end-to-end trên R2 real.
5. Kiểm tra đầu vào Silver (chế độ chỉ đọc)
Đợt audit trước tích hợp đã đọc đủ 30 phân vùng Silver dự kiến theo UTC
(13–22/12) trên sample-traffic. Mỗi phân vùng đều có marker hợp lệ,
một file Snappy Parquet, báo cáo chất lượng, 576 dòng thực tế khớp với
marker và tổng dung lượng file khớp inventory. Schema version là 1.0
và marker có processing run ID.
Nguồn	Phân vùng UTC	Số dòng theo marker	Số dòng Parquet thực tế	File Parquet
TomTom	10	5.760	5.760	10
Weather	10	5.760	5.760	10
Camera Metadata	10	5.760	5.760	10
Với 28 phân vùng, processing run ID trong log và inventory đầu ra khớp
trực tiếp. Log của TomTom và Weather ngày 13/12 UTC sử dụng định dạng
run_id cũ; các log xác minh đi kèm khớp với processing_run_id trong
marker và inventory thực tế, đồng thời báo cáo chất lượng nhất quán.

Mỗi nguồn có 5.760 khóa tổng hợp chính xác phân biệt, không có khóa JOIN
null/rỗng, event ID trùng hoặc khóa tổng hợp trùng. Toàn bộ 5.760 khóa khớp
giữa ba nguồn; không có khóa chỉ thuộc một nguồn hoặc xung đột Gold slot.
Camera ID khớp mapping được cấu hình cho sample, với 1.440 bản ghi tại
mỗi địa điểm. Tất cả stale_indicator của Camera là unknown.

Audit ghi nhận 5.520 quan sát Camera không có detection và 5.520 giá trị
confidence null. Không có count null hoặc âm trên các quan sát hợp lệ,
không có confidence nằm ngoài phạm vi hợp lệ, không có sai lệch giữa tổng
các class count và tổng phương tiện. Camera ID và image URI đều không rỗng.
Các kết quả này nhất quán với kết quả đọc lại Gold đã publish.
6. Cấu trúc R2 và cơ chế publish
sample-traffic/
  silver/
    tomtom/date=YYYY-MM-DD/
    weather/date=YYYY-MM-DD/
    camera/metadata/date=YYYY-MM-DD/
    camera/detections/date=YYYY-MM-DD/
  gold/
    traffic_base/                         # Phiên bản cũ, giữ nguyên
    traffic_base_v2/                      # Gold sample đang sử dụng
      date=2026-12-13/
        part-*.snappy.parquet
        _SUCCESS.json
      ...
      date=2026-12-23/
        part-*.snappy.parquet
        _SUCCESS.json
    _metadata/traffic_base_v2/...         # Schema, quality report, log, lock
    _staging/traffic_base_v2/
      date=YYYY-MM-DD/
        input=<fingerprint>/
          _STAGED.json
          ...                            # Đối tượng đã ghi tạm
Đường dẫn Gold mặc định là gold/traffic_base_v2.
Biến GOLD_OUTPUT_PREFIX hoặc tham số CLI --output-prefix cho phép chọn
đường dẫn phiên bản khác bên dưới gold/, theo các ràng buộc an toàn
của implementation. Các lệnh vận hành trong tài liệu không dùng Gold cũ
làm checkpoint hoặc đích ghi.

Input fingerprint (dấu vân tay xác định đầu vào) bao gồm inventory và
ngày phân vùng UTC của ba nguồn, schema/phiên bản của nguồn và Gold, phiên
bản transform, đường dẫn nguồn, khóa JOIN chính xác, độ dài time slot,
múi giờ, thời gian thu thập, mapping địa điểm/Camera, môi trường và output
prefix. Khoảng thu thập bao phủ trọn ngày được chuẩn hóa về cùng định danh
với lời gọi API không truyền collection window; khoảng thu thập một phần
ngày vẫn được thể hiện rõ. Hệ thống phát hiện thay đổi đầu vào hoặc cấu
hình có ảnh hưởng đến kết quả thay vì tự ghi đè.

Quy trình publish lấy lock theo ngày, kiểm tra đầu vào, ghi vào staging,
kiểm tra schema/nội dung Parquet bằng cách đọc lại, sao chép các đối tượng
đã xác minh theo cơ chế create-only, xác thực inventory và dữ liệu ở đích,
ghi metadata chất lượng và xử lý, sau cùng mới tạo _SUCCESS.json.
Quy trình không giả định có thể đổi tên một thư mục object storage một
cách nguyên tử. Thành phần đọc dữ liệu chỉ sử dụng phân vùng đã hoàn thành
với marker và inventory hợp lệ; cần hỗ trợ đọc nhiều file Parquet
trong một phân vùng nếu có.
6.1 Checkpoint, retry, resume và recovery
Trạng thái hoặc sự kiện	Hành vi
Đã hoàn thành, fingerprint khớp	Bỏ qua trước khi đọc nguồn/transform; SKIPPED_COMPLETED
Có staging manifest hợp lệ	Tiếp tục publish mà không transform lại
Staging ghi dở và chưa có manifest	Chỉ dọn đúng prefix của fingerprint đó dưới lock theo ngày, sau đó xử lý lại ngày bị ảnh hưởng
Đích ghi dở do sao chép chưa hoàn tất	Tái sử dụng file đã sao chép nếu nội dung khớp với staging, chỉ tạo mới file còn thiếu
Đích chưa hoàn thành không rõ nguồn gốc, manifest sai, fingerprint đổi hoặc nội dung không khớp	Dừng an toàn (fail closed); không ghi đè hoặc xóa dữ liệu đích
Dừng có kiểm soát (graceful interruption)	Giải phóng lock; chạy lại đúng khoảng ngày
Dừng đột ngột (hard kill) / lock còn sót	Xác nhận writer cũ đã dừng, khôi phục bằng đúng owner token của ngày đó; không dựa chỉ vào tuổi của lock
Các đối tượng staging đã xác minh được giữ lại làm bằng chứng recovery/
audit. Chưa có cơ chế tự động dọn staging.

Các thao tác R2 có retry ở tầng ứng dụng, tối đa ba lần thử lại sau lần
đầu cho một số lỗi timeout tạm thời, throttling và 5xx. Áp dụng exponential
backoff (tăng thời gian chờ theo cấp số nhân) và jitter (độ trễ ngẫu nhiên).
Không retry mù quáng lỗi xác thực, lỗi validation, lỗi contract dữ liệu
hoặc xung đột ghi có điều kiện. Với thao tác tạo có điều kiện mà phản hồi
không xác định được đã thành công hay chưa, hệ thống đọc lại đối tượng
để đối chiếu kết quả.

Các trạng thái JSON theo ngày gồm PLANNED, RUNNING,
SKIPPED_COMPLETED, RECOVERING, COMPLETED, FAILED.

Unit test kiểm tra staging/publish bị gián đoạn, marker được ghi cuối,
resume nhiều ngày và xung đột lock. Trên R2, chạy lại ngày pilot đã hoàn
thành trả về SKIPPED_COMPLETED; lần chạy theo khoảng ngày tiếp theo
cũng bỏ qua ngày này. Cơ chế khôi phục lock khi hard kill đã được triển
khai; tình huống gián đoạn và tranh chấp lock đã được kiểm thử cục bộ/
bằng mock. Chưa chủ động thử phục hồi owner token sau hard kill trên R2 thật.

Khi chạy lại, không cần xử lý lại những ngày đã nghiệm thu hợp lệ.
Đây là cơ chế phục hồi ở cấp phân vùng, không đảm bảo tiếp tục ngay
tại byte đang ghi dở bên trong một file Parquet.
7. Kết quả publish và nghiệm thu cuối cùng
Quá trình publish thực tế:
1. Dry-run chỉ đọc từ 13–22/12: cả mười phân vùng đích và staging đang
   trống, đều có trạng thái PLANNED và input fingerprint.
2. Publish thử (pilot) ngày Việt Nam 13/12: COMPLETED. Đọc lại xác
   nhận 576 dòng, 47 cột, 408 quan sát Camera, 168 mốc thiếu nằm ngoài
   thời gian thu thập và 393 ảnh không phát hiện phương tiện.
3. Chạy lại pilot: SKIPPED_COMPLETED. Marker Gold cũ ngày 13/12 vẫn tồn tại.
4. Backfill 13–22/12: bỏ qua ngày 13 và hoàn thành các ngày 14–22.
5. Publish bổ sung ngày 23/12 theo giờ Việt Nam: COMPLETED, giữ phần
   dữ liệu cuối ngày UTC sau khi đổi múi giờ.
6. Section 12 của notebook đọc lại và xác minh đủ 11 phân vùng đã publish.
Marker theo ngày, inventory byte, số bản ghi và schema Gold đã được
kiểm tra trong lần thực thi notebook cuối cùng.
Ngày Việt Nam	Tổng dòng	Trong khoảng thu thập	Ngoài khoảng thu thập	Đủ cả ba nguồn trong window	Ảnh không có detection
2026-12-13	576	408	168	408	393
2026-12-14	576	576	0	576	567
2026-12-15	576	576	0	576	540
2026-12-16	576	576	0	576	562
2026-12-17	576	576	0	576	542
2026-12-18	576	576	0	576	564
2026-12-19	576	576	0	576	534
2026-12-20	576	576	0	576	534
2026-12-21	576	576	0	576	564
2026-12-22	576	576	0	576	556
2026-12-23	576	168	408	168	164
Tổng	6.336	5.760	576	5.760	5.520
Nguồn	Có dữ liệu trong window	Thiếu trong window	Thiếu ngoài window	Coverage có trọng số trong window
TomTom	5.760	0	576	100%
Weather	5.760	0	576	100%
Camera	5.760	0	576	100%
Cả bốn địa điểm đều đạt 100% độ phủ của Camera theo số slot dự kiến
trong khoảng thu thập; TomTom và Weather cũng đầy đủ tại các slot trong
khoảng này. 576 dòng lưới trống ngoài khoảng thu thập là có chủ đích.
Trên toàn bộ 6.336 dòng Gold, tỷ lệ có đủ ba nguồn là 90,91%. Tổng dung
lượng Parquet Gold theo inventory là 558.083 byte, chưa tính staging
và metadata.
7.1 Kết quả định lượng Camera
Chỉ số	Giá trị thực tế
Số quan sát Camera	5.760
Ảnh không phát hiện phương tiện	5.520 (95,83%)
Ảnh có ít nhất một phương tiện được phát hiện	240
Số lượt phát hiện ô tô trên ảnh	255
Số lượt phát hiện xe máy trên ảnh	13
Số lượt phát hiện xe buýt trên ảnh	0
Số lượt phát hiện xe tải trên ảnh	1
Tổng số detection observations	269
Số lỗi không nhất quán giữa Camera flag và count	0
Tất cả 576 dòng lưới thiếu Camera giữ count ở giá trị null.
6.096 giá trị null của avg_confidence phù hợp với 5.520 quan sát
không có detection cộng 576 dòng ngoài khoảng thu thập.
is_construction giữ null trên toàn bộ 6.336 dòng vì chưa có nguồn
xác minh.
7.2 Kết quả nghiệm thu contract và kiểm tra hồi quy
- Read-back thực tế: 11/11 ngày Việt Nam, 6.336 dòng, 47 cột, bốn địa điểm
  và 144 slot/địa điểm/ngày; 0 khóa chính trùng.
- Sai lệch chuyển đổi UTC → giờ Việt Nam: 0.
- Sai lệch ngày địa phương: 0.
- Sai lệch scheduled_ts so với time_slot: 0.
- Lỗi không nhất quán Camera flag/count: 0.
- Processing run ID và schema version được kiểm tra với completion
  marker; bảng lineage theo ngày có 576 dòng cho mỗi run.
- Đối chiếu legacy Gold với Gold v2 tại hai ngày Việt Nam 13–14/12:
  0 dòng chỉ có ở legacy, 0 dòng chỉ có ở v2 và không có trường TomTom/
  Weather nào sai lệch trong phạm vi đối chiếu. Kết quả chỉ áp dụng
  cho hai ngày mẫu đã kiểm tra, không khẳng định đã so sánh toàn bộ
  phân vùng legacy.
- Notebook cuối cùng chạy đủ 17/17 code cell, 0 lỗi cell, bốn biểu đồ
  SVG tổng hợp. Section 12 đọc trực tiếp Gold đã publish. Section 1–11
  giữ phần minh họa transform chỉ đọc cho một ngày. Không ghi dữ liệu
  lên R2 trong quá trình thực thi notebook.
8. Hướng dẫn vận hành (Windows CMD)
Thực hiện các lệnh từ thư mục gốc repository bằng Windows Command Prompt
(CMD). Các lệnh dưới đây sử dụng cùng Docker Compose service, image và
cấu hình khoảng thu thập như lần chạy sample thành công. Thông tin xác thực
được giữ trong .env cục bộ/môi trường runtime đã cấu hình; không commit
hoặc in thông tin bí mật. Kiểm tra bucket trước khi ghi. Các ví dụ này
chỉ áp dụng cho môi trường sample.
8.1 Build Docker image và chạy unit test
Build lại image sau khi thay đổi source code hoặc cấu hình. Docker image
dùng Python 3.12.3, Java 17 và PySpark 3.5.5; không cần dùng môi trường
Python 3.13 cục bộ để thực thi Spark.
docker compose --profile silver build spark-app
docker images traffic-monitoring-platform/spark-app
docker run --rm --network none -v "%cd%\tests:/opt/app/tests:ro" -v "%cd%\notebooks:/opt/app/notebooks:ro" -w /opt/app --entrypoint python traffic-monitoring-platform/spark-app:phase2 -m pytest tests/unit -v -p no:cacheprovider
Lệnh test sử dụng source/config mới được đóng gói trong image, mount thư
mục tests và notebooks ở chế độ chỉ đọc, đồng thời vô hiệu hóa mạng
khi chạy unit test.
8.2 Kiểm tra đích và dry-run
docker compose --profile silver run --rm --no-deps --pull never --entrypoint python spark-app -m src.gold.traffic_base --help
docker compose --profile silver run --rm --no-deps --pull never -e DATASET_ENV=sample --entrypoint python spark-app -c "from src.common.config import load_runtime_env; print('Bucket:', load_runtime_env().data_lake_bucket_name)"
Bucket phải là sample-traffic. Dry-run bao phủ khoảng ngày Việt Nam
cuối cùng và chỉ đọc R2; không thêm --write:
docker compose --profile silver run --rm --no-deps --pull never -e DATASET_ENV=sample -e GOLD_COLLECTION_START_UTC=2026-12-13T00:00:00Z -e GOLD_COLLECTION_END_UTC=2026-12-23T00:00:00Z --entrypoint python spark-app -m src.gold.traffic_base --env sample --start-date 2026-12-13 --end-date 2026-12-23 --output-prefix gold/traffic_base_v2
8.3 Publish thử và backfill/resume toàn bộ
Chỉ publish một ngày thử sau khi đã xem xét kế hoạch dry-run. Sau lần nghiệm thu đồng bộ main, cả 11 phân vùng sample đều complete; các lệnh write dưới đây chỉ lưu làm hướng dẫn vận hành, không cần chạy lại.
docker compose --profile silver run --rm --no-deps --pull never -e DATASET_ENV=sample -e GOLD_COLLECTION_START_UTC=2026-12-13T00:00:00Z -e GOLD_COLLECTION_END_UTC=2026-12-23T00:00:00Z --entrypoint python spark-app -m src.gold.traffic_base --env sample --date 2026-12-13 --output-prefix gold/traffic_base_v2 --write
Chạy lại đúng lệnh pilot đã xác minh trạng thái SKIPPED_COMPLETED trên
R2. Để xử lý toàn bộ khoảng ngày Việt Nam hoặc tiếp tục sau khi bị gián
đoạn, dùng lệnh:
docker compose --profile silver run --rm --no-deps --pull never -e DATASET_ENV=sample -e GOLD_COLLECTION_START_UTC=2026-12-13T00:00:00Z -e GOLD_COLLECTION_END_UTC=2026-12-23T00:00:00Z --entrypoint python spark-app -m src.gold.traffic_base --env sample --start-date 2026-12-13 --end-date 2026-12-23 --output-prefix gold/traffic_base_v2 --write
Lần publish thực tế đã chạy 13–22/12, sau đó chạy riêng ngày 23/12 bằng
--date 2026-12-23 với cùng môi trường, collection window và prefix.
Lệnh 13–23/12 ở trên là lệnh vận hành tổng hợp; cả 11 phân vùng đã được
đọc lại và nghiệm thu.

Sau một lỗi có thể phục hồi, chạy lại với cùng cấu hình, phiên bản
transform, output prefix và khoảng ngày. Hệ thống bỏ qua các ngày
đã hoàn thành có fingerprint khớp. Nếu fingerprint thay đổi, kiểm
tra nguyên nhân và lập kế hoạch tạo phiên bản mới; không ghi đè
dữ liệu đã hoàn thành.

Khi job bị hard kill và còn lock, kiểm tra
gold/_metadata/traffic_base_v2/date=YYYY-MM-DD/lock.json của ngày
bị ảnh hưởng. Xác nhận writer cũ đã dừng, sau đó chạy lại riêng ngày
đó với tham số --recover-lock-owner và đúng owner token. Khi đã
phục hồi, tiếp tục chạy lại khoảng ngày. Không xóa lock chỉ vì lock
đã tồn tại lâu, không tự xóa staging hoặc dữ liệu đích và không để
lộ owner token trong log chia sẻ.
8.4 Chạy notebook và đọc lại Gold
notebooks/silver_to_gold.ipynb sử dụng TEST_WRITE=False.
Cấu hình gồm ENV=sample, prefix gold/traffic_base_v2, ngày
Việt Nam 13–23/12 và khoảng thu thập UTC đã thống nhất.
Notebook giữ đối chiếu legacy trên hai ngày mẫu và đọc đủ 11 phân vùng
Gold v2 đã publish, không dựng lại toàn bộ 11 ngày từ Silver.

Spark image mặc định không có thư viện thực thi notebook. Lần chạy thủ
công thành công cài thư viện vào một container tạm thời, không thay đổi
Dockerfile production. Từ Windows CMD:
docker compose --profile silver run --rm --no-deps --pull never -e DATASET_ENV=sample -e GOLD_COLLECTION_START_UTC=2026-12-13T00:00:00Z -e GOLD_COLLECTION_END_UTC=2026-12-23T00:00:00Z -v "%cd%\notebooks:/opt/app/notebooks:rw" -w /opt/app --entrypoint /bin/bash spark-app -i
Bên trong Linux container:
python -m pip install --user nbformat nbclient ipykernel
python -m ipykernel install --user --name gold-validation
python -c "import nbformat; from nbclient import NotebookClient; p='/opt/app/notebooks/silver_to_gold.ipynb'; nb=nbformat.read(p,as_version=4); NotebookClient(nb,timeout=1200,kernel_name='gold-validation',resources={'metadata':{'path':'/opt/app'}}).execute(); nbformat.write(nb,p); print('NOTEBOOK EXECUTION COMPLETED')"
exit
Notebook được mount với quyền ghi để lưu output trên máy cục bộ.
Các thư viện cài trong container tạm sẽ không được giữ lại sau khi thoát.
Notebook không thực hiện thao tác ghi lên R2. Xem Section 12 để kiểm tra
số liệu từng ngày, schema, chuyển đổi UTC/giờ Việt Nam, thống kê missing,
lineage, đối chiếu legacy và biểu đồ.
9. Kết quả kiểm thử và lịch sử xác minh
Giai đoạn	Kết quả
Baseline sau khi sửa fixture Spark dùng chung	45 passed
Tích hợp Camera và chuẩn bị notebook	51 passed, 0 failed, 0 skipped (86,44 giây)
Lần đầu chạy bộ test publish/recovery	57 passed, 2 failed (83,41 giây)
Chạy lại hai test sau khi sửa lỗi	2 passed, 23 deselected
Toàn bộ unit test Docker trước đồng bộ main	59 passed, 0 failed, 0 skipped (76,35 giây)
Lần đầu chạy sau bổ sung mapping v1/v2	58 passed, 4 failed
Sau sửa fixture TomTom/Weather	62 passed, 0 failed
Dry-run sau đồng bộ main	11/11 partition complete, staging complete, fingerprint không đổi
Thực thi notebook sau đồng bộ main	17/17 code cell, 0 lỗi
Đọc lại Gold đã publish trên R2	11/11 phân vùng đã xác minh
Unit test Camera được chỉnh sửa để sử dụng Spark fixture dùng chung
theo session scope tại conftest.py, thay vì dừng SparkContext đang
dùng chung sau khi kết thúc module test Camera. Sáu test Gold liên
quan đến Camera và tám test publish/recovery được bổ sung.

Hai lỗi ở lần kiểm thử thủ công Phase F ban đầu đã được sửa: mock
multi-date hỗ trợ tham số collection tùy chọn; các lời gọi fingerprint
tương đương cho ngày đầy đủ được chuẩn hóa nhất quán, vẫn phân biệt
partial collection window. Hai test mục tiêu và toàn bộ unit test
sau đó đều pass.

Ruff lint, kiểm tra định dạng, biên dịch Python và Git whitespace
check đã đạt tại các mốc triển khai tương ứng. Một lần chạy unit test
có 720 cảnh báo deprecation datetime từ PySpark; notebook có cảnh
báo thư viện Hadoop native, metrics và dọn thư mục tạm khi Spark
shutdown. Các cảnh báo này không làm thất bại những lần chạy đã
xác minh thành công.

Import trong notebook cuối cùng đã được sửa để lấy SCHEMA_VERSION
từ src.gold.schema. Sau chỉnh sửa này, notebook chạy đến cuối thành
công. Không thay đổi production code của Gold hoặc Silver ở lần sửa
import này.
9.1 Đồng bộ main và nghiệm thu hồi quy
Đã giải quyết conflict tại README.md và docs/architecture/data_contract.md,
giữ khóa JOIN năm trường và các thay đổi Cloudflare Collector từ main.
Cấu hình mapping version 2 được giữ nguyên; mapping version 1 được lưu riêng
để bảo toàn dữ liệu sample lịch sử (xem mục 4.4).

Phạm vi thay đổi gồm README, data contract, ba file cấu hình mapping,
src/common/location_mapping.py, src/gold/traffic_base.py,
src/streaming/silver.py, notebook Gold, các test Gold/Camera/TomTom/Weather
và fixture chung. Không sửa nghiệp vụ Collector.

Bổ sung ba test contract về mapping theo bộ identity đầy đủ, từ chối
identity/Camera ID không hợp lệ và tương thích fingerprint sample với
payload trước merge. Lần chạy đầu tiên có bốn test Silver thất bại do
fixture dùng location hợp lệ mới nhưng vô tình trùng composite key.
Đã sửa fixture TomTom/Weather, giữ nguyên assertion nghiệp vụ và
production code trong lượt sửa này. Toàn bộ 62 unit tests sau đó đều pass.
Hạng mục	Kết quả
Docker build	PASS
Unit tests	62/62 PASS
Dry-run sample ngày 13–23/12 (11 partition)	11/11 complete
Staging state	11/11 complete
Fingerprint so với trước đồng bộ main	11/11 không thay đổi
Notebook chỉ đọc	17/17 code cell, 0 lỗi
Gold read-back	6.336 dòng, 47 cột
Coverage từng nguồn trong collection window	100%
Duplicate primary key	0
UTC/local, local date và scheduled slot mismatch	0
Camera flag/count consistency errors	0
Đối chiếu TomTom/Weather legacy ngày 13–14/12	Không sai lệch
Số ngày cần publish lại	0
Lần nghiệm thu sau đồng bộ main chỉ thực hiện dry-run và notebook ở chế độ
chỉ đọc; không ghi đè Gold legacy, không publish lại Gold v2. Điều kiện
skip completed được bảo toàn; trạng thái SKIPPED_COMPLETED thực tế đã được
kiểm chứng bằng lần chạy lại pilot trước merge. Không khẳng định đã chạy
write sau merge. Real v2 mới được kiểm chứng bằng unit test.

Trạng thái kỹ thuật: READY FOR MERGE — SAMPLE VALIDATED.
10. Giới hạn và bàn giao cho các bước tiếp theo
- Chỉ kiểm chứng trên dữ liệu sample/giả lập. Mapping vật lý giữa Camera
  và đoạn đường chưa được xác minh; cần rà soát riêng trước khi sử
  dụng môi trường real.
- Tỷ lệ không có detection cao (95,83%) và stale indicator ở trạng
  thái unknown phản ánh dữ liệu Camera sample được cung cấp. Đây
  không phải bằng chứng về mô hình giao thông thực tế hoặc độ chính
  xác của YOLO. Coverage đo mức độ sẵn có của quan sát, không đo
  chất lượng nhận diện.
- Không coi zero detections là missing, và không thay slot missing
  bằng count bằng 0. Giữ lưới đầy đủ theo ngày Việt Nam, bao gồm
  slot trống hai ngày biên; lọc chính xác các giá trị hợp lệ để
  phục vụ Analytics và ML.
- Resume hoạt động ở cấp ngày. Khôi phục lock sau hard kill cần
  người vận hành xác nhận và có đúng owner token. Staging được giữ
  lại làm bằng chứng và chưa có cơ chế tự dọn.
- traffic_base cũ vẫn được giữ để rollback. Đường dẫn đang sử dụng
  trên sample là gold/traffic_base_v2. Việc đổi prefix trong tương
  lai cần tính đến thành phần output prefix trong fingerprint và
  được nhóm thống nhất. Không sao chép nguyên marker cũ sang một
  đường dẫn đã thay đổi.
- Nhánh Analytics/ML cần đọc phiên bản Gold đang sử dụng và chỉ đọc
  các phân vùng đã hoàn thành hợp lệ. Dùng local_ts/local_date
  để phân nhóm theo giờ địa phương, không cộng UTC+7 lần thứ hai.
  Giữ cờ missing từng nguồn và tránh JOIN lại Silver riêng ở mỗi
  nhánh downstream.
- Khi nguyên một partition Camera chưa có marker hợp lệ, Gold hiện vẫn
  có thể dừng ở bước discovery. Cần hoàn thiện quy tắc Camera đến muộn
  và tự động tính lại các ngày/cửa sổ downstream bị ảnh hưởng nếu vận hành incremental.
- Nghiệm thu đầy đủ trên môi trường real, tích hợp orchestration
  và kiểm tra các đặc trưng/nhãn dự báo downstream nằm ngoài phạm
  vi tích hợp sample đã hoàn thành.
Kết luận nghiệm thu: Tích hợp Camera vào Gold, publish sample và
kiểm tra read-back cuối cùng đã hoàn thành. Tài liệu bàn giao duy nhất
này ghi nhận kết quả đã xác minh và cách vận hành. Các bước bàn giao
repository còn lại là rà soát Git diff cục bộ, commit những thay đổi
source/notebook/tài liệu thuộc phạm vi, push nhánh tích hợp, tạo Pull Request,
kiểm tra CI và merge vào main. Chưa đánh dấu đã merge hoặc CI mới đã pass.
Giữ nguyên stash của bài test TomTom không liên quan; không commit
.env, thông tin xác thực, artifact cục bộ hoặc các thay đổi ngoài
phạm vi công việc.