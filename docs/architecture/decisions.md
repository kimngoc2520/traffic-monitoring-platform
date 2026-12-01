# Architecture decisions

Các quyết định dưới đây là phạm vi đã thống nhất cho MVP. Preparation không đổi các quyết định này.

1. Track A dùng TomTom Traffic API và là luồng được triển khai trước.
2. Track B (CCTV / UIT-ADrone) là mở rộng tùy chọn và không được trở thành dependency của Track A.
3. Thu thập tại 4 địa điểm. Tọa độ chưa có trong tài liệu này, nên cấu hình đang để placeholder.
4. Polling interval là 10 phút.
5. Mục tiêu dự đoán là `speed_ratio`.
6. Horizon dự đoán là 10, 20 và 30 phút.
7. Phát hiện ùn tắc gồm threshold và EWMA. Ngưỡng số và span EWMA chưa được chốt trong tài liệu.
8. Medallion Architecture: Bronze, Silver, Gold.
9. MinIO là Data Lake. Elasticsearch là serving layer. Kibana là dashboard.
10. MVP không thêm Airflow, PostgreSQL hoặc Cassandra khi chưa có quyết định kiến trúc mới.
11. Spark checkpoint lưu trên Docker volume riêng, không lưu trên MinIO.
12. Timestamp lưu trữ dùng UTC, với các mốc `scheduled_ts`, `event_ts`, `fetched_ts` và `ingest_ts`.

Ảnh `docs/architecture/data_flow.png` và `docs/architecture/system_architecture.png` hiện là file rỗng và chưa phải sơ đồ kiến trúc.
