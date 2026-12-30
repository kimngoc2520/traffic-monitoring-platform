# Cloud collector: vận hành Phase 1 / bàn giao Phase 2

Cron chạy mỗi 10 phút với cả ba nguồn, dataset `hcmc-traffic-v2` và cutoff exclusive `2027-01-31T17:00:00Z` (00:00 ngày 01/02/2027 giờ Việt Nam). Tọa độ TomTom, camera mapping, đoạn đường và hướng quan sát chưa được xác minh thực tế. Open-Meteo yêu cầu ghi nguồn: **Weather data by Open-Meteo.com**, dữ liệu CC BY 4.0; dịch vụ miễn phí chỉ dành cho mục đích phi thương mại theo [điều khoản nhà cung cấp](https://open-meteo.com/).

`configs/locations.yaml` là nguồn cấu hình duy nhất; mỗi lệnh npm chuẩn đều biên dịch nó vào Worker bằng Python và PyYAML. Cần tăng mapping_version khi thay mapping; phân biệt các ID v1 và v2 bằng dataset_id. Cần Node.js 20+ (phiên bản Wrangler hiện tại có thể yêu cầu mới hơn), npm, Python 3 và PyYAML.

Từ thư mục `infra/cloudflare/collector`:

```sh
python3 -m pip install PyYAML
npm install
npm run typecheck
npm run lint
npm test
npm run build
cp .dev.vars.example .dev.vars
# Sửa .dev.vars bằng key thật, không commit.
npm run dev
```

Trong terminal khác: `curl 'http://localhost:8787/__scheduled?cron=*/10+*+*+*'`. Local mô phỏng Cron và ghi vào local R2. Không dùng dữ liệu production làm test nếu chưa có quyền. Không công bố .dev.vars.

Cloud test/deploy chỉ thực hiện sau khi xác minh quyền, quota và billing, và sau khi test local thành công:

```sh
npx wrangler login
npm run build
npx wrangler deploy
npx wrangler tail traffic-raw-collector --format json
npx wrangler r2 object get traffic-raw/manifests/YYYY-MM-DDTHH-mm-ssZ.json --file /tmp/traffic-manifest.json
```

Dùng bucket và secret TOMTOM_API_KEY hiện có; không đặt secret trong file. Bucket R2 binding có sẵn và không bật public access. Kiểm tra Cron trong dashboard và manifest sau chu kỳ; lệnh `object get` thay timestamp bằng slot UTC thực. Dừng ngay bằng cách tắt tất cả ENABLE_* và deploy lại hoặc xóa Cron trong dashboard; cutoff cũng tự dừng. Theo dõi logs, trạng thái từng nguồn, quota nhà cung cấp, chi phí và dung lượng R2; cân nhắc retention phù hợp điều khoản.

[Workers Free limits](https://developers.cloudflare.com/workers/platform/limits/): 50 external subrequests, 6 concurrent connections và 10 ms CPU mỗi Cron invocation. Tối đa 24 external fetches/cycle với 2 attempts mỗi 12 observations, concurrency 4; 1.728 calls/ngày bình thường (576 cho mỗi nguồn), tối đa 3.456 nếu retry toàn bộ. Workers CPU 10 ms chưa được đo trên cloud, không bảo đảm đáp ứng. [R2 Standard free tier](https://developers.cloudflare.com/r2/pricing/) có 10 GB-month, 1 triệu Class A và 10 triệu Class B/tháng; bình thường 25 puts/cycle, khoảng 108.000/tháng 30 ngày, cộng head, retries và các workload khác. Dung lượng ảnh có thể vượt 10 GB; không có cơ chế tự dừng theo quota/dung lượng. Không tự nâng cấp gói. Hạn mức API theo hợp đồng và usage toàn tài khoản cần được người vận hành kiểm tra.

## Giới hạn đã review trước Phase 2

- Mock tests xác nhận tạo 12 observations cùng slot, raw và sidecar, manifest, retry slot trùng, lỗi nguồn độc lập, timeout và từ chối JPEG không hợp lệ. Test mock không chứng minh tính nguyên tử R2 hoặc hành vi Cron ngoài cloud. Khi chạy đồng thời, manifest có thể bị invocation khác ghi đè; raw dùng conditional put và sidecar có thể khôi phục từ metadata trên raw ở lần retry sau.
- Mỗi request tối đa hai lần, timeout 10 giây/lần; HTTP 5xx và lỗi mạng có thể retry, 4xx (kể cả 429) không retry. Không có backoff, tự giám sát quota hay tự chạy lại slot thất bại.
- Camera chỉ chấp nhận JPEG có content type, độ dài tối thiểu và marker đầu/cuối hợp lệ; chưa giải mã ảnh, nhận diện ảnh lỗi hợp lệ hoặc so sánh hash giữa các slot. `Last-Modified` quá 20 phút chỉ là dấu hiệu stale, không chứng minh thời điểm chụp. TomTom và camera dùng `event_ts = null`; Open-Meteo chỉ dùng source time khi UTC offset bằng 0.
- Các giới hạn Free ở trên là ngân sách ước tính; CPU, network, thời gian tải, tính nguyên tử R2, chất lượng dữ liệu camera, quota thực tế và chi phí storage cần được đo trên cloud sau khi được phép. Payload không có Content-Length vẫn được đọc hết trước khi kiểm tra giới hạn 5 MB, nên memory thực tế cần theo dõi.
