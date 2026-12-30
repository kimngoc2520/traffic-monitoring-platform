
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
.ONESHELL:
.DEFAULT_GOAL := help

DOCKER ?= docker
COMPOSE = $(DOCKER) compose
KAFKA_UP = $(COMPOSE) up -d --no-recreate --no-build --wait --wait-timeout "$$KAFKA_TIMEOUT" kafka
SOURCE ?= all
ENV ?= sample
UI_PORT ?= 4040
KAFKA_TIMEOUT ?= 240
DATE ?=
START ?=
END ?=
export SOURCE ENV UI_PORT KAFKA_TIMEOUT DATE START END
export GOLD_COLLECTION_START_UTC GOLD_COLLECTION_END_UTC

.PHONY: help silver-build vision-build kafka-up kafka-stop silver-dry silver status logs

help:
	@printf '%s\n' \
	  'make help                                      Danh sách lệnh (mặc định).' \
	  'make silver-build                              Build riêng image spark-app.' \
	  'make gold-build                                Build image Spark dùng chung.' \
	  'make gold-dry DATE=2026-12-20                   Kiểm tra kế hoạch Gold.' \
	  'make gold DATE=2026-12-20                       Xử lý Gold theo ngày Việt Nam.' \
	  'make vision-build                              Build image camera (YOLO).' \
	  'make silver DATE=2026-12-13 SOURCE=camera        Chỉ xử lý Camera (ghi lên R2).' \
	  'make kafka-up                                  Giữ container/volume; chờ healthy.' \
	  'make kafka-stop                                Dừng Kafka, giữ volume.' \
	  'make silver-dry DATE=2026-12-17                 Xem kế hoạch một ngày; chỉ đọc R2.' \
	  'make silver-dry START=2026-12-17 END=2026-12-22   Xem kế hoạch khoảng ngày.' \
	  'make silver DATE=2026-12-17                     Xử lý và ghi Silver một ngày.' \
	  'make silver START=2026-12-17 END=2026-12-22       Ghi Silver, bao gồm hai đầu mốc.' \
	  'make silver DATE=2026-12-17 SOURCE=tomtom        Chỉ xử lý TomTom.' \
	  'make silver DATE=2026-12-17 SOURCE=weather       Chỉ xử lý Weather.' \
	  'make status                                    Trạng thái các container.' \
	  'make logs                                      Theo dõi Kafka logs (Ctrl+C để thoát).' \
	  'Mặc định: SOURCE=all ENV=sample UI_PORT=4040 KAFKA_TIMEOUT=240 (giây).' \
	  'Có thể override: make silver DATE=2026-12-17 UI_PORT=4041' \
	  'Spark UI: http://localhost:4040 khi SparkSession đang chạy; UI_PORT đổi cổng host.'

silver-build:
	@$(COMPOSE) --profile silver build spark-app

# Image camera dựa trên image spark-app.
vision-build: silver-build
	@$(COMPOSE) --profile silver build spark-vision

# Compose dùng healthcheck hiện có; không recreate hoặc xóa volume/topic/checkpoint.
define validate_timeout
[[ "$$KAFKA_TIMEOUT" =~ ^[1-9][0-9]{0,3}$$ ]] && (( KAFKA_TIMEOUT <= 3600 )) || \
  { printf '%s\n' 'Lỗi: KAFKA_TIMEOUT phải là số giây từ 1 đến 3600.' >&2; exit 2; }
endef

kafka-up:
	@$(validate_timeout)
	$(KAFKA_UP)

kafka-stop:
	@$(COMPOSE) stop kafka

silver silver-dry:
	@fail() { printf 'Lỗi: %s\n' "$$*" >&2; exit 2; }
	[[ "$$SOURCE" =~ ^(all|tomtom|weather|camera)$$ ]] || fail 'SOURCE phải là all, tomtom, weather hoặc camera.'
	service=spark-app; build=silver-build
	[[ "$$SOURCE" != camera ]] || { service=spark-vision; build=vision-build; }
	[[ "$$ENV" =~ ^(sample|real)$$ ]] || fail 'ENV phải là sample hoặc real.'
	[[ "$$UI_PORT" =~ ^[0-9]{1,5}$$ ]] && (( 10#$$UI_PORT >= 1 && 10#$$UI_PORT <= 65535 )) || \
	  fail 'UI_PORT phải là số từ 1 đến 65535.'
	$(validate_timeout)
	args=(--source "$$SOURCE" --env "$$ENV")
	if [[ -n "$$DATE" && -z "$$START" && -z "$$END" ]]; then
	  dates=("$$DATE"); args+=(--date "$$DATE")
	elif [[ -z "$$DATE" && -n "$$START" && -n "$$END" ]]; then
	  dates=("$$START" "$$END"); args+=(--start-date "$$START" --end-date "$$END")
	else
	  fail 'Chọn DATE=YYYY-MM-DD hoặc cả START=YYYY-MM-DD END=YYYY-MM-DD; không kết hợp.'
	fi
	for day in "$${dates[@]}"; do
	  [[ "$$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$$ && "$$day" != 0000-* ]] && \
	    [[ "$$(LC_ALL=C date -u -d "$$day" +%F 2>/dev/null)" == "$$day" ]] || \
	    fail "Ngày không hợp lệ: $$day (cần YYYY-MM-DD)."
	done
	[[ -z "$$START" || ! "$$START" > "$$END" ]] || fail 'END phải lớn hơn hoặc bằng START.'
	time {
	  image=$$($(COMPOSE) --profile silver config --format json | python3 -c 'import json,sys; print(json.load(sys.stdin)["services"][sys.argv[1]]["image"])' "$$service")
	  [[ -n "$$image" ]] || fail "Không tìm thấy cấu hình image $$service."
	  $(DOCKER) image inspect "$$image" >/dev/null 2>&1 || fail "Chưa có image $$service; chạy make $$build trước."
	  ports=(); mode=--dry-run
	  if [[ "$@" == silver ]]; then
	    $(KAFKA_UP)
	    mode=--write; ports=(-p "127.0.0.1:$$UI_PORT:4040")
	    printf 'Spark UI: http://localhost:%s (sẵn sàng sau khi SparkSession khởi động, trong thời gian job chạy).\n' "$$UI_PORT"
	  fi
	  $(COMPOSE) --profile silver run --rm --no-deps --pull never "$${ports[@]}" "$$service" "$${args[@]}" "$$mode"
	}

status:
	@$(COMPOSE) --profile silver ps -a

logs:
	@$(COMPOSE) logs --follow --tail 100 kafka

.PHONY: gold-build gold-dry gold

gold-build:
	@$(COMPOSE) --profile silver build spark-app

gold gold-dry:
	@fail() { printf 'Lỗi: %s\n' "$$*" >&2; exit 2; }
	[[ "$$ENV" =~ ^(sample|real)$$ ]] || fail 'ENV phải là sample hoặc real.'
	[[ "$$UI_PORT" =~ ^[0-9]{1,5}$$ ]] && (( 10#$$UI_PORT >= 1 && 10#$$UI_PORT <= 65535 )) || fail 'UI_PORT không hợp lệ.'
	args=(--env "$$ENV")
	if [[ -n "$$DATE" && -z "$$START" && -z "$$END" ]]; then
	  dates=("$$DATE"); args+=(--date "$$DATE")
	elif [[ -z "$$DATE" && -n "$$START" && -n "$$END" ]]; then
	  dates=("$$START" "$$END"); args+=(--start-date "$$START" --end-date "$$END")
	else
	  fail 'Chọn DATE hoặc cả START và END.'
	fi
	for day in "$${dates[@]}"; do
	  [[ "$$day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$$ && "$$(LC_ALL=C date -u -d "$$day" +%F 2>/dev/null)" == "$$day" ]] || fail "Ngày không hợp lệ: $$day"
	done
	[[ -z "$$START" || ! "$$START" > "$$END" ]] || fail 'END trước START.'
	mode=(); ports=(); collection_env=()
	for name in GOLD_COLLECTION_START_UTC GOLD_COLLECTION_END_UTC; do
	  if [[ -n "$${!name:-}" ]]; then collection_env+=(-e "$$name"); fi
	done
	if [[ "$@" == gold ]]; then
	  mode=(--write); ports=(-p "127.0.0.1:$$UI_PORT:4040")
	fi
	$(COMPOSE) --profile silver run --rm --no-deps --pull never "$${ports[@]}" "$${collection_env[@]}" --entrypoint python spark-app -m src.gold.traffic_base "$${args[@]}" "$${mode[@]}"
