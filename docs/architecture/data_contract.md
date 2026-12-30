# Phase 1 raw data contract (1.0)

Phase 2 supersedes the earlier three-field join key. Within each source table,
`event_id` is the primary key, deduplication key and UTF-8 Kafka partition key;
it is required and never fabricated. The exact composite join key is
`data_mode + dataset_id + mapping_version + location_id + scheduled_ts`.
`processing_run_id` tracks processing. Silver retains all five key components and
has no string `join_key` column. `scheduled_ts` is preserved exactly, including
seconds; for example `2026-12-20T10:20:18.000Z`. Coverage alone floors a temporary
timestamp to a configured 10-minute slot; that slot is not a JOIN key.

All timestamps are ISO 8601 UTC. `scheduled_ts` is the Cron slot, `fetched_ts` is
after the full download, and `event_ts` is the source observation time only when
reliably available (Open-Meteo `current.time` with UTC offset 0); otherwise it is
null and never fabricated. A location ID is not a physical identity by itself:
the same ID can occur in mapping versions 1 and 2 with different meaning. Resolve
mappings by the full `(data_mode, dataset_id, mapping_version)` identity and JOIN
all five components exactly. Mapping version changes whenever a location or
Camera mapping changes. Dataset IDs remain stable within a collection campaign.

Metadata sidecars contain `schema_version`, `event_id`, `dataset_id`, `location_id`, `mapping_version`, `scheduled_ts`, `event_ts`, `fetched_ts`, `source`, `data_mode` (`real`), `raw_uri`, `content_type`, and `size_bytes`. Camera also has `camera_id`, `image_uri` and `stale_indicator`. The raw URI uses `r2://traffic-raw/<key>`, an identifier, not a public URL. JSON bodies and JPEG bytes are unchanged from the provider. No speed ratio is calculated. The camera stale indicator is `unknown` unless Last-Modified is older than 20 minutes; this is a hint, not proof. JPEG signatures and size are checked, but image decoding and error-image detection are not exhaustive.

Keys use UTC slot: `<source>/date=YYYY-MM-DD/<location_id>/HH-mm-ss.{json,jpg}` and matching `.meta.json`; manifests use `manifests/YYYY-MM-DDTHH-mm-ssZ.json`. Writes are conditional create-only for observations. Metadata is also stored atomically on the raw object for sidecar recovery on retry; if sidecar writing fails the result is a failure until retried. A retry can replace the manifest with its latest results; `duplicate` means an observation already existed. Manifests are not a transactional snapshot under overlapping invocations. Source failures never stop other jobs. Disabled sources appear as disabled. An expired or invalid cutoff stops all collection without a manifest.

Examples in `samples/` are illustrative mock records, not actual observations.

## Silver publication (Phase 2)

TomTom and Weather use `silver/<source>/date=YYYY-MM-DD/part-*.snappy.parquet`;
Camera Metadata uses `silver/camera/metadata/date=YYYY-MM-DD/part-*.snappy.parquet`.
Each source has `_SUCCESS.json` with source, date, batches (nonempty Kafka
micro-batches), records (validated Parquet rows), images, bytes (Parquet bytes),
publishedAt (UTC), processing_run_id and schema_version. TomTom and Weather use
`images=0`; Camera Metadata uses `images=records`. The marker is created last,
after captured batches, global event_id deduplication, Parquet read-back, quality
report and processing log. Legacy `_SUCCESS` remains readable with a warning.

A logical query binds bucket/environment, source, UTC date, Bronze ETag+size,
schema/processing version and configuration. Its R2 checkpoint contains immutable
batch attempts plus receipts, output intent and publication evidence. Only paths
in receipts are read. Retries reuse the topic and checkpoint; they never replace
unknown published data. Missing coverage is reported separately from invalid or
duplicate records and may indicate a partial day. Cross-micro-batch dedup occurs
once across the fully captured day. Weather equality at different scheduled_ts is
not duplication. is_raining is rain > 0; free_flow_speed NULL/0 gives NULL ratio.

## Gold traffic_base v2

Gold v2 uses a Vietnam local-date partition: `gold/traffic_base_v2/date=YYYY-MM-DD/`; legacy `gold/traffic_base/` is retained unchanged.
Silver UTC partitions intersecting the local day and configured collection window
are required for TomTom, Weather and Camera Metadata, including their
`_SUCCESS.json` and Parquet inventory. Camera detections are not a Gold input. The
five-field Silver key is joined exactly with a FULL OUTER JOIN across all three
sources; `scheduled_ts` remains UTC and unchanged.
`time_slot` is the UTC timestamp floored to ten minutes. Multiple observations for
one `(data_mode, dataset_id, mapping_version, location_id, time_slot)` are errors.
The Gold primary key is that five-field tuple with `time_slot`; a 144-slot grid is
required for each of the four locations in the mapping resolved for the exact
`(data_mode, dataset_id, mapping_version)` identity, including entirely missing
locations. Historical sample data uses immutable `configs/locations_v1.yaml`; the
main configuration in `configs/locations.yaml` is mapping version 2 for the real
identity. The two modes may share a dataset ID. Reject unsupported identity tuples,
location IDs or Camera IDs; never apply the active mapping to a different historical
mapping. Missing source
values are null, never zero. Camera's source key is the five-field composite key
plus `camera_id`; a Gold slot still requires one Camera observation. Inputs with
multiple observations in one Gold slot fail validation. The configured camera ID
for each location is checked before joining; no aggregation or arbitrary row
selection is performed.

The canonical ordered 47-field schema, types, and logical nullability are in
`src/gold/schema.py`. `local_ts` is TIMESTAMP_NTZ in Asia/Ho_Chi_Minh and
`local_date` comes from it; `processed_at` and `time_slot` are UTC timestamps.
TomTom `confidence` becomes `traffic_confidence`; `speed_ratio` comes from Silver;
`speed_difference = free_flow_speed - current_speed`; `travel_time_ratio` divides
current by free-flow travel time only when the denominator is positive. Weather
observation age is `fetched_ts - current_time` in seconds. Speeds are km/h, travel
times and observation age seconds, temperature °C, humidity %, precipitation and
rain mm. Camera Metadata maps `camera_id`, `event_id`, `image_uri`,
`stale_indicator`, `avg_confidence`, and vehicle counts directly to the matching
Gold fields. `camera_missing` is false only when a valid Camera row exists at the
exact composite key; missing Camera fields remain null. A valid image with no
detections keeps zero vehicle counts and may have null `avg_confidence`. Source
event IDs and Gold processing identifiers provide lineage. `is_construction`
remains typed null because no verified input supplies it.
No lag, rolling, calendar-hour or prediction features belong to v1.
