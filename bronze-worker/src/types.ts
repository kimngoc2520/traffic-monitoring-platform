export const SOURCES = ["tomtom", "weather", "camera"] as const;
export type Source = (typeof SOURCES)[number];

/** Sidecar `.meta.json` (also stored in R2 customMetadata.contract). */
export interface RawMetadata {
  schema_version: string;
  event_id: string;
  dataset_id: string;
  location_id: string;
  mapping_version: string;
  scheduled_ts: string;
  /** null for tomtom and camera in the current Sample data. */
  event_ts: string | null;
  fetched_ts: string;
  source: Source;
  data_mode: string;
  raw_uri: string;
  content_type: string;
  size_bytes: number;
  // camera only
  camera_id?: string;
  image_uri?: string;
  stale_indicator?: string;
  // keep any extra field the crawler adds; Bronze does not drop fields
  [extra: string]: unknown;
}

/** TomTom / Weather record. */
export interface JsonRecord {
  metadata: RawMetadata;
  content: unknown;
}

/** Camera record: metadata only, the JPEG lives next to it in Bronze. */
export interface CameraRecord {
  metadata: RawMetadata;
}

export type BronzeRecord = JsonRecord | CameraRecord;

/** How one day of Raw is laid out. Not hardcoded so Real can differ from Sample. */
export interface DayLayout {
  locations: string[];
  intervalMinutes: number;
  ticksPerBatch: number;
}

/** One Raw payload and its sidecar. */
export interface FileRef {
  location: string;
  /** "HH-MM-SS" */
  tick: string;
  payloadKey: string;
  metaKey: string;
}
