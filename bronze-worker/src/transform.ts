import { DataError } from "./errors";
import { SOURCES } from "./types";
import type { CameraRecord, JsonRecord, RawMetadata, Source } from "./types";

const REQUIRED_STRINGS = [
  "schema_version",
  "event_id",
  "dataset_id",
  "location_id",
  "mapping_version",
  "scheduled_ts",
  "fetched_ts",
  "source",
  "data_mode",
  "raw_uri",
  "content_type",
] as const;

const stripBom = (s: string) => (s.charCodeAt(0) === 0xfeff ? s.slice(1) : s);

/** Parse and check a sidecar (or customMetadata.contract). event_ts may be null. */
export function parseMetadata(input: unknown, objectKey?: string): RawMetadata {
  let value: unknown = input;
  if (typeof input === "string") {
    try {
      value = JSON.parse(stripBom(input));
    } catch {
      throw new DataError("metadata is not valid JSON", objectKey);
    }
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new DataError("metadata must be a JSON object", objectKey);
  }
  const m = value as Record<string, unknown>;
  for (const field of REQUIRED_STRINGS) {
    if (typeof m[field] !== "string" || m[field] === "") {
      throw new DataError(`metadata missing or empty field: ${field}`, objectKey);
    }
  }
  if (!(SOURCES as readonly string[]).includes(m.source as string)) {
    throw new DataError(`unknown source: ${String(m.source)}`, objectKey);
  }
  if (m.event_ts !== null && typeof m.event_ts !== "string") {
    throw new DataError("event_ts must be a string or null", objectKey);
  }
  if (typeof m.size_bytes !== "number" || !Number.isInteger(m.size_bytes) || m.size_bytes < 0) {
    throw new DataError("size_bytes must be a non-negative integer", objectKey);
  }
  return m as RawMetadata;
}

function assertSource(metadata: RawMetadata, expected: Source, objectKey?: string): void {
  if (metadata.source !== expected) {
    throw new DataError(`expected source ${expected}, metadata says ${metadata.source}`, objectKey);
  }
}

/** TomTom / Weather: keep every metadata field and the whole payload. */
export function toJsonRecord(
  expected: Exclude<Source, "camera">,
  metadata: RawMetadata,
  payloadText: string,
  objectKey?: string,
): JsonRecord {
  assertSource(metadata, expected, objectKey);
  let content: unknown;
  try {
    content = JSON.parse(stripBom(payloadText));
  } catch {
    throw new DataError("payload is not valid JSON", objectKey);
  }
  return { metadata, content };
}

/**
 * Camera: metadata only. raw_uri keeps pointing at Raw (provenance),
 * image_uri is rewritten to the JPEG copy in Bronze.
 */
export function toCameraRecord(
  metadata: RawMetadata,
  bronzeImageUri: string,
  objectKey?: string,
): CameraRecord {
  assertSource(metadata, "camera", objectKey);
  return { metadata: { ...metadata, image_uri: bronzeImageUri } };
}

/** One JSON object per line, newline-terminated. Empty input gives "". */
export function toJsonl(records: readonly unknown[]): string {
  return records.map((r) => JSON.stringify(r) + "\n").join("");
}
