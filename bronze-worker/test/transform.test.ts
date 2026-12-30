import { describe, expect, it } from "vitest";
import { DataError } from "../src/errors";
import { parseMetadata, toCameraRecord, toJsonRecord, toJsonl } from "../src/transform";

// Real files from the Sample preview.
const TOMTOM_PAYLOAD = `{
    "flowSegmentData":  {
        "frc":  "FRC3", "currentSpeed":  29, "freeFlowSpeed":  36,
        "currentTravelTime":  90, "freeFlowTravelTime":  73,
        "confidence":  0.978079, "roadClosure":  false,
        "coordinates":  { "coordinate":  [ { "latitude":  10.753435526877453, "longitude":  106.69834593733407 } ] },
        "@version":  "4"
    }
}`;

const TOMTOM_META = `{
    "schema_version":  "1.0",
    "event_id":  "hcmc-traffic-v2:tomtom:loc-01:2026-12-13T00:00:00.000Z",
    "dataset_id":  "hcmc-traffic-v2",
    "location_id":  "loc-01",
    "mapping_version":  "1",
    "scheduled_ts":  "2026-12-13T00:00:00.000Z",
    "event_ts":  null,
    "fetched_ts":  "2026-12-13T00:00:01.100Z",
    "source":  "tomtom",
    "data_mode":  "sample",
    "raw_uri":  "r2://sample-raw/tomtom/date=2026-12-13/loc-01/00-00-00.json",
    "content_type":  "application/json; charset=utf-8",
    "size_bytes":  269
}`;

const CAMERA_META = `{
    "schema_version":  "1.0",
    "event_id":  "hcmc-traffic-v2:camera:loc-01:2026-12-13T00:00:00.000Z",
    "dataset_id":  "hcmc-traffic-v2",
    "location_id":  "loc-01",
    "mapping_version":  "1",
    "scheduled_ts":  "2026-12-13T00:00:00.000Z",
    "event_ts":  null,
    "fetched_ts":  "2026-12-13T00:00:01.100Z",
    "source":  "camera",
    "data_mode":  "sample",
    "raw_uri":  "r2://sample-raw/camera/date=2026-12-13/loc-01/00-00-00.jpg",
    "content_type":  "image/jpeg",
    "size_bytes":  25741,
    "camera_id":  "63ae7669bfd3d90017e8f0d9",
    "image_uri":  "r2://sample-raw/camera/date=2026-12-13/loc-01/00-00-00.jpg",
    "stale_indicator":  "unknown"
}`;

describe("parseMetadata", () => {
  it("accepts a real sidecar, event_ts null is fine", () => {
    const m = parseMetadata(TOMTOM_META);
    expect(m.event_id).toBe("hcmc-traffic-v2:tomtom:loc-01:2026-12-13T00:00:00.000Z");
    expect(m.event_ts).toBeNull();
  });

  it("accepts an object and a BOM-prefixed string", () => {
    expect(parseMetadata(JSON.parse(TOMTOM_META)).source).toBe("tomtom");
    expect(parseMetadata("\uFEFF" + TOMTOM_META).source).toBe("tomtom");
  });

  it("keeps extra fields", () => {
    const m = parseMetadata({ ...JSON.parse(TOMTOM_META), new_field: 1 });
    expect(m.new_field).toBe(1);
  });

  it("throws DataError on bad metadata", () => {
    expect(() => parseMetadata("{not json")).toThrow(DataError);
    expect(() => parseMetadata("[]")).toThrow(DataError);
    const { event_id: _drop, ...missing } = JSON.parse(TOMTOM_META);
    expect(() => parseMetadata(missing)).toThrow(/event_id/);
    expect(() => parseMetadata({ ...JSON.parse(TOMTOM_META), source: "radar" })).toThrow(/unknown source/);
    expect(() => parseMetadata({ ...JSON.parse(TOMTOM_META), size_bytes: "269" })).toThrow(/size_bytes/);
  });

  it("size_bytes must be a finite, non-negative integer", () => {
    const base = JSON.parse(TOMTOM_META);
    for (const bad of [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY]) {
      expect(() => parseMetadata({ ...base, size_bytes: bad })).toThrow(/size_bytes/);
    }
    expect(parseMetadata({ ...base, size_bytes: 0 }).size_bytes).toBe(0);
  });
});

describe("toJsonRecord", () => {
  it("combines metadata and the whole payload", () => {
    const rec = toJsonRecord("tomtom", parseMetadata(TOMTOM_META), TOMTOM_PAYLOAD);
    expect(rec.metadata.location_id).toBe("loc-01");
    expect(rec.content).toEqual(JSON.parse(TOMTOM_PAYLOAD));
    expect(Object.keys(rec)).toEqual(["metadata", "content"]);
  });

  it("throws DataError on invalid payload JSON", () => {
    expect(() => toJsonRecord("tomtom", parseMetadata(TOMTOM_META), "{oops", "k")).toThrow(DataError);
  });

  it("throws DataError when source does not match", () => {
    expect(() => toJsonRecord("weather", parseMetadata(TOMTOM_META), TOMTOM_PAYLOAD)).toThrow(/expected source/);
  });
});

describe("toCameraRecord", () => {
  const bronzeUri = "r2://sample-traffic/bronze/camera/date=2026-12-13/images/loc-01/00-00-00.jpg";

  it("rewrites image_uri to Bronze and keeps raw_uri", () => {
    const rec = toCameraRecord(parseMetadata(CAMERA_META), bronzeUri);
    expect(rec.metadata.image_uri).toBe(bronzeUri);
    expect(rec.metadata.raw_uri).toBe("r2://sample-raw/camera/date=2026-12-13/loc-01/00-00-00.jpg");
    expect(rec.metadata.camera_id).toBe("63ae7669bfd3d90017e8f0d9");
  });

  it("does not mutate the input", () => {
    const meta = parseMetadata(CAMERA_META);
    toCameraRecord(meta, bronzeUri);
    expect(meta.image_uri).toContain("sample-raw");
  });

  it("rejects non-camera metadata", () => {
    expect(() => toCameraRecord(parseMetadata(TOMTOM_META), bronzeUri)).toThrow(DataError);
  });
});

describe("toJsonl", () => {
  it("writes one line per record, newline-terminated", () => {
    const out = toJsonl([{ a: 1 }, { b: 2 }]);
    expect(out).toBe('{"a":1}\n{"b":2}\n');
    expect(out.trimEnd().split("\n").map((l) => JSON.parse(l))).toEqual([{ a: 1 }, { b: 2 }]);
  });
  it("empty input gives empty string", () => {
    expect(toJsonl([])).toBe("");
  });
});
