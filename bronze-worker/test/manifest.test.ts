import { describe, expect, it } from "vitest";
import { DataError } from "../src/errors";
import { DEFAULT_LAYOUT } from "../src/keys";
import { manifestKey, manifestKeysForDay, parseManifest, parseManifestKey } from "../src/manifest";

// Shape of the real Sample manifest (2026-12-13T00-00-00Z.json), shortened.
const REAL = `{
    "schema_version":  "1.0",
    "dataset_id":  "hcmc-traffic-v2",
    "scheduled_ts":  "2026-12-13T00:00:00.000Z",
    "generated_ts":  "2026-12-13T00:00:07.185Z",
    "results":  [
        { "source": "tomtom", "location_id": "loc-01", "status": "success" },
        { "source": "camera", "location_id": "loc-01", "status": "success" },
        { "source": "weather", "location_id": "loc-01", "status": "success" }
    ]
}`;

describe("manifest keys", () => {
  it("builds the 144 keys of a day on the 10-minute grid", () => {
    const keys = manifestKeysForDay("2026-12-13", DEFAULT_LAYOUT);
    expect(keys).toHaveLength(144);
    expect(keys[0]).toBe("manifests/2026-12-13T00-00-00Z.json");
    expect(keys[1]).toBe("manifests/2026-12-13T00-10-00Z.json");
    expect(keys.at(-1)).toBe("manifests/2026-12-13T23-50-00Z.json");
    expect(manifestKey("2026-12-13", "00-10-00")).toBe(keys[1]);
  });

  it("parses a key back into date and tick", () => {
    expect(parseManifestKey("manifests/2026-12-13T00-10-00Z.json")).toEqual({ date: "2026-12-13", tick: "00-10-00" });
    expect(parseManifestKey("manifests/readme.txt")).toBeNull();
    expect(parseManifestKey("tomtom/date=2026-12-13/loc-01/00-00-00.json")).toBeNull();
  });
});

describe("parseManifest", () => {
  it("accepts the real shape", () => {
    const m = parseManifest(REAL);
    expect(m.results).toHaveLength(3);
    expect(m.results[0]).toEqual({ source: "tomtom", location_id: "loc-01", status: "success" });
  });

  it("keeps statuses it has never seen", () => {
    const m = parseManifest(REAL.replace('"success"', '"some_new_status"'));
    expect(m.results[0].status).toBe("some_new_status");
  });

  it("throws DataError on bad shapes", () => {
    expect(() => parseManifest("{nope")).toThrow(DataError);
    expect(() => parseManifest("[]")).toThrow(DataError);
    expect(() => parseManifest(REAL.replace('"results"', '"rows"'))).toThrow(/results/);
    expect(() => parseManifest(REAL.replace('"tomtom"', '"radar"'))).toThrow(/unknown source/);
    expect(() => parseManifest(REAL.replace('"status": "success"', '"status": ""'))).toThrow(/status/);
    expect(() => parseManifest(REAL.replace('"dataset_id":  "hcmc-traffic-v2",', ""))).toThrow(/dataset_id/);
  });
});
