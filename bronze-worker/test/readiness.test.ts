import { describe, expect, it } from "vitest";
import type { ListOptions, ListResult, ObjectMetadata, RawReader, StoredObject } from "../src/storage";
import { DEFAULT_LAYOUT, batchFiles, batchesPerDay, tickName } from "../src/keys";
import { manifestKey } from "../src/manifest";
import { assertRawDayReady } from "../src/readiness";

const DATE = "2026-12-13";

class MemoryRaw implements RawReader {
  objects = new Map<string, string>();
  async get(key: string): Promise<StoredObject | null> {
    const value = this.objects.get(key);
    if (value === undefined) return null;
    const bytes = new TextEncoder().encode(value);
    const meta: ObjectMetadata = { key, size: bytes.length, etag: "etag" };
    return {
      ...meta,
      customMetadata: {},
      body: new ReadableStream<Uint8Array>({ start(c) { c.enqueue(bytes); c.close(); } }),
      text: async () => value,
      arrayBuffer: async () => bytes.slice().buffer,
    };
  }
  async head(key: string): Promise<ObjectMetadata | null> {
    return this.objects.has(key) ? { key, size: 1, etag: "etag" } : null;
  }
  async list(options: ListOptions = {}): Promise<ListResult> {
    const prefix = options.prefix ?? "";
    const objects = [...this.objects.keys()]
      .filter((key) => key.startsWith(prefix))
      .map((key) => ({ key, size: this.objects.get(key)!.length, etag: "etag" }));
    return { objects, truncated: false };
  }
}

function manifestJson(tickIndex: number, mutate?: (results: any[]) => void): string {
  const tick = tickName(tickIndex, DEFAULT_LAYOUT.intervalMinutes);
  const results = (["tomtom", "weather", "camera"] as const).flatMap((source) =>
    DEFAULT_LAYOUT.locations.map((location_id) => ({ source, location_id, status: "success" })),
  );
  mutate?.(results);
  return JSON.stringify({
    schema_version: "1.0",
    dataset_id: "hcmc-traffic-v2",
    scheduled_ts: `${DATE}T${tick.replace(/-/g, ":")}.000Z`,
    generated_ts: `${DATE}T${tick.replace(/-/g, ":")}.500Z`,
    results,
  });
}

function seedDay(raw: MemoryRaw) {
  for (let i = 0; i < 144; i++) {
    const tick = tickName(i, DEFAULT_LAYOUT.intervalMinutes);
    raw.objects.set(manifestKey(DATE, tick), manifestJson(i));
  }
  for (let batch = 0; batch < batchesPerDay(DEFAULT_LAYOUT); batch++) {
    for (const file of batchFiles("tomtom", DATE, batch)) {
      raw.objects.set(file.payloadKey, "{}");
      raw.objects.set(file.metaKey, "{}");
    }
  }
}

describe("Raw day readiness gate", () => {
  it("accepts 144 manifests with all 12 source/location results successful", async () => {
    const raw = new MemoryRaw();
    seedDay(raw);
    await expect(assertRawDayReady(raw, "tomtom", DATE)).resolves.toEqual({
      date: DATE,
      manifestsChecked: 144,
      expectedResultsPerManifest: 12,
      statusesChecked: 1728,
      expectedRawObjects: 1152,
      foundRawObjects: 1152,
    });
  });

  it("blocks when one expected manifest is missing", async () => {
    const raw = new MemoryRaw();
    seedDay(raw);
    raw.objects.delete(manifestKey(DATE, "12-30-00"));
    await expect(assertRawDayReady(raw, "tomtom", DATE)).rejects.toThrow(/manifest is missing/);
  });

  it("blocks when an expected payload or sidecar is missing", async () => {
    const raw = new MemoryRaw();
    seedDay(raw);
    raw.objects.delete("tomtom/date=2026-12-13/loc-01/00-00-00.meta.json");
    await expect(assertRawDayReady(raw, "tomtom", DATE)).rejects.toThrow(/payload\/sidecar objects are missing/);
  });

  it("blocks when any result is not success", async () => {
    const raw = new MemoryRaw();
    seedDay(raw);
    raw.objects.set(manifestKey(DATE, "00-00-00"), manifestJson(0, (rows) => {
      rows[0]!.status = "failed";
    }));
    await expect(assertRawDayReady(raw, "tomtom", DATE)).rejects.toThrow(/status is failed/);
  });

  it("blocks duplicate and missing source/location pairs", async () => {
    const raw = new MemoryRaw();
    seedDay(raw);
    raw.objects.set(manifestKey(DATE, "00-00-00"), manifestJson(0, (rows) => {
      rows[1] = { ...rows[0] };
    }));
    await expect(assertRawDayReady(raw, "tomtom", DATE)).rejects.toThrow(/duplicate result/);
  });
});
