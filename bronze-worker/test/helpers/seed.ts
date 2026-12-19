import { DEFAULT_LAYOUT, batchFiles, batchesPerDay, eventIdFor, scheduledTs, tickName, ticksPerDay } from "../../src/keys";
import { manifestKey } from "../../src/manifest";
import { MockBronzeStore } from "../../src/mock-storage";
import { SOURCES } from "../../src/types";
import type { DayLayout, Source } from "../../src/types";

export const DATE = "2026-12-13";
const DATASET = "hcmc-traffic-v2";

export interface SeedOptions {
  date?: string;
  sources?: readonly Source[];
  layout?: DayLayout;
  manifests?: boolean;
}

function payloadBytes(source: Source, key: string): Uint8Array {
  if (source === "camera") return new Uint8Array([0xff, 0xd8, 0xff, 0xe0, ...new TextEncoder().encode(key.slice(-12))]);
  const body = source === "tomtom" ? { flowSegmentData: { currentSpeed: 29 } } : { current: { temperature_2m: 28.5 }, units: "°C" };
  return new TextEncoder().encode(JSON.stringify(body));
}

export function metaFor(source: Source, date: string, location: string, tick: string, key: string, size: number) {
  const scheduled = scheduledTs(date, tick);
  const meta: Record<string, unknown> = {
    schema_version: "1.0",
    event_id: eventIdFor(DATASET, source, location, scheduled),
    dataset_id: DATASET,
    location_id: location,
    mapping_version: "1",
    scheduled_ts: scheduled,
    event_ts: source === "weather" ? scheduled : null,
    fetched_ts: scheduled.replace(".000Z", ".500Z"),
    source,
    data_mode: "sample",
    raw_uri: `r2://sample-raw/${key}`,
    content_type: source === "camera" ? "image/jpeg" : "application/json; charset=utf-8",
    size_bytes: size,
  };
  if (source === "camera") {
    meta.camera_id = "cam-001";
    meta.image_uri = `r2://sample-raw/${key}`;
    meta.stale_indicator = "unknown";
  }
  return meta;
}

/** A clean, complete day in Raw: payload + sidecar + contract metadata per cell, one manifest per tick. */
export async function seedDay(store: MockBronzeStore, options: SeedOptions = {}): Promise<void> {
  const date = options.date ?? DATE;
  const sources = options.sources ?? SOURCES;
  const layout = options.layout ?? DEFAULT_LAYOUT;
  for (const source of sources) {
    for (let b = 0; b < batchesPerDay(layout); b++) {
      for (const f of batchFiles(source, date, b, layout)) {
        const bytes = payloadBytes(source, f.payloadKey);
        const meta = metaFor(source, date, f.location, f.tick, f.payloadKey, bytes.length);
        await store.put(f.payloadKey, bytes, { customMetadata: { contract: JSON.stringify(meta) } });
        await store.put(f.metaKey, JSON.stringify(meta, null, 4));
      }
    }
  }
  if (options.manifests === false) return;
  for (let t = 0; t < ticksPerDay(layout); t++) {
    const tick = tickName(t, layout.intervalMinutes);
    await store.put(manifestKey(date, tick), manifestJson(date, tick, sources, layout));
  }
}

export function manifestJson(
  date: string,
  tick: string,
  sources: readonly Source[],
  layout: DayLayout = DEFAULT_LAYOUT,
  overrides: Record<string, string> = {},
): string {
  const scheduled = scheduledTs(date, tick);
  const results = layout.locations.flatMap((location_id) =>
    sources.map((source) => ({ source, location_id, status: overrides[`${source}/${location_id}`] ?? "success" })),
  );
  return JSON.stringify({
    schema_version: "1.0",
    dataset_id: DATASET,
    scheduled_ts: scheduled,
    generated_ts: new Date(Date.parse(scheduled) + 7000).toISOString(),
    results,
  });
}

export async function readText(store: MockBronzeStore, key: string): Promise<string> {
  return (await store.get(key))!.text();
}
