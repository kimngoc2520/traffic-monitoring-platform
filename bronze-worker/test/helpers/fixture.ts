import type { PipelineContext } from "../../src/batch";
import { batchFiles, eventIdFor, scheduledTs, toR2Uri } from "../../src/keys";
import type { Source } from "../../src/types";
import { MemStore } from "./mem-store";

export const DATE = "2026-12-13";
export const DATASET = "hcmc-traffic-v2";
export const FAST = { sleep: async () => {} };

/** Một ngày Raw đầy đủ (4 location x 144 tick) cho một nguồn. */
export function seedRaw(raw: MemStore, source: Source) {
  for (let b = 0; b < 12; b++) {
    for (const f of batchFiles(source, DATE, b)) {
      let payload: Uint8Array;
      if (source === "camera") {
        payload = new Uint8Array(64);
        payload.set([0xff, 0xd8, 0xff]);
        payload[3] = Number(f.location.slice(-2));
        payload[4] = Number(f.tick.slice(0, 2));
        payload[5] = Number(f.tick.slice(3, 5));
      } else {
        payload = new TextEncoder().encode(JSON.stringify({ loc: f.location, tick: f.tick }));
      }
      const scheduled = scheduledTs(DATE, f.tick);
      const meta = {
        schema_version: "1",
        event_id: eventIdFor(DATASET, source, f.location, scheduled),
        dataset_id: DATASET,
        location_id: f.location,
        mapping_version: "v1",
        scheduled_ts: scheduled,
        event_ts: null,
        fetched_ts: scheduled,
        source,
        data_mode: "sample",
        raw_uri: toR2Uri("sample-raw", f.payloadKey),
        content_type: source === "camera" ? "image/jpeg" : "application/json",
        size_bytes: payload.byteLength,
        ...(source === "camera"
          ? { camera_id: f.location, image_uri: toR2Uri("sample-raw", f.payloadKey) }
          : {}),
      };
      raw.seed(f.payloadKey, payload);
      raw.seed(f.metaKey, JSON.stringify(meta));
    }
  }
}

export function setup(source: Source, concurrency = 4) {
  const raw = new MemStore();
  const bronze = new MemStore();
  seedRaw(raw, source);
  const ctx: PipelineContext = {
    raw,
    bronze,
    rawBucket: "sample-raw",
    bronzeBucket: "sample-traffic",
    datasetEnv: "sample",
    concurrency,
  };
  return { raw, bronze, ctx };
}
