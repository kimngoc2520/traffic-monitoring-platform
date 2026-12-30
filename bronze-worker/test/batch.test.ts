import { describe, expect, it } from "vitest";
import { runBatch, runTask } from "../src/batch";
import type { PipelineContext } from "../src/batch";
import { bronzeBatchStateKey, bronzeSuccessKey, readState } from "../src/checkpoint";
import {
  batchFiles,
  bronzeBatchKey,
  bronzeDataKey,
  bronzeImageKey,
  eventIdFor,
  scheduledTs,
  toR2Uri,
} from "../src/keys";
import type {
  BronzeStore,
  ListOptions,
  ListResult,
  ObjectMetadata,
  PutOptions,
  PutValue,
  StoredObject,
} from "../src/storage";
import type { Source } from "../src/types";

// ---- in-memory store (thay bằng MockBronzeStore nếu constructor tương thích) ----

async function toBytes(v: PutValue): Promise<Uint8Array> {
  if (typeof v === "string") return new TextEncoder().encode(v);
  if (v instanceof Uint8Array) return v.slice();
  if (v instanceof ArrayBuffer) return new Uint8Array(v.slice(0));
  return new Uint8Array(await new Response(v as ReadableStream).arrayBuffer());
}

class MemStore implements BronzeStore {
  readonly objects = new Map<string, { bytes: Uint8Array; etag: string }>();
  readonly putLog: string[] = [];
  /** put vào các key này sẽ ném lỗi đúng 1 lần (giả lập R2 503). */
  readonly failOnce = new Set<string>();
  private n = 0;

  seed(key: string, value: string | Uint8Array) {
    const bytes = typeof value === "string" ? new TextEncoder().encode(value) : value;
    this.objects.set(key, { bytes, etag: `e${++this.n}` });
  }

  private meta(key: string): ObjectMetadata {
    const o = this.objects.get(key) as { bytes: Uint8Array; etag: string };
    return { key, size: o.bytes.byteLength, etag: o.etag, customMetadata: {} };
  }

  async get(key: string): Promise<StoredObject | null> {
    const o = this.objects.get(key);
    if (!o) return null;
    const bytes = o.bytes;
    return {
      ...this.meta(key),
      customMetadata: {},
      body: new ReadableStream<Uint8Array>({
        start(c) {
          c.enqueue(bytes);
          c.close();
        },
      }),
      text: async () => new TextDecoder().decode(bytes),
      arrayBuffer: async () => bytes.slice().buffer as ArrayBuffer,
    };
  }

  async head(key: string) {
    return this.objects.has(key) ? this.meta(key) : null;
  }

  async list(options: ListOptions = {}): Promise<ListResult> {
    const keys = [...this.objects.keys()].filter((k) => k.startsWith(options.prefix ?? ""));
    return { objects: keys.map((k) => this.meta(k)), truncated: false };
  }

  async put(key: string, value: PutValue, _options: PutOptions = {}) {
    if (this.failOnce.delete(key)) throw new Error("R2 503");
    const bytes = await toBytes(value);
    this.objects.set(key, { bytes, etag: `e${++this.n}` });
    this.putLog.push(key);
    return this.meta(key);
  }

  async delete(keys: string[]) {
    for (const k of keys) this.objects.delete(k);
  }
}

// ---- fixture ----

const DATE = "2026-12-13";
const DATASET = "hcmc-traffic-v2";
const FAST = { sleep: async () => {} };

function seedRaw(raw: MemStore, source: Source) {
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

function setup(source: Source) {
  const raw = new MemStore();
  const bronze = new MemStore();
  seedRaw(raw, source);
  const ctx: PipelineContext = {
    raw,
    bronze,
    rawBucket: "sample-raw",
    bronzeBucket: "sample-traffic",
    datasetEnv: "sample",
    concurrency: 4,
  };
  return { raw, bronze, ctx };
}

const lines = async (store: MemStore, key: string) =>
  (await (await store.get(key))!.text()).trim().split("\n");

// ---- tests ----

describe("batch processor", () => {
  it("tomtom: 12 batch x 48 file -> publish data.jsonl đúng thứ tự", async () => {
    const { ctx, bronze } = setup("tomtom");
    const res = await runTask(ctx, "tomtom", DATE, FAST);

    expect(res.status).toBe("PUBLISHED");
    expect(res.records).toBe(576);
    expect(res.batches).toHaveLength(12);

    for (let i = 0; i < 12; i++) {
      expect(await lines(bronze, bronzeBatchKey("tomtom", DATE, i))).toHaveLength(48);
    }
    const data = await lines(bronze, bronzeDataKey("tomtom", DATE));
    expect(data).toHaveLength(576);
    expect(JSON.parse(data[0] as string).metadata.scheduled_ts).toBe(`${DATE}T00:00:00.000Z`);
    expect(JSON.parse(data[0] as string).metadata.location_id).toBe("loc-01");
    expect(JSON.parse(data[575] as string).metadata.scheduled_ts).toBe(`${DATE}T23:50:00.000Z`);
    expect(JSON.parse(data[0] as string).content).toEqual({ loc: "loc-01", tick: "00-00-00" });
    expect(await bronze.head(bronzeSuccessKey("tomtom", DATE))).not.toBeNull();
  });

  it("chỉ checkpoint theo batch: 12 jsonl + 12 state, không có key theo file", async () => {
    const { ctx, bronze } = setup("weather");
    await runTask(ctx, "weather", DATE, FAST);
    const cp = [...bronze.objects.keys()].filter((k) =>
      k.startsWith(`bronze/weather/date=${DATE}/_checkpoint/`),
    );
    expect(cp).toHaveLength(24);
  });

  it("camera: copy JPEG, đổi image_uri, giữ raw_uri, không đụng Raw", async () => {
    const { ctx, raw, bronze } = setup("camera");
    const rawBefore = [...raw.objects.entries()].map(([k, v]) => `${k}:${v.etag}`).sort();

    const res = await runTask(ctx, "camera", DATE, FAST);
    expect(res.status).toBe("PUBLISHED");
    expect(res.images).toBe(576);

    const imgKey = bronzeImageKey(DATE, "loc-01", "00-00-00");
    const src = raw.objects.get(`camera/date=${DATE}/loc-01/00-00-00.jpg`)!.bytes;
    expect(bronze.objects.get(imgKey)!.bytes).toEqual(src);

    const first = JSON.parse((await lines(bronze, bronzeDataKey("camera", DATE)))[0] as string);
    expect(first.metadata.image_uri).toBe(toR2Uri("sample-traffic", imgKey));
    expect(first.metadata.raw_uri).toBe(toR2Uri("sample-raw", `camera/date=${DATE}/loc-01/00-00-00.jpg`));
    expect(first).not.toHaveProperty("content");

    expect([...raw.objects.entries()].map(([k, v]) => `${k}:${v.etag}`).sort()).toEqual(rawBefore);
  });

  it("chạy lại: bỏ qua batch SUCCESS, không ghi lại gì", async () => {
    const { ctx, bronze } = setup("tomtom");
    const first = await runBatch(ctx, "tomtom", DATE, 0, FAST);
    expect(first.skipped).toBe(false);
    const putsAfterFirst = bronze.putLog.length;

    const second = await runBatch(ctx, "tomtom", DATE, 0, FAST);
    expect(second.skipped).toBe(true);
    expect(bronze.putLog.length).toBe(putsAfterFirst);

    await runTask(ctx, "tomtom", DATE, FAST);
    expect((await runTask(ctx, "tomtom", DATE, FAST)).status).toBe("ALREADY_PUBLISHED");
  });

  it("lỗi system: retry cả batch và thành công, lưu lịch sử", async () => {
    const { ctx, bronze } = setup("tomtom");
    bronze.failOnce.add(bronzeBatchKey("tomtom", DATE, 2));

    const res = await runTask(ctx, "tomtom", DATE, FAST);
    expect(res.status).toBe("PUBLISHED");

    const state = await readState(bronze, bronzeBatchStateKey("tomtom", DATE, 2));
    expect(state?.status).toBe("SUCCESS");
    expect(state?.attempts).toBe(2);
    expect(state?.history).toHaveLength(1);
    expect(state?.history[0]?.kind).toBe("system");
  });

  it("lỗi data: batch FAILED, không publish; sửa dữ liệu rồi chạy lại chỉ làm batch lỗi", async () => {
    const { ctx, raw, bronze } = setup("tomtom");
    const bad = batchFiles("tomtom", DATE, 4)[0]!;
    raw.seed(bad.payloadKey, "{not json");

    const res = await runTask(ctx, "tomtom", DATE, FAST);
    expect(res.status).toBe("INCOMPLETE");
    expect(res.failedBatches).toEqual([4]);
    expect(res.batches.filter((b) => b.status === "SUCCESS")).toHaveLength(11);
    expect(await bronze.head(bronzeDataKey("tomtom", DATE))).toBeNull();
    expect(await bronze.head(bronzeSuccessKey("tomtom", DATE))).toBeNull();

    const failed = await readState(bronze, bronzeBatchStateKey("tomtom", DATE, 4));
    expect(failed?.status).toBe("FAILED");
    expect(failed?.lastError?.kind).toBe("data");
    expect(failed?.lastError?.objectKey).toBe(bad.payloadKey);
    expect(failed?.attempts).toBe(1); // lỗi data không retry trong cùng lần chạy

    raw.seed(bad.payloadKey, JSON.stringify({ ok: true }));
    bronze.putLog.length = 0;

    const again = await runTask(ctx, "tomtom", DATE, FAST);
    expect(again.status).toBe("PUBLISHED");
    expect(again.batches.filter((b) => !b.skipped).map((b) => b.index)).toEqual([4]);
    expect(bronze.putLog.filter((k) => k.endsWith("batch-005.jsonl"))).toHaveLength(1);
    expect((await readState(bronze, bronzeBatchStateKey("tomtom", DATE, 4)))?.attempts).toBe(2);
  });

  it("camera: size_bytes lệch -> DataError, không ghi record", async () => {
    const { ctx, raw, bronze } = setup("camera");
    const f = batchFiles("camera", DATE, 0)[0]!;
    raw.seed(f.payloadKey, new Uint8Array([0xff, 0xd8, 0xff, 1, 2]));

    const out = await runBatch(ctx, "camera", DATE, 0, FAST);
    expect(out.state.status).toBe("FAILED");
    expect(out.state.lastError?.kind).toBe("data");
    expect(await bronze.head(bronzeBatchKey("camera", DATE, 0))).toBeNull();
  });

  it("Sample không được trỏ vào bucket Real", async () => {
    const { ctx } = setup("tomtom");
    await expect(
      runTask({ ...ctx, bronzeBucket: "real-traffic" }, "tomtom", DATE, FAST),
    ).rejects.toThrow(/does not belong/);
  });
});
