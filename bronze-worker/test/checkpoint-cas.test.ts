import { describe, expect, it } from "vitest";
import { finalizeTask, runBatch, runTask } from "../src/batch";
import { bronzeBatchStateKey, bronzeSuccessKey, mergeHistory, readState } from "../src/checkpoint";
import type { BatchError, BatchState } from "../src/checkpoint";
import { batchFiles, bronzeBatchKey, bronzeDataKey, bronzeImageKey } from "../src/keys";
import { DATE, FAST, setup } from "./helpers/fixture";
import type { MemStore } from "./helpers/mem-store";

const SRC = "tomtom" as const;
const enc = (s: string) => new TextEncoder().encode(s);
const dec = (b: Uint8Array) => new TextDecoder().decode(b);
const lines = async (store: MemStore, key: string) =>
  (await (await store.get(key))!.text()).trim().split("\n");
const imageKeys = (store: MemStore) =>
  [...store.objects.keys()].filter((k) => k.startsWith(`bronze/camera/date=${DATE}/images/`));

describe("checkpoint: ghi đồng thời", () => {
  it("hai writer cùng tạo state: bên thua nhận kết quả bên thắng, chỉ 1 lần ghi state", async () => {
    const { ctx, bronze } = setup(SRC);
    const stateKey = bronzeBatchStateKey(SRC, DATE, 0);
    // trước khi A ghi state, B chạy trọn batch 0 và ghi state trước
    bronze.beforePut.set(stateKey, async () => {
      await runBatch(ctx, SRC, DATE, 0, FAST);
    });

    const a = await runBatch(ctx, SRC, DATE, 0, FAST);

    expect(a.skipped).toBe(true);
    expect(a.state.status).toBe("SUCCESS");
    expect(a.state.attempts).toBe(1);
    expect(bronze.putLog.filter((k) => k === stateKey)).toHaveLength(1);
    expect(await readState(bronze, stateKey)).toEqual(a.state);
  });

  it("state bị đổi giữa chừng: gộp attempts và lịch sử, không mất lịch sử của writer kia", async () => {
    const { ctx, raw, bronze } = setup(SRC);
    const stateKey = bronzeBatchStateKey(SRC, DATE, 0);
    const bad = batchFiles(SRC, DATE, 0)[0]!;

    raw.seed(bad.payloadKey, "{bad");
    const failed = await runBatch(ctx, SRC, DATE, 0, FAST);
    expect(failed.state.status).toBe("FAILED");
    raw.seed(bad.payloadKey, JSON.stringify({ ok: true }));

    // writer khác ghi thêm 1 lần thử lỗi vào state trong lúc A đang xử lý
    bronze.beforePut.set(stateKey, async () => {
      const cur = (await readState(bronze, stateKey)) as BatchState;
      const other: BatchState = {
        ...cur,
        attempts: cur.attempts + 1,
        history: [
          ...cur.history,
          { kind: "system", message: "other worker", attempt: 2, at: "2026-12-19T00:00:00.000Z" },
        ],
      };
      bronze.seed(stateKey, JSON.stringify(other));
    });

    const a = await runBatch(ctx, SRC, DATE, 0, FAST);

    expect(a.state.status).toBe("SUCCESS");
    expect(a.state.attempts).toBe(3); // 1 lần lỗi trước + 1 lần của writer kia + 1 lần của A
    expect(a.state.history.map((h) => h.message)).toContain("other worker");
    expect(a.state.history).toHaveLength(2);
    expect(await readState(bronze, stateKey)).toEqual(a.state);
  });
});

describe("checkpoint: xác minh nội dung", () => {
  it("jsonl bị đổi nội dung nhưng cùng size: ETag khác -> không bỏ qua, làm lại", async () => {
    const { ctx, bronze } = setup(SRC);
    await runBatch(ctx, SRC, DATE, 0, FAST);
    const key = bronzeBatchKey(SRC, DATE, 0);
    const original = bronze.objects.get(key)!.bytes;

    const tampered = enc(dec(original).replace("loc-01", "loc-0X"));
    expect(tampered.byteLength).toBe(original.byteLength);
    bronze.seed(key, tampered); // etag mới, size giữ nguyên

    const again = await runBatch(ctx, SRC, DATE, 0, FAST);
    expect(again.skipped).toBe(false);
    expect(bronze.objects.get(key)!.bytes).toEqual(original);
  });

  it("finalize so sha256: nội dung sai mà ETag giữ nguyên -> hạ batch về FAILED, không publish", async () => {
    const { ctx, bronze } = setup(SRC);
    for (let i = 0; i < 12; i++) await runBatch(ctx, SRC, DATE, i, FAST);

    const o = bronze.objects.get(bronzeBatchKey(SRC, DATE, 3))!;
    o.bytes = enc(dec(o.bytes).replace("loc-01", "loc-0X")); // etag và size không đổi

    const r1 = await runTask(ctx, SRC, DATE, FAST);
    expect(r1.status).toBe("INCOMPLETE");
    expect(r1.failedBatches).toEqual([3]);
    expect(await bronze.head(bronzeDataKey(SRC, DATE))).toBeNull();
    expect(await bronze.head(bronzeSuccessKey(SRC, DATE))).toBeNull();
    const st = await readState(bronze, bronzeBatchStateKey(SRC, DATE, 3));
    expect(st?.status).toBe("FAILED");
    expect(st?.lastError?.message).toBe("batch checksum mismatch");

    const r2 = await runTask(ctx, SRC, DATE, FAST);
    expect(r2.status).toBe("PUBLISHED");
    expect(r2.batches.filter((b) => !b.skipped).map((b) => b.index)).toEqual([3]);
  });
});

describe("camera: lỗi giữa batch", () => {
  it("lỗi system ở ảnh thứ 31: retry ghi đè cùng key, đủ 48 ảnh, không trùng", async () => {
    const { ctx, raw, bronze } = setup("camera", 1);
    const files = batchFiles("camera", DATE, 0);
    const f31 = files[30]!;
    bronze.failOnce.add(bronzeImageKey(DATE, f31.location, f31.tick));

    const out = await runBatch(ctx, "camera", DATE, 0, FAST);

    expect(out.state.status).toBe("SUCCESS");
    expect(out.state.attempts).toBe(2);
    expect(out.state.history[0]?.kind).toBe("system");
    expect(imageKeys(bronze)).toHaveLength(48);
    for (const f of files) {
      const copied = bronze.objects.get(bronzeImageKey(DATE, f.location, f.tick))!.bytes;
      expect(copied).toEqual(raw.objects.get(f.payloadKey)!.bytes);
    }
  });

  it("lỗi data ở ảnh thứ 31: ảnh sót chỉ là rác chưa chính thức; sửa xong chạy lại ghi đè đúng chỗ", async () => {
    const { ctx, raw, bronze } = setup("camera", 1);
    const files = batchFiles("camera", DATE, 0);
    const f31 = files[30]!;
    const original = raw.objects.get(f31.payloadKey)!.bytes;
    raw.seed(f31.payloadKey, new Uint8Array([0xff, 0xd8, 0xff, 1, 2])); // size lệch

    const failed = await runBatch(ctx, "camera", DATE, 0, FAST);
    expect(failed.state.status).toBe("FAILED");
    expect(failed.state.lastError?.objectKey).toBe(f31.payloadKey);
    expect(imageKeys(bronze)).toHaveLength(30); // sót lại, nhưng không có batch jsonl tham chiếu
    expect(await bronze.head(bronzeBatchKey("camera", DATE, 0))).toBeNull();

    raw.seed(f31.payloadKey, original);
    const ok = await runBatch(ctx, "camera", DATE, 0, FAST);
    expect(ok.state.status).toBe("SUCCESS");
    expect(ok.state.attempts).toBe(2);
    expect(imageKeys(bronze)).toHaveLength(48);

    // mọi image_uri trong batch SUCCESS đều trỏ tới ảnh có thật
    const records = (await lines(bronze, bronzeBatchKey("camera", DATE, 0))).map((l) => JSON.parse(l));
    expect(records).toHaveLength(48);
    for (const r of records) {
      const key = String(r.metadata.image_uri).replace("r2://sample-traffic/", "");
      expect(bronze.objects.has(key)).toBe(true);
    }
  });
});

describe("mergeHistory", () => {
  it("bỏ trùng cả bên trong extra", () => {
    const e = (message: string): BatchError => ({ kind: "system", message, attempt: 1, at: "t" });
    const merged = mergeHistory([e("a")], [e("b"), e("b"), e("a")]);
    expect(merged.map((x) => x.message)).toEqual(["a", "b"]);
  });
});

describe("publish consistency", () => {
  it("finalize phát hiện batch đổi giữa lúc snapshot và lúc publish, không ghi data.jsonl", async () => {
    const { ctx, bronze } = setup(SRC);
    for (let i = 0; i < 12; i++) await runBatch(ctx, SRC, DATE, i, FAST);
    bronze.getCount.clear();

    const key5 = bronzeBatchKey(SRC, DATE, 5);
    const state5 = bronzeBatchStateKey(SRC, DATE, 5);
    // lần get state thứ 2 của batch 6 là lúc kiểm tra lại trước khi publish
    bronze.onGet = (key, nth) => {
      if (key === state5 && nth === 2) {
        bronze.seed(key5, enc(dec(bronze.objects.get(key5)!.bytes).replace("loc-01", "loc-0X")));
      }
    };

    const fin = await finalizeTask(ctx, SRC, DATE);
    expect(fin.published).toBe(false);
    expect(fin.missing).toEqual([5]);
    expect(await bronze.head(bronzeDataKey(SRC, DATE))).toBeNull();
    expect(await bronze.head(bronzeSuccessKey(SRC, DATE))).toBeNull();

    bronze.onGet = undefined;
    const again = await runTask(ctx, SRC, DATE, FAST);
    expect(again.status).toBe("PUBLISHED");
    expect(again.batches.filter((b) => !b.skipped).map((b) => b.index)).toEqual([5]);
  });

  it("marker còn nhưng data.jsonl mất: không báo ALREADY_PUBLISHED, publish lại", async () => {
    const { ctx, bronze } = setup(SRC);
    expect((await runTask(ctx, SRC, DATE, FAST)).status).toBe("PUBLISHED");
    await bronze.delete([bronzeDataKey(SRC, DATE)]);

    const r = await runTask(ctx, SRC, DATE, FAST);
    expect(r.status).toBe("PUBLISHED");
    expect(await bronze.head(bronzeDataKey(SRC, DATE))).not.toBeNull();
  });
});
