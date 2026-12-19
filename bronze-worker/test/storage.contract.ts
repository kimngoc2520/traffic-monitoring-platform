import { describe, expect, it } from "vitest";
import { listAll, listAllKeys } from "../src/storage";
import type { BronzeStore, RawReader } from "../src/storage";

/** Behaviour every BronzeStore must have (Mock now, R2 on Miniflare next). */
export function runStorageContract(name: string, makeStore: () => BronzeStore | Promise<BronzeStore>) {
  describe(`storage contract: ${name}`, () => {
    it("get/head on a missing key return null", async () => {
      const s = await makeStore();
      expect(await s.get("nope")).toBeNull();
      expect(await s.head("nope")).toBeNull();
    });

    it("put then get round-trips body, size, etag and customMetadata", async () => {
      const s = await makeStore();
      const meta = await s.put("a/b.json", '{"x":1}', { customMetadata: { contract: "{}" } });
      expect(meta?.size).toBe(7);
      const obj = await s.get("a/b.json");
      expect(await obj!.text()).toBe('{"x":1}');
      expect(obj!.size).toBe(7);
      expect(obj!.etag).toBe(meta!.etag);
      expect(obj!.customMetadata).toEqual({ contract: "{}" });
      expect((await s.head("a/b.json"))!.customMetadata).toEqual({ contract: "{}" });
    });

    it("overwrite changes the etag", async () => {
      const s = await makeStore();
      const first = await s.put("k", "one");
      const second = await s.put("k", "two!");
      expect(second!.etag).not.toBe(first!.etag);
      expect(await (await s.get("k"))!.text()).toBe("two!");
    });

    it("accepts bytes and streams, and body streams back out", async () => {
      const s = await makeStore();
      const bytes = new Uint8Array([0xff, 0xd8, 0xff, 0xe0, 1, 2, 3]);
      await s.put("img.jpg", bytes);
      const src = await s.get("img.jpg");
      await s.put("copy.jpg", src!.body);
      const copy = await s.get("copy.jpg");
      expect(new Uint8Array(await copy!.arrayBuffer())).toEqual(bytes);
    });

    it("list filters by prefix and returns keys in order", async () => {
      const s = await makeStore();
      for (const k of ["b/2", "a/2", "a/1", "c/1"]) await s.put(k, "x");
      expect(await listAllKeys(s, { prefix: "a/" })).toEqual(["a/1", "a/2"]);
      expect(await listAllKeys(s, { prefix: "zzz" })).toEqual([]);
    });

    it("list paginates without losing or repeating keys", async () => {
      const s = await makeStore();
      const keys = Array.from({ length: 25 }, (_, i) => `p/${String(i).padStart(3, "0")}`);
      for (const k of keys) await s.put(k, "x");
      const first = await s.list({ prefix: "p/", limit: 10 });
      expect(first.objects.length).toBeLessThanOrEqual(10);
      expect(first.truncated).toBe(true);
      expect(first.cursor).toBeTruthy();
      expect(await listAllKeys(s, { prefix: "p/", limit: 10 })).toEqual(keys);
    });

    it("list returns customMetadata only when asked", async () => {
      const s = await makeStore();
      await s.put("m/1", "x", { customMetadata: { contract: "c" } });
      const plain = await s.list({ prefix: "m/" });
      expect(plain.objects[0].customMetadata).toBeUndefined();
      const rich = await s.list({ prefix: "m/", includeCustomMetadata: true });
      expect(rich.objects[0].customMetadata).toEqual({ contract: "c" });
    });

    it("onlyIfAbsent refuses to overwrite", async () => {
      const s = await makeStore();
      expect(await s.put("once", "first", { onlyIfAbsent: true })).not.toBeNull();
      expect(await s.put("once", "second", { onlyIfAbsent: true })).toBeNull();
      expect(await (await s.get("once"))!.text()).toBe("first");
    });

    it("onlyIfEtag writes only on a matching etag", async () => {
      const s = await makeStore();
      const v1 = await s.put("c", "v1");
      expect(await s.put("c", "stale", { onlyIfEtag: "not-the-etag" })).toBeNull();
      expect(await s.put("c", "v2", { onlyIfEtag: v1!.etag })).not.toBeNull();
      expect(await (await s.get("c"))!.text()).toBe("v2");
    });

    it("delete removes keys and ignores missing ones", async () => {
      const s = await makeStore();
      await s.put("d/1", "x");
      await s.put("d/2", "x");
      await s.delete(["d/1", "d/missing"]);
      expect(await listAllKeys(s, { prefix: "d/" })).toEqual(["d/2"]);
    });
  });
}

// Compile-time guard: a RawReader cannot write or delete.
export function rawReaderCannotWrite(raw: RawReader) {
  // @ts-expect-error put does not exist on RawReader
  void raw.put;
  // @ts-expect-error delete does not exist on RawReader
  void raw.delete;
}

export async function collect(reader: RawReader) {
  const out = [];
  for await (const o of listAll(reader)) out.push(o);
  return out;
}
