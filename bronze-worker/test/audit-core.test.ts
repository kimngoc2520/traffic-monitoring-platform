import { beforeEach, describe, expect, it } from "vitest";
import { auditDay, discoverDates, pickSpread } from "../src/audit-core";
import type { DayAudit, Finding } from "../src/audit-core";
import { MockBronzeStore } from "../src/mock-storage";
import { manifestKey } from "../src/manifest";
import { DATE, manifestJson, metaFor, seedDay } from "./helpers/seed";
import { DEFAULT_LAYOUT } from "../src/keys";
import type { Source } from "../src/types";

const TOMTOM = ["tomtom"] as const;
const key = (source: Source, loc: string, tick: string, ext = "json") => `${source}/date=${DATE}/${loc}/${tick}.${ext}`;
const codes = (fs: Finding[]) => fs.map((f) => f.code);
const allFindings = (a: DayAudit) => [...a.sources.flatMap((s) => s.findings), ...a.manifests.findings];
const find = (a: DayAudit, code: string) => allFindings(a).find((f) => f.code === code);

let store: MockBronzeStore;
beforeEach(async () => {
  store = new MockBronzeStore();
  await seedDay(store, { sources: TOMTOM });
});

describe("pickSpread", () => {
  it("spreads picks across the list and handles edges", () => {
    expect(pickSpread([1, 2, 3, 4, 5, 6], 3)).toEqual([1, 3, 5]);
    expect(pickSpread([1, 2], 5)).toEqual([1, 2]);
    expect(pickSpread([1, 2], 0)).toEqual([]);
    expect(pickSpread([], 3)).toEqual([]);
  });
});

describe("auditDay on a clean day", () => {
  it("passes with nothing to report", async () => {
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 144, sidecarSamples: 5 });
    expect(a.ok).toBe(true);
    const s = a.sources[0];
    expect(s.expectedPayloads).toBe(576);
    expect(s.foundPayloads).toBe(576);
    expect(s.foundSidecars).toBe(576);
    expect(s.perLocation).toEqual({ "loc-01": 144, "loc-02": 144, "loc-03": 144, "loc-04": 144 });
    expect(s.datasetIds).toEqual(["hcmc-traffic-v2"]);
    expect(s.sidecarChecks).toEqual({ sampled: 5, mismatches: 0 });
    expect(s.findings).toEqual([]);
    expect(a.manifests).toMatchObject({ expected: 144, found: 144, read: 144, allRead: true });
    expect(a.manifests.statusCounts).toEqual({ success: 576 });
    expect(a.manifests.generatedLagSeconds).toEqual({ min: 7, max: 7 });
    expect(a.manifests.findings).toEqual([]);
  });

  it("works across all three sources", async () => {
    const all = new MockBronzeStore();
    await seedDay(all);
    const a = await auditDay(all, { date: DATE, manifestReads: 4 });
    expect(a.ok).toBe(true);
    expect(a.sources.map((s) => s.foundPayloads)).toEqual([576, 576, 576]);
    expect(a.manifests.findings.map((f) => f.code)).toEqual(["manifest_cross_check_skipped"]);
  });
});

describe("layout problems", () => {
  it("reports a missing payload and sidecar", async () => {
    await store.delete([key("tomtom", "loc-02", "00-10-00")]);
    await store.delete([key("tomtom", "loc-03", "01-00-00", "meta.json")]);
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 144 });
    expect(a.ok).toBe(false);
    expect(find(a, "payload_missing")?.examples).toEqual([key("tomtom", "loc-02", "00-10-00")]);
    expect(find(a, "sidecar_missing")).toBeDefined();
    // manifest still said success for the missing payload
    expect(find(a, "manifest_success_but_payload_missing")?.count).toBe(1);
  });

  it("warns about keys that are not part of the layout but does not fail", async () => {
    await store.put(key("tomtom", "loc-01", "extra", "txt"), "x");
    const a = await auditDay(store, { date: DATE, sources: TOMTOM });
    expect(a.ok).toBe(true);
    expect(find(a, "unexpected_key")?.severity).toBe("warn");
  });
});

describe("contract checks (from the LIST only)", () => {
  const k = key("tomtom", "loc-01", "00-00-00");
  const rewrite = async (change: (m: Record<string, unknown>) => void, size = 10) => {
    const meta = metaFor("tomtom", DATE, "loc-01", "00-00-00", k, size);
    change(meta);
    await store.put(k, "x".repeat(10), { customMetadata: { contract: JSON.stringify(meta) } });
  };

  it("flags a missing contract", async () => {
    await store.put(k, "x");
    expect(find(await auditDay(store, { date: DATE, sources: TOMTOM }), "contract_missing")?.examples).toEqual([k]);
  });

  it("flags a contract that is not valid metadata", async () => {
    await store.put(k, "x", { customMetadata: { contract: "{broken" } });
    expect(find(await auditDay(store, { date: DATE, sources: TOMTOM }), "contract_invalid")).toBeDefined();
  });

  it("flags size_bytes that differs from the object size", async () => {
    await rewrite(() => {}, 999);
    expect(find(await auditDay(store, { date: DATE, sources: TOMTOM }), "contract_size_mismatch")).toBeDefined();
  });

  it("flags wrong location and wrong scheduled_ts", async () => {
    await rewrite((m) => { m.location_id = "loc-02"; m.scheduled_ts = "2026-12-13T05:00:00.000Z"; });
    const a = await auditDay(store, { date: DATE, sources: TOMTOM });
    expect(codes(a.sources[0].findings)).toEqual(
      expect.arrayContaining(["contract_location_mismatch", "contract_scheduled_ts_mismatch"]),
    );
  });

  it("flags duplicate event_ids", async () => {
    const other = key("tomtom", "loc-01", "00-10-00");
    const meta = metaFor("tomtom", DATE, "loc-01", "00-00-00", other, 10);
    await store.put(other, "x".repeat(10), { customMetadata: { contract: JSON.stringify(meta) } });
    expect(find(await auditDay(store, { date: DATE, sources: TOMTOM }), "duplicate_event_id")).toBeDefined();
  });

  it("flags a camera contract without image_uri", async () => {
    const cam = new MockBronzeStore();
    await seedDay(cam, { sources: ["camera"] });
    const ck = key("camera", "loc-01", "00-00-00", "jpg");
    const meta = metaFor("camera", DATE, "loc-01", "00-00-00", ck, 4 + 12);
    delete meta.image_uri;
    const existing = await cam.get(ck);
    await cam.put(ck, await existing!.arrayBuffer(), { customMetadata: { contract: JSON.stringify(meta) } });
    expect(find(await auditDay(cam, { date: DATE, sources: ["camera"] }), "camera_image_uri_missing")).toBeDefined();
  });
});

describe("sampled reads", () => {
  it("catches a sidecar that disagrees with the contract", async () => {
    const meta = metaFor("tomtom", DATE, "loc-01", "00-00-00", key("tomtom", "loc-01", "00-00-00"), 44);
    meta.fetched_ts = "1999-01-01T00:00:00.000Z";
    await store.put(key("tomtom", "loc-01", "00-00-00", "meta.json"), JSON.stringify(meta));
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, sidecarSamples: 576 });
    expect(a.sources[0].sidecarChecks.mismatches).toBe(1);
    expect(find(a, "sidecar_contract_mismatch")).toBeDefined();
  });

  it("warns about double-encoded UTF-8 in a sampled payload", async () => {
    const w = new MockBronzeStore();
    await seedDay(w, { sources: ["weather"] });
    const k = key("weather", "loc-01", "00-00-00");
    const bytes = new TextEncoder().encode('{"unit":"Â°C"}');
    const meta = metaFor("weather", DATE, "loc-01", "00-00-00", k, bytes.length);
    await w.put(k, bytes, { customMetadata: { contract: JSON.stringify(meta) } });
    await w.put(key("weather", "loc-01", "00-00-00", "meta.json"), JSON.stringify(meta));
    const a = await auditDay(w, { date: DATE, sources: ["weather"], sidecarSamples: 1 });
    expect(find(a, "possible_mojibake")?.severity).toBe("warn");
    expect(a.ok).toBe(true);
  });

  it("flags a camera payload that is not a JPEG", async () => {
    const cam = new MockBronzeStore();
    await seedDay(cam, { sources: ["camera"] });
    const k = key("camera", "loc-01", "00-00-00", "jpg");
    const meta = metaFor("camera", DATE, "loc-01", "00-00-00", k, 5);
    await cam.put(k, "hello", { customMetadata: { contract: JSON.stringify(meta) } });
    expect(find(await auditDay(cam, { date: DATE, sources: ["camera"], sidecarSamples: 1 }), "payload_not_jpeg")).toBeDefined();
  });

  it("makes no GET at all when sidecarSamples and manifestReads are 0", async () => {
    let gets = 0;
    const spy = Object.create(store) as MockBronzeStore;
    spy.get = (k: string) => { gets++; return store.get(k); };
    await auditDay(spy, { date: DATE, sources: TOMTOM, sidecarSamples: 0, manifestReads: 0 });
    expect(gets).toBe(0);
  });
});

describe("manifests", () => {
  it("reports a tick without manifest", async () => {
    await store.delete([manifestKey(DATE, "00-10-00")]);
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 144 });
    expect(a.manifests.found).toBe(143);
    expect(find(a, "manifest_missing")?.examples).toEqual([manifestKey(DATE, "00-10-00")]);
    expect(a.ok).toBe(false);
  });

  it("treats a payload gap as known when the crawler reported that tick as failed", async () => {
    await store.put(manifestKey(DATE, "00-10-00"), manifestJson(DATE, "00-10-00", TOMTOM, DEFAULT_LAYOUT, { "tomtom/loc-01": "failed" }));
    await store.delete([key("tomtom", "loc-01", "00-10-00"), key("tomtom", "loc-01", "00-10-00", "meta.json")]);
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 144 });
    expect(a.ok).toBe(true);
    expect(find(a, "payload_gap_reported_by_manifest")?.severity).toBe("info");
    expect(find(a, "manifest_non_success_status")?.severity).toBe("warn");
    expect(find(a, "payload_missing")).toBeUndefined();
  });

  it("cannot explain that gap when it did not read every manifest", async () => {
    await store.put(manifestKey(DATE, "00-10-00"), manifestJson(DATE, "00-10-00", TOMTOM, DEFAULT_LAYOUT, { "tomtom/loc-01": "failed" }));
    await store.delete([key("tomtom", "loc-01", "00-10-00"), key("tomtom", "loc-01", "00-10-00", "meta.json")]);
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 3 });
    expect(a.ok).toBe(false);
    expect(find(a, "payload_missing")).toBeDefined();
    expect(find(a, "manifest_cross_check_skipped")).toBeDefined();
  });

  it("warns when a manifest says failed but the payload is there", async () => {
    await store.put(manifestKey(DATE, "00-10-00"), manifestJson(DATE, "00-10-00", TOMTOM, DEFAULT_LAYOUT, { "tomtom/loc-01": "failed" }));
    const a = await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 144 });
    expect(find(a, "manifest_failed_but_payload_present")?.severity).toBe("warn");
    expect(a.ok).toBe(true);
  });

  it("flags an unreadable manifest", async () => {
    await store.put(manifestKey(DATE, "00-10-00"), "{oops");
    expect(find(await auditDay(store, { date: DATE, sources: TOMTOM, manifestReads: 144 }), "manifest_invalid")).toBeDefined();
  });
});

describe("discoverDates", () => {
  it("lists days and whether each has all 144 manifests", async () => {
    await seedDay(store, { date: "2026-12-14", sources: TOMTOM });
    await store.delete([manifestKey("2026-12-14", "23-50-00")]);
    await store.put("manifests/notes.txt", "x");
    const r = await discoverDates(store);
    expect(r.dates).toEqual([
      { date: "2026-12-13", manifests: 144, complete: true },
      { date: "2026-12-14", manifests: 143, complete: false },
    ]);
    expect(r.unexpectedKeys).toEqual(["manifests/notes.txt"]);
  });
});
