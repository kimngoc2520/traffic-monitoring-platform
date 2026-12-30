import { beforeEach, describe, expect, it } from "vitest";
import { handleAudit } from "../src/audit";
import type { AuditConfig } from "../src/audit";
import { MockBronzeStore } from "../src/mock-storage";
import { DATE, seedDay } from "./helpers/seed";

const config: AuditConfig = { datasetEnv: "sample", rawBucketName: "sample-raw", token: "t0ken", maxSubrequests: 200 };
const auth = { authorization: "Bearer t0ken" };
let store: MockBronzeStore;
const call = (path: string, init: RequestInit = {}, cfg: AuditConfig = config) =>
  handleAudit(new Request(`http://worker.test${path}`, init), { reader: store, config: cfg });

beforeEach(async () => {
  store = new MockBronzeStore();
  await seedDay(store, { sources: ["tomtom"] });
});

describe("audit worker handler", () => {
  it("health needs no token", async () => {
    const res = await call("/health");
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: true, datasetEnv: "sample", rawBucket: "sample-raw" });
  });

  it("refuses to run when configured for anything but sample-raw", async () => {
    expect((await call("/health", {}, { ...config, datasetEnv: "real" })).status).toBe(500);
    expect((await call("/health", {}, { ...config, rawBucketName: "traffic-raw" })).status).toBe(500);
  });

  it("rejects missing or wrong tokens, and an unset token", async () => {
    expect((await call(`/audit?date=${DATE}`)).status).toBe(401);
    expect((await call(`/audit?date=${DATE}`, { headers: { authorization: "Bearer nope" } })).status).toBe(401);
    expect((await call(`/audit?date=${DATE}`, { headers: auth }, { ...config, token: undefined })).status).toBe(503);
  });

  it("only allows GET", async () => {
    expect((await call("/audit", { method: "POST", headers: auth })).status).toBe(405);
  });

  it("returns the audit and the number of storage calls", async () => {
    const res = await call(`/audit?date=${DATE}&sources=tomtom&manifestReads=2&sidecarSamples=2`, { headers: auth });
    expect(res.status).toBe(200);
    const body = (await res.json()) as { ok: boolean; storageCalls: { list: number; get: number } };
    expect(body.ok).toBe(true);
    expect(body.storageCalls.list).toBeGreaterThanOrEqual(2);
    expect(body.storageCalls.get).toBe(2 + 1 + 2); // sidecars + payload probe + manifests
  });

  it("lists days", async () => {
    const body = (await (await call("/dates", { headers: auth })).json()) as { dates: unknown[] };
    expect(body.dates).toEqual([{ date: DATE, manifests: 144, complete: true }]);
  });

  it("validates parameters", async () => {
    expect((await call("/audit?date=13-12-2026", { headers: auth })).status).toBe(400);
    expect((await call(`/audit?date=${DATE}&sources=radar`, { headers: auth })).status).toBe(400);
    expect((await call(`/audit?date=${DATE}&manifestReads=9999`, { headers: auth })).status).toBe(400);
  });

  it("stops with 429 and a hint when the storage call budget is exceeded", async () => {
    const res = await call(`/audit?date=${DATE}&sources=tomtom`, { headers: auth }, { ...config, maxSubrequests: 3 });
    expect(res.status).toBe(429);
    expect(((await res.json()) as { hint: string }).hint).toMatch(/AUDIT_MAX_SUBREQUESTS/);
  });

  it("unknown route gives 404", async () => {
    expect((await call("/nope", { headers: auth })).status).toBe(404);
  });
});
