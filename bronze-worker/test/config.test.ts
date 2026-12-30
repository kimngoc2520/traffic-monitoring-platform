import { describe, expect, it } from "vitest";
import { ENV_BUCKETS, assertSampleRawBinding, isDatasetEnv } from "../src/config";
import { ConfigError } from "../src/errors";
import { CountingReader, BudgetExceededError } from "../src/counting-reader";
import { MockBronzeStore } from "../src/mock-storage";

describe("environment guard", () => {
  it("accepts only sample + sample-raw", () => {
    expect(() => assertSampleRawBinding("sample", "sample-raw")).not.toThrow();
  });
  it("refuses Real and any other bucket", () => {
    expect(() => assertSampleRawBinding("real", "sample-raw")).toThrow(ConfigError);
    expect(() => assertSampleRawBinding("sample", ENV_BUCKETS.real.raw)).toThrow(/sample-raw/);
    expect(() => assertSampleRawBinding("sample", "sample-traffic")).toThrow(ConfigError);
  });
  it("knows the two environments", () => {
    expect(isDatasetEnv("sample")).toBe(true);
    expect(isDatasetEnv("real")).toBe(true);
    expect(isDatasetEnv("prod")).toBe(false);
  });
});

describe("CountingReader", () => {
  it("counts calls and stops at the budget", async () => {
    const store = new MockBronzeStore();
    await store.put("a", "x");
    const r = new CountingReader(store, 3);
    await r.get("a");
    await r.head("a");
    await r.list();
    expect(r.calls).toEqual({ get: 1, head: 1, list: 1 });
    expect(() => r.get("a")).toThrow(BudgetExceededError);
  });
});
