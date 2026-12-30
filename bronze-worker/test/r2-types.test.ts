import { describe, expect, it } from "vitest";
import type { R2Bucket } from "@cloudflare/workers-types";
import { R2BronzeStore, R2RawReader } from "../src/r2-storage";
import type { R2BucketLike } from "../src/r2-storage";

// Compile-time check: the real Workers R2Bucket must satisfy R2BucketLike.
export const asLike = (b: R2Bucket): R2BucketLike => b;

describe("R2 adapters", () => {
  it("R2RawReader exposes no write methods", () => {
    const reader = new R2RawReader({} as R2BucketLike);
    expect("put" in reader).toBe(false);
    expect("delete" in reader).toBe(false);
    expect("put" in new R2BronzeStore({} as R2BucketLike)).toBe(true);
  });
});
