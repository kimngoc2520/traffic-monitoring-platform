import { describe, expect, it } from "vitest";
import { MockBronzeStore } from "../src/mock-storage";
import { listAll } from "../src/storage";
import { runStorageContract } from "./storage.contract";

runStorageContract("MockBronzeStore", () => new MockBronzeStore());
runStorageContract("MockBronzeStore (short pages)", () => new MockBronzeStore({ maxPageSize: 4 }));

describe("listAll", () => {
  it("keeps going over short pages until truncated is false", async () => {
    const s = new MockBronzeStore({ maxPageSize: 3 });
    for (let i = 0; i < 10; i++) await s.put(`k/${i}`, "x");
    const seen: string[] = [];
    for await (const o of listAll(s)) seen.push(o.key);
    expect(seen).toHaveLength(10);
  });
});
