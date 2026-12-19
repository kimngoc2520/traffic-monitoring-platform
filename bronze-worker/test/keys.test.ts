import { describe, expect, it } from "vitest";
import {
  DEFAULT_LAYOUT,
  batchFiles,
  batchesPerDay,
  bronzeBatchKey,
  bronzeDataKey,
  bronzeImageKey,
  filesPerBatch,
  tickName,
  toR2Uri,
} from "../src/keys";

describe("layout", () => {
  it("Sample: 12 batches of 48 files", () => {
    expect(batchesPerDay(DEFAULT_LAYOUT)).toBe(12);
    expect(filesPerBatch(DEFAULT_LAYOUT)).toBe(48);
  });
});

describe("tickName", () => {
  it("formats ticks like the crawler", () => {
    expect(tickName(0, 10)).toBe("00-00-00");
    expect(tickName(1, 10)).toBe("00-10-00");
    expect(tickName(6, 10)).toBe("01-00-00");
    expect(tickName(143, 10)).toBe("23-50-00");
  });
  it("rejects out-of-range ticks", () => {
    expect(() => tickName(144, 10)).toThrow(RangeError);
    expect(() => tickName(-1, 10)).toThrow(RangeError);
  });
});

describe("batchFiles", () => {
  it("batch 0 starts with the first two real sample keys", () => {
    const files = batchFiles("tomtom", "2026-12-13", 0);
    expect(files).toHaveLength(48);
    expect(files[0]).toEqual({
      location: "loc-01",
      tick: "00-00-00",
      payloadKey: "tomtom/date=2026-12-13/loc-01/00-00-00.json",
      metaKey: "tomtom/date=2026-12-13/loc-01/00-00-00.meta.json",
    });
    expect(files[1].payloadKey).toBe("tomtom/date=2026-12-13/loc-02/00-00-00.json");
    expect(files[4].payloadKey).toBe("tomtom/date=2026-12-13/loc-01/00-10-00.json");
  });

  it("camera payloads are .jpg", () => {
    const [first] = batchFiles("camera", "2026-12-13", 0);
    expect(first.payloadKey).toBe("camera/date=2026-12-13/loc-01/00-00-00.jpg");
    expect(first.metaKey).toBe("camera/date=2026-12-13/loc-01/00-00-00.meta.json");
  });

  it("12 batches cover 576 unique payload keys, ending at 23-50-00", () => {
    const all = Array.from({ length: 12 }, (_, i) => batchFiles("weather", "2026-12-13", i)).flat();
    expect(all).toHaveLength(576);
    expect(new Set(all.map((f) => f.payloadKey)).size).toBe(576);
    expect(all.at(-1)!.payloadKey).toBe("weather/date=2026-12-13/loc-04/23-50-00.json");
  });

  it("rejects bad input", () => {
    expect(() => batchFiles("tomtom", "2026-12-13", 12)).toThrow(RangeError);
    expect(() => batchFiles("tomtom", "13/12/2026", 0)).toThrow(RangeError);
    expect(() =>
      batchFiles("tomtom", "2026-12-13", 0, { ...DEFAULT_LAYOUT, ticksPerBatch: 7 }),
    ).toThrow(RangeError);
  });
});

describe("bronze keys", () => {
  it("matches the agreed layout", () => {
    expect(bronzeDataKey("tomtom", "2026-12-13")).toBe("bronze/tomtom/date=2026-12-13/data.jsonl");
    expect(bronzeBatchKey("tomtom", "2026-12-13", 0)).toBe(
      "bronze/tomtom/date=2026-12-13/_checkpoint/batch-001.jsonl",
    );
    expect(bronzeBatchKey("tomtom", "2026-12-13", 11)).toBe(
      "bronze/tomtom/date=2026-12-13/_checkpoint/batch-012.jsonl",
    );
    const key = bronzeImageKey("2026-12-13", "loc-01", "00-00-00");
    expect(key).toBe("bronze/camera/date=2026-12-13/images/loc-01/00-00-00.jpg");
    expect(toR2Uri("sample-traffic", key)).toBe(
      "r2://sample-traffic/bronze/camera/date=2026-12-13/images/loc-01/00-00-00.jpg",
    );
  });
});
