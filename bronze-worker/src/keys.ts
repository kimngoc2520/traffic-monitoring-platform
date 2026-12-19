import type { DayLayout, FileRef, Source } from "./types";

/** Sample: 4 locations, one tick every 10 min, 12 ticks per batch = 48 files. */
export const DEFAULT_LAYOUT: DayLayout = {
  locations: ["loc-01", "loc-02", "loc-03", "loc-04"],
  intervalMinutes: 10,
  ticksPerBatch: 12,
};

const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const pad = (n: number, width = 2) => String(n).padStart(width, "0");

export function validateLayout(layout: DayLayout): void {
  const { intervalMinutes, ticksPerBatch, locations } = layout;
  if (locations.length === 0) throw new RangeError("layout needs at least one location");
  if (!Number.isInteger(intervalMinutes) || intervalMinutes <= 0 || 1440 % intervalMinutes !== 0) {
    throw new RangeError(`intervalMinutes must divide 1440, got ${intervalMinutes}`);
  }
  const ticks = 1440 / intervalMinutes;
  if (!Number.isInteger(ticksPerBatch) || ticksPerBatch <= 0 || ticks % ticksPerBatch !== 0) {
    throw new RangeError(`ticksPerBatch must divide ${ticks}, got ${ticksPerBatch}`);
  }
}

export const ticksPerDay = (l: DayLayout) => 1440 / l.intervalMinutes;
export const batchesPerDay = (l: DayLayout) => ticksPerDay(l) / l.ticksPerBatch;
export const filesPerBatch = (l: DayLayout) => l.ticksPerBatch * l.locations.length;

/** tick index 0 -> "00-00-00", 1 -> "00-10-00" (interval 10), ... */
export function tickName(index: number, intervalMinutes: number): string {
  const minutes = index * intervalMinutes;
  if (!Number.isInteger(index) || index < 0 || minutes >= 1440) {
    throw new RangeError(`tick index out of range: ${index}`);
  }
  return `${pad(Math.floor(minutes / 60))}-${pad(minutes % 60)}-00`;
}

export function assertDate(date: string): void {
  if (!DATE_RE.test(date)) throw new RangeError(`date must be YYYY-MM-DD, got "${date}"`);
}

export const payloadExt = (source: Source) => (source === "camera" ? "jpg" : "json");

/** Key of one Raw payload, e.g. tomtom/date=2026-12-13/loc-01/00-00-00.json */
export const payloadKeyFor = (source: Source, date: string, location: string, tick: string) =>
  `${source}/date=${date}/${location}/${tick}.${payloadExt(source)}`;

/** "00-10-00" on 2026-12-13 -> "2026-12-13T00:10:00.000Z" (all Raw timestamps are UTC). */
export const scheduledTs = (date: string, tick: string) => `${date}T${tick.replace(/-/g, ":")}.000Z`;

/** event_id format seen in Sample: hcmc-traffic-v2:tomtom:loc-01:2026-12-13T00:00:00.000Z */
export const eventIdFor = (datasetId: string, source: Source, location: string, scheduled: string) =>
  `${datasetId}:${source}:${location}:${scheduled}`;

/**
 * The 48 Raw files of one batch, computed from the layout (no ListObjects needed).
 * batchIndex is 0-based. Order: by time, then by location.
 */
export function batchFiles(
  source: Source,
  date: string,
  batchIndex: number,
  layout: DayLayout = DEFAULT_LAYOUT,
): FileRef[] {
  assertDate(date);
  validateLayout(layout);
  const total = batchesPerDay(layout);
  if (!Number.isInteger(batchIndex) || batchIndex < 0 || batchIndex >= total) {
    throw new RangeError(`batchIndex must be 0..${total - 1}, got ${batchIndex}`);
  }
  const files: FileRef[] = [];
  const firstTick = batchIndex * layout.ticksPerBatch;
  for (let t = firstTick; t < firstTick + layout.ticksPerBatch; t++) {
    const tick = tickName(t, layout.intervalMinutes);
    for (const location of layout.locations) {
      const base = `${source}/date=${date}/${location}/${tick}`;
      files.push({
        location,
        tick,
        payloadKey: `${base}.${payloadExt(source)}`,
        metaKey: `${base}.meta.json`,
      });
    }
  }
  return files;
}

// ---- Bronze keys (batchIndex 0-based, file names 1-based: batch-001) ----

export const bronzeDataKey = (source: Source, date: string) =>
  `bronze/${source}/date=${date}/data.jsonl`;

export const bronzeBatchKey = (source: Source, date: string, batchIndex: number) =>
  `bronze/${source}/date=${date}/_checkpoint/batch-${pad(batchIndex + 1, 3)}.jsonl`;

export const bronzeImageKey = (date: string, location: string, tick: string) =>
  `bronze/camera/date=${date}/images/${location}/${tick}.jpg`;

export const toR2Uri = (bucket: string, key: string) => `r2://${bucket}/${key}`;
