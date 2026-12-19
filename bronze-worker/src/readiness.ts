import { DataError } from "./errors";
import { manifestKeysForDay, parseManifest, SUCCESS_STATUS } from "./manifest";
import { listAll } from "./storage";
import type { RawReader } from "./storage";
import type { DayLayout, Source } from "./types";
import { DEFAULT_LAYOUT, assertDate, batchFiles, batchesPerDay } from "./keys";

export interface RawReadinessResult {
  date: string;
  manifestsChecked: number;
  expectedResultsPerManifest: number;
  statusesChecked: number;
  expectedRawObjects: number;
  foundRawObjects: number;
}

/**
 * Sample readiness gate based on the existing per-tick manifests.
 * Every expected tick must exist and report exactly one successful result
 * for each source x location pair. A prefix LIST checks that every expected
 * payload and sidecar exists (two pages for the current 1,152-object source/day).
 * Payload contents and metadata are then validated by processBatch.
 */
export async function assertRawDayReady(
  raw: RawReader,
  source: Source,
  date: string,
  layout: DayLayout = DEFAULT_LAYOUT,
): Promise<RawReadinessResult> {
  assertDate(date);
  const keys = manifestKeysForDay(date, layout);
  const expectedPairs = new Set(
    (["tomtom", "weather", "camera"] as const).flatMap((source) =>
      layout.locations.map((location) => `${source}\u0000${location}`),
    ),
  );

  let statusesChecked = 0;
  for (const key of keys) {
    const obj = await raw.get(key);
    if (!obj) throw new DataError("Raw day is not ready: expected manifest is missing", key);

    const manifest = parseManifest(await obj.text(), key);
    const seen = new Set<string>();
    for (const result of manifest.results) {
      const pair = `${result.source}\u0000${result.location_id}`;
      if (!expectedPairs.has(pair)) {
        throw new DataError(
          `Raw day is not ready: unexpected source/location result ${result.source}/${result.location_id}`,
          key,
        );
      }
      if (seen.has(pair)) {
        throw new DataError(
          `Raw day is not ready: duplicate result ${result.source}/${result.location_id}`,
          key,
        );
      }
      seen.add(pair);
      if (result.status !== SUCCESS_STATUS) {
        throw new DataError(
          `Raw day is not ready: ${result.source}/${result.location_id} status is ${result.status}`,
          key,
        );
      }
      statusesChecked++;
    }

    if (seen.size !== expectedPairs.size) {
      const missing = [...expectedPairs].filter((pair) => !seen.has(pair));
      throw new DataError(
        `Raw day is not ready: manifest has ${seen.size}/${expectedPairs.size} results; missing ${missing.join(", ")}`,
        key,
      );
    }
  }

  const expectedRawKeys = new Set<string>();
  const totalBatches = batchesPerDay(layout);
  for (let batch = 0; batch < totalBatches; batch++) {
    for (const file of batchFiles(source, date, batch, layout)) {
      expectedRawKeys.add(file.payloadKey);
      expectedRawKeys.add(file.metaKey);
    }
  }

  let foundRawObjects = 0;
  const foundRawKeys = new Set<string>();
  for await (const object of listAll(raw, { prefix: `${source}/date=${date}/` })) {
    if (expectedRawKeys.has(object.key)) {
      foundRawKeys.add(object.key);
      foundRawObjects++;
    }
  }
  const missingRawKeys = [...expectedRawKeys].filter((key) => !foundRawKeys.has(key));
  if (missingRawKeys.length > 0) {
    throw new DataError(
      `Raw day is not ready: ${missingRawKeys.length}/${expectedRawKeys.size} expected payload/sidecar objects are missing; first missing: ${missingRawKeys.slice(0, 5).join(", ")}`,
    );
  }

  return {
    date,
    manifestsChecked: keys.length,
    expectedResultsPerManifest: expectedPairs.size,
    statusesChecked,
    expectedRawObjects: expectedRawKeys.size,
    foundRawObjects,
  };
}
