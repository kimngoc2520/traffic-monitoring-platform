import { DataError } from "./errors";
import { assertDate, tickName, ticksPerDay } from "./keys";
import { SOURCES } from "./types";
import type { DayLayout, Source } from "./types";

/** The only status value seen so far. Other values are kept as-is, never guessed. */
export const SUCCESS_STATUS = "success";

export interface ManifestResult {
  source: Source;
  location_id: string;
  status: string;
}

/** One manifest = one crawler tick (every 10 minutes), all sources x locations. */
export interface Manifest {
  schema_version: string;
  dataset_id: string;
  scheduled_ts: string;
  generated_ts: string;
  results: ManifestResult[];
  [extra: string]: unknown;
}

export const manifestKey = (date: string, tick: string) => `manifests/${date}T${tick}Z.json`;

export function manifestKeysForDay(date: string, layout: DayLayout): string[] {
  assertDate(date);
  return Array.from({ length: ticksPerDay(layout) }, (_, i) =>
    manifestKey(date, tickName(i, layout.intervalMinutes)),
  );
}

const KEY_RE = /^manifests\/(\d{4}-\d{2}-\d{2})T(\d{2}-\d{2}-\d{2})Z\.json$/;

/** manifests/2026-12-13T00-10-00Z.json -> { date: "2026-12-13", tick: "00-10-00" } */
export function parseManifestKey(key: string): { date: string; tick: string } | null {
  const m = KEY_RE.exec(key);
  return m ? { date: m[1], tick: m[2] } : null;
}

const stripBom = (s: string) => (s.charCodeAt(0) === 0xfeff ? s.slice(1) : s);

export function parseManifest(input: unknown, objectKey?: string): Manifest {
  let value: unknown = input;
  if (typeof input === "string") {
    try {
      value = JSON.parse(stripBom(input));
    } catch {
      throw new DataError("manifest is not valid JSON", objectKey);
    }
  }
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new DataError("manifest must be a JSON object", objectKey);
  }
  const m = value as Record<string, unknown>;
  for (const f of ["schema_version", "dataset_id", "scheduled_ts", "generated_ts"] as const) {
    if (typeof m[f] !== "string" || m[f] === "") {
      throw new DataError(`manifest missing or empty field: ${f}`, objectKey);
    }
  }
  if (!Array.isArray(m.results)) throw new DataError("manifest.results must be an array", objectKey);
  for (const [i, r] of (m.results as unknown[]).entries()) {
    const row = r as Record<string, unknown> | null;
    if (typeof row !== "object" || row === null) {
      throw new DataError(`manifest.results[${i}] must be an object`, objectKey);
    }
    if (!(SOURCES as readonly string[]).includes(row.source as string)) {
      throw new DataError(`manifest.results[${i}] has unknown source: ${String(row.source)}`, objectKey);
    }
    if (typeof row.location_id !== "string" || row.location_id === "") {
      throw new DataError(`manifest.results[${i}] missing location_id`, objectKey);
    }
    if (typeof row.status !== "string" || row.status === "") {
      throw new DataError(`manifest.results[${i}] missing status`, objectKey);
    }
  }
  return m as Manifest;
}
