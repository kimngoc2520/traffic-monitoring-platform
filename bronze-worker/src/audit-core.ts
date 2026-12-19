/**
 * Read-only audit of a Raw bucket. Pure logic on top of RawReader, so it runs
 * the same against the Mock (tests) and R2 (audit worker). It never writes.
 *
 * Cost control: one LIST pass per source/day (with customMetadata) already
 * gives key layout, sizes and the `contract` of every payload. Only a few
 * objects are read with GET.
 */
import { DataError } from "./errors";
import {
  DEFAULT_LAYOUT,
  assertDate,
  batchFiles,
  batchesPerDay,
  eventIdFor,
  payloadKeyFor,
  scheduledTs,
  ticksPerDay,
  validateLayout,
} from "./keys";
import {
  SUCCESS_STATUS,
  manifestKeysForDay,
  parseManifest,
  parseManifestKey,
} from "./manifest";
import { listAll } from "./storage";
import type { ObjectMetadata, RawReader } from "./storage";
import { parseMetadata } from "./transform";
import { SOURCES } from "./types";
import type { DayLayout, FileRef, RawMetadata, Source } from "./types";

export type Severity = "error" | "warn" | "info";

export interface Finding {
  severity: Severity;
  code: string;
  message: string;
  count: number;
  examples: string[];
}

const MAX_EXAMPLES = 5;

class Findings {
  private readonly byCode = new Map<string, Finding>();

  add(severity: Severity, code: string, message: string, example?: string): void {
    let f = this.byCode.get(code);
    if (!f) {
      f = { severity, code, message, count: 0, examples: [] };
      this.byCode.set(code, f);
    }
    f.count++;
    if (example !== undefined && f.examples.length < MAX_EXAMPLES) f.examples.push(example);
  }

  toArray(): Finding[] {
    return [...this.byCode.values()];
  }
}

export interface SourceAudit {
  source: Source;
  expectedPayloads: number;
  foundPayloads: number;
  foundSidecars: number;
  perLocation: Record<string, number>;
  payloadBytes: { total: number; min: number | null; max: number | null };
  maxContractBytes: number;
  datasetIds: string[];
  sidecarChecks: { sampled: number; mismatches: number };
  findings: Finding[];
}

export interface ManifestAudit {
  expected: number;
  found: number;
  read: number;
  /** true when every manifest of the day was read, which enables the payload cross-check */
  allRead: boolean;
  statusCounts: Record<string, number>;
  generatedLagSeconds: { min: number | null; max: number | null };
  findings: Finding[];
}

export interface DayAudit {
  date: string;
  ok: boolean;
  sources: SourceAudit[];
  manifests: ManifestAudit;
}

export interface AuditOptions {
  date: string;
  sources?: readonly Source[];
  layout?: DayLayout;
  /** Sidecars compared with customMetadata.contract (1 GET each). Also 1 payload probe per source when > 0. */
  sidecarSamples?: number;
  /** Manifests read with GET. Reading all of them unlocks the manifest vs payload cross-check. */
  manifestReads?: number;
}

// ---------- helpers ----------

export function pickSpread<T>(items: readonly T[], k: number): T[] {
  if (k <= 0 || items.length === 0) return [];
  if (k >= items.length) return [...items];
  return Array.from({ length: k }, (_, i) => items[Math.floor((i * items.length) / k)]);
}

function jsonEqual(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) return false;
  if (Array.isArray(a) !== Array.isArray(b)) return false;
  const ra = a as Record<string, unknown>;
  const rb = b as Record<string, unknown>;
  const ka = Object.keys(ra);
  if (ka.length !== Object.keys(rb).length) return false;
  return ka.every((k) => k in rb && jsonEqual(ra[k], rb[k]));
}

const hasErrors = (fs: Finding[]) => fs.some((f) => f.severity === "error");

// ---------- one source, one day ----------

interface SourceScan {
  source: Source;
  expected: number;
  foundPayloadKeys: Set<string>;
  foundSidecars: number;
  missing: { ref: FileRef; payloadMissing: boolean; metaMissing: boolean }[];
  perLocation: Record<string, number>;
  payloadBytes: { total: number; min: number | null; max: number | null };
  maxContractBytes: number;
  datasetIds: Set<string>;
  sidecarChecks: { sampled: number; mismatches: number };
  findings: Findings;
}

async function scanSource(
  reader: RawReader,
  source: Source,
  date: string,
  layout: DayLayout,
  sidecarSamples: number,
): Promise<SourceScan> {
  const findings = new Findings();
  const byPayload = new Map<string, FileRef>();
  const byMeta = new Set<string>();
  for (let b = 0; b < batchesPerDay(layout); b++) {
    for (const f of batchFiles(source, date, b, layout)) {
      byPayload.set(f.payloadKey, f);
      byMeta.add(f.metaKey);
    }
  }

  // 1 pass over the listing: layout, sizes, contract
  const foundPayload = new Map<string, ObjectMetadata>();
  const foundMeta = new Set<string>();
  for await (const o of listAll(reader, { prefix: `${source}/date=${date}/`, includeCustomMetadata: true })) {
    if (byPayload.has(o.key)) foundPayload.set(o.key, o);
    else if (byMeta.has(o.key)) foundMeta.add(o.key);
    else findings.add("warn", "unexpected_key", "Key is not part of the expected layout", o.key);
  }

  const missing: SourceScan["missing"] = [];
  for (const ref of byPayload.values()) {
    const payloadMissing = !foundPayload.has(ref.payloadKey);
    const metaMissing = !foundMeta.has(ref.metaKey);
    if (payloadMissing || metaMissing) missing.push({ ref, payloadMissing, metaMissing });
  }

  const perLocation: Record<string, number> = {};
  for (const l of layout.locations) perLocation[l] = 0;
  const bytes = { total: 0, min: null as number | null, max: null as number | null };
  let maxContractBytes = 0;
  const datasetIds = new Set<string>();
  const eventIds = new Map<string, string>();
  const encoder = new TextEncoder();

  const sortedKeys = [...foundPayload.keys()].sort();
  for (const key of sortedKeys) {
    const o = foundPayload.get(key)!;
    const ref = byPayload.get(key)!;
    perLocation[ref.location]++;
    bytes.total += o.size;
    bytes.min = bytes.min === null ? o.size : Math.min(bytes.min, o.size);
    bytes.max = bytes.max === null ? o.size : Math.max(bytes.max, o.size);

    const raw = o.customMetadata?.contract;
    if (raw === undefined) {
      findings.add("error", "contract_missing", "Payload has no customMetadata.contract", key);
      continue;
    }
    maxContractBytes = Math.max(maxContractBytes, encoder.encode(raw).length);

    let m: RawMetadata;
    try {
      m = parseMetadata(raw, key);
    } catch (e) {
      if (!(e instanceof DataError)) throw e;
      findings.add("error", "contract_invalid", "customMetadata.contract is not valid metadata", `${key}: ${e.message}`);
      continue;
    }
    datasetIds.add(m.dataset_id);
    if (m.source !== source) findings.add("error", "contract_source_mismatch", "contract.source differs from the key", `${key}: ${m.source}`);
    if (m.location_id !== ref.location) findings.add("error", "contract_location_mismatch", "contract.location_id differs from the key", `${key}: ${m.location_id}`);
    const sched = scheduledTs(date, ref.tick);
    if (m.scheduled_ts !== sched) findings.add("error", "contract_scheduled_ts_mismatch", "contract.scheduled_ts differs from the key", `${key}: ${m.scheduled_ts} vs ${sched}`);
    if (m.event_id !== eventIdFor(m.dataset_id, source, ref.location, m.scheduled_ts)) {
      findings.add("warn", "event_id_unexpected_format", "event_id is not dataset:source:location:scheduled_ts", `${key}: ${m.event_id}`);
    }
    if (m.size_bytes !== o.size) findings.add("error", "contract_size_mismatch", "contract.size_bytes differs from the object size", `${key}: contract ${m.size_bytes} vs object ${o.size}`);
    if (!m.raw_uri.endsWith(`/${key}`)) findings.add("warn", "raw_uri_mismatch", "contract.raw_uri does not end with the object key", `${key}: ${m.raw_uri}`);
    if (source === "camera" && (typeof m.image_uri !== "string" || m.image_uri === "")) {
      findings.add("error", "camera_image_uri_missing", "camera contract has no image_uri", key);
    }
    const seenAt = eventIds.get(m.event_id);
    if (seenAt !== undefined) findings.add("error", "duplicate_event_id", "Two payloads share an event_id", `${m.event_id}: ${seenAt} and ${key}`);
    else eventIds.set(m.event_id, key);
  }
  if (datasetIds.size > 1) findings.add("warn", "multiple_dataset_ids", "More than one dataset_id in one source/day", [...datasetIds].join(", "));

  // a few GETs: sidecar vs contract, and one payload probe
  const sidecarChecks = { sampled: 0, mismatches: 0 };
  for (const key of pickSpread(sortedKeys, sidecarSamples)) {
    const ref = byPayload.get(key)!;
    if (!foundMeta.has(ref.metaKey)) continue;
    const sc = await reader.get(ref.metaKey);
    if (!sc) {
      findings.add("error", "sidecar_vanished", "Sidecar was listed but could not be read", ref.metaKey);
      continue;
    }
    sidecarChecks.sampled++;
    let side: RawMetadata;
    try {
      side = parseMetadata(await sc.text(), ref.metaKey);
    } catch (e) {
      if (!(e instanceof DataError)) throw e;
      sidecarChecks.mismatches++;
      findings.add("error", "sidecar_invalid", "Sidecar is not valid metadata", `${ref.metaKey}: ${e.message}`);
      continue;
    }
    const contractRaw = foundPayload.get(key)!.customMetadata?.contract;
    let contract: unknown;
    try {
      contract = contractRaw === undefined ? undefined : JSON.parse(contractRaw);
    } catch {
      contract = undefined;
    }
    if (contract !== undefined && !jsonEqual(side, contract)) {
      sidecarChecks.mismatches++;
      findings.add("error", "sidecar_contract_mismatch", "Sidecar content differs from customMetadata.contract", ref.metaKey);
    }
  }

  if (sidecarSamples > 0 && sortedKeys.length > 0) {
    const key = sortedKeys[0];
    const obj = await reader.get(key);
    if (obj) {
      const buf = new Uint8Array(await obj.arrayBuffer());
      if (source === "camera") {
        if (!(buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff)) {
          findings.add("error", "payload_not_jpeg", "Sampled camera payload does not start with a JPEG header", key);
        }
      } else {
        const text = new TextDecoder().decode(buf);
        try {
          JSON.parse(text);
        } catch {
          findings.add("error", "payload_invalid_json", "Sampled payload is not valid JSON", key);
        }
        if (/[\u00c2\u00c3]/.test(text)) {
          findings.add("warn", "possible_mojibake", "Sampled payload contains characters typical of double-encoded UTF-8", key);
        }
      }
    }
  }

  return {
    source,
    expected: byPayload.size,
    foundPayloadKeys: new Set(foundPayload.keys()),
    foundSidecars: foundMeta.size,
    missing,
    perLocation,
    payloadBytes: bytes,
    maxContractBytes,
    datasetIds,
    sidecarChecks,
    findings,
  };
}

// ---------- manifests ----------

async function auditManifests(
  reader: RawReader,
  date: string,
  layout: DayLayout,
  sources: readonly Source[],
  manifestReads: number,
  found: Map<Source, Set<string>>,
): Promise<{ audit: ManifestAudit; explained: Set<string> }> {
  const findings = new Findings();
  const expectedKeys = manifestKeysForDay(date, layout);
  const expectedSet = new Set(expectedKeys);
  const foundKeys: string[] = [];
  for await (const o of listAll(reader, { prefix: `manifests/${date}T` })) {
    if (expectedSet.has(o.key)) foundKeys.push(o.key);
    else findings.add("warn", "unexpected_manifest_key", "Manifest key is not on the expected 10-minute grid", o.key);
  }
  const foundSet = new Set(foundKeys);
  for (const k of expectedKeys) {
    if (!foundSet.has(k)) findings.add("error", "manifest_missing", "No manifest for this tick", k);
  }
  foundKeys.sort();

  const toRead = pickSpread(foundKeys, manifestReads);
  const allRead = foundKeys.length > 0 && toRead.length === foundKeys.length;
  const statusCounts: Record<string, number> = {};
  const lag = { min: null as number | null, max: null as number | null };
  const explained = new Set<string>();

  for (const key of toRead) {
    const obj = await reader.get(key);
    if (!obj) {
      findings.add("error", "manifest_vanished", "Manifest was listed but could not be read", key);
      continue;
    }
    let man;
    try {
      man = parseManifest(await obj.text(), key);
    } catch (e) {
      if (!(e instanceof DataError)) throw e;
      findings.add("error", "manifest_invalid", "Manifest has an unexpected shape", `${key}: ${e.message}`);
      continue;
    }
    const tick = parseManifestKey(key)!.tick;
    if (man.scheduled_ts !== scheduledTs(date, tick)) {
      findings.add("error", "manifest_scheduled_ts_mismatch", "manifest.scheduled_ts differs from its key", `${key}: ${man.scheduled_ts}`);
    }
    const seconds = (Date.parse(man.generated_ts) - Date.parse(man.scheduled_ts)) / 1000;
    if (Number.isFinite(seconds)) {
      lag.min = lag.min === null ? seconds : Math.min(lag.min, seconds);
      lag.max = lag.max === null ? seconds : Math.max(lag.max, seconds);
    }
    for (const r of man.results) {
      statusCounts[r.status] = (statusCounts[r.status] ?? 0) + 1;
      if (r.status !== SUCCESS_STATUS) {
        findings.add("warn", "manifest_non_success_status", "Crawler reported a status other than success", `${key}: ${r.source}/${r.location_id}=${r.status}`);
      }
    }
    for (const source of sources) {
      for (const loc of layout.locations) {
        if (!man.results.some((r) => r.source === source && r.location_id === loc)) {
          findings.add("warn", "manifest_cell_missing", "Manifest has no entry for this source/location", `${key}: ${source}/${loc}`);
        }
      }
    }
    if (allRead) {
      for (const r of man.results) {
        const present = found.get(r.source);
        if (!present) continue; // source not audited
        const payloadKey = payloadKeyFor(r.source, date, r.location_id, tick);
        const exists = present.has(payloadKey);
        if (r.status === SUCCESS_STATUS && !exists) {
          findings.add("error", "manifest_success_but_payload_missing", "Manifest says success but the payload is not in Raw", payloadKey);
        } else if (r.status !== SUCCESS_STATUS) {
          if (!exists) explained.add(payloadKey);
          else findings.add("warn", "manifest_failed_but_payload_present", "Manifest reports a non-success status but the payload exists", payloadKey);
        }
      }
    }
  }
  if (!allRead && foundKeys.length > 0) {
    findings.add("info", "manifest_cross_check_skipped", "Not every manifest was read; missing payloads cannot be matched to crawler failures (raise manifestReads)");
  }

  return {
    audit: {
      expected: expectedKeys.length,
      found: foundKeys.length,
      read: toRead.length,
      allRead,
      statusCounts,
      generatedLagSeconds: lag,
      findings: findings.toArray(),
    },
    explained,
  };
}

// ---------- public API ----------

export async function auditDay(reader: RawReader, options: AuditOptions): Promise<DayAudit> {
  const { date } = options;
  assertDate(date);
  const layout = options.layout ?? DEFAULT_LAYOUT;
  validateLayout(layout);
  const sources = options.sources ?? SOURCES;
  const sidecarSamples = options.sidecarSamples ?? 3;
  const manifestReads = options.manifestReads ?? 3;

  const scans: SourceScan[] = [];
  for (const s of sources) scans.push(await scanSource(reader, s, date, layout, sidecarSamples));

  const found = new Map<Source, Set<string>>(scans.map((s) => [s.source, s.foundPayloadKeys]));
  const { audit: manifests, explained } = await auditManifests(reader, date, layout, sources, manifestReads, found);

  const sourceAudits: SourceAudit[] = scans.map((s) => {
    // a missing file is an error unless the crawler itself reported that tick as failed
    for (const { ref, payloadMissing, metaMissing } of s.missing) {
      const reported = explained.has(ref.payloadKey);
      if (payloadMissing) {
        if (reported) s.findings.add("info", "payload_gap_reported_by_manifest", "Payload absent and the manifest reports that tick as not successful", ref.payloadKey);
        else s.findings.add("error", "payload_missing", "Expected payload not found (and no manifest explains it)", ref.payloadKey);
      }
      if (metaMissing) {
        if (reported && payloadMissing) s.findings.add("info", "sidecar_gap_reported_by_manifest", "Sidecar absent together with a reported failed tick", ref.metaKey);
        else s.findings.add("error", "sidecar_missing", "Expected sidecar not found", ref.metaKey);
      }
    }
    return {
      source: s.source,
      expectedPayloads: s.expected,
      foundPayloads: s.foundPayloadKeys.size,
      foundSidecars: s.foundSidecars,
      perLocation: s.perLocation,
      payloadBytes: s.payloadBytes,
      maxContractBytes: s.maxContractBytes,
      datasetIds: [...s.datasetIds].sort(),
      sidecarChecks: s.sidecarChecks,
      findings: s.findings.toArray(),
    };
  });

  const ok = !sourceAudits.some((s) => hasErrors(s.findings)) && !hasErrors(manifests.findings);
  return { date, ok, sources: sourceAudits, manifests };
}

export interface DateSummary {
  date: string;
  manifests: number;
  /** all 144 ticks of the day have a manifest */
  complete: boolean;
}

/** Which days exist in Raw, from the manifests prefix only (about 2 LIST calls for 10 days). */
export async function discoverDates(
  reader: RawReader,
  layout: DayLayout = DEFAULT_LAYOUT,
): Promise<{ dates: DateSummary[]; unexpectedKeys: string[] }> {
  validateLayout(layout);
  const perDate = new Map<string, number>();
  const unexpectedKeys: string[] = [];
  for await (const o of listAll(reader, { prefix: "manifests/" })) {
    const parsed = parseManifestKey(o.key);
    if (!parsed) unexpectedKeys.push(o.key);
    else perDate.set(parsed.date, (perDate.get(parsed.date) ?? 0) + 1);
  }
  const dates = [...perDate.entries()]
    .sort(([a], [b]) => (a < b ? -1 : 1))
    .map(([date, manifests]) => ({ date, manifests, complete: manifests === ticksPerDay(layout) }));
  return { dates, unexpectedKeys: unexpectedKeys.slice(0, MAX_EXAMPLES) };
}
