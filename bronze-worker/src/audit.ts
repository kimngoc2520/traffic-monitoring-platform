/**
 * Read-only audit Worker for sample-raw.
 *
 *   GET /health                       no auth, shows the configured env/bucket
 *   GET /dates                        days found in Raw (from manifests)
 *   GET /audit?date=YYYY-MM-DD[&sources=tomtom,weather,camera][&sidecarSamples=3][&manifestReads=3]
 *
 * Auth: Authorization: Bearer <AUDIT_TOKEN>. It never calls put/delete: it only
 * receives a RawReader.
 */
import { BudgetExceededError, CountingReader } from "./counting-reader";
import { auditDay, discoverDates } from "./audit-core";
import { assertSampleRawBinding } from "./config";
import { ConfigError } from "./errors";
import { assertDate } from "./keys";
import { R2RawReader } from "./r2-storage";
import type { R2BucketLike } from "./r2-storage";
import type { RawReader } from "./storage";
import { SOURCES } from "./types";
import type { Source } from "./types";

export interface Env {
  RAW_BUCKET: R2BucketLike;
  DATASET_ENV: string;
  RAW_BUCKET_NAME: string;
  AUDIT_TOKEN?: string;
  AUDIT_MAX_SUBREQUESTS?: string;
}

export interface AuditConfig {
  datasetEnv: string;
  rawBucketName: string;
  token: string | undefined;
  maxSubrequests: number;
}

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body, null, 2), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
  });

function safeEqual(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

function authorized(request: Request, token: string): boolean {
  const header = request.headers.get("authorization") ?? "";
  const m = /^Bearer (.+)$/.exec(header);
  return m !== null && safeEqual(m[1], token);
}

function intParam(url: URL, name: string, fallback: number, min: number, max: number): number {
  const raw = url.searchParams.get(name);
  if (raw === null) return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new RangeError(`${name} must be an integer between ${min} and ${max}`);
  }
  return n;
}

function sourcesParam(url: URL): Source[] {
  const raw = url.searchParams.get("sources");
  if (raw === null || raw === "") return [...SOURCES];
  const list = raw.split(",").map((s) => s.trim());
  for (const s of list) {
    if (!(SOURCES as readonly string[]).includes(s)) throw new RangeError(`unknown source: ${s}`);
  }
  return list as Source[];
}

export async function handleAudit(
  request: Request,
  deps: { reader: RawReader; config: AuditConfig },
): Promise<Response> {
  const { config } = deps;
  try {
    assertSampleRawBinding(config.datasetEnv, config.rawBucketName);
  } catch (e) {
    if (e instanceof ConfigError) return json({ error: e.message }, 500);
    throw e;
  }
  if (request.method !== "GET") return json({ error: "method not allowed" }, 405);

  const url = new URL(request.url);
  if (url.pathname === "/health") {
    return json({ ok: true, datasetEnv: config.datasetEnv, rawBucket: config.rawBucketName });
  }
  if (!config.token) return json({ error: "AUDIT_TOKEN is not configured" }, 503);
  if (!authorized(request, config.token)) return json({ error: "unauthorized" }, 401);

  const reader = new CountingReader(deps.reader, config.maxSubrequests);
  try {
    if (url.pathname === "/dates") {
      const result = await discoverDates(reader);
      return json({ ...result, storageCalls: reader.calls });
    }
    if (url.pathname === "/audit") {
      const date = url.searchParams.get("date") ?? "";
      assertDate(date);
      const audit = await auditDay(reader, {
        date,
        sources: sourcesParam(url),
        sidecarSamples: intParam(url, "sidecarSamples", 3, 0, 50),
        manifestReads: intParam(url, "manifestReads", 3, 0, 200),
      });
      return json({ ...audit, storageCalls: reader.calls });
    }
    return json({ error: "not found", routes: ["/health", "/dates", "/audit?date=YYYY-MM-DD"] }, 404);
  } catch (e) {
    if (e instanceof BudgetExceededError) {
      return json(
        {
          error: e.message,
          storageCalls: reader.calls,
          hint: "Audit fewer sources per request, lower sidecarSamples/manifestReads, or raise AUDIT_MAX_SUBREQUESTS on a plan that allows more subrequests.",
        },
        429,
      );
    }
    if (e instanceof RangeError) return json({ error: e.message }, 400);
    return json({ error: "internal error", message: e instanceof Error ? e.message : String(e) }, 500);
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const budget = Number(env.AUDIT_MAX_SUBREQUESTS ?? 45);
    return handleAudit(request, {
      reader: new R2RawReader(env.RAW_BUCKET),
      config: {
        datasetEnv: env.DATASET_ENV,
        rawBucketName: env.RAW_BUCKET_NAME,
        token: env.AUDIT_TOKEN,
        maxSubrequests: Number.isFinite(budget) && budget > 0 ? budget : 45,
      },
    });
  },
};
