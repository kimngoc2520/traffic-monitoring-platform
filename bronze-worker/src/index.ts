import { assertDate, batchesPerDay, DEFAULT_LAYOUT } from "./keys";
import { SOURCES } from "./types";
import type { Source } from "./types";
import type { BronzeEnv, BronzeParams } from "./workflow";

export { BronzeWorkflow } from "./workflow";

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body, null, 2), {
    status,
    headers: { "content-type": "application/json" },
  });

function authorized(req: Request, env: BronzeEnv): boolean {
  const h = req.headers.get("authorization") ?? "";
  return env.MANUAL_TOKEN !== "" && h === `Bearer ${env.MANUAL_TOKEN}`;
}

const safePart = (s: string) => s.replace(/[^a-zA-Z0-9_-]/g, "-");

export default {
  /**
   * POST /readiness
   * Body: {"source":"tomtom","date":"2026-12-13"}
   * Runs the Raw readiness gate in its own instance.
   *
   * POST /run
   * Body: {"source":"tomtom","date":"2026-12-13","force":false}
   * Creates 12 independent Workflow instances (one per batch).
   *
   * POST /finalize
   * Body: {"source":"tomtom","date":"2026-12-13"}
   * Run ONLY after every batch instance reports success.
   *
   * GET /status?id=<instanceId>
   */
  async fetch(req: Request, env: BronzeEnv): Promise<Response> {
    if (!authorized(req, env)) return json({ error: "unauthorized" }, 401);
    const url = new URL(req.url);

    if (req.method === "POST" && ["/readiness", "/run", "/finalize"].includes(url.pathname)) {
      let body: Partial<BronzeParams>;
      try {
        body = (await req.json()) as Partial<BronzeParams>;
      } catch {
        return json({ error: "body must be JSON" }, 400);
      }

      if (!body.source || !(SOURCES as readonly string[]).includes(body.source)) {
        return json({ error: `source must be one of ${SOURCES.join(", ")}` }, 400);
      }
      try {
        assertDate(String(body.date));
      } catch (e) {
        return json({ error: (e as Error).message }, 400);
      }

      const source = body.source as Source;
      const date = body.date as string;

      if (url.pathname === "/readiness") {
        const id = `${safePart(source)}-${date}-readiness-${crypto.randomUUID().slice(0, 8)}`;
        const instance = await env.BRONZE_WORKFLOW.create({
          id,
          params: { source, date, readinessOnly: true },
        });
        return json({ mode: "readiness", id: instance.id, source, date }, 202);
      }

      if (url.pathname === "/finalize") {
        const id = `${safePart(source)}-${date}-finalize-${crypto.randomUUID().slice(0, 8)}`;
        const instance = await env.BRONZE_WORKFLOW.create({
          id,
          params: { source, date, finalizeOnly: true },
        });
        return json({ mode: "finalize", id: instance.id, source, date }, 202);
      }

      const total = batchesPerDay(DEFAULT_LAYOUT);
      const instances: { batchIndex: number; id: string }[] = [];
      for (let batchIndex = 0; batchIndex < total; batchIndex++) {
        const id = `${safePart(source)}-${date}-b${String(batchIndex + 1).padStart(3, "0")}-${crypto.randomUUID().slice(0, 6)}`;
        const params: BronzeParams = {
          source,
          date,
          batchIndex,
          force: body.force === true,
        };
        const instance = await env.BRONZE_WORKFLOW.create({ id, params });
        instances.push({ batchIndex, id: instance.id });
      }
      return json({
        mode: "per-batch",
        source,
        date,
        totalBatches: total,
        instances,
        next: "Check all batch instances. When all are successful, POST /finalize.",
      }, 202);
    }

    if (req.method === "GET" && url.pathname === "/status") {
      const id = url.searchParams.get("id");
      if (!id) return json({ error: "id is required" }, 400);
      const instance = await env.BRONZE_WORKFLOW.get(id);
      return json({ id, status: await instance.status() });
    }

    return json({ error: "not found" }, 404);
  },

  /** Cron intentionally disabled until the per-batch flow is verified on Sample. */
} satisfies ExportedHandler<BronzeEnv>;
