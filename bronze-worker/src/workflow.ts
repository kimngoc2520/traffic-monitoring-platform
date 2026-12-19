import { WorkflowEntrypoint } from "cloudflare:workers";
import type { WorkflowEvent, WorkflowStep } from "cloudflare:workers";
import { NonRetryableError } from "cloudflare:workflows";
import { assertContext, finalizeTask, isPublished, runBatch } from "./batch";
import type { PipelineContext } from "./batch";
import { ConfigError } from "./errors";
import { batchesPerDay, DEFAULT_LAYOUT } from "./keys";
import { R2BronzeStore, R2RawReader } from "./r2-storage";
import { assertRawDayReady } from "./readiness";
import type { Source } from "./types";

export interface BronzeEnv {
  RAW_BUCKET: R2Bucket;
  BRONZE_BUCKET: R2Bucket;
  DATASET_ENV: "sample" | "real";
  RAW_BUCKET_NAME: string;
  BRONZE_BUCKET_NAME: string;
  BRONZE_WORKFLOW: Workflow<BronzeParams>;
  MANUAL_TOKEN: string;
}

export interface BronzeParams {
  source: Source;
  date: string;
  /** Exactly one batch per Workflow instance. Zero-based. */
  batchIndex?: number;
  /** Standalone Raw readiness gate; run before dispatching batches. */
  readinessOnly?: boolean;
  /** Separate low-request-count instance for finalization. */
  finalizeOnly?: boolean;
  force?: boolean;
}

export function makeContext(env: BronzeEnv): PipelineContext {
  return {
    raw: new R2RawReader(env.RAW_BUCKET),
    bronze: new R2BronzeStore(env.BRONZE_BUCKET),
    rawBucket: env.RAW_BUCKET_NAME,
    bronzeBucket: env.BRONZE_BUCKET_NAME,
    datasetEnv: env.DATASET_ENV,
    layout: DEFAULT_LAYOUT,
  };
}

const STEP_CONFIG = {
  retries: { limit: 2, delay: "15 seconds", backoff: "exponential" },
  timeout: "10 minutes",
} as const;

/**
 * Critical change:
 * - One Workflow instance processes ONE batch only.
 * - Finalization is a separate instance.
 * This prevents the cumulative R2 API calls of 12 batches from exhausting
 * the per-invocation API request budget in one long-lived Workflow run.
 */
export class BronzeWorkflow extends WorkflowEntrypoint<BronzeEnv, BronzeParams> {
  async run(event: WorkflowEvent<BronzeParams>, step: WorkflowStep) {
    const { source, date, batchIndex, readinessOnly, finalizeOnly, force } = event.payload;
    const ctx = makeContext(this.env);

    try {
      assertContext(ctx);
    } catch (e) {
      if (e instanceof ConfigError) throw new NonRetryableError(e.message);
      throw e;
    }

    if (readinessOnly) {
      const result = await step.do("check-raw-readiness", async () => {
        try {
          return await assertRawDayReady(ctx.raw, source, date, ctx.layout ?? DEFAULT_LAYOUT);
        } catch (e) {
          const message = e instanceof Error ? e.message : String(e);
          throw new NonRetryableError(message);
        }
      });
      return { source, date, status: "RAW_READY" as const, readiness: result };
    }

    if (finalizeOnly) {
      const result = await step.do("finalize", STEP_CONFIG, () =>
        finalizeTask(ctx, source, date),
      );
      return {
        source,
        date,
        status: result.published ? "PUBLISHED" as const : "INCOMPLETE" as const,
        missingBatches: result.missing,
        records: result.records,
        images: result.images,
      };
    }

    if (batchIndex === undefined || !Number.isInteger(batchIndex)) {
      throw new NonRetryableError(
        "batchIndex is required: launch one Workflow instance per batch",
      );
    }

    const total = batchesPerDay(ctx.layout ?? DEFAULT_LAYOUT);
    if (batchIndex < 0 || batchIndex >= total) {
      throw new NonRetryableError(`batchIndex must be between 0 and ${total - 1}`);
    }

    if (!force) {
      const published = await step.do("check-published", () =>
        isPublished(ctx, source, date),
      );
      if (published) {
        return { source, date, batchIndex, status: "ALREADY_PUBLISHED" as const };
      }
    }

    const result = await step.do(
      `batch-${String(batchIndex + 1).padStart(3, "0")}`,
      STEP_CONFIG,
      async () => {
        const { state, skipped } = await runBatch(ctx, source, date, batchIndex, {
          maxAttempts: 1, // Workflow owns transient retries.
          force,
        });
        if (state.status === "FAILED" && state.lastError?.kind === "system") {
          throw new Error(state.lastError.message);
        }
        return {
          status: state.status,
          skipped,
          attempts: state.attempts,
          recordCount: state.recordCount,
        };
      },
    );

    return { source, date, batchIndex, ...result };
  }
}
