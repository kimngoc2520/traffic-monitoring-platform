import { ConfigError } from "./errors";

/** The only place bucket names are written down. Logic reads them from here / from vars. */
export const ENV_BUCKETS = {
  sample: { raw: "sample-raw", lake: "sample-traffic" },
  real: { raw: "traffic-raw", lake: "real-traffic" },
} as const;

export type DatasetEnv = keyof typeof ENV_BUCKETS;

export const isDatasetEnv = (v: string): v is DatasetEnv => v === "sample" || v === "real";

/**
 * Sanity check for the read-only audit worker: it may only run as Sample and
 * only against sample-raw. This catches a wrong wrangler config early. It is
 * NOT a security boundary: a worker can only be limited by the bindings and
 * API tokens it is given.
 */
export function assertSampleRawBinding(datasetEnv: string, rawBucketName: string): void {
  if (datasetEnv !== "sample") {
    throw new ConfigError(`audit worker only runs with DATASET_ENV=sample (got "${datasetEnv}")`);
  }
  if (rawBucketName !== ENV_BUCKETS.sample.raw) {
    throw new ConfigError(
      `RAW_BUCKET_NAME must be "${ENV_BUCKETS.sample.raw}" for the Sample audit (got "${rawBucketName}")`,
    );
  }
}
