/**
 * Data-level error: the input itself is bad (invalid JSON, missing metadata...).
 * Retrying the same input will not fix it, so Workflow steps should treat it
 * as non-retryable. System errors (R2 down, timeout) are anything else.
 */
export class DataError extends Error {
  readonly kind = "data" as const;
  constructor(
    message: string,
    readonly objectKey?: string,
  ) {
    super(message);
    this.name = "DataError";
  }
}

/** Wrong or unsafe configuration (e.g. a Sample worker pointed at a Real bucket). */
export class ConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ConfigError";
  }
}
