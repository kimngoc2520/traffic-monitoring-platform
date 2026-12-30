import {
  bronzeBatchStateKey,
  bronzeSuccessKey,
  commitState,
  isBatchDone,
  pushHistory,
  readStateWithEtag,
  sha256Hex,
} from "./checkpoint";
import type { BatchError, BatchState } from "./checkpoint";
import { ConfigError, DataError } from "./errors";
import {
  DEFAULT_LAYOUT,
  assertDate,
  batchFiles,
  batchesPerDay,
  bronzeBatchKey,
  bronzeDataKey,
  bronzeImageKey,
  filesPerBatch,
  toR2Uri,
  validateLayout,
} from "./keys";
import type { BronzeStore, RawReader } from "./storage";
import { parseMetadata, toCameraRecord, toJsonRecord, toJsonl } from "./transform";
import type { BronzeRecord, DayLayout, FileRef, Source } from "./types";

export interface PipelineContext {
  /** Chỉ đọc. Không có put/delete nên không thể sửa Raw. */
  raw: RawReader;
  bronze: BronzeStore;
  rawBucket: string;
  bronzeBucket: string;
  datasetEnv: "sample" | "real";
  layout?: DayLayout;
  /** Số file đọc song song trong một batch. Mặc định 8. */
  concurrency?: number;
  now?: () => Date;
}

export interface RunOptions {
  /** Số lần thử cho lỗi system trong MỘT lần gọi. Mặc định 3. */
  maxAttempts?: number;
  backoffMs?: number;
  sleep?: (ms: number) => Promise<void>;
  /** Bỏ qua checkpoint / marker, làm lại từ đầu. */
  force?: boolean;
}

export interface BatchOutcome {
  state: BatchState;
  skipped: boolean;
}

export interface TaskResult {
  source: Source;
  date: string;
  status: "PUBLISHED" | "ALREADY_PUBLISHED" | "INCOMPLETE";
  batches: { index: number; status: BatchState["status"]; skipped: boolean; attempts: number }[];
  failedBatches: number[];
  records?: number;
  images?: number;
}

const layoutOf = (ctx: PipelineContext) => ctx.layout ?? DEFAULT_LAYOUT;
const defaultSleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

/** Sample không được đụng bucket Real và ngược lại. */
export function assertContext(ctx: PipelineContext): void {
  validateLayout(layoutOf(ctx));
  const prefix = `${ctx.datasetEnv}-`;
  for (const [label, name] of [
    ["raw", ctx.rawBucket],
    ["bronze", ctx.bronzeBucket],
  ] as const) {
    if (!name.startsWith(prefix)) {
      throw new ConfigError(`${label} bucket "${name}" does not belong to env "${ctx.datasetEnv}"`);
    }
  }
}

/** Chạy song song giới hạn, giữ nguyên thứ tự kết quả, dừng nhận việc mới khi có lỗi. */
async function mapLimit<T, R>(
  items: readonly T[],
  limit: number,
  fn: (item: T) => Promise<R>,
): Promise<R[]> {
  const results = new Array<R>(items.length);
  let next = 0;
  let failed = false;
  const worker = async () => {
    while (!failed) {
      const i = next++;
      if (i >= items.length) return;
      try {
        results[i] = await fn(items[i] as T);
      } catch (e) {
        failed = true;
        throw e;
      }
    }
  };
  const n = Math.max(1, Math.min(limit, items.length));
  const settled = await Promise.allSettled(Array.from({ length: n }, worker));
  const rejected = settled.find((s): s is PromiseRejectedResult => s.status === "rejected");
  if (rejected) throw rejected.reason;
  return results;
}

async function readText(raw: RawReader, key: string): Promise<string> {
  const obj = await raw.get(key);
  if (!obj) throw new DataError("raw object missing", key);
  return obj.text();
}

const isJpeg = (b: Uint8Array) => b.length >= 3 && b[0] === 0xff && b[1] === 0xd8 && b[2] === 0xff;

/**
 * Một cặp payload + sidecar -> một record Bronze.
 * Camera Image Lifecycle: đọc JPEG gốc -> kiểm tra toàn vẹn -> copy sang Bronze ->
 * xác nhận size sau khi ghi -> mới trả record có image_uri mới. Raw không bị sửa/xóa.
 */
async function loadFile(
  ctx: PipelineContext,
  source: Source,
  date: string,
  f: FileRef,
): Promise<BronzeRecord> {
  const metadata = parseMetadata(await readText(ctx.raw, f.metaKey), f.metaKey);
  if (metadata.location_id !== f.location) {
    throw new DataError(
      `location_id ${metadata.location_id} does not match key location ${f.location}`,
      f.metaKey,
    );
  }

  if (source === "camera") {
    const obj = await ctx.raw.get(f.payloadKey);
    if (!obj) throw new DataError("raw image missing", f.payloadKey);
    const buf = await obj.arrayBuffer();
    const bytes = new Uint8Array(buf);
    if (bytes.byteLength !== metadata.size_bytes) {
      throw new DataError(
        `image size ${bytes.byteLength} != size_bytes ${metadata.size_bytes}`,
        f.payloadKey,
      );
    }
    if (!isJpeg(bytes)) throw new DataError("payload is not a JPEG", f.payloadKey);

    const imageKey = bronzeImageKey(date, f.location, f.tick);
    const written = await ctx.bronze.put(imageKey, bytes, { contentType: "image/jpeg" });
    if (!written || written.size !== bytes.byteLength) {
      // lỗi system: thử lại sẽ ghi đè cùng key
      throw new Error(`image copy not verified: ${imageKey}`);
    }
    return toCameraRecord(metadata, toR2Uri(ctx.bronzeBucket, imageKey), f.payloadKey);
  }

  return toJsonRecord(source, metadata, await readText(ctx.raw, f.payloadKey), f.payloadKey);
}

/**
 * Xử lý đúng 1 batch (48 file): đọc, transform, ghi batch-XXX.jsonl.
 * Không retry, không ghi state. Ghi đè cùng key nên chạy lại an toàn.
 * Dùng trực tiếp được trong một Workflow step; để có checkpoint + retry gọi runBatch.
 */
export async function processBatch(
  ctx: PipelineContext,
  source: Source,
  date: string,
  batchIndex: number,
): Promise<Pick<BatchState, "recordCount" | "imageCount" | "bytes" | "batchEtag" | "sha256">> {
  const files = batchFiles(source, date, batchIndex, layoutOf(ctx));
  const records = await mapLimit(files, ctx.concurrency ?? 8, (f) => loadFile(ctx, source, date, f));
  if (records.length !== files.length) {
    throw new Error(`expected ${files.length} records, got ${records.length}`);
  }
  const body = new TextEncoder().encode(toJsonl(records));
  const key = bronzeBatchKey(source, date, batchIndex);
  const written = await ctx.bronze.put(key, body, { contentType: "application/x-ndjson" });
  if (!written || written.size !== body.byteLength) {
    throw new Error(`batch write not verified: ${key}`);
  }
  return {
    recordCount: records.length,
    imageCount: source === "camera" ? records.length : 0,
    bytes: body.byteLength,
    batchEtag: written.etag,
    sha256: await sha256Hex(body),
  };
}

function toBatchError(e: unknown, attempt: number, at: Date): BatchError {
  if (e instanceof DataError) {
    return {
      kind: "data",
      message: e.message,
      attempt,
      at: at.toISOString(),
      ...(e.objectKey !== undefined ? { objectKey: e.objectKey } : {}),
    };
  }
  const message = e instanceof Error ? e.message : String(e);
  return { kind: "system", message, attempt, at: at.toISOString() };
}

/**
 * Batch + checkpoint + retry.
 * - state SUCCESS (jsonl còn đúng size + ETag) -> bỏ qua.
 * - lỗi system (R2/timeout): thử lại tối đa maxAttempts, backoff gấp đôi.
 * - lỗi data: không thử lại trong cùng lần chạy (vô ích), ghi FAILED.
 * - batch FAILED sẽ được làm lại toàn bộ ở lần chạy sau.
 * - state ghi bằng conditional put; thua cuộc đua thì nhận kết quả của writer thắng
 *   (adopted -> skipped = true) hoặc gộp lịch sử rồi ghi lại.
 * - ConfigError được ném ra, không biến thành batch FAILED.
 */
export async function runBatch(
  ctx: PipelineContext,
  source: Source,
  date: string,
  batchIndex: number,
  opts: RunOptions = {},
): Promise<BatchOutcome> {
  assertContext(ctx);
  assertDate(date);
  const maxAttempts = opts.maxAttempts ?? 3;
  const backoffMs = opts.backoffMs ?? 500;
  const sleep = opts.sleep ?? defaultSleep;
  const now = ctx.now ?? (() => new Date());
  const stateKey = bronzeBatchStateKey(source, date, batchIndex);
  const batchKey = bronzeBatchKey(source, date, batchIndex);

  const expected = await readStateWithEtag(ctx.bronze, stateKey);
  const prev = expected.state;
  if (!opts.force && prev && (await isBatchDone(ctx.bronze, prev, batchKey))) {
    return { state: prev, skipped: true };
  }

  let attempts = prev?.attempts ?? 0;
  let history = prev?.history ?? [];

  for (let run = 1; ; run++) {
    attempts++;
    try {
      const result = await processBatch(ctx, source, date, batchIndex);
      const next: BatchState = {
        source,
        date,
        batchIndex,
        status: "SUCCESS",
        attempts,
        ...result,
        updatedAt: now().toISOString(),
        history,
      };
      const { state, adopted } = await commitState(ctx.bronze, stateKey, batchKey, next, expected);
      return { state, skipped: adopted };
    } catch (e) {
      if (e instanceof ConfigError) throw e;
      const err = toBatchError(e, attempts, now());
      history = pushHistory(history, err);
      if (err.kind === "system" && run < maxAttempts) {
        await sleep(backoffMs * 2 ** (run - 1));
        continue;
      }
      const next: BatchState = {
        source,
        date,
        batchIndex,
        status: "FAILED",
        attempts,
        recordCount: 0,
        imageCount: 0,
        bytes: 0,
        batchEtag: "",
        sha256: "",
        updatedAt: now().toISOString(),
        lastError: err,
        history,
      };
      const { state, adopted } = await commitState(ctx.bronze, stateKey, batchKey, next, expected);
      return { state, skipped: adopted };
    }
  }
}

/**
 * Đã publish thật sự: có _SUCCESS.json và data.jsonl còn đúng size ghi trong marker.
 * Marker còn mà data mất/sai thì coi là chưa publish để chạy lại finalize.
 */
export async function isPublished(
  ctx: PipelineContext,
  source: Source,
  date: string,
): Promise<boolean> {
  const obj = await ctx.bronze.get(bronzeSuccessKey(source, date));
  if (!obj) return false;
  try {
    const marker = JSON.parse(await obj.text()) as { bytes?: unknown };
    if (typeof marker.bytes !== "number") return false;
    const head = await ctx.bronze.head(bronzeDataKey(source, date));
    return head !== null && head.size === marker.bytes;
  } catch {
    return false;
  }
}

export interface FinalizeResult {
  published: boolean;
  /** Các batch chưa SUCCESS (nếu published = false). */
  missing: number[];
  records: number;
  images: number;
}

/**
 * Publish: chỉ khi đủ mọi batch SUCCESS. Thứ tự: data.jsonl rồi mới _SUCCESS.json.
 * Chạy lại ghi đè cùng 2 key nên idempotent; chết giữa chừng thì chưa có marker.
 */
export async function finalizeTask(
  ctx: PipelineContext,
  source: Source,
  date: string,
): Promise<FinalizeResult> {
  assertContext(ctx);
  assertDate(date);
  const layout = layoutOf(ctx);
  const total = batchesPerDay(layout);
  const now = ctx.now ?? (() => new Date());

  const reads: { state: BatchState; etag: string }[] = [];
  const missing: number[] = [];
  for (let i = 0; i < total; i++) {
    const read = await readStateWithEtag(ctx.bronze, bronzeBatchStateKey(source, date, i));
    if (
      read.state &&
      read.etag !== null &&
      (await isBatchDone(ctx.bronze, read.state, bronzeBatchKey(source, date, i)))
    ) {
      reads.push({ state: read.state, etag: read.etag });
    } else {
      missing.push(i);
    }
  }
  if (missing.length > 0) return { published: false, missing, records: 0, images: 0 };

  const parts: string[] = [];
  const corrupt: number[] = [];
  for (let i = 0; i < total; i++) {
    const { state, etag } = reads[i] as { state: BatchState; etag: string };
    const batchKey = bronzeBatchKey(source, date, i);
    const obj = await ctx.bronze.get(batchKey);
    if (!obj || obj.etag !== state.batchEtag) {
      return { published: false, missing: [i], records: 0, images: 0 };
    }
    const text = await obj.text();

    if ((await sha256Hex(new TextEncoder().encode(text))) !== state.sha256) {
      // Nội dung không khớp checkpoint: hạ đúng batch này về FAILED để lần chạy sau làm lại.
      const err: BatchError = {
        kind: "system",
        message: "batch checksum mismatch",
        attempt: state.attempts,
        at: now().toISOString(),
      };
      await commitState(
        ctx.bronze,
        bronzeBatchStateKey(source, date, i),
        batchKey,
        {
          ...state,
          status: "FAILED",
          updatedAt: err.at,
          lastError: err,
          history: pushHistory(state.history, err),
        },
        { state, etag },
      );
      corrupt.push(i);
      continue;
    }

    const lines = text.split("\n").length - 1;
    if (lines !== state.recordCount) {
      throw new Error(`batch ${i + 1} has ${lines} lines, state says ${state.recordCount}`);
    }
    parts.push(text);
  }
  if (corrupt.length > 0) return { published: false, missing: corrupt, records: 0, images: 0 };

  // Kiểm tra lại ngay trước khi publish: state hoặc batch đã đổi kể từ snapshot thì không publish.
  // (Thu hẹp khoảng hở, không phải khóa. Raw bất biến và batch xác định nên hai finalizer
  // chạy đồng thời vẫn ghi cùng một data.jsonl.)
  const changed: number[] = [];
  for (let i = 0; i < total; i++) {
    const { state, etag } = reads[i] as { state: BatchState; etag: string };
    const latest = await readStateWithEtag(ctx.bronze, bronzeBatchStateKey(source, date, i));
    const head = await ctx.bronze.head(bronzeBatchKey(source, date, i));
    if (latest.etag !== etag || head === null || head.etag !== state.batchEtag) changed.push(i);
  }
  if (changed.length > 0) return { published: false, missing: changed, records: 0, images: 0 };

  const records = reads.reduce((n, r) => n + r.state.recordCount, 0);
  const images = reads.reduce((n, r) => n + r.state.imageCount, 0);
  if (records !== total * filesPerBatch(layout)) {
    throw new Error(`expected ${total * filesPerBatch(layout)} records, got ${records}`);
  }

  const data = new TextEncoder().encode(parts.join(""));
  const dataKey = bronzeDataKey(source, date);
  const written = await ctx.bronze.put(dataKey, data, { contentType: "application/x-ndjson" });
  if (!written || written.size !== data.byteLength) {
    throw new Error(`data.jsonl write not verified: ${dataKey}`);
  }

  const marker = {
    source,
    date,
    batches: total,
    records,
    images,
    bytes: data.byteLength,
    publishedAt: now().toISOString(),
  };
  await ctx.bronze.put(bronzeSuccessKey(source, date), JSON.stringify(marker, null, 2), {
    contentType: "application/json",
  });
  return { published: true, missing: [], records, images };
}

/**
 * 1 ngày x 1 nguồn = 1 task: chạy tuần tự các batch (batch lỗi không chặn batch khác),
 * rồi finalize nếu tất cả SUCCESS. Chạy lại chỉ làm batch chưa SUCCESS.
 */
export async function runTask(
  ctx: PipelineContext,
  source: Source,
  date: string,
  opts: RunOptions = {},
): Promise<TaskResult> {
  assertContext(ctx);
  assertDate(date);

  if (!opts.force && (await isPublished(ctx, source, date))) {
    return { source, date, status: "ALREADY_PUBLISHED", batches: [], failedBatches: [] };
  }

  const total = batchesPerDay(layoutOf(ctx));
  const batches: TaskResult["batches"] = [];
  for (let i = 0; i < total; i++) {
    const { state, skipped } = await runBatch(ctx, source, date, i, opts);
    batches.push({ index: i, status: state.status, skipped, attempts: state.attempts });
  }

  const failedBatches = batches.filter((b) => b.status === "FAILED").map((b) => b.index);
  if (failedBatches.length > 0) {
    return { source, date, status: "INCOMPLETE", batches, failedBatches };
  }

  const fin = await finalizeTask(ctx, source, date);
  if (!fin.published) {
    return { source, date, status: "INCOMPLETE", batches, failedBatches: fin.missing };
  }
  return {
    source,
    date,
    status: "PUBLISHED",
    batches,
    failedBatches: [],
    records: fin.records,
    images: fin.images,
  };
}
