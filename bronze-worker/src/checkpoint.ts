
import { bronzeBatchKey } from "./keys";
import type { BronzeStore, RawReader } from "./storage";
import type { Source } from "./types";

/**
 * Checkpoint theo batch.
 * Mỗi batch có:
 * - batch-001.jsonl
 * - batch-001.state.json
 *
 * Chỉ bỏ qua batch khi state là SUCCESS và JSONL còn đúng size + ETag.
 * State được ghi bằng conditional put để tránh hai writer ghi đè nhau.
 */

export type BatchStatus = "SUCCESS" | "FAILED";
export type ErrorKind = "data" | "system";

export interface BatchError {
  kind: ErrorKind;
  message: string;
  objectKey?: string;
  attempt: number;
  at: string;
}

export interface BatchState {
  source: Source;
  date: string;
  batchIndex: number;
  status: BatchStatus;
  attempts: number;
  recordCount: number;
  imageCount: number;
  bytes: number;
  batchEtag: string;
  sha256: string;
  updatedAt: string;
  lastError?: BatchError;
  history: BatchError[];
}

export interface StateRead {
  state: BatchState | null;
  etag: string | null;
}

export const bronzeBatchStateKey = (
  source: Source,
  date: string,
  batchIndex: number,
) =>
  bronzeBatchKey(source, date, batchIndex).replace(
    /\.jsonl$/,
    ".state.json",
  );

export const bronzeSuccessKey = (source: Source, date: string) =>
  `bronze/${source}/date=${date}/_SUCCESS.json`;

const MAX_HISTORY = 10;

export const pushHistory = (
  history: BatchError[],
  error: BatchError,
): BatchError[] => [...history, error].slice(-MAX_HISTORY);

const sig = (e: BatchError) =>
  `${e.at}|${e.attempt}|${e.kind}|${e.message}`;

/**
 * Gộp lịch sử của hai writer, loại bỏ bản ghi trùng.
 */
export function mergeHistory(
  base: BatchError[],
  extra: BatchError[],
): BatchError[] {
  const seen = new Set(base.map(sig));
  const merged = [...base];

  for (const error of extra) {
    const key = sig(error);

    if (!seen.has(key)) {
      seen.add(key);
      merged.push(error);
    }
  }

  return merged.slice(-MAX_HISTORY);
}

/**
 * Tính SHA-256 của dữ liệu.
 * Cloudflare Workers hỗ trợ Web Crypto API qua crypto.subtle.
 */
export async function sha256Hex(
  data: Uint8Array,
): Promise<string> {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    data.slice().buffer as ArrayBuffer,
  );

  return Array.from(
    new Uint8Array(digest),
    (b) => b.toString(16).padStart(2, "0"),
  ).join("");
}

/**
 * Đọc checkpoint cùng ETag.
 * Nếu object chưa tồn tại: state = null, etag = null.
 * Nếu JSON lỗi hoặc state không hợp lệ: state = null.
 */
export async function readStateWithEtag(
  store: RawReader,
  key: string,
): Promise<StateRead> {
  const obj = await store.get(key);

  if (!obj) {
    return {
      state: null,
      etag: null,
    };
  }

  try {
    const parsed = JSON.parse(await obj.text()) as BatchState;

    const valid =
      parsed &&
      (parsed.status === "SUCCESS" ||
        parsed.status === "FAILED");

    return {
      state: valid ? parsed : null,
      etag: obj.etag,
    };
  } catch {
    return {
      state: null,
      etag: obj.etag,
    };
  }
}

/**
 * Đọc state, không cần ETag.
 */
export async function readState(
  store: RawReader,
  key: string,
): Promise<BatchState | null> {
  const result = await readStateWithEtag(store, key);
  return result.state;
}

/**
 * Kiểm tra batch đã hoàn thành hợp lệ chưa.
 * Điều kiện:
 * - State phải là SUCCESS.
 * - Object JSONL phải tồn tại.
 * - Size phải khớp.
 * - ETag phải khớp.
 */
export async function isBatchDone(
  store: RawReader,
  state: BatchState,
  batchKey: string,
): Promise<boolean> {
  if (state.status !== "SUCCESS") {
    return false;
  }

  const head = await store.head(batchKey);

  return (
    head !== null &&
    head.size === state.bytes &&
    head.etag === state.batchEtag
  );
}

/**
 * Ghi checkpoint bằng compare-and-swap theo ETag.
 *
 * Nếu writer khác ghi trước:
 * - Nếu state mới đã SUCCESS và batch hợp lệ: nhận kết quả writer kia.
 * - Nếu chưa hoàn tất: đọc lại state, merge attempts/history rồi thử lại.
 */
export async function commitState(
  store: BronzeStore,
  key: string,
  batchKey: string,
  next: BatchState,
  expected: StateRead,
  maxConflicts = 5,
): Promise<{
  state: BatchState;
  adopted: boolean;
}> {
  let candidate = next;
  let etag = expected.etag;
  let base = expected.state?.attempts ?? 0;

  for (let i = 0; i <= maxConflicts; i++) {
    const written = await store.put(
      key,
      JSON.stringify(candidate, null, 2),
      {
        contentType: "application/json",
        ...(etag === null
          ? { onlyIfAbsent: true }
          : { onlyIfEtag: etag }),
      },
    );

    if (written) {
      return {
        state: candidate,
        adopted: false,
      };
    }

    // CAS conflict: đọc lại state mới nhất.
    const latest = await readStateWithEtag(store, key);

    // Writer khác đã hoàn tất batch hợp lệ.
    if (
      latest.state &&
      (await isBatchDone(
        store,
        latest.state,
        batchKey,
      ))
    ) {
      return {
        state: latest.state,
        adopted: true,
      };
    }

    // Merge attempts và history.
    const latestAttempts = latest.state?.attempts ?? 0;

    candidate = {
      ...candidate,
      attempts:
        latestAttempts + (candidate.attempts - base),
      history: mergeHistory(
        latest.state?.history ?? [],
        candidate.history,
      ),
    };

    base = latestAttempts;
    etag = latest.etag;
  }

  throw new Error(`checkpoint contention: ${key}`);
}
