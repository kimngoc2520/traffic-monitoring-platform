import type {
  BronzeStore,
  ListOptions,
  ListResult,
  ObjectMetadata,
  PutOptions,
  PutValue,
  RawReader,
  StoredObject,
} from "./storage";

/**
 * The slice of the Workers R2Bucket API the pipeline uses. Declared
 * structurally so the adapters compile without importing Worker types; a real
 * R2Bucket is assignable (checked in test/r2-types.test.ts).
 */
export interface R2ObjectLike {
  key: string;
  size: number;
  etag: string;
  customMetadata?: Record<string, string>;
}
export interface R2ObjectBodyLike extends R2ObjectLike {
  body: ReadableStream;
  arrayBuffer(): Promise<ArrayBuffer>;
  text(): Promise<string>;
}
export interface R2BucketLike {
  get(key: string): Promise<R2ObjectBodyLike | null>;
  head(key: string): Promise<R2ObjectLike | null>;
  list(options?: {
    prefix?: string;
    cursor?: string;
    limit?: number;
    include?: ("customMetadata" | "httpMetadata")[];
  }): Promise<{ objects: R2ObjectLike[]; truncated: boolean; cursor?: string }>;
  put(
    key: string,
    value: string | ArrayBuffer | ArrayBufferView | ReadableStream,
    options?: {
      customMetadata?: Record<string, string>;
      httpMetadata?: { contentType?: string };
      onlyIf?: { etagMatches?: string; etagDoesNotMatch?: string };
    },
  ): Promise<R2ObjectLike | null>;
  delete(keys: string | string[]): Promise<void>;
}

const toMeta = (o: R2ObjectLike, withCustom: boolean): ObjectMetadata => ({
  key: o.key,
  size: o.size,
  etag: o.etag,
  ...(withCustom ? { customMetadata: o.customMetadata ?? {} } : {}),
});

/** Read-only view of a bucket. Has no put/delete methods at all. */
export class R2RawReader implements RawReader {
  constructor(protected readonly bucket: R2BucketLike) {}

  async get(key: string): Promise<StoredObject | null> {
    const o = await this.bucket.get(key);
    if (!o) return null;
    return {
      ...toMeta(o, true),
      customMetadata: o.customMetadata ?? {},
      body: o.body as ReadableStream<Uint8Array>,
      text: () => o.text(),
      arrayBuffer: () => o.arrayBuffer(),
    };
  }

  async head(key: string): Promise<ObjectMetadata | null> {
    const o = await this.bucket.head(key);
    return o ? toMeta(o, true) : null;
  }

  async list(options: ListOptions = {}): Promise<ListResult> {
    const r = await this.bucket.list({
      prefix: options.prefix,
      cursor: options.cursor,
      limit: options.limit,
      ...(options.includeCustomMetadata ? { include: ["customMetadata" as const] } : {}),
    });
    return {
      objects: r.objects.map((o) => toMeta(o, options.includeCustomMetadata === true)),
      truncated: r.truncated,
      ...(r.truncated ? { cursor: r.cursor } : {}),
    };
  }
}

/** Read + write. Use only with the Data Lake bucket (sample-traffic / real-traffic). */
export class R2BronzeStore extends R2RawReader implements BronzeStore {
  async put(key: string, value: PutValue, options: PutOptions = {}): Promise<ObjectMetadata | null> {
    const onlyIf =
      options.onlyIfAbsent ? { etagDoesNotMatch: "*" }
      : options.onlyIfEtag !== undefined ? { etagMatches: options.onlyIfEtag }
      : undefined;
    const o = await this.bucket.put(key, value, {
      customMetadata: options.customMetadata,
      httpMetadata: options.contentType ? { contentType: options.contentType } : undefined,
      onlyIf,
    });
    return o ? toMeta(o, true) : null;
  }

  async delete(keys: string[]): Promise<void> {
    if (keys.length === 0) return;
    await this.bucket.delete(keys);
  }
}
