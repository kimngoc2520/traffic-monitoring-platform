import type {
  BronzeStore,
  ListOptions,
  ListResult,
  ObjectMetadata,
  PutOptions,
  PutValue,
  StoredObject,
} from "../../src/storage";

async function toBytes(v: PutValue): Promise<Uint8Array> {
  if (typeof v === "string") return new TextEncoder().encode(v);
  if (v instanceof Uint8Array) return v.slice();
  if (v instanceof ArrayBuffer) return new Uint8Array(v.slice(0));
  return new Uint8Array(await new Response(v as ReadableStream).arrayBuffer());
}

/** In-memory BronzeStore. ETag đổi sau mỗi lần ghi; put hiểu onlyIfAbsent / onlyIfEtag. */
export class MemStore implements BronzeStore {
  readonly objects = new Map<string, { bytes: Uint8Array; etag: string }>();
  readonly putLog: string[] = [];
  /** put vào các key này ném lỗi đúng 1 lần (giả lập R2 503). */
  readonly failOnce = new Set<string>();
  /** Chạy 1 lần ngay trước khi put vào key này (giả lập writer khác chen vào). */
  readonly beforePut = new Map<string, () => Promise<void> | void>();
  readonly getCount = new Map<string, number>();
  /** Chạy trước mỗi get(); nth là số lần get key này (tính từ 1). */
  onGet: ((key: string, nth: number) => Promise<void> | void) | undefined = undefined;
  private n = 0;

  seed(key: string, value: string | Uint8Array) {
    const bytes = typeof value === "string" ? new TextEncoder().encode(value) : value;
    this.objects.set(key, { bytes, etag: `e${++this.n}` });
  }

  private meta(key: string): ObjectMetadata {
    const o = this.objects.get(key) as { bytes: Uint8Array; etag: string };
    return { key, size: o.bytes.byteLength, etag: o.etag, customMetadata: {} };
  }

  async get(key: string): Promise<StoredObject | null> {
    const nth = (this.getCount.get(key) ?? 0) + 1;
    this.getCount.set(key, nth);
    if (this.onGet) await this.onGet(key, nth);
    const o = this.objects.get(key);
    if (!o) return null;
    const bytes = o.bytes;
    return {
      ...this.meta(key),
      customMetadata: {},
      body: new ReadableStream<Uint8Array>({
        start(c) {
          c.enqueue(bytes);
          c.close();
        },
      }),
      text: async () => new TextDecoder().decode(bytes),
      arrayBuffer: async () => bytes.slice().buffer as ArrayBuffer,
    };
  }

  async head(key: string) {
    return this.objects.has(key) ? this.meta(key) : null;
  }

  async list(options: ListOptions = {}): Promise<ListResult> {
    const keys = [...this.objects.keys()].filter((k) => k.startsWith(options.prefix ?? ""));
    return { objects: keys.map((k) => this.meta(k)), truncated: false };
  }

  async put(key: string, value: PutValue, options: PutOptions = {}) {
    const hook = this.beforePut.get(key);
    if (hook) {
      this.beforePut.delete(key);
      await hook();
    }
    if (this.failOnce.delete(key)) throw new Error("R2 503");

    const bytes = await toBytes(value);
    // từ đây tới set() không có await: kiểm tra điều kiện và ghi là một bước
    const existing = this.objects.get(key);
    if (options.onlyIfAbsent && existing) return null;
    if (options.onlyIfEtag !== undefined && existing?.etag !== options.onlyIfEtag) return null;

    this.objects.set(key, { bytes, etag: `e${++this.n}` });
    this.putLog.push(key);
    return this.meta(key);
  }

  async delete(keys: string[]) {
    for (const k of keys) this.objects.delete(k);
  }
}
