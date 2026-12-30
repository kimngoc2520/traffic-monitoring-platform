import type {
  BronzeStore,
  ListOptions,
  ListResult,
  ObjectMetadata,
  PutOptions,
  PutValue,
  StoredObject,
} from "./storage";

interface Entry {
  bytes: Uint8Array;
  customMetadata: Record<string, string>;
}

const MAX_PAGE = 1000;

async function toBytes(value: PutValue): Promise<Uint8Array> {
  if (typeof value === "string") return new TextEncoder().encode(value);
  if (value instanceof Uint8Array) return value.slice();
  if (value instanceof ArrayBuffer) return new Uint8Array(value.slice(0));
  const reader = value.getReader();
  const chunks: Uint8Array[] = [];
  for (;;) {
    const { done, value: chunk } = await reader.read();
    if (done) break;
    chunks.push(chunk);
  }
  const out = new Uint8Array(chunks.reduce((n, c) => n + c.length, 0));
  let offset = 0;
  for (const c of chunks) {
    out.set(c, offset);
    offset += c.length;
  }
  return out;
}

/** FNV-1a: changes whenever the content changes, which is all the pipeline relies on. */
function etagOf(bytes: Uint8Array): string {
  let h = 0x811c9dc5;
  for (const b of bytes) {
    h ^= b;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return `${h.toString(16).padStart(8, "0")}-${bytes.length}`;
}

/**
 * In-memory stand-in for R2. Mimics: keys sorted lexicographically, prefix
 * filter, cursor pagination (pages may be smaller than asked), etag changes
 * with content, conditional puts return null, customMetadata only on list when
 * asked for.
 */
export class MockBronzeStore implements BronzeStore {
  private readonly objects = new Map<string, Entry>();

  /** maxPageSize < 1000 simulates R2 returning short pages. */
  constructor(private readonly options: { maxPageSize?: number } = {}) {}

  private meta(key: string, e: Entry, withCustom: boolean): ObjectMetadata {
    const m: ObjectMetadata = { key, size: e.bytes.length, etag: etagOf(e.bytes) };
    if (withCustom) m.customMetadata = { ...e.customMetadata };
    return m;
  }

  async get(key: string): Promise<StoredObject | null> {
    const e = this.objects.get(key);
    if (!e) return null;
    const bytes = e.bytes.slice();
    return {
      ...this.meta(key, e, true),
      customMetadata: { ...e.customMetadata },
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(bytes);
          controller.close();
        },
      }),
      text: async () => new TextDecoder().decode(bytes),
      arrayBuffer: async () => bytes.slice().buffer,
    };
  }

  async head(key: string): Promise<ObjectMetadata | null> {
    const e = this.objects.get(key);
    return e ? this.meta(key, e, true) : null;
  }

  async list(options: ListOptions = {}): Promise<ListResult> {
    const { prefix = "", cursor, includeCustomMetadata = false } = options;
    const pageSize = Math.min(options.limit ?? MAX_PAGE, MAX_PAGE, this.options.maxPageSize ?? MAX_PAGE);
    const keys = [...this.objects.keys()]
      .filter((k) => k.startsWith(prefix) && (cursor === undefined || k > cursor))
      .sort();
    const page = keys.slice(0, pageSize);
    const truncated = keys.length > pageSize;
    return {
      objects: page.map((k) => this.meta(k, this.objects.get(k)!, includeCustomMetadata)),
      truncated,
      ...(truncated ? { cursor: page[page.length - 1] } : {}),
    };
  }

  async put(key: string, value: PutValue, options: PutOptions = {}): Promise<ObjectMetadata | null> {
    const bytes = await toBytes(value);
    const existing = this.objects.get(key);
    if (options.onlyIfAbsent && existing) return null;
    if (options.onlyIfEtag !== undefined && existing && etagOf(existing.bytes) !== options.onlyIfEtag) return null;
    if (options.onlyIfEtag !== undefined && !existing) return null;
    const entry: Entry = { bytes, customMetadata: { ...(options.customMetadata ?? {}) } };
    this.objects.set(key, entry);
    return this.meta(key, entry, true);
  }

  async delete(keys: string[]): Promise<void> {
    for (const k of keys) this.objects.delete(k);
  }
}
