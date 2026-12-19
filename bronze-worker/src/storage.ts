/**
 * Storage abstraction shaped after what R2 really returns.
 *
 * - RawReader: read-only. Anything that touches Raw takes this type, so code
 *   that calls put()/delete() on Raw does not compile.
 * - BronzeStore: read + write, for the Data Lake bucket only.
 *
 * This is a compile-time guard. The real access limit is still which binding
 * is declared in wrangler config and which token/permissions exist.
 */

export type PutValue = string | ArrayBuffer | Uint8Array | ReadableStream<Uint8Array>;

export interface ObjectMetadata {
  key: string;
  size: number;
  etag: string;
  /** Present on get()/head(). On list() only when includeCustomMetadata is true. */
  customMetadata?: Record<string, string>;
}

export interface StoredObject extends ObjectMetadata {
  customMetadata: Record<string, string>;
  /** Can be consumed once. Use text()/arrayBuffer() or pipe it to put(). */
  body: ReadableStream<Uint8Array>;
  text(): Promise<string>;
  arrayBuffer(): Promise<ArrayBuffer>;
}

export interface ListOptions {
  prefix?: string;
  cursor?: string;
  /** Max 1000. A page may hold fewer objects than asked: only `truncated` says if more remain. */
  limit?: number;
  includeCustomMetadata?: boolean;
}

export interface ListResult {
  objects: ObjectMetadata[];
  truncated: boolean;
  /** Set when truncated is true. */
  cursor?: string;
}

export interface PutOptions {
  customMetadata?: Record<string, string>;
  contentType?: string;
  /** Write only if the key does not exist yet. */
  onlyIfAbsent?: boolean;
  /** Write only if the current object has this etag. */
  onlyIfEtag?: string;
}

export interface RawReader {
  get(key: string): Promise<StoredObject | null>;
  head(key: string): Promise<ObjectMetadata | null>;
  list(options?: ListOptions): Promise<ListResult>;
}

export interface BronzeStore extends RawReader {
  /** Resolves to null when a precondition (onlyIfAbsent / onlyIfEtag) failed; nothing was written. */
  put(key: string, value: PutValue, options?: PutOptions): Promise<ObjectMetadata | null>;
  delete(keys: string[]): Promise<void>;
}

/** Walk every page. Stops on `truncated === false`, never on page size. */
export async function* listAll(
  reader: RawReader,
  options: Omit<ListOptions, "cursor"> = {},
): AsyncGenerator<ObjectMetadata> {
  let cursor: string | undefined;
  do {
    const page = await reader.list({ ...options, cursor });
    yield* page.objects;
    if (page.truncated && !page.cursor) {
      throw new Error("list() was truncated but returned no cursor");
    }
    cursor = page.truncated ? page.cursor : undefined;
  } while (cursor !== undefined);
}

export async function listAllKeys(
  reader: RawReader,
  options: Omit<ListOptions, "cursor"> = {},
): Promise<string[]> {
  const keys: string[] = [];
  for await (const o of listAll(reader, options)) keys.push(o.key);
  return keys;
}
