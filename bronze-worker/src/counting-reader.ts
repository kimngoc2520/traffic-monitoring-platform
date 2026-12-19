import type { ListOptions, ListResult, ObjectMetadata, RawReader, StoredObject } from "./storage";

export class BudgetExceededError extends Error {
  constructor(readonly budget: number) {
    super(`storage call budget of ${budget} exceeded`);
    this.name = "BudgetExceededError";
  }
}

/**
 * Wraps a reader, counts every storage call and stops past a budget. A Worker
 * invocation has a limited number of subrequests (the Free plan is low), so the
 * audit fails loudly with a clear message instead of dying halfway.
 */
export class CountingReader implements RawReader {
  readonly calls = { get: 0, head: 0, list: 0 };

  constructor(
    private readonly inner: RawReader,
    private readonly budget: number,
  ) {}

  get total(): number {
    return this.calls.get + this.calls.head + this.calls.list;
  }

  private spend(kind: keyof CountingReader["calls"]): void {
    if (this.total >= this.budget) throw new BudgetExceededError(this.budget);
    this.calls[kind]++;
  }

  get(key: string): Promise<StoredObject | null> {
    this.spend("get");
    return this.inner.get(key);
  }
  head(key: string): Promise<ObjectMetadata | null> {
    this.spend("head");
    return this.inner.head(key);
  }
  list(options?: ListOptions): Promise<ListResult> {
    this.spend("list");
    return this.inner.list(options);
  }
}
