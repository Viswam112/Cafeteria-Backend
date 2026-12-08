/**
 * Bounded in-memory FIFO queue with async batch consumption and producer backpressure.
 *
 * This is the seam where a persistent broker-backed queue (Redis/BullMQ, etc.) can replace
 * the in-memory implementation: the ingestion pipeline only depends on `IngestQueue`.
 */
export interface IngestQueue<T> {
  readonly capacity: number;
  readonly size: number;
  readonly closed: boolean;
  /** Adds an item if there is room. Returns false when full (caller should apply backpressure). */
  offer(item: T): boolean;
  /** Resolves once there is room for at least one more item (or the queue is closed). */
  waitForSpace(): Promise<void>;
  /**
   * Takes up to `max` items. Waits for at least one item; once one is available waits up to
   * `lingerMs` for the batch to fill. Returns [] only when the queue is closed and empty.
   */
  take(max: number, lingerMs: number): Promise<T[]>;
  /** Stops accepting items; consumers drain the remaining ones. */
  close(): void;
}

export class BoundedQueue<T> implements IngestQueue<T> {
  private items: T[] = [];
  private head = 0;
  private isClosed = false;
  private dataWaiters: Array<() => void> = [];
  private spaceWaiters: Array<() => void> = [];

  constructor(readonly capacity: number) {
    if (!Number.isInteger(capacity) || capacity < 1) throw new Error('capacity must be a positive integer');
  }

  get size(): number {
    return this.items.length - this.head;
  }

  get closed(): boolean {
    return this.isClosed;
  }

  offer(item: T): boolean {
    if (this.isClosed) throw new Error('queue is closed');
    if (this.size >= this.capacity) return false;
    this.items.push(item);
    this.notify(this.dataWaiters);
    return true;
  }

  waitForSpace(): Promise<void> {
    if (this.size < this.capacity || this.isClosed) return Promise.resolve();
    return new Promise((resolve) => this.spaceWaiters.push(resolve));
  }

  async take(max: number, lingerMs: number): Promise<T[]> {
    while (this.size === 0) {
      if (this.isClosed) return [];
      await new Promise<void>((resolve) => this.dataWaiters.push(resolve));
    }
    if (this.size < max && lingerMs > 0 && !this.isClosed) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, lingerMs);
        const check = () => {
          if (this.size >= max || this.isClosed) {
            clearTimeout(timer);
            resolve();
          } else {
            this.dataWaiters.push(check);
          }
        };
        this.dataWaiters.push(check);
      });
    }
    const n = Math.min(max, this.size);
    const batch = this.items.slice(this.head, this.head + n);
    this.head += n;
    if (this.head > 1024 && this.head * 2 > this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    this.notify(this.spaceWaiters);
    return batch;
  }

  close(): void {
    this.isClosed = true;
    this.notify(this.dataWaiters);
    this.notify(this.spaceWaiters);
  }

  private notify(waiters: Array<() => void>): void {
    const pending = waiters.splice(0, waiters.length);
    for (const w of pending) w();
  }
}
