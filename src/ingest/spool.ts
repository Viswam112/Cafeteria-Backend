import fs from 'node:fs';
import path from 'node:path';
import type { Logger } from '../utils/logger.js';
import type { MessageEnvelope, QoS } from '../mqtt/mqtt.types.js';

/**
 * Local durable spool (write-ahead log) for received MQTT messages.
 *
 * Every message is appended to the active segment file *before* it is acknowledged to the
 * broker. A segment file is deleted only once every message in it has been committed to
 * PostgreSQL (or written to the dead-letter file). After a crash or a PostgreSQL outage that
 * outlived the process, the remaining segments are replayed on startup. Replays are
 * idempotent because the message id assigned at reception is the primary key.
 *
 * Durability: a plain write() survives a process crash (data is in the OS page cache).
 * Set SPOOL_FSYNC=true to also survive power loss, at the cost of throughput.
 */

export interface SpoolRef {
  segment: string;
}

interface Segment {
  name: string;
  file: string;
  fd: number | null;
  entries: number;
  pending: number;
  closed: boolean;
}

interface SpoolLine {
  v: 1;
  id: string;
  topic: string;
  payload: string; // base64
  qos: QoS;
  retain: boolean;
  dup: boolean;
  receivedAt: string;
}

export interface SpoolOptions {
  dir: string;
  fsync: boolean;
  segmentMaxEntries: number;
  /** Rotate a non-empty active segment after this long so completed segments are cleaned up. */
  rotateIntervalMs?: number;
}

export interface DeadLetterRecord {
  envelope: MessageEnvelope;
  error: string;
  attempts: number;
}

export class DurableSpool {
  private readonly segments = new Map<string, Segment>();
  private active: Segment | null = null;
  private seq = 0;
  private rotateTimer: NodeJS.Timeout | null = null;
  private replayQueue: string[] = [];
  private isOpen = false;
  readonly deadLetterDir: string;

  constructor(
    private readonly opts: SpoolOptions,
    private readonly logger: Logger,
  ) {
    this.deadLetterDir = path.join(opts.dir, 'dead-letter');
  }

  /** Creates the spool directory and records segments left over from a previous run for replay. */
  open(): void {
    fs.mkdirSync(this.opts.dir, { recursive: true });
    fs.mkdirSync(this.deadLetterDir, { recursive: true });
    // Probe writability early so a misconfigured SPOOL_DIR fails at startup.
    fs.accessSync(this.opts.dir, fs.constants.W_OK);
    this.replayQueue = fs
      .readdirSync(this.opts.dir)
      .filter((f) => f.startsWith('segment-') && f.endsWith('.jsonl'))
      .sort();
    this.isOpen = true;
    this.openNewSegment();
    const interval = this.opts.rotateIntervalMs ?? 5_000;
    this.rotateTimer = setInterval(() => {
      if (this.active && this.active.entries > 0) this.rotate();
    }, interval);
    this.rotateTimer.unref();
    if (this.replayQueue.length) {
      this.logger.warn({ segments: this.replayQueue.length }, 'Found unprocessed spool segments from a previous run; they will be replayed');
    }
  }

  get pendingReplaySegments(): number {
    return this.replayQueue.length;
  }

  /** Synchronously appends a message. Throws if the disk write fails. */
  append(envelope: MessageEnvelope): SpoolRef {
    if (!this.isOpen || !this.active || this.active.fd === null) throw new Error('spool is not open');
    const line: SpoolLine = {
      v: 1,
      id: envelope.id,
      topic: envelope.topic,
      payload: envelope.payload.toString('base64'),
      qos: envelope.qos,
      retain: envelope.retain,
      dup: envelope.dup,
      receivedAt: envelope.receivedAt.toISOString(),
    };
    const seg = this.active;
    fs.writeSync(seg.fd!, `${JSON.stringify(line)}\n`);
    if (this.opts.fsync) fs.fsyncSync(seg.fd!);
    seg.entries++;
    seg.pending++;
    const ref = { segment: seg.name };
    if (seg.entries >= this.opts.segmentMaxEntries) this.rotate();
    return ref;
  }

  /** Marks a spooled message as durably handled (committed or dead-lettered). */
  complete(ref: SpoolRef | null | undefined): void {
    if (!ref) return;
    const seg = this.segments.get(ref.segment);
    if (!seg) return;
    seg.pending = Math.max(0, seg.pending - 1);
    this.maybeDelete(seg);
  }

  /**
   * Yields messages from segments left over by a previous run. Each replayed segment is
   * deleted once all of its messages are completed.
   */
  async *replay(): AsyncGenerator<{ envelope: MessageEnvelope; ref: SpoolRef }> {
    while (this.replayQueue.length) {
      const name = this.replayQueue.shift()!;
      const file = path.join(this.opts.dir, name);
      let content: string;
      try {
        content = await fs.promises.readFile(file, 'utf8');
      } catch (err) {
        this.logger.error({ err, segment: name }, 'Cannot read spool segment; leaving it in place for manual recovery');
        continue;
      }
      const lines = content.split('\n').filter((l) => l.trim().length > 0);
      const seg: Segment = { name, file, fd: null, entries: lines.length, pending: 0, closed: true };
      this.segments.set(name, seg);
      const envelopes: MessageEnvelope[] = [];
      for (const [i, raw] of lines.entries()) {
        const env = this.parseLine(raw);
        if (env) envelopes.push(env);
        else {
          // Typically a line truncated by a crash mid-write; keep it for inspection.
          this.writeDeadLetterRaw({ segment: name, line: i + 1, raw, error: 'unparseable spool line' });
        }
      }
      seg.pending = envelopes.length;
      this.logger.info({ segment: name, messages: envelopes.length }, 'Replaying spool segment');
      if (envelopes.length === 0) this.maybeDelete(seg);
      for (const envelope of envelopes) yield { envelope, ref: { segment: name } };
    }
  }

  /** Writes a message that could not be stored in PostgreSQL to the dead-letter file. */
  deadLetter(record: DeadLetterRecord): void {
    this.writeDeadLetterRaw({
      id: record.envelope.id,
      topic: record.envelope.topic,
      payload: record.envelope.payload.toString('base64'),
      qos: record.envelope.qos,
      retain: record.envelope.retain,
      receivedAt: record.envelope.receivedAt.toISOString(),
      error: record.error,
      attempts: record.attempts,
      failedAt: new Date().toISOString(),
    });
  }

  countDeadLetterFiles(): number {
    try {
      return fs.readdirSync(this.deadLetterDir).filter((f) => f.endsWith('.jsonl')).length;
    } catch {
      return 0;
    }
  }

  /** Stops the spool. Segments with unfinished messages stay on disk for the next start. */
  close(): void {
    if (this.rotateTimer) clearInterval(this.rotateTimer);
    this.rotateTimer = null;
    if (this.active) this.closeSegment(this.active);
    this.active = null;
    this.isOpen = false;
    const remaining = [...this.segments.values()].filter((s) => s.pending > 0);
    if (remaining.length) {
      this.logger.warn(
        { segments: remaining.length, messages: remaining.reduce((n, s) => n + s.pending, 0) },
        'Spool closed with messages not yet committed to PostgreSQL; they will be replayed on next start',
      );
    }
  }

  private writeDeadLetterRaw(obj: Record<string, unknown>): void {
    const file = path.join(this.deadLetterDir, `${new Date().toISOString().slice(0, 10)}.jsonl`);
    const fd = fs.openSync(file, 'a');
    try {
      fs.writeSync(fd, `${JSON.stringify(obj)}\n`);
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
  }

  private parseLine(raw: string): MessageEnvelope | null {
    try {
      const l = JSON.parse(raw) as Partial<SpoolLine>;
      if (l.v !== 1 || typeof l.id !== 'string' || typeof l.topic !== 'string' || typeof l.payload !== 'string') return null;
      const receivedAt = new Date(String(l.receivedAt));
      if (Number.isNaN(receivedAt.getTime())) return null;
      return {
        id: l.id,
        topic: l.topic,
        payload: Buffer.from(l.payload, 'base64'),
        qos: (l.qos === 0 || l.qos === 1 || l.qos === 2 ? l.qos : 0) as QoS,
        retain: l.retain === true,
        dup: l.dup === true,
        receivedAt,
      };
    } catch {
      return null;
    }
  }

  private openNewSegment(): void {
    const name = `segment-${Date.now().toString().padStart(15, '0')}-${process.pid}-${String(this.seq++).padStart(6, '0')}.jsonl`;
    const file = path.join(this.opts.dir, name);
    const fd = fs.openSync(file, 'a');
    const seg: Segment = { name, file, fd, entries: 0, pending: 0, closed: false };
    this.segments.set(name, seg);
    this.active = seg;
  }

  private rotate(): void {
    const old = this.active;
    this.openNewSegment();
    if (old) {
      this.closeSegment(old);
      this.maybeDelete(old);
    }
  }

  private closeSegment(seg: Segment): void {
    if (seg.fd !== null) {
      try {
        if (this.opts.fsync) fs.fsyncSync(seg.fd);
        fs.closeSync(seg.fd);
      } catch (err) {
        this.logger.error({ err, segment: seg.name }, 'Error closing spool segment');
      }
      seg.fd = null;
    }
    seg.closed = true;
    this.maybeDelete(seg);
  }

  private maybeDelete(seg: Segment): void {
    if (!seg.closed || seg.pending > 0) return;
    try {
      fs.unlinkSync(seg.file);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') {
        this.logger.error({ err, segment: seg.name }, 'Failed to delete completed spool segment');
        return;
      }
    }
    this.segments.delete(seg.name);
  }
}
