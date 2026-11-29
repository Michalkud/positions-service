import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { decide } from './decide.ts';
import type { Decision } from './decide.ts';
import type { TradeCore } from './tradecore.ts';
import { positionIdOf } from './types.ts';
import type { EngineEvent, Position, StreamMessage, StreamStatus } from './types.ts';

// One per process: a client holding another epoch saw a different copy and must reset.
export const EPOCH: string = randomUUID();

const BUFFER_MAX = 1000;
// Retry wait for engine reads: 0.1 s doubling to 5 s. Also used by the close resolver's account load.
export const BACKOFF_MIN_MS = 100;
export const BACKOFF_MAX_MS = 5000;
const HEARTBEAT_TIMEOUT_MS = 3 * 5000; // three missed engine heartbeats

export function applyEvent(positions: Map<string, Position>, ev: EngineEvent): void {
  if (ev.type === 'POSITION_CLOSED') positions.delete(ev.position_id);
  else positions.set(ev.position.position_id, ev.position);
}

// The service's copy of one account, built only from engine snapshots and events.
export class Account {
  id: string;
  head = 0;
  status: StreamStatus = 'resyncing';
  #reason: string | undefined;
  positions = new Map<string, Position>();
  metrics = { dropped: 0, gaps: 0, listenerErrors: 0, decisions: { reset: 0, snapshot: 0, replay: 0, live: 0 } };
  #tc: TradeCore;
  #heartbeatTimeoutMs: number;
  #buffer: EngineEvent[] = [];
  #listeners = new Set<(ev: EngineEvent) => void>();
  #subscribers = new Set<(m: StreamMessage) => void>();
  #conn: AbortController | null = null;
  #started = false;
  #stopped = false;

  constructor(id: string, tc: TradeCore, opts: { heartbeatTimeoutMs?: number } = {}) {
    this.id = id;
    this.#tc = tc;
    this.#heartbeatTimeoutMs = opts.heartbeatTimeoutMs ?? HEARTBEAT_TIMEOUT_MS;
  }

  async start(): Promise<void> {
    // A second start would run a second pump.
    if (this.#started) throw new Error('account already started');
    this.#started = true;
    const snap = await this.#tc.snapshot(this.id);
    this.positions = new Map(snap.positions.map((p) => [p.position_id, p]));
    this.head = snap.as_of_seq;
    void this.#pump();
  }

  stop(): void {
    this.#stopped = true;
    this.#conn?.abort();
  }

  // Ends the current connection; the pump's loop opens the next one.
  reconnect(): void {
    this.#conn?.abort();
  }

  get oldest(): number {
    return this.#buffer[0]?.seq ?? this.head + 1;
  }

  covers(seq: number): boolean {
    return seq + 1 >= this.oldest;
  }

  eventsFor(positionId: string, afterSeq: number): EngineEvent[] {
    return this.#buffer.filter((ev) => ev.seq > afterSeq && positionIdOf(ev) === positionId);
  }

  onEvent(fn: (ev: EngineEvent) => void): () => void {
    this.#listeners.add(fn);
    return () => this.#listeners.delete(fn);
  }

  get subscriberCount(): number {
    return this.#subscribers.size;
  }

  // Synchronous on purpose (no await): no engine event can be applied between the decision, the messages
  // sent here and joining the live subscribers, so none is missed or sent twice.
  subscribe(
    clientSeq: number | null, clientEpoch: string | null, send: (m: StreamMessage) => void,
  ): { decision: Decision; unsubscribe(): void } {
    const decision = decide({ clientSeq, clientEpoch, epoch: EPOCH, head: this.head, oldest: this.oldest, upstream: this.status });
    this.metrics.decisions[decision.action]++;
    if (decision.action === 'reset' || decision.action === 'snapshot') {
      send({ type: 'snapshot', epoch: EPOCH, as_of_seq: this.head, reset: decision.action === 'reset', positions: [...this.positions.values()] });
    }
    if (decision.action === 'replay') {
      // A replay decision always has a client seq.
      for (const ev of this.#buffer) if (ev.seq > (clientSeq as number)) send({ type: 'event', epoch: EPOCH, event: ev });
    }
    send(this.#statusMessage(decision.status));
    // Added last, so a send that throws above leaves nothing behind. A wrapper, so one function can subscribe twice.
    const sub = (m: StreamMessage) => send(m);
    this.#subscribers.add(sub);
    return { decision, unsubscribe: () => void this.#subscribers.delete(sub) };
  }

  // The only loop reading the engine stream. reconnect() and stop() abort a connection; neither starts a loop.
  async #pump(): Promise<void> {
    let wait = BACKOFF_MIN_MS;
    while (!this.#stopped) {
      const conn = new AbortController();
      this.#conn = conn;
      // An engine that sends nothing, not even a heartbeat, is treated as gone: the abort makes the loop reopen.
      let silence: NodeJS.Timeout | undefined;
      const heard = () => {
        clearTimeout(silence);
        silence = setTimeout(() => conn.abort(), this.#heartbeatTimeoutMs);
      };
      const opened = () => {
        wait = BACKOFF_MIN_MS;
        heard();
        this.#setStatus('live');
      };
      // The stream is not read while a gap is filled and may have ended meanwhile, so after a fill the account
      // stays resyncing until the stream is heard from again. This is called only from the open stream's reads.
      const active = () => {
        heard();
        if (this.status === 'resyncing') this.#setStatus('live');
      };
      heard(); // from the attempt on, so a connect that hangs counts too
      try {
        for await (const ev of this.#tc.openStream(this.id, this.head, conn.signal, opened, active)) {
          // Events already parsed when the abort came must not be applied.
          if (conn.signal.aborted) break;
          await this.#receive(ev, conn.signal);
        }
      } catch {
        // A refused or broken stream, or a gap the engine could not fill: reopened below after the wait.
      }
      clearTimeout(silence);
      if (this.#stopped) break;
      // Rule 7: never live while the stream is not open, whatever ended it.
      this.#setStatus('stale', 'upstream_unavailable');
      // An aborted connection skips the wait: reconnect() and a silent engine reopen at once.
      await sleep(wait, undefined, { signal: conn.signal }).catch(() => {});
      if (!conn.signal.aborted) wait = Math.min(wait * 2, BACKOFF_MAX_MS);
    }
  }

  // Awaited by the pump, so no other event is handled while a gap is being filled.
  async #receive(ev: EngineEvent, signal: AbortSignal): Promise<void> {
    if (ev.seq <= this.head) {
      this.metrics.dropped++; // rule 6: duplicate or out of order
      return;
    }
    if (ev.seq > this.head + 1) await this.#fill(ev.seq, signal);
    if (ev.seq === this.head + 1) this.#apply(ev); // otherwise the fill brought it already
  }

  // Rule 5: replay what the stream skipped before `seq`; if the engine cannot, start over from a new snapshot.
  // Throws when neither works or the connection was aborted (which also cancels its reads), and the pump then
  // reopens the stream after head.
  async #fill(seq: number, signal: AbortSignal): Promise<void> {
    this.metrics.gaps++;
    this.#setStatus('resyncing', 'upstream_gap');
    try {
      // A replay answers a page at a time, so ask again until the gap is closed.
      while (this.head < seq - 1) {
        const events = await this.#tc.replay(this.id, this.head, signal);
        signal.throwIfAborted();
        const before = this.head;
        for (const ev of events) if (ev.seq === this.head + 1) this.#apply(ev);
        if (this.head === before) throw new Error('replay did not close the gap');
      }
    } catch (err) {
      if (signal.aborted) throw err;
      const snap = await this.#tc.snapshot(this.id, signal);
      signal.throwIfAborted();
      if (snap.as_of_seq < seq - 1) throw new Error('snapshot is older than the stream');
      this.positions = new Map(snap.positions.map((p) => [p.position_id, p]));
      this.head = snap.as_of_seq;
      this.#buffer = []; // no longer an unbroken history, so no client can be replayed from it
      // No client can get from its copy to this one by events, so each gets the whole copy.
      this.#notify(this.#subscribers, {
        type: 'snapshot', epoch: EPOCH, as_of_seq: this.head, reset: true, positions: [...this.positions.values()],
      });
    }
  }

  #apply(ev: EngineEvent): void {
    applyEvent(this.positions, ev);
    this.head = ev.seq;
    this.#buffer.push(ev);
    if (this.#buffer.length > BUFFER_MAX) this.#buffer.shift();
    this.#notify(this.#listeners, ev);
    this.#notify(this.#subscribers, { type: 'event', epoch: EPOCH, event: ev });
  }

  // A failing listener or subscriber must neither starve the others nor reach the stream loop.
  #notify<T>(fns: Set<(x: T) => void>, x: T): void {
    for (const fn of fns) {
      try {
        fn(x);
      } catch {
        this.metrics.listenerErrors++;
      }
    }
  }

  // Every change goes to the subscribers; the same status twice is sent once.
  #setStatus(status: StreamStatus, reason?: string): void {
    if (status === this.status) return;
    this.status = status;
    this.#reason = reason;
    this.#notify(this.#subscribers, this.#statusMessage(status));
  }

  #statusMessage(status: StreamStatus): StreamMessage {
    return this.#reason === undefined ? { type: 'status', status } : { type: 'status', status, reason: this.#reason };
  }
}

export class Accounts {
  #tc: TradeCore;
  #opts: { heartbeatTimeoutMs?: number };
  #started = new Map<string, Promise<Account>>();

  constructor(tc: TradeCore, opts: { heartbeatTimeoutMs?: number } = {}) {
    this.#tc = tc;
    this.#opts = opts;
  }

  // Concurrent callers share one start; a failed start is forgotten so the next call tries again.
  get(id: string): Promise<Account> {
    let started = this.#started.get(id);
    if (!started) {
      const acc = new Account(id, this.#tc, this.#opts);
      started = acc.start().then(() => acc);
      started.catch(() => this.#started.delete(id));
      this.#started.set(id, started);
    }
    return started;
  }

  async stopAll(): Promise<void> {
    for (const started of this.#started.values()) (await started.catch(() => null))?.stop();
  }
}
