import { setTimeout as sleep } from 'node:timers/promises';
import { BACKOFF_MAX_MS, BACKOFF_MIN_MS } from './account.ts';
import type { Account, Accounts } from './account.ts';
import { FINAL } from './store.ts';
import type { CloseRecord, Store } from './store.ts';
import { UpstreamError } from './tradecore.ts';
import type { TradeCore } from './tradecore.ts';
import { judge } from './judge.ts';
import type { EngineEvent, Position } from './types.ts';

export class KeyReuse extends Error {}
export class UpstreamUnavailable extends Error {}

export interface CloseRequest { key: string; accountId: string; positionId: string; units: 'ALL' | number; expectedVersion: number }

export type CloseResult =
  | { status: 'closed'; close_seq: number; resolved_by: string }
  | { status: 'pending'; retry_after_ms: 1000 }
  | { status: 'rejected'; error: string; as_of_seq: number; current: Position | null; current_version?: number }
  | { status: 'not_executed'; error: string }
  | { status: 'unconfirmed'; error: 'UNCONFIRMED'; as_of_seq: number; current: Position | null };

type Outcome = Pick<CloseRecord, 'status'> & Partial<Pick<CloseRecord, 'engine_status' | 'engine_body' | 'error' | 'close_seq' | 'resolved_by'>>;
type Options = { pendingWaitMs: number; deadlineMs: number; log?: (line: object) => void };

const is2xx = (status: number) => status >= 200 && status < 300;

export class Closes {
  #store: Store;
  #tc: TradeCore;
  #accounts: Accounts;
  metrics = { unconfirmed: 0 };
  #opts: Options;
  #waiters = new Map<string, Set<() => void>>(); // requests waiting for a key's final result
  #cleanups = new Map<string, Array<() => void>>(); // listeners and timers of a key's resolver
  #stopped = new AbortController();

  constructor(store: Store, tc: TradeCore, accounts: Accounts, opts: Options) {
    this.#store = store;
    this.#tc = tc;
    this.#accounts = accounts;
    this.#opts = opts;
  }

  async close(req: CloseRequest): Promise<CloseResult> {
    let account: Account;
    try {
      account = await this.#accounts.get(req.accountId);
    } catch (err) {
      // Nothing stored and nothing sent, so the same key may be retried.
      throw err instanceof UpstreamError ? new UpstreamUnavailable(err.message) : err;
    }
    const units = String(req.units);
    // The judge needs the size at the version the trader saw; our copy only knows it if it is at that version.
    const held = account.positions.get(req.positionId);
    // Rule A: the insert is the gate. Of any number of requests with one key, exactly one wins and sends.
    const won = this.#store.insert({
      key: req.key, account_id: req.accountId, position_id: req.positionId, units, expected_version: req.expectedVersion,
      units_at_send: held?.version === req.expectedVersion ? held.units : null, head_at_send: account.head,
    });
    if (!won) {
      // Rule B: a repeat gets the first request's outcome; a different request under the same key is refused.
      const row = this.#row(req.key);
      if (row.account_id !== req.accountId || row.position_id !== req.positionId || row.units !== units || row.expected_version !== req.expectedVersion) {
        throw new KeyReuse('idempotency key was used for a different close');
      }
      return this.#answer(req.key, account);
    }
    // The only engine close in the service, reached only by the request whose insert won.
    const reply = await this.#tc.close(req.positionId, { account_id: req.accountId, units: req.units, expected_version: req.expectedVersion });
    const audit = reply.kind === 'response' ? { engine_status: reply.status, engine_body: JSON.stringify(reply.body) } : {};
    // A 2xx without a close_seq does not prove what ran, so it is treated like a timeout.
    if (reply.kind === 'response' && (!is2xx(reply.status) || Number.isInteger(reply.body.close_seq))) {
      this.#settle(req.key, { ...fromResponse(reply.status, reply.body), ...audit, resolved_by: 'response' });
    } else if (this.#settle(req.key, { status: 'unknown', ...audit })) {
      // Rule D: it may or may not have run. Never send again; find out from the engine's events.
      this.#resolve(this.#row(req.key), account);
    }
    return this.#answer(req.key, account);
  }

  // On boot. A row without a final status may have been sent, so it is treated as sent. Returns at once.
  recover(): void {
    for (const row of this.#store.unresolved()) {
      this.#settle(row.key, { status: 'unknown' });
      this.#resolve(row, null);
    }
  }

  // Clears every timer, listener and waiter, so nothing keeps the process alive.
  stop(): void {
    this.#stopped.abort();
    for (const fns of this.#cleanups.values()) for (const fn of fns) fn();
    this.#cleanups.clear();
    for (const waiters of this.#waiters.values()) for (const done of [...waiters]) done();
    this.#waiters.clear();
  }

  #row(key: string): CloseRecord {
    return this.#store.get(key) as CloseRecord;
  }

  // Nothing more for the resolver to do: the row is final, or the service is stopping.
  #done(key: string): boolean {
    return this.#stopped.signal.aborted || FINAL.has(this.#row(key).status);
  }

  #track(key: string, fn: () => void): void {
    this.#cleanups.set(key, [...(this.#cleanups.get(key) ?? []), fn]);
  }

  // The only writer of outcomes. The store never changes a final row, so a late event, deadline or answer is a
  // no-op. It does not check for stop: an engine answer that arrives during shutdown is still written.
  #settle(key: string, outcome: Outcome): boolean {
    const final = FINAL.has(outcome.status);
    if (!this.#store.update(key, final ? { ...outcome, resolved_at: new Date().toISOString() } : outcome)) return false;
    if (!final) return true;
    for (const fn of this.#cleanups.get(key) ?? []) fn();
    this.#cleanups.delete(key);
    for (const done of [...(this.#waiters.get(key) ?? [])]) done();
    this.#waiters.delete(key);
    if (outcome.status === 'unconfirmed') {
      // D1: a human must check this close.
      const row = this.#row(key);
      this.#opts.log?.({ level: 'error', event: 'close_unconfirmed', key, account_id: row.account_id, position_id: row.position_id });
      this.metrics.unconfirmed++;
    }
    return true;
  }

  // Resolver for an unknown row. The deadline counts from created_at, whether or not the account loads.
  #resolve(row: CloseRecord, account: Account | null): void {
    if (this.#stopped.signal.aborted) return; // the row stays unknown and the next boot resolves it
    const timer = setTimeout(() => this.#background(row.key, this.#deadline(row)), Math.max(0, Date.parse(row.created_at) + this.#opts.deadlineMs - Date.now()));
    this.#track(row.key, () => clearTimeout(timer));
    this.#background(row.key, account ? this.#watch(row, account) : this.#load(row));
  }

  // A resolver failure (the store, say) must not become an unhandled rejection; it goes to the log.
  #background(key: string, work: Promise<void>): void {
    work.catch((err) => this.#failed(key, err));
  }

  #failed(key: string, err: unknown): void {
    this.#opts.log?.({ level: 'error', event: 'close_resolver_failed', key, error: String(err) });
  }

  // One account load. An unreachable engine gives null; any other error is a bug and propagates.
  #account(id: string): Promise<Account | null> {
    return this.#accounts.get(id).catch((err) => {
      if (err instanceof UpstreamError) return null;
      throw err;
    });
  }

  // At boot the engine may be down: retry the account load (0.1 s doubling to 5 s) until the row is final.
  async #load(row: CloseRecord): Promise<void> {
    for (let wait = BACKOFF_MIN_MS; !this.#done(row.key); wait = Math.min(wait * 2, BACKOFF_MAX_MS)) {
      const account = await this.#account(row.account_id);
      if (account) return this.#watch(row, account);
      await sleep(wait, undefined, { signal: this.#stopped.signal }).catch(() => {});
    }
  }

  // Resolver step 4. Look back once more first, so a row the events can prove is never left to the snapshot
  // (on boot a row past its deadline gets here at once). Then one snapshot: still at the version the trader
  // saw proves the close did not run.
  async #deadline(row: CloseRecord): Promise<void> {
    try {
      const account = await this.#account(row.account_id);
      if (account) await this.#watch(row, account);
    } catch (err) {
      this.#failed(row.key, err); // the timer fires once, so the deadline must end the row anyway
    }
    if (this.#done(row.key)) return;
    const snap = await this.#tc.snapshot(row.account_id).catch(() => null);
    if (this.#stopped.signal.aborted) return; // stopped while the snapshot was read
    const pos = snap?.positions.find((p) => p.position_id === row.position_id);
    if (pos?.version === row.expected_version) {
      this.#settle(row.key, { status: 'not_executed', error: 'UNCONFIRMED_AFTER_DEADLINE', resolved_by: 'deadline' });
    } else {
      this.#settle(row.key, { status: 'unconfirmed', resolved_by: 'deadline' });
    }
  }

  // Resolver steps 1-3: listen before looking back, so no event falls between the two.
  async #watch(row: CloseRecord, account: Account): Promise<void> {
    if (this.#done(row.key)) return;
    this.#track(row.key, account.onEvent((ev) => this.#judge(row, ev)));
    const past = account.covers(row.head_at_send)
      ? account.eventsFor(row.position_id, row.head_at_send)
      : await this.#tc.replay(row.account_id, row.head_at_send).catch(() => []); // failed or gone: no events known
    for (const ev of past) this.#judge(row, ev);
  }

  // 'undecided' settles nothing: the row waits for a deciding event or the deadline.
  #judge(row: CloseRecord, ev: EngineEvent): void {
    if (this.#stopped.signal.aborted) return; // a look-back that ends after stop() decides nothing
    const verdict = judge(ev, row);
    if (verdict === 'ours') this.#settle(row.key, { status: 'closed', close_seq: ev.seq, resolved_by: 'event_log' });
    // Someone else changed the position first, so the engine refused ours.
    if (verdict === 'not_ours') this.#settle(row.key, { status: 'rejected', error: ev.type === 'POSITION_CLOSED' ? 'POSITION_NOT_FOUND' : 'VERSION_MISMATCH', resolved_by: 'event_log' });
  }

  // Close path step 7: the final result if it comes within pendingWaitMs, else pending.
  async #answer(key: string, account: Account): Promise<CloseResult> {
    if (!this.#done(key)) {
      await new Promise<void>((resolve) => {
        const waiters = this.#waiters.get(key) ?? new Set();
        this.#waiters.set(key, waiters);
        const done = () => {
          clearTimeout(timer);
          waiters.delete(done);
          resolve();
        };
        const timer = setTimeout(done, this.#opts.pendingWaitMs);
        waiters.add(done);
      });
    }
    return this.#result(this.#row(key), account);
  }

  #result(row: CloseRecord, account: Account): CloseResult {
    const as_of_seq = account.head;
    const current = account.positions.get(row.position_id) ?? null;
    switch (row.status) {
      case 'closed': return { status: 'closed', close_seq: row.close_seq!, resolved_by: row.resolved_by! };
      case 'rejected': return { status: 'rejected', error: row.error!, as_of_seq, ...rejection(row, current) };
      case 'not_executed': return { status: 'not_executed', error: row.error! };
      case 'unconfirmed': return { status: 'unconfirmed', error: 'UNCONFIRMED', as_of_seq, current };
      default: return { status: 'pending', retry_after_ms: 1000 };
    }
  }
}

// Rule C: what a rejection shows of the position, so the app can update without another request. Never our copy of
// a position the engine did not find. Otherwise our copy only if it is newer than the version the trader sent: an
// older or equal copy may be stale and contradict the engine. And the engine's current_version when it gave one.
function rejection(row: CloseRecord, copy: Position | null): { current: Position | null; current_version?: number } {
  const current = row.error !== 'POSITION_NOT_FOUND' && copy && copy.version > row.expected_version ? copy : null;
  const engine = row.engine_body ? JSON.parse(row.engine_body) : {};
  return Number.isInteger(engine.current_version) ? { current, current_version: engine.current_version } : { current };
}

// What the engine's answer proves (design, close path step 5). A 404, 409 or 422 is a rejection with the reason it
// names (a 422: MARKET_CLOSED, INVALID_UNITS); one without its error fails its schema and proves nothing.
function fromResponse(status: number, body: Record<string, unknown>): Outcome {
  const error = typeof body.error === 'string' ? body.error : null;
  if (is2xx(status)) return { status: 'closed', close_seq: body.close_seq as number };
  if ((status === 404 || status === 409 || status === 422) && error) return { status: 'rejected', error };
  return { status: 'not_executed', error: error ?? `ENGINE_${status}` };
}
