# Positions Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Positions Service that resyncs a reconnecting app with the cheapest correct action and closes a position at most once, with the spec, README, walkthrough and AI log the brief asks for.

**Architecture:** One `Account` object per account holds the positions, the head seq and the last 1,000 events, fed by one engine stream. A pure decision table chooses what a reconnecting client gets. The close path writes a row per idempotency key before the single engine call and resolves timeouts from the engine's events.

**Tech Stack:** Node.js 24 (runs `.ts` directly), TypeScript strict, Fastify 5, Zod 4, better-sqlite3, `node:test`.

**Spec:** `docs/superpowers/specs/2026-11-29-positions-resync-design.md` (read it fully before any task). Brief: the case study brief (not in this repository; never copy it into the repo).

## Global Constraints

- Node >= 24. Erasable TypeScript only: no enums, no parameter properties, no namespaces. Imports use the `.ts` extension.
- Runtime dependencies are exactly `fastify`, `zod`, `better-sqlite3`. Dev: `typescript`, `@types/node`, `@types/better-sqlite3`. Anything else needs the author's agreement.
- The engine's close is called from exactly one place and is never retried. Only reads are retried.
- Every test is written first and seen failing. Every assertion must be able to fail.
- Each test boots its own mock and service on port 0 with a temp database; no fixed ports in tests.
- While working run only the affected test file (`node --test test/<file>`). Full suite once, in Task 12.
- Commit after every task with the author's GitHub noreply identity. Never push, publish or change visibility.
- An earlier study version (not in this repository) may be read for ideas. Do not copy files from it.
- Defaults: `PORT` 3000, `TRADECORE_URL` `http://localhost:4010`, `DB_PATH` `positions.db`, `CLOSE_TIMEOUT_MS` 1500, `PENDING_WAIT_MS` 3000, `CLOSE_DEADLINE_MS` 30000. Buffer 1,000 events. Heartbeat 5 s. Backoff 0.1 s doubling to 5 s.

## Review Focus

1. A client that disconnects while its snapshot or replay is being written: the service must not crash or keep the subscriber (test in Task 9).
2. `last_seq` that is not a number (`?last_seq=abc`): 400, not a NaN comparison (Task 9).
3. An engine event for a position we do not hold (`POSITION_MODIFIED` after a missed open cannot happen with a gapless seq, but `POSITION_CLOSED` for an unknown id can after a reset): apply must not throw (Task 6).
4. Two different keys closing the same position at once: two engine calls are correct, the second is rejected by the engine's version check and returned as 409 with the current state (Task 8).
5. The service stopping while a close is waiting: `stop()` must clear timers and listeners so the process exits (Task 7).

---

### Task 1: Repository, tooling and the product spec

**Files:** Create `package.json`, `tsconfig.json`, `.gitignore`, `.github/workflows/ci.yml`, `CLAUDE.md`, `SPEC.md`.

- [ ] **Step 1:** `git init -b main` in a new `positions-service` folder. `package.json`: `"type": "module"`, `engines.node >= 24`, scripts `start: node src/main.ts`, `mock: node mock/main.ts`, `test: node --test "test/*.test.ts"`, `typecheck: tsc --noEmit`. Install the dependencies named in Global Constraints.
- [ ] **Step 2:** `tsconfig.json`: `strict`, `noEmit`, `target esnext`, `module nodenext`, `allowImportingTsExtensions`, `erasableSyntaxOnly`, `verbatimModuleSyntax`, `skipLibCheck`, `types: ["node"]`, include `src mock test`. `.gitignore`: `node_modules/`, `*.db`, `*.db-*`, `.DS_Store`. CI: Node 24, `npm ci`, `npm run typecheck`, `npm test`.
- [ ] **Step 3:** `CLAUDE.md`: start from an earlier draft (not in this repository); replace the "no runtime dependency" rule with the three allowed dependencies; replace the decision table with the six rows of the design; add `unconfirmed` to the never-break rules ("after the deadline say `unconfirmed`, never guess").
- [ ] **Step 4:** `SPEC.md`, max 2 pages, written from the design, in the brief's section 7 order: problem and metrics; design; decision logic (both tables, and "what I changed in the brief's rules and why"); stream states for a designer; the three "yours to decide" answers (D1, D2, unknown position); at-most-once across retries, restarts and timeouts, and how it would protect opening a position; audit; buffer sizing and replicas; logs, metrics, alert, feature flag and rollout, rollback triggers; two-week metric and the one not to trust; 2 SLIs with SLOs; what to push back on; at least 3 open questions. Mark everything not built as **[gap]**; at this point that is everything, so write it in the present tense and fix it in Task 12.
- [ ] **Step 5:** Verify: `npm run typecheck` exits 0 (no files yet is fine with `include`; if tsc errors on empty input, add `src/types.ts` from Task 2 first). Commit `chore: scaffold, agent rules and product spec`.

### Task 2: Types and schemas

**Files:** Create `src/types.ts`. Test: `test/types.test.ts`.

**Interfaces — Produces:**

```ts
export const PositionSchema: z.ZodType<Position>;   // position_id, instrument, side 'BUY'|'SELL', units int, open_price, stop_loss|null, take_profit|null, version int, opened_at
export const EngineEventSchema: z.ZodType<EngineEvent>;
export type EngineEvent =
  | { seq: number; account_id: string; reason: string; occurred_at: string; type: 'POSITION_OPENED' | 'POSITION_MODIFIED'; position: Position }
  | { seq: number; account_id: string; reason: string; occurred_at: string; type: 'POSITION_CLOSED'; position_id: string; version: number; closed_units: number; close_price: string };
export const SnapshotSchema;      // { account_id, as_of_seq, positions: Position[] }
export const ReplaySchema;        // { head_seq, events: EngineEvent[] }
export const CloseBodySchema;     // { units: 'ALL' | positive int, expected_version: int }  (strict object)
export type StreamStatus = 'live' | 'resyncing' | 'stale';
export type StreamMessage = /* the union in the design, verbatim */;
export const positionIdOf = (ev: EngineEvent): string;
export const versionOf = (ev: EngineEvent): number;
```

- [ ] **Step 1: failing tests.** `CloseBodySchema` accepts `{units:'ALL',expected_version:3}` and `{units:5000,expected_version:3}`; rejects `units: 0`, `units: 1.5`, `units: 'all'`, a missing `expected_version`, and an extra key. `EngineEventSchema` parses the two example events of Appendix A (the replay example's shortened `position` must fail: the schema requires the full position). `versionOf`/`positionIdOf` return the right field for both event shapes.
- [ ] **Step 2:** Run `node --test test/types.test.ts`, expect failure (module missing). Implement. Run, expect pass. `npm run typecheck`. Commit `feat: types and schemas`.

### Task 3: Mock TradeCore

**Files:** Create `mock/tradecore.ts`, `mock/main.ts`. Test: `test/mock.test.ts`.

**Interfaces — Produces:**

```ts
export async function startMock(opts?: { port?: number; stallMs?: number }): Promise<{
  url: string;
  stats: { snapshotCalls: number; replayCalls: number; closeCalls: number };
  inject(accountId: string, body: { type: 'OPEN_RANDOM' | 'ORDER_TRIGGERED' | 'STOP_LOSS_HIT' | 'TAKE_PROFIT_HIT' | 'PARTIAL_CLOSE' | 'MODIFY_SL'; position_id?: string; units?: number }): EngineEvent;
  stop(): Promise<void>;
}>;
```

Routes and bodies follow Appendix A exactly, plus `GET /mock/stats`. Every account starts at seq 1840 with `pos_77` (EUR_USD BUY 10000, version 3) and `pos_12` (USD_JPY SELL 5000, version 5). The log keeps 1,000 events. Scenario comes from the `X-Mock-Scenario` request header: `stream_drop` (close the stream after 3 events **after flushing them**), `seq_gap` (skip the 2nd event once), `duplicate` (after the 3rd event resend the last 2), `replay_gone` (410), `slow_snapshot` (3 s), `close_timeout` (execute, then stall `stallMs`, default 10000), `close_error` (500, not executed), `rate_limited` (429 + `Retry-After: 2` on every route), and one addition `market_closed` (close answers 422 `MARKET_CLOSED`, not executed). SSE: write the headers immediately with `flushHeaders()`, `id: <seq>` and `data: <json>`, `: heartbeat` every 5 s.

- [ ] **Step 1: failing tests** (plain `fetch` against the mock): snapshot returns `as_of_seq` 1840 and 2 positions; `inject MODIFY_SL pos_77` returns seq 1841 and version 4, and replay `after_seq=1840` returns it; replay with `replay_gone` is 410 with `REPLAY_WINDOW_EXCEEDED`; a full close of `pos_12` at version 5 is 200 and a second identical close is 404; a partial close of 2000 on `pos_77` twice with the right versions executes twice (units 10000 → 6000); wrong version is 409 with `current_version`; `close_error` leaves units unchanged; the stream with `after_seq=1840` delivers an injected event with `id: 1841`.
- [ ] **Step 2:** Fail, implement, pass, typecheck. Commit `feat: mock engine following appendix A and B`.

### Task 4: Engine client

**Files:** Create `src/tradecore.ts`. Test: `test/tradecore.test.ts`.

**Interfaces — Produces:**

```ts
export class ReplayGone extends Error {}
export class UpstreamError extends Error { status: number | null }
export type CloseReply = { kind: 'response'; status: number; body: Record<string, unknown> } | { kind: 'timeout' };
export class TradeCore {
  constructor(base: string, opts?: { closeTimeoutMs?: number; headers?: () => Record<string, string> });
  snapshot(accountId: string): Promise<{ as_of_seq: number; positions: Position[] }>;      // 5 s timeout; non-200 or bad shape -> UpstreamError
  replay(accountId: string, afterSeq: number): Promise<EngineEvent[]>;                      // 410 -> ReplayGone
  openStream(accountId: string, afterSeq: number, signal: AbortSignal): AsyncGenerator<EngineEvent>;  // throws UpstreamError if not 200
  close(positionId: string, body: { account_id: string; units: 'ALL' | number; expected_version: number }): Promise<CloseReply>;
}
```

`close` never throws: a timeout, an abort or a network error is `{ kind: 'timeout' }`. Nothing in this file retries.

- [ ] **Step 1: failing tests** using the mock and `headers: () => ({'x-mock-scenario': s})`: `snapshot` parses; `rate_limited` snapshot rejects with `UpstreamError` status 429; `replay_gone` rejects with `ReplayGone`; `openStream` yields an injected event and ends cleanly on abort; `close` returns `{kind:'response',status:200}` then `status:404`; with `close_timeout` and `closeTimeoutMs: 100` returns `{kind:'timeout'}` in under 1 s and `stats.closeCalls === 1`; against a dead port returns `{kind:'timeout'}`.
- [ ] **Step 2:** Fail, implement, pass, typecheck. Commit `feat: engine client, reads and the single close call`.

### Task 5: Store

**Files:** Create `src/store.ts`. Test: `test/store.test.ts`.

**Interfaces — Produces:**

```ts
export type CloseStatus = 'in_flight' | 'unknown' | 'closed' | 'rejected' | 'not_executed' | 'unconfirmed';
export const FINAL: ReadonlySet<CloseStatus>;   // closed, rejected, not_executed, unconfirmed
export interface CloseRecord { key; account_id; position_id; units: string; expected_version: number; units_at_send: number | null; head_at_send: number;
  status: CloseStatus; engine_status: number | null; engine_body: string | null; error: string | null; close_seq: number | null;
  resolved_by: 'response' | 'event_log' | 'deadline' | null; created_at: string; resolved_at: string | null }
export class Store {
  constructor(file: string);
  insert(r: Pick<CloseRecord, 'key'|'account_id'|'position_id'|'units'|'expected_version'|'units_at_send'|'head_at_send'>): boolean; // false if the key exists
  get(key: string): CloseRecord | undefined;
  update(key: string, fields: Partial<Pick<CloseRecord, 'status'|'engine_status'|'engine_body'|'error'|'close_seq'|'resolved_by'|'resolved_at'>>): void;
  unresolved(): CloseRecord[];
  close(): void;
}
```

`update` builds its SQL from a fixed allow-list of column names, never from caller keys.

- [ ] **Step 1: failing tests:** first `insert` returns true and the row is `in_flight` with `created_at` set; second `insert` with the same key returns false and does not change the row; `update` to `closed` then `get`; `unresolved()` returns only `in_flight` and `unknown` rows; a second `Store` on the same file sees the row (restart).
- [ ] **Step 2:** Fail, implement, pass, typecheck. Commit `feat: close records in SQLite`.

### Task 6: Account core (snapshot, apply, rule 6, what the close path needs)

**Files:** Create `src/account.ts`. Test: `test/account.test.ts`, `test/helpers.ts`.

**Interfaces — Produces:**

```ts
export const EPOCH: string;   // randomUUID(), one per process
export class Account {
  id: string; head: number; status: StreamStatus; positions: Map<string, Position>;
  metrics: { dropped: number; gaps: number; decisions: Record<'reset'|'snapshot'|'replay'|'live', number> };
  constructor(id: string, tc: TradeCore);
  start(): Promise<void>;        // snapshot, then starts the pump (does not wait for the stream)
  stop(): void;
  reconnect(): void;             // abort the current engine stream; the pump reconnects
  get oldest(): number;          // buffer[0].seq, or head + 1 when empty
  covers(seq: number): boolean;  // seq + 1 >= oldest
  eventsFor(positionId: string, afterSeq: number): EngineEvent[];
  onEvent(fn: (ev: EngineEvent) => void): () => void;
}
export class Accounts {
  constructor(tc: TradeCore);
  get(id: string): Promise<Account>;   // one start per account; a failed start is not cached
  stopAll(): Promise<void>;
}
// test/helpers.ts
export const until: (cond: () => boolean, ms?: number) => Promise<void>;   // polls, rejects after ms (default 3000)
```

In this task the pump does: open the stream after `head`; `seq <= head` → `metrics.dropped++`; `seq === head + 1` → apply, buffer (cap 1,000), notify listeners. Gaps and stream failure come in Task 10: for now a gap is ignored and a stream error ends the pump silently. Status: `resyncing` until the stream is open, then `live`.

- [ ] **Step 1: failing tests:** after `accounts.get('acc_1001')`, `head === 1840` and 2 positions; inject `MODIFY_SL pos_77` → `until(head === 1841)`, version 4, `eventsFor('pos_77', 1840)` has 1 event, `covers(1840)` true, `oldest === 1841`; inject `STOP_LOSS_HIT pos_12` → position removed; with scenario `duplicate` and 3 injects, `head === 1843` and `metrics.dropped === 2`; `applyEvent(positions, ev)` (exported pure function: `(Map<string, Position>, EngineEvent) => void`) given a `POSITION_CLOSED` for an id that is not in the map does not throw and leaves the map unchanged; `onEvent` fires once per applied event and not after its unsubscribe; `rate_limited` makes `accounts.get` reject, and after clearing the scenario the next `get` succeeds; `stop()` lets the test process exit.
- [ ] **Step 2:** Fail, implement, pass, typecheck. Commit `feat: account copy with duplicate drop`.

### Task 7: Close path

**Files:** Create `src/closes.ts`. Test: `test/close.test.ts` (service-level, no HTTP yet).

**Interfaces — Consumes:** `Store`, `TradeCore`, `Accounts`, `Account`, `versionOf`, `positionIdOf`.
**Produces:**

```ts
export class KeyReuse extends Error {}
export class UpstreamUnavailable extends Error {}
export interface CloseRequest { key: string; accountId: string; positionId: string; units: 'ALL' | number; expectedVersion: number }
export type CloseResult =
  | { status: 'closed'; close_seq: number; resolved_by: string }
  | { status: 'pending'; retry_after_ms: 1000 }
  | { status: 'rejected'; error: string; as_of_seq: number; current: Position | null }
  | { status: 'not_executed'; error: string }
  | { status: 'unconfirmed'; error: 'UNCONFIRMED'; as_of_seq: number; current: Position | null };
export class Closes {
  constructor(store: Store, tc: TradeCore, accounts: Accounts, opts: { pendingWaitMs: number; deadlineMs: number; log?: (line: object) => void });
  close(req: CloseRequest): Promise<CloseResult>;   // throws KeyReuse, UpstreamUnavailable
  recover(): void;                                   // starts resolving unresolved rows; does not wait for the engine
  stop(): void;                                      // clears timers and listeners
  metrics: { unconfirmed: number };
}
```

Flow and judge exactly as in the design ("Close path" steps 1–7 and the resolver steps 1–4). Engine status mapping: 200 → `closed`; 404/409 → `rejected` with the body's `error`; 422 → `rejected` with `MARKET_CLOSED`; anything else → `not_executed` with the body's `error` or `ENGINE_<status>`. At `unconfirmed`: `log({ level: 'error', event: 'close_unconfirmed', key, account_id, position_id })` and `metrics.unconfirmed++`.

Write the tests in this order, each failing first, implementing only what it needs:

- [ ] **Step 1: happy path and rule A.** Partial close 1000 of `pos_77` at v3 → `closed`, `resolved_by: 'response'`; row has `engine_status 200`, `units_at_send 10000`, `head_at_send 1840`; `closeCalls === 1`.
- [ ] **Step 2: rule B after completion.** Same key and body again → same result, `closeCalls === 1`. Same key with `units: 2000` → rejects with `KeyReuse`.
- [ ] **Step 3: rule C and engine errors.** After `MODIFY_SL pos_77`, close at v3 → `rejected`, `VERSION_MISMATCH`, `current.version === 4`. `pos_999` → `rejected`, `POSITION_NOT_FOUND`, `current === null`. `close_error` → `not_executed`, `INTERNAL`. `market_closed` → `rejected`, `MARKET_CLOSED`. Engine unreachable before the account is loaded → `UpstreamUnavailable` and `store.get(key) === undefined`.
- [ ] **Step 4: integration test 2 (the brief's).** Scenario `close_timeout`, `closeTimeoutMs` 300. 20 concurrent `close` calls with one key, 5000 of `pos_77` at v3. Assert `closeCalls === 1`; all 20 results deep-equal `{status:'closed', close_seq: 1841, resolved_by:'event_log'}`; a later call with the same key gives the same; the row is `[3, '5000', 1840, 'closed', 1841]` for `[expected_version, units, head_at_send, status, close_seq]`. Also: same key with a different body **while the first is in flight** rejects with `KeyReuse`.
- [ ] **Step 5: pending then final.** Stop the account's stream (`reconnect` is not enough: use scenario `rate_limited` on the client after the snapshot so the stream cannot reopen), `close_timeout`, `pendingWaitMs` 50 → `pending`. Restore the scenario → `until` the row is `closed`; same key → `closed`.
- [ ] **Step 6: resolved against us.** Engine call stubbed to `{kind:'timeout'}` (subclass `TradeCore` in the test). Then inject `STOP_LOSS_HIT pos_77` → `rejected`, `POSITION_NOT_FOUND`. Separate case: partial 1000 of `pos_12` at v5, then inject `MODIFY_SL pos_12` → `rejected`, `VERSION_MISMATCH`, `current.version === 6`. Separate case (the units check): partial 1000 of `pos_77` at v3, then inject `PARTIAL_CLOSE pos_77 units 3000` → `rejected`, `VERSION_MISMATCH`, never `closed`.
- [ ] **Step 7: deadline.** `deadlineMs` 200, stubbed timeout, no events → after the deadline the row is `not_executed`, `UNCONFIRMED_AFTER_DEADLINE`, `resolved_by: 'deadline'`. Separate case: `close_timeout` with the stream blocked so no event arrives → the row is `unconfirmed`; the log function received one `close_unconfirmed` line; `metrics.unconfirmed === 1`; the same key again → `unconfirmed` and `closeCalls === 1`. Separate case: the first visible event is at `expected_version + 2` (inject two changes while the stream is blocked and make replay `replay_gone`) → `unconfirmed`, not `rejected`.
- [ ] **Step 8: restart.** Insert a row directly (`key-r1`, `pos_12`, `ALL`, v5, `head_at_send` 1840, `units_at_send` 5000), have the engine execute a matching close through the mock, then build a fresh `Store`/`Accounts`/`Closes` on the same file and call `recover()` → `until` the row is `closed`, `resolved_by: 'event_log'`, `closeCalls` unchanged by recovery. Separate case: `head_at_send` 1830 and `replay_gone`, position unchanged → `not_executed` at the deadline. Separate case: engine unreachable during `recover()` and the row older than the deadline → `unconfirmed`.
- [ ] **Step 9: stop.** After `closes.stop()` with a resolver still waiting, the test file exits without `--test-force-exit`. Two different keys closing `pos_12` `ALL` at v5 concurrently → `closeCalls === 2`, one `closed`, one `rejected` (`POSITION_NOT_FOUND` or `VERSION_MISMATCH`).
- [ ] **Step 10:** Typecheck. Commit `feat: at-most-once close with event-log resolution`.

### Task 8: HTTP server, close route

**Files:** Create `src/server.ts`, `src/main.ts`. Test: `test/http.test.ts`. Extend `test/helpers.ts`.

**Interfaces — Produces:**

```ts
export async function startService(opts: { port: number; tradecore: string; db: string; closeTimeoutMs?: number; pendingWaitMs?: number; deadlineMs?: number;
  headers?: () => Record<string, string>; log?: (line: object) => void }): Promise<{ url: string; tc: TradeCore; accounts: Accounts; store: Store; closes: Closes; stop(): Promise<void> }>;
// test/helpers.ts
export async function boot(opts?: Partial<...>): Promise<{ mock; svc; url; scenario: { value: string }; stop(): Promise<void> }>;   // scenario.value feeds the headers function
export const closeReq: (url, account, position, key: string | null, body: unknown) => Promise<{ http: number } & Record<string, unknown>>;
```

`main.ts` reads the six environment variables and calls `startService`. HTTP mapping exactly as the design's table. `KeyReuse` → 422, `UpstreamUnavailable` → 503, Zod failure or unparsable JSON → 400 `INVALID_BODY`, missing key → 400 `IDEMPOTENCY_KEY_REQUIRED`, anything unexpected → 500 and logged. Unknown route → 404 `NOT_FOUND`.

- [ ] **Step 1: failing tests:** 200 closed with `close_seq`; 202 pending carries `retry_after_ms: 1000`; 409 rejected carries `current` and `as_of_seq`; 422 `MARKET_CLOSED`; 502 `not_executed`; 409 `unconfirmed`; 422 `IDEMPOTENCY_KEY_REUSED`; 400 for a missing key, for `units: 0`, and for the body `not json` — and in all three `closeCalls === 0` and no row; 503 with `rate_limited` before the account exists, then 200 on retry with the same key; 404 on `/v1/nothing`.
- [ ] **Step 2:** Fail, implement, pass, typecheck. Commit `feat: close endpoint`.

### Task 9: Resync decision and the stream route

**Files:** Create `src/decide.ts`. Modify `src/account.ts`, `src/server.ts`. Test: `test/decide.test.ts`, `test/resync.test.ts`. Extend `test/helpers.ts`.

**Interfaces — Produces:**

```ts
// decide.ts (imports nothing)
export type Action = 'reset' | 'snapshot' | 'replay' | 'live';
export interface DecideInput { clientSeq: number | null; clientEpoch: string | null; epoch: string; head: number; oldest: number; upstream: 'live' | 'resyncing' | 'stale' }
export interface Decision { action: Action; rule: 1 | 2 | 3 | 4; status: 'live' | 'resyncing' | 'stale' }
export function decide(i: DecideInput): Decision;
// account.ts
subscribe(clientSeq: number | null, clientEpoch: string | null, send: (m: StreamMessage) => void): { decision: Decision; unsubscribe(): void };
// helpers.ts
export class SimClient { constructor(url: string, accountId: string); positions: Map<string, Position>; lastSeq: number | null; epoch: string | null;
  messages: StreamMessage[]; statuses: string[]; snapshots: number; connect(opts?: { resume?: boolean; lastEventId?: string }): Promise<void>; disconnect(): void }
```

The table is the six rows of the design, as data: `{ rule, action, when }[]`, searched with `find`. `SimClient` applies snapshots and events the way an app would and resumes with `?epoch=&last_seq=`.

- [ ] **Step 1: failing unit tests** (table-driven, base `{clientSeq:1842, clientEpoch:'e1', epoch:'e1', head:1842, oldest:1800, upstream:'live'}`): at head → live/1; 1840 → replay/2; 1799 → replay/2 (edge: needs 1800, we hold 1800); 1798 → snapshot/3; `null` seq and epoch → snapshot/3; 1900 → reset/4; epoch `'old'` → reset/4; seq 1842 with `clientEpoch: null` → reset/4; precedence: `'old'` + 1840 → reset; `'old'` + 5 → reset; empty buffer (`oldest: 1843`) + 1841 → snapshot. Status: for each of the four actions, `upstream: 'stale'` gives `status: 'stale'` and `upstream: 'resyncing'` gives `'resyncing'`.
- [ ] **Step 2:** Fail, implement `decide`, pass. Commit `feat: pure resync decision table`.
- [ ] **Step 3: failing integration tests.** First connect: one snapshot with `reset: false`, `as_of_seq 1840`, then status. **Integration test 1 (the brief's):** scenario `stream_drop`; connect; `account.reconnect()` so the engine stream is opened under the scenario; inject `MODIFY_SL pos_77` (1841); `until(app.lastSeq === 1841)`; `app.disconnect()`; inject `STOP_LOSS_HIT pos_12` (1842) and `PARTIAL_CLOSE pos_77 units 4000` (1843); `until(account.head === 1843)`; `app.connect({resume:true})`; `until(app.lastSeq === 1843)`. Assert `app.snapshots === 1` (only the first connect), the app has no `pos_12`, `pos_77.units === 6000`, the events received after the reconnect are exactly `[1842, 1843]`, and `mock.stats.snapshotCalls === 1`. Resume with the `Last-Event-ID: <epoch>:1840` header → replays 1841, no snapshot. Rule 4: stop the service, start a new one on the same mock, resume with the old epoch → a snapshot with `reset: true`. `?last_seq=abc` → HTTP 400. A client that aborts during the snapshot leaves `account` with 0 subscribers (expose `subscriberCount` getter). Heartbeat: with a 50 ms interval option, a `heartbeat` with `head_seq` arrives.
- [ ] **Step 4:** Implement `subscribe` (run `decide` with `upstream: this.status`, count the action in `metrics.decisions`, send the action's messages, then `{type:'status', status: decision.status}`, then live messages) and the route with `reply.hijack()`; `id: <EPOCH>:<seq>` on snapshot and event messages; `event: <type>`. `startService` gets `heartbeatMs?: number` (default 5000). Pass, typecheck. Commit `feat: resumable SSE stream`.

### Task 10: Rules 5 and 7 in the pump

**Files:** Modify `src/account.ts`. Test: add to `test/resync.test.ts`.

- [ ] **Step 1: failing tests.** Rule 5: scenario `seq_gap`, 3 injects → the app receives events `[1841, 1842, 1843]` in order, a status message with `status: 'resyncing'` **and** `reason: 'upstream_gap'`, `metrics.gaps === 1`, `replayCalls === 1`. Rule 5 fallback: `seq_gap` for the stream, then replay answering `replay_gone` → the app receives a snapshot with `reset: true` and ends with the engine's positions. Rule 7: break the engine stream (`reconnect()` under `rate_limited`) → the app receives `status: 'stale'` with `reason: 'upstream_unavailable'`; a client that connects now gets its snapshot followed by `status: 'stale'`, never `live`; clear the scenario → `status: 'live'`, and events injected during the outage all arrive, in order, with none lost.
- [ ] **Step 2:** Implement: gap → `setStatus('resyncing','upstream_gap')`, replay after `head`, apply in order; on replay failure a new snapshot broadcast as `reset: true`; then `live`. Stream error → `setStatus('stale','upstream_unavailable')`, wait (0.1 s doubling to 5 s, reset on a successful open), reopen after `head`. `setStatus` broadcasts only on change. One pump per account. Pass, typecheck. Commit `feat: upstream gap fill and stale status`.

### Task 11: README, walkthrough, AI log

**Files:** Create `README.md`, `WALKTHROUGH.md`, `AI_USAGE.md`, `docs/agent-instructions.md`.

- [ ] **Step 1:** `README.md`: requirements, the four npm commands, environment variables, the curl walk (stream, inject, resume, close twice, `/mock/stats`), a file map, a test map naming integration tests 1 and 2, known gaps. Start the mock and the service on free ports (`PORT=3111`) and run every curl line; paste nothing that was not run.
- [ ] **Step 2:** `WALKTHROUGH.md`, 10–15 sentences: the decision logic, the failure mode that matters most (a timed-out partial close and why the next-version rule plus `unconfirmed` is the answer), one thing to do differently with more time.
- [ ] **Step 3:** `AI_USAGE.md`, half a page, facts only: tools (Claude Code with the superpowers workflow: design conversation, written design, plan, test-first tasks, review per task); that a study version was built by an agent first to learn the domain and this repository was rebuilt from empty; the four decisions the author made (D1–D4) and the calls the agent made; wrong or risky agent output, taken from what really happened during this build plus the study version's findings (a test passing by a race, an assertion that could not fail, a spec claiming more than the code, the design reviewer's catch that "first event above the version decides" could reject a close that had run). Leave the section "What I would change in my workflow" with one draft sentence and a visible line `AUTHOR: confirm or rewrite` for the author; this line must be resolved by the author before publishing. `docs/agent-instructions.md` links the design, this plan and `CLAUDE.md` as the attachment. Do not state the time spent.
- [ ] **Step 4:** Commit `docs: readme, walkthrough, AI usage log`.

### Task 12: Close the loop

- [ ] **Step 1:** `npm run typecheck` and the full `npm test`, once. All pass; the run exits by itself.
- [ ] **Step 2:** Re-read `SPEC.md` against the code, line by line. Fix every statement the code does not back; keep **[gap]** only where true. Render to PDF (Markdown → HTML → headless Chrome, A4) and confirm at most 2 pages.
- [ ] **Step 3:** `grep -ri` the repo for the brief's file name: nothing. `git status` clean after commit `docs: spec matches the code`.
- [ ] **Step 4:** Report to the author: test counts, what was cut (if anything) and where it is marked, and the open `AUTHOR:` line. Do not push.
