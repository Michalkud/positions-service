# Design: Positions Service (resync after reconnect, at-most-once close)

Date: 2026-11-29. Source of requirements: the case study brief (not in this repository). This document is the build design. The 2-page product spec the brief asks for (`SPEC.md`) is a separate deliverable and is written first, from this document.

## Intent

A trading app shows a trader's open positions. It gets them as a stream from this service; this service gets them from the trading engine (TradeCore, here a mock). Today a reconnecting app only gets new events, so it misses what happened in the gap: closed positions stay on screen, new ones are missing, sizes are wrong. 3.1% of close and modify actions are rejected for stale state, 71% of those within 60 s of a reconnect.

The service must (1) bring a reconnecting app back to the truth with the cheapest correct action, and (2) close a position at most once, even when the engine's answer is lost. The engine has no idempotency key: a partial close sent twice executes twice. That is real money, so the close path is the most important code here.

This is a rebuild from an empty repository. An earlier study version exists (not in this repository); use it as a reference for what worked and for its known bugs, but do not copy files. Every piece is written test-first.

## Goals

- Rules 1–7 and A–D of the brief in code, each with a test.
- The brief's must-haves 1–6, including integration tests 1 and 2 exactly as described.
- `SPEC.md` (max 2 pages) that describes what the code does; anything not built is marked **[gap]**.
- README, walkthrough (10–15 sentences), AI usage log.
- A reviewer runs `npm install && npm test` and sees everything pass.

## Non-goals

- The could-haves: contract test, simulation harness, conflation.
- Metric and log export, the feature flag, several replicas: spec text only.
- UI, authentication, prices, opening positions (spec text only).

## Anti-goals

- A second engine close for one idempotency key, by any path (retry, restart, race).
- Telling the trader something that may be false: `live` while the engine stream is down, or "not executed" when we do not know.
- A spec that claims more than the code does.
- Code the author cannot explain line by line. Prefer fewer, plainer lines over cleverness.

## Constraints

- Node.js 24+, TypeScript strict. Node runs `.ts` directly (type stripping), so only erasable syntax: no enums, no parameter properties, no namespaces. `tsc --noEmit` is the type-check.
- Keep the design small.
- No real credentials or personal data. Never push, publish or change repository visibility without the author saying so.
- A local repository. Not pushed until the author asks.

## Approaches considered

1. **Plain Node, no runtime dependencies** (`node:http`, `node:sqlite`). Smallest install, same shape as the study version. Validation and routing by hand; the study version's "bad body answers 503" bug came from exactly that.
2. **Fastify + Zod + better-sqlite3.** Validation and routing from libraries; request and response shapes declared once as schemas. Three dependencies and one native module to justify. **Chosen by the author.**
3. **Go.** Allowed by the brief, good fit for the concurrency, but discards the author's preparation. Rejected.

## Decisions made by the author

| # | Question | Decision |
|---|---|---|
| D1 | A close timed out and after the deadline we still cannot tell whether it ran | Final status `unconfirmed`. The trader sees "could not confirm, check your positions". A human is alerted. The same key keeps returning `unconfirmed`; never a second close, never "not executed" unless proven |
| D2 | May a trader close while the stream is `resyncing` or `stale` | Yes, in every state. The service always forwards. `expected_version` is the safety net |
| D3 | Scope | Must-haves plus rules 4, 5 and 7 in code. No could-haves |
| D4 | Stack | Fastify, Zod, better-sqlite3 |

## My calls (the author can overrule any of these)

- **Test runner:** `node --test` with Node's native TypeScript. No Vitest, no build step.
- **Zod 4.** Schemas for the close body, the query of the stream route, and every engine response the service reads. An engine response that fails its schema is treated as an engine error, not trusted.
- **SSE on Fastify:** `reply.hijack()` and write to `reply.raw`. No SSE plugin.
- **Own mock** following Appendix A and B of the brief, in `mock/`, also on Fastify. All `X-Mock-Scenario` values supported.
- **Config from environment:** `PORT` (3000), `TRADECORE_URL` (`http://localhost:4010`), `DB_PATH` (`positions.db`), `CLOSE_TIMEOUT_MS` (1500), `PENDING_WAIT_MS` (3000), `CLOSE_DEADLINE_MS` (30000).
- **Scenario header:** the engine client takes an optional `headers` function in its constructor; tests use it for `X-Mock-Scenario`. Production code never mentions the mock.
- **Unknown position:** forward once, return the engine's 404 as a rejection with `current: null`.
- **Alert for D1:** a structured log line at error level with `event: "close_unconfirmed"` plus a counter. The spec says this is what pages on-call; no paging integration is built.

## Architecture

```
src/
  decide.ts      pure decision table (rules 1–4 + precedence; passes the upstream status through for rule 7)
  types.ts       Position, EngineEvent, StreamMessage union; Zod schemas for engine payloads
  tradecore.ts   the only code that talks to the engine: snapshot, replay, openStream, close
  account.ts     one Account per account id: positions, head, buffer, engine pump (rules 5–7), subscribers
  store.ts       better-sqlite3: closes table = idempotency record + audit trail
  closes.ts      close path, rules A–D, recovery on boot
  server.ts      Fastify app: stream route, close route, error mapping
  main.ts        reads env, starts the service (kept out of server.ts so tests import server.ts freely)
mock/tradecore.ts
test/            decide.test.ts, resync.test.ts, close.test.ts, http.test.ts, helpers.ts (SimClient, boot)
```

Each file has one job and is testable through its exported interface. `decide.ts` imports nothing.

### Resync decision (`decide.ts`)

Input: `clientSeq: number | null`, `clientEpoch: string | null`, `epoch`, `head`, `oldest` (oldest seq in the buffer, or `head + 1` when empty), `upstream: 'live' | 'resyncing' | 'stale'` (the account's current status).
Output: `{ action: 'reset' | 'snapshot' | 'replay' | 'live', rule: number, status: 'live' | 'resyncing' | 'stale' }`.

The table picks the action. The status is the `upstream` input passed through unchanged, so the function can never report `live` unless the engine stream is live (rule 7), whatever the action is. The unit tests check that for every action.

Ordered table, first match wins; the order is the brief's precedence rule:

| Row | Rule | When | Action |
|---|---|---|---|
| 1 | 4 | `clientSeq !== null` and `clientEpoch !== epoch` (a missing epoch counts as different) | reset |
| 2 | 4 | `clientSeq !== null && clientSeq > head` | reset |
| 3 | 3 | `clientSeq === null` | snapshot |
| 4 | 3 | `clientSeq + 1 < oldest` | snapshot |
| 5 | 2 | `clientSeq < head` | replay |
| 6 | 1 | always | live |

Changes from the study version: a `seq` sent without an epoch is a reset (it was silently trusted); and the status the decision returns is the one that is sent to the client (it was computed and then ignored).

Epoch: a random UUID per service process. Resume token is `<epoch>:<seq>`, sent as the SSE `id` of every snapshot and event, accepted back as `Last-Event-ID` or as `?epoch=&last_seq=`.

### Account (`account.ts`)

State per account: `positions: Map`, `head`, `buffer` (last 1,000 events, by count), `status: 'live' | 'resyncing' | 'stale'`, subscribers, listeners for the close resolver, metrics `{ dropped, gaps, decisions by action }`.

- **Start:** engine snapshot, then the pump. Status is `resyncing` until the engine stream is open, then `live`.
- **Pump:** `openStream(after = head)`; for each event:
  - `seq <= head`: drop and count (rule 6).
  - `seq > head + 1`: gap (rule 5). Status `resyncing` (reason `upstream_gap`), replay from the engine after `head`, apply in order. If the replay fails, take a new snapshot and send it to every subscriber as a reset. Then status `live`.
  - `seq === head + 1`: apply, append to buffer, forward to subscribers and listeners.
- **Stream failure:** status `stale` (reason `upstream_unavailable`) (rule 7), reconnect with backoff 0.1 s doubling to 5 s. One pump per account; `stop()` aborts it. Tests force a reconnect through a public `reconnect()` method, never by swapping private fields (the study version's test did, and ended up with two pumps).
- **Subscribe:** run `decide`, then send in this order: the action's messages (snapshot / replayed events / nothing), then one `status` message with the decision's status. After that, live messages.
- **A failed first snapshot** is not cached: the next request for that account tries again.
- **For the resolver:** `covers(seq)`, `eventsFor(positionId, afterSeq)`, `onEvent(fn)` returning an unsubscribe.

Stream messages (the contract, in `types.ts`):

```ts
type StreamMessage =
  | { type: 'snapshot'; epoch: string; as_of_seq: number; reset: boolean; positions: Position[] }
  | { type: 'event'; epoch: string; event: EngineEvent }
  | { type: 'status'; status: 'live' | 'resyncing' | 'stale'; reason?: string }
  | { type: 'heartbeat'; head_seq: number };   // every 5 s
```

### Close path (`closes.ts`, `store.ts`)

Record (one row per idempotency key, primary key = key): `key, account_id, position_id, units, expected_version, units_at_send, head_at_send, status, engine_status, engine_body, error, close_seq, resolved_by, created_at, resolved_at`.
Statuses: `in_flight`, `unknown` (not final); `closed`, `rejected`, `not_executed`, `unconfirmed` (final).
`resolved_by`: `response`, `event_log`, `deadline`. `units_at_send` is the position's size in our copy when the request arrived, or null if we do not know the position.

Flow for `close(req)`:

1. **Load the account.** If that fails (engine unreachable), answer 503. Nothing is stored and nothing was sent, so the same key may be retried.
2. **Insert the complete row** (`INSERT … ON CONFLICT DO NOTHING`) with `head_at_send` and `units_at_send`, in one synchronous step. This is the at-most-once gate (rule A): of any number of concurrent requests with one key, exactly one insert wins. A row is never deleted.
3. **Insert lost** (rule B): load the row. If position, units or expected version differ → key reuse error (422), **whether the first request is still in flight or finished**. Otherwise wait for the final result (step 7).
4. **Insert won:** call the engine's close **once**.
5. **Engine answered:** 200 → `closed` (`close_seq` from the body). 404/409 → `rejected` with the engine's error. 422 → `rejected` with `MARKET_CLOSED`. 429/5xx or a body that fails its schema → `not_executed`. All `resolved_by: response`, engine status and body stored.
6. **Engine timed out or the connection failed** (rule D): status `unknown`, start the resolver, never send again.
7. **Wait:** return the final result if there is one; otherwise wait up to `PENDING_WAIT_MS` for the resolver, then answer `pending`.

Because the row insert is synchronous and decides everything, no in-process "in flight" map is needed for correctness; repeats wait on the row via a per-key waiter set. (The study version had both.)

Resolver for an `unknown` row:

1. Look at events for that position after `head_at_send`: from the account's buffer if it covers that seq, else from the engine's replay (a read, safe to retry). A replay that fails or is gone means "no events known"; go on.
2. **Judge** each event in order. Skip events whose position version is not above `expected_version`. Only the event with version exactly `expected_version + 1` can decide, because it is the change that happened right after what the trader saw:
   - our kind of close (`ALL` → `POSITION_CLOSED` with reason `CLIENT`; partial → `POSITION_MODIFIED` with reason `PARTIAL_CLOSE` and, when `units_at_send` is known, new units equal to `units_at_send − units`) → `closed`, `resolved_by: event_log`;
   - anything else → `rejected` (`POSITION_NOT_FOUND` if it was closed, else `VERSION_MISMATCH`): someone else changed it first, so the engine refused ours.
   - If the first event we can see is already above `expected_version + 1`, we missed the deciding one. The judge decides nothing and the row goes to the deadline, where it ends `unconfirmed`. We never guess.
3. Nothing decided: listen to live events with the same judge until `CLOSE_DEADLINE_MS` after `created_at`.
4. **At the deadline:** one engine snapshot. Position still at `expected_version` → `not_executed` (`UNCONFIRMED_AFTER_DEADLINE`, proven by the version). Anything else, or the snapshot fails → **`unconfirmed`** (D1), `resolved_by: deadline`, error log line `close_unconfirmed`.

Change from the study version: the partial-close judge compares units, and the deadline always ends in a final status.

**Recovery on boot:** every `in_flight` or `unknown` row is set to `unknown` and given to the resolver. An `in_flight` row may or may not have been sent; treating it as sent is the safe side. If the engine is unreachable at boot, the service still starts and keeps retrying the account load with the same backoff as the stream. The deadline counts from `created_at` regardless: a row past its deadline that still cannot be checked ends `unconfirmed` with the alert.

### HTTP (`server.ts`)

| Route | Answer |
|---|---|
| `GET /v1/accounts/:accountId/positions/stream` | SSE, messages above. 503 if the first snapshot fails |
| `POST /v1/accounts/:accountId/positions/:positionId/close` with `Idempotency-Key` | see below |

Close body (Zod): `{ units: "ALL" | positive integer, expected_version: integer }`.

| Result | HTTP | Body |
|---|---|---|
| closed | 200 | `{ status, close_seq, resolved_by }` |
| pending | 202 | `{ status, retry_after_ms: 1000 }` |
| rejected (404/409 from engine, or resolved against us) | 409 | `{ status, error, as_of_seq, current: Position \| null }` (rule C) |
| rejected, market closed | 422 | `{ status, error: "MARKET_CLOSED" }` |
| not_executed | 502 | `{ status, error }` (a new attempt needs a new key) |
| unconfirmed | 409 | `{ status: "unconfirmed", error: "UNCONFIRMED", as_of_seq, current }` |
| missing key / body fails the schema / body is not JSON | 400 | `{ error }`, before anything is stored |
| same key, different body | 422 | `{ error: "IDEMPOTENCY_KEY_REUSED" }` |
| engine unreachable before anything was sent | 503 | `{ error: "UPSTREAM_UNAVAILABLE" }` |

Only genuine upstream failures map to 503; an unexpected error is a 500 and is logged.

### Engine client (`tradecore.ts`)

`snapshot` (5 s timeout), `replay` (5 s; 410 → `ReplayGone`), `openStream` (async iterator over SSE events, aborts with a signal), `close` (timeout `CLOSE_TIMEOUT_MS`; returns `{ kind: 'response', status, body } | { kind: 'timeout' }`; a refused connection is also `timeout`, because the request may or may not have been processed). Reads may be retried by callers. `close` is called from exactly one place and has no retry.

## Testing

Written before the code they test. Each test boots its own mock and service on free ports with a temp database.

- **`decide.test.ts`:** one case per row, the edge of the window (`clientSeq + 1 === oldest`), precedence cases where two rows match, seq without epoch.
- **`resync.test.ts`:** integration test 1 (`stream_drop`, converge by replay, no snapshot); rule 4 after a restart (new epoch → reset); rule 5 (`seq_gap`, asserting the reason `upstream_gap`); rule 5 fallback (`replay_gone` → reset snapshot); rule 6 (`duplicate`, dropped count); rule 7 (stream dies → `stale`, back to `live`, nothing lost); resume by `Last-Event-ID`.
- **`close.test.ts`:** integration test 2 (`close_timeout` + 20 concurrent requests, one engine close, every request gets the final outcome); pending then final; key reuse finished and in flight; rule C both errors; engine 500; market closed; resolved against us (stop loss, other modification, **another device's partial close with different units**); deadline → not executed; deadline → unconfirmed, and the same key again stays unconfirmed with one engine call; restart recovery from a row alone, with and without the engine's log.
- **`http.test.ts`:** 400s, 404, 503 then recovery.
- Every assertion must be able to fail; the builder breaks the code once per new test to see it go red.

The mock needs two additions beyond the appendix so these can be tested: a `MARKET_CLOSED` scenario for 422 if the appendix list has none (builder checks the brief; otherwise a test stubs the engine client), and `/mock/stats` with call counters.

## Deliverables besides code

- `SPEC.md`, max 2 pages, written from this design before the code, corrected at the end to match the code.
- `README.md`: run the mock, the service, the tests, the type-check; curl examples that were actually run.
- `WALKTHROUGH.md`, 10–15 sentences.
- `AI_USAGE.md` and `docs/agent-instructions.md`. Honest account: a study version was built by an agent first to learn the domain; this repository was then rebuilt from empty with this design, whose decisions D1–D4 are the author's. Attach this document, the plan, and `CLAUDE.md`.
- `CLAUDE.md`: the agent rules, based on an earlier draft (not in this repository). Where the draft and this design disagree, this design wins: runtime dependencies are exactly Fastify, Zod and better-sqlite3 (any other needs the author's agreement), and the decision table is the one above.
- CI: type-check and tests on Node 24.

## Left to the builder

**If time runs out**, cut in this order and mark each cut as **[gap]** in the spec: the rule 5 fallback, rule 5, rule 4, then the extra close-path branch tests. Never cut rule 7, the two integration tests or the deadline behaviour.

File-internal structure, names of private helpers, exact log field names, the mock's internals, test helper design, and the order of tasks inside each phase (spec → close path → resync, as the brief asks).

## Changes during the build

Decisions that changed after this design was approved. The code and `SPEC.md` follow these; the sections above are left as approved.

- `openStream` takes two callbacks: `onOpen` (the stream is open, so the account may go `live`) and `onActivity` (the engine sent anything, a heartbeat included).
- The pump reconnects with backoff from the account core (plan Task 6) on, not only once rule 7 is added (Task 10).
- An engine stream silent for 15 s (three missed heartbeats) is treated as gone: `stale`, and reopened at once.
- The judge (`src/judge.ts`) has three outcomes: ours → `closed`; not ours → `rejected`, only on positive evidence; undecided → the row waits and the deadline ends it. A numeric close is matched by `closed_units`. Accepted limit: another device's change with exactly the same effect at the same version is reported as ours.
- `units_at_send` is our copy's size only when our copy is at `expected_version`; otherwise null.
- An engine 2xx without `close_seq` is `unknown` and resolved from the events. The close answer has no Zod schema.
- An engine 404 or 409 without its error body is `not_executed` (`ENGINE_<status>`), not `rejected`.
- A 422 passes the engine's error through: `MARKET_CLOSED` or `INVALID_UNITS`, both answered with HTTP 422.
- The deadline looks at the events once more before its snapshot, and still ends the row if that look-back fails.
- Numeric environment values must be positive integers; anything else stops the service at start.
- After a gap fill the account stays `resyncing` until the engine stream is heard from again; if replay and snapshot both fail it goes `stale` and the reopened stream fills the gap.
- The idempotency key is unique across accounts: the same key for another account is `422 IDEMPOTENCY_KEY_REUSED`.
- An engine answer that arrives after `stop()` began is still stored and answered. A timeout then leaves the row `unknown` for the next boot and starts no resolver; a resolver step that resumes after `stop()` decides nothing.
- Rule C: a rejection carries `current: null` for `POSITION_NOT_FOUND`, and otherwise our copy only when its version is above `expected_version`; the engine's `current_version` is passed through when its answer had one.
- A 422 without its error body is `not_executed` (`ENGINE_422`), like a bare 404 or 409. A 422 with an error other than `MARKET_CLOSED` or `INVALID_UNITS` is `rejected` and answered 409.
- The store's update changes only a row still `in_flight` or `unknown` and says whether it changed one, so no caller can change a final row.
