# Positions Service

A service between a trading app and the trading engine (TradeCore). It streams a trader's open positions to the app and brings a reconnecting app back to the engine's state with the cheapest correct action: live, replay, snapshot or reset. It closes a position at most once per idempotency key, even when the engine's answer is lost.

[`SPEC.md`](SPEC.md) is the product spec ([`SPEC.pdf`](SPEC.pdf) is the same text on two A4 pages). [`WALKTHROUGH.md`](WALKTHROUGH.md) explains the decision logic. [`AI_USAGE.md`](AI_USAGE.md) says how an AI agent was used.

## Requirements

- Node.js 24 or newer, because Node runs the `.ts` files directly; there is no build step. Check with `node --version`.
- `npm install`. better-sqlite3 is a native module; npm downloads a prebuilt binary or compiles it.

## Commands

| Command | What it does |
|---|---|
| `npm install` | Installs the dependencies |
| `npm run mock` | Starts the mock engine on port 4010 |
| `npm start` | Starts the service on port 3000 |
| `npm test` | Runs every test; tests that need the mock or the service start their own on free ports with a temporary database |
| `npm run typecheck` | `tsc --noEmit`, strict mode |

Start the mock first, then the service, each in its own terminal. CI runs the type-check and the tests on Node 24.

## Environment

For the four numeric service values (`PORT`, `CLOSE_TIMEOUT_MS`, `PENDING_WAIT_MS`, `CLOSE_DEADLINE_MS`), an unset or empty value means the default. `TRADECORE_URL`, `DB_PATH` and `MOCK_PORT` fall back to the default only when unset; any other value, empty included, is used as given and not validated.

| Variable | Default | Meaning |
|---|---|---|
| `PORT` | `3000` | Service HTTP port (listens on 127.0.0.1 only) |
| `TRADECORE_URL` | `http://localhost:4010` | Base URL of the engine |
| `DB_PATH` | `positions.db` | SQLite file with one row per idempotency key |
| `CLOSE_TIMEOUT_MS` | `1500` | After this the engine's close counts as unknown |
| `PENDING_WAIT_MS` | `3000` | How long a close request waits for a final outcome before it answers `202 pending` |
| `CLOSE_DEADLINE_MS` | `30000` | Time from the request after which an unknown close ends `not_executed` or `unconfirmed` |
| `MOCK_PORT` | `4010` | Port of the mock engine |

The four numeric service values must be positive integers, or the service stops at start:

```
$ CLOSE_DEADLINE_MS=30s npm start
CLOSE_DEADLINE_MS must be a positive integer, got "30s"
```

Close rows stay in `DB_PATH` across restarts, so a key used before answers its stored outcome. Delete `positions.db` to start clean.

## Try it with curl

The mock creates each account on first use at `seq` 1840 with `pos_77` (10000 units, version 3) and `pos_12` (5000 units, version 5). The outputs are from one run against a fresh mock and an empty database. Long lines are shortened with `...`; the epoch (a random UUID per service process) differs on every run. The stream stays open, so the examples end it with `--max-time` (curl exit code 28).

**1. First connect: a snapshot, then the status.** The status is `resyncing` until the engine stream is open, then `live`.

```
$ curl -sN --max-time 2 http://localhost:3000/v1/accounts/acc_1/positions/stream
id: 9f0c...:1840
event: snapshot
data: {"type":"snapshot","epoch":"9f0c...","as_of_seq":1840,"reset":false,"positions":[{"position_id":"pos_77",...,"units":10000,...,"version":3,...},{"position_id":"pos_12",...}]}

event: status
data: {"type":"status","status":"resyncing"}

event: status
data: {"type":"status","status":"live"}
```

Every snapshot and event carries the SSE `id` `<epoch>:<seq>`, the resume token. A `heartbeat` with `head_seq` follows every 5 s.

**2. The engine changes a position while the app is away.**

```
$ curl -s -X POST http://localhost:4010/mock/accounts/acc_1/inject -H 'content-type: application/json' -d '{"type":"MODIFY_SL","position_id":"pos_77"}'
{"type":"POSITION_MODIFIED","reason":"MODIFY_SL","position":{"position_id":"pos_77",...,"version":4,...},"seq":1841,"account_id":"acc_1","occurred_at":"..."}
```

**3. Resume and reset.** The token sent back as `Last-Event-ID` (or `?epoch=&last_seq=`) gets only the missed event. A token from another epoch, for example from before a restart, gets a reset snapshot.

```
$ EPOCH=$(curl -sN --max-time 1 http://localhost:3000/v1/accounts/acc_1/positions/stream | sed -n 's/^id: \(.*\):.*/\1/p' | head -n 1)
$ curl -sN --max-time 2 -H "Last-Event-ID: $EPOCH:1840" http://localhost:3000/v1/accounts/acc_1/positions/stream
id: 9f0c...:1841
event: event
data: {"type":"event","epoch":"9f0c...","event":{"seq":1841,...,"type":"POSITION_MODIFIED",...}}

event: status
data: {"type":"status","status":"live"}

$ curl -sN --max-time 2 "http://localhost:3000/v1/accounts/acc_1/positions/stream?epoch=old&last_seq=1841"
id: 9f0c...:1841
event: snapshot
data: {"type":"snapshot","epoch":"9f0c...","as_of_seq":1841,"reset":true,"positions":[...]}

event: status
data: {"type":"status","status":"live"}
```

**4. Close part of a position twice with one key.** The engine is called once.

```
$ curl -s -w ' [HTTP %{http_code}]\n' -X POST http://localhost:3000/v1/accounts/acc_1/positions/pos_77/close -H 'content-type: application/json' -H 'Idempotency-Key: demo-1' -d '{"units":4000,"expected_version":4}'
{"status":"closed","close_seq":1842,"resolved_by":"response"} [HTTP 200]
$ curl -s -w ' [HTTP %{http_code}]\n' -X POST http://localhost:3000/v1/accounts/acc_1/positions/pos_77/close -H 'content-type: application/json' -H 'Idempotency-Key: demo-1' -d '{"units":4000,"expected_version":4}'
{"status":"closed","close_seq":1842,"resolved_by":"response"} [HTTP 200]
$ curl -s http://localhost:4010/mock/stats
{"snapshotCalls":1,"replayCalls":0,"closeCalls":1,"heartbeats":1}
```

**5. The same key with another body is refused; a stale version is rejected with the current position.**

```
$ curl -s -w ' [HTTP %{http_code}]\n' -X POST http://localhost:3000/v1/accounts/acc_1/positions/pos_77/close -H 'content-type: application/json' -H 'Idempotency-Key: demo-1' -d '{"units":1000,"expected_version":4}'
{"error":"IDEMPOTENCY_KEY_REUSED"} [HTTP 422]
$ curl -s -w ' [HTTP %{http_code}]\n' -X POST http://localhost:3000/v1/accounts/acc_1/positions/pos_77/close -H 'content-type: application/json' -H 'Idempotency-Key: demo-2' -d '{"units":1000,"expected_version":4}'
{"status":"rejected","error":"VERSION_MISMATCH","as_of_seq":1842,"current":{"position_id":"pos_77",...,"units":6000,...,"version":5,...},"current_version":5} [HTTP 409]
```

`current` is our copy, sent only when it is newer than the trader's `expected_version`; `current_version` is the engine's.

## Close answers

| Outcome | HTTP | Body |
|---|---|---|
| closed | 200 | `{ status, close_seq, resolved_by }` |
| pending: ask again with the same key | 202 | `{ status, retry_after_ms: 1000 }` |
| rejected: engine 404 or 409, another engine 422 error, or refused per the event log | 409 | `{ status, error, as_of_seq, current, current_version? }`: `current` is `null` for `POSITION_NOT_FOUND` and when our copy is not newer than `expected_version`; `current_version` only when the engine sent one |
| rejected: engine 422 `MARKET_CLOSED` or `INVALID_UNITS` | 422 | `{ status, error }` |
| not_executed: any other engine error, a 404, 409 or 422 without its error body, or proven at the close deadline | 502 | `{ status, error }` |
| unconfirmed: still unknown at the close deadline | 409 | `{ status, error: "UNCONFIRMED", as_of_seq, current }` |
| no `Idempotency-Key`, or a bad body | 400 | `{ error }` |
| same key, different close | 422 | `{ error: "IDEMPOTENCY_KEY_REUSED" }` |
| engine unreachable, nothing stored | 503 | `{ error: "UPSTREAM_UNAVAILABLE" }` |

The idempotency key is unique across all accounts, not per account.

The stream route answers `400 INVALID_RESUME` for a bad resume point and `503 UPSTREAM_UNAVAILABLE` when the engine cannot give the first snapshot.

## The mock's scenario header

A request to the mock may carry `X-Mock-Scenario` with one of `rate_limited`, `slow_snapshot`, `replay_gone`, `seq_gap`, `duplicate`, `stream_drop`, `close_error`, `market_closed` or `close_timeout` (see `mock/tradecore.ts`). The running service never sends it; the tests do, so timeouts, `pending`, `unconfirmed` and stream failures are shown by the tests. With curl it works on direct calls to the mock:

```
$ curl -s -w ' [HTTP %{http_code}]\n' -X POST http://localhost:4010/v1/positions/pos_12/close -H 'content-type: application/json' -H 'X-Mock-Scenario: market_closed' -d '{"account_id":"acc_1","units":"ALL","expected_version":5}'
{"error":"MARKET_CLOSED"} [HTTP 422]
```

## Files

| File | Job |
|---|---|
| `src/main.ts` | Reads the environment, starts and stops the service |
| `src/env.ts` | Validates numeric settings |
| `src/server.ts` | Fastify routes and HTTP answers |
| `src/decide.ts` | Pure reconnect decision table |
| `src/account.ts` | Per-account copy and the engine stream loop |
| `src/closes.ts` | Close path, resolver, recovery on boot |
| `src/judge.ts` | What one engine event proves about an unknown close |
| `src/store.ts` | SQLite close records |
| `src/tradecore.ts` | Engine client |
| `src/types.ts` | Zod schemas and message types |
| `mock/` | Mock engine and its starter |
| `test/` | Tests |
| `docs/` | Agent instructions, build design, plan |

## Tests

Only the tests the brief asks for: one per rule the brief marks as code, plus the two integration tests.

- **Decision table** (`test/decide.test.ts`): rules 1 to 4, the edge of the buffer, the precedence, and the status passed through (rule 7).
- **Integration test 1** (`test/resync.test.ts`): the engine stream drops mid-change and the app converges by replay, with no snapshot. The same file has one test each for rules 4, 5 and 7.
- **Integration test 2** (`test/http.test.ts`): in `close_timeout` the engine executes the close but its answer stalls; 20 concurrent requests with one key; the engine gets exactly one close and every request gets `closed`. The same file checks a reused key with another body (`422`).
- **Close rules** (`test/close.test.ts`): rule A (sent once, recorded), rule B (same key, no second call), rule C (stale version, current position), rule D (pending, then settled by the event; `not_executed` and `unconfirmed` at the deadline; recovery after a restart).
- **Judge** (`test/judge.test.ts`): what one engine event proves about a timed-out close.
- **Rule 6** (`test/account.test.ts`): duplicates are dropped and counted.

## Known limits

- **Engine events carry no request key.** Another device's change with exactly the same effect at the same version cannot be told apart from ours and is reported as ours. See `src/judge.ts`.
- **A partial close needs the size the trader saw.** If our copy was not at `expected_version`, a timed-out partial that left the position open cannot be recognised as ours and is left to the close deadline.
- **`not_executed` at the close deadline is proven by one snapshot.** If the engine executes the close later, the answer is false.
- **After a gap fill the account stays `resyncing`** until the engine stream is heard from again.
- **`live` is announced when the engine stream opens,** before the backlog from the outage has arrived; the events follow on the open stream.
- **After a snapshot fallback the close resolver does not see the skipped events.** The buffer is cleared, so a close whose deciding event fell in the skipped range waits for the close deadline.
- **A timed-out close the engine must have refused can still end `unconfirmed`.** When our copy was already past `expected_version` at send, versions prove a rejection, but the row does not store that version, so the deadline cannot use it.
- **A repeated key needs the account.** Its stored outcome is answered only when the account can be loaded, so a repeat during an engine outage gets 503 if the account is not loaded yet (for example after a service restart).
- **One process.** Copies, epoch and SQLite file are per process; several replicas are not supported.
- **No authentication.** Any caller can stream or close any account's positions.
- **Counters are in memory only;** no route exposes them. An `unconfirmed` close writes one `close_unconfirmed` error line to stderr; nothing pages anyone.
- **Memory grows with accounts.** A loaded account stays loaded with its engine stream open. Close rows are never deleted.
- **Not built:** opening positions, the feature flag, metric export, and the optional contract test, simulation harness and conflation.
- **The mock goes beyond the brief's API:** it answers `422 INVALID_UNITS` for a partial close larger than the position, has a `market_closed` scenario, and keeps the last 1,000 events with no 10-minute replay window.
