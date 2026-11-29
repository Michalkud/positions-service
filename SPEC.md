# Spec: Positions Service, resync and at-most-once close

The Positions Service sits between the trading app and the trade engine. It keeps a copy of each account's open positions, streams every change to the apps (SSE) and forwards close requests. Terms: **seq** is the engine's event number, **head** the last seq we applied, **epoch** the id of one service process, **version** a position's change counter.

## 1. Problem, metrics, scope

- **Problem:** a reconnecting app subscribes "from now" and loses the gap: ghost and missing positions, wrong sizes; 3.1% of closes and modifies are rejected for stale state, 71% within 60 s of a reconnect. A close sent twice can run twice.
- **Primary:** stale-state rejection rate. **Secondary:** time to consistent state after reconnect, p95. **Guardrails:** duplicate executions = 0; share of reconnects needing a snapshot; steady-state latency p95 no worse; time shown outdated unannounced = 0.
- **Built** (TypeScript on Node 24, SQLite; listens on 127.0.0.1, no auth): rules 1 to 7 and A to D, audit, recovery at boot, both integration tests. **Not built [gap]:** opens, feature flag, metric export, replicas, conflation, simulation, contract test.

## 2. Rules, as refined

- **Subscribe (rules 1 to 4):** the app sends back the last SSE `id` it saw, `<epoch>:<seq>`. A pure ordered table in `src/decide.ts` picks one action; the first match wins:
    - **reset**, rule 4 (replace the list): the token is from another epoch, or is ahead of our head. The service or the engine restarted.
    - **snapshot**, rule 3 (send the full list): there is no token, or the token is older than our buffer.
    - **replay**, rule 2 (send the missed events): the token is behind head and the buffer still holds the gap.
    - **live**, rule 1: the token equals head; nothing was missed.
- Every answer also carries a `status` (section 3), copied from the engine stream's state (rule 7).
- **While streaming (rules 5 and 6):** if an engine event skips a seq, we set `resyncing` and fetch the missing events (replay); if that fails, every client gets a reset snapshot. We stay `resyncing` until the engine stream is heard again. An event at or below head is a duplicate: dropped and counted.
- **What I changed in the brief's rules, and why:**
    1. Rule 4: a token with another epoch, or with none, is a reset. Otherwise a restart is invisible.
    2. Rule 7 is a status beside the action, not an action: an outdated list is shown with a label, not withheld.
    3. Rule B (same key again): a key reused for a different close is refused with `422`, because the first close's outcome would mislead.
    4. Rule C (version mismatch): the answer includes our copy only when its version is above the trader's `expected_version`, and never for `POSITION_NOT_FOUND`; it also carries the engine's `current_version`. An older copy may be the very ghost the trader acted on.
    5. Rule D (timeout): only the next change after the trader's version can decide the outcome, and every close ends in a final state. For that I added the outcome `unconfirmed`.

## 3. Stream states, for a designer

- **live:** the engine stream is open and heard. **resyncing:** we are catching up; keep the list, show "updating", never blank it. **stale:** the engine stream is down; show "may be out of date since HH:MM".
- A reset replaces the list at once. The engine sends a heartbeat every 5 s; 15 s of silence means stale.
- Close stays enabled in every state: a trader must be able to cut risk, and `expected_version` stops a close on outdated state. If product disagrees, the app disables it while not `live`.

## 4. Close path and audit

- **At most once:** before the engine is called, a row keyed by the idempotency key (unique across accounts) is inserted. better-sqlite3 is synchronous, so exactly one request wins the insert. Only the winner calls the engine, from one place in the code, and the call is never retried. Repeats of the same key wait for the winner's outcome.
- **Unknown outcome** (the call timed out, or answered 2xx without a `close_seq`): the trader gets `202 pending` until the outcome is final. A resolver then looks for proof in the engine's events: it listens to live events and reads the position's events after our head at send time (from the buffer or by replay).
- **How it judges** (`src/judge.ts`): only the event at `expected_version + 1` can be our close. If it matches what we sent, the close ran; if it is clearly something else, the close was rejected; if the two cannot be told apart, it keeps waiting.
- **At the 30 s deadline** (plus its reads): one last look at the events, then a snapshot. Position still at the trader's version → `not_executed`. Anything else → `unconfirmed` ("could not confirm, check your positions") and an error log line. We never claim "not executed" without proof.
- For an already loaded account the first answer comes within about 4.5 s (1.5 s timeout + 3 s wait). An unknown position is forwarded once; the 404 is a rejection with `current: null`.
- **Audit:** one row per key, never deleted: what the trader saw (`expected_version`, our size), what was sent, engine status and body, outcome, resolved by, close `seq`, times. "I closed it but it stayed open" is one query by account and position (no index **[gap]**). HTTP answers: README.

## 5. Failure modes

- **Engine stream ends, fails, is refused or silent 15 s:** `stale`, reopened after head with backoff (0.1 s to 5 s); nothing is lost.
- **Gap neither replay nor snapshot fills:** `stale`; the reopened stream fills it. A pending close whose deciding event was skipped then waits for the deadline.
- **Engine close errors:** `MARKET_CLOSED` or `INVALID_UNITS` (422) → `422`. A 404 or 409 with an error body, or any other 422 → `409 rejected`. A 404, 409 or 422 without an error body, a 429 or a 5xx → `502 not_executed`.
- **Engine down at first load:** 503, nothing stored. **Retries:** only reads (the stream, the account load at boot), because they change nothing. **Restart:** unfinished close rows are treated as sent and resolved from the events.
- **Shutdown:** stop accepting requests, end the streams, wake waiting closes (they get the stored outcome or `202`). A request inside the engine call waits for it (at most 1.5 s): an answer is stored and returned; a timeout leaves the row `unknown` for the next boot. If its client has gone, the row stays `in_flight` for the next boot **[gap]**. Apps reconnect to a new epoch and get a reset.
- **[gap]:** a timed-out close whose `expected_version` was below our copy's cannot have run, yet ends `unconfirmed`: the row lacks our version at send.

## 6. What is recorded

- **Per resync decision:** in-memory counters per account (`metrics`): `decisions.reset/snapshot/replay/live`, `dropped`, `gaps`, `listenerErrors`.
- **Per close:** the audit row, `metrics.unconfirmed` and the error log line `close_unconfirmed`; also `close_resolver_failed` and `unexpected_error`. **[gap]:** metric export, a log line per decision and per close.
- **Alerts I would set [gap]:** any `close_unconfirmed` (page); two engine closes for one key in a daily engine-log check (page); snapshot share above baseline; `stale` over a minute.

## 7. SLIs (targets are the author's assumptions)

- Reconnects consistent with the engine within 2 s, SLO 99% / 28 days; from app telemetry, not measured by the service **[gap]**. Closes final within 5 s (`resolved_at − created_at`), SLO 99.5% / 28 days, from the rows.

## 8. Buffer and replicas

- 1,000 events per account, the count half of the engine's window (1,000 events or 10 minutes). Size it to cover the p99 gap (about 300 B per event, an estimate).
- **Replicas [gap]:** state is per process, and two databases could both win an insert: share one database, then route by account.

## 9. Rollout and rollback

- Flag `resync_v2` **[gap]**, per account or percentage: internal, 1%, 10%, 50%, 100%. The idempotent close is a safety fix, not flagged. Roll back at once on a duplicate execution; also on p95 latency +10%, snapshot share or engine load over the limit, or several `unconfirmed` a day (assumed thresholds).
- **After two weeks** watch stale-state rejections within 60 s of a reconnect (71% today). Support contacts lag and move with volatility; do not trust them.

## 10. Pushback and open questions

**Pushback:** the engine's close needs an idempotency key; without it rule D can never be sure. Rules 4 and 7 as "spec only" leave a restart and a dead engine invisible, so both are built.

1. Can the engine echo a client request id? It would replace the judge and resolve opens.
2. How late can a timed-out close run? It sets the 30 s deadline; a later run makes `not_executed` false.
3. Does `seq` survive an engine failover? If not, the epoch must include the engine's identity.
4. Compliance and product: how long are rows kept, and is closing while `stale` acceptable?
