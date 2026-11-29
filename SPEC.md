# Spec: Positions Service, resync and at-most-once close

## 1. Problem, metrics, scope

- A reconnecting app subscribes "from now" and loses the gap: ghost and missing positions, wrong sizes; 3.1% of closes and modifies are rejected for stale state, 71% within 60 s of a reconnect. A close sent twice can run twice.
- **Primary:** stale-state rejection rate. **Secondary:** time to consistent state after reconnect, p95. **Guardrails:** duplicate executions = 0; share of reconnects needing a snapshot; steady-state latency p95 no worse; time shown outdated unannounced = 0.
- **Built** (TypeScript on Node 24, SQLite; listens on 127.0.0.1, no auth): rules 1 to 7 and A to D, audit, recovery at boot, both integration tests. **Not built [gap]:** opens, feature flag, metric export, replicas, conflation, simulation, contract test.

## 2. Rules, as refined

- **Subscribe:** a pure ordered table, `src/decide.ts`; first match wins (reset, snapshot, replay, live). Token: the SSE `id`, `<epoch>:<seq>`, a new epoch per process. Then the engine stream's `status`, passed through.
- **Streaming:** a gap sets `resyncing` until the stream is heard from again; replay fills it, else a reset snapshot to every client. A `seq` at or below head is dropped and counted.
- **Changed, and why:** (1) a `seq` from another epoch or with none is a reset, or rule 4 cannot see a restart; (2) rule 7 is a status beside the action, so a stale copy is labelled, not withheld; (3) rule B refuses a key reused for another close (`422`), as its outcome would mislead; (4) rule C returns our copy only if its version is above the trader's `expected_version`, never for `POSITION_NOT_FOUND`, plus the engine's `current_version`, as an older copy may be the ghost; (5) rule D decides only on the next change after the trader's version and ends final, adding `unconfirmed`.

## 3. Stream states, for a designer

- **live:** the engine stream is open and heard. **resyncing:** catching up; keep the list, show "updating", never blank it. **stale:** engine stream down; show "may be out of date since HH:MM". A reset replaces the list at once; no heartbeat (every 5 s) for 15 s means stale.
- Close stays enabled in every state: a trader must be able to cut risk, and `expected_version` stops a close on outdated state. If product disagrees, the app disables it while not `live`.

## 4. Close path and audit

- **At most once:** a row keyed by the idempotency key (unique across accounts) is inserted before the engine call; better-sqlite3 is synchronous, so exactly one insert wins and calls the engine, from one place, never retried. Repeats wait for its outcome. An open would use the same gate, but needs the engine to echo a client reference.
- **Unknown outcome** (timeout, 2xx without `close_seq`): `202 pending` until final. The resolver listens to live events, then reads the position's events after our head at send (buffer or replay). Only the event at `expected_version + 1` decides, through `src/judge.ts`; what it cannot tell apart waits. At the 30 s deadline (plus its reads): a last look, then a snapshot; still at the trader's version → `not_executed`, anything else → `unconfirmed` ("could not confirm, check your positions").
- For an already loaded account the first answer comes within about 4.5 s (1.5 s timeout + 3 s wait). An unknown position is forwarded once; the 404 is a rejection with `current: null`.
- **Audit:** one row per key, never deleted: what the trader saw (`expected_version`, our size), what was sent, engine status and body, outcome, resolved by, close `seq`, times. "I closed it but it stayed open" is one query by account and position (no index **[gap]**). HTTP answers: README.

## 5. Failure modes

- **Engine stream ends, fails, is refused or silent 15 s:** `stale`, reopened after head with backoff (0.1 s to 5 s); nothing is lost. `live` comes on open, before the outage's backlog.
- **Gap neither replay nor snapshot fills:** `stale`; the reopened stream fills it. After a snapshot fallback a pending close whose deciding event was skipped waits for the deadline.
- **Engine close errors:** 404 or 409 with its error, or a 422 other than `MARKET_CLOSED`/`INVALID_UNITS` → `409 rejected`; those two → 422; a 404, 409 or 422 without an error body, 429 or 5xx → `502 not_executed`.
- **Engine down at first load:** 503, nothing stored. **Retries:** only reads (stream, boot-time account load): they change nothing. **Restart:** unfinished rows count as sent, resolved from events.
- **Shutdown:** stop accepting, end streams, wake waiting closes (stored outcome or `202`). A request in the engine call waits for it (at most 1.5 s): an answer is stored and returned, a timeout leaves the row `unknown` for the next boot; if its client has gone, the row stays `in_flight` for the next boot **[gap]**. Apps reconnect to a new epoch and get a reset.
- **[gap]:** a timed-out close whose `expected_version` was below our copy's cannot have run, yet ends `unconfirmed`: the row lacks our version at send.

## 6. What is recorded

- **Per resync decision** (in memory), per account `metrics`: `decisions.reset/snapshot/replay/live`, `dropped`, `gaps`, `listenerErrors`. **Per close:** the row, `metrics.unconfirmed` and the `close_unconfirmed` error line; also `close_resolver_failed`, `unexpected_error`. **[gap]:** export, per-decision and per-close log lines.
- **Alerts I would set [gap]:** any `close_unconfirmed` (page); two engine closes for one key in a daily engine-log check (page); snapshot share above baseline; `stale` over a minute.

## 7. SLIs (targets are the author's assumptions)

- Reconnects consistent with the engine within 2 s, SLO 99% / 28 days; from app telemetry, not measured by the service **[gap]**.
- Closes final within 5 s (`resolved_at − created_at`), SLO 99.5% / 28 days, from the rows.

## 8. Buffer and replicas

- 1,000 events per account, the count half of the engine's window (1,000 events or 10 minutes). Size from gap lengths × event rate to cover the p99 gap (about 300 B per event, an estimate).
- **Replicas [gap]:** state is per process; a reconnect elsewhere is a costly reset, and two databases could both win an insert: share one database, then route by account.

## 9. Rollout and rollback

- Flag `resync_v2` **[gap]**, per account or percentage: internal, 1%, 10%, 50%, 100%. The idempotent close is a safety fix, not flagged.
- Roll back at once on a duplicate execution; also on p95 latency +10%, snapshot share or engine load over the limit, or several `unconfirmed` a day (assumed thresholds).
- **After two weeks** watch stale-state rejections within 60 s of a reconnect (71% today). Do not trust support contacts: they lag and move with volatility.

## 10. Pushback and open questions

**Pushback:** the engine's close needs an idempotency key; without it rule D can never be sure. Rules 4 and 7 as "spec only" leave a restart and a dead engine invisible, so both are built.

1. Can the engine echo a client request id? It would replace the judge and resolve opens.
2. How late can a timed-out close run? It sets the 30 s deadline; a later run makes `not_executed` false.
3. Does `seq` survive an engine failover? If not, the epoch must include the engine's identity.
4. Compliance and product: how long are rows kept, and is closing while `stale` acceptable?
