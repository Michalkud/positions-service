# Agent spec: Positions Service

Rules for any agent working in this repository. If a rule here and the code disagree, stop and tell me; do not pick one silently.

## What this service is for

Traders see their open positions in an app. The app gets them as a stream from this service, and this service gets them from the trading engine (TradeCore). When the app reconnects today it only gets new events, so it misses what happened in the gap: positions that were closed stay on screen, new ones are missing, sizes are wrong. This service must bring a reconnecting app back to the truth, and it must close a position at most once.

## Rules that must never be broken

1. **A close reaches the engine at most once per idempotency key.** The engine has no protection of its own: a partial close sent twice is executed twice. That is real money.
2. **Write the record before calling the engine.** The row with the key goes into the database first. If the insert loses, this request is a repeat and must not call the engine.
3. **Never retry a close.** Not on a timeout, not on an error, not after a restart. Only reads (snapshot, replay, stream) may be retried.
4. **A timeout means "unknown", not "failed".** Find out what happened from the engine's events. Until then answer `pending`. After the deadline say `unconfirmed`, never guess: never a second close, never "not executed" unless the engine's version proves it.
5. **Never say `live` when the engine stream is down.** Say `stale`.
6. **Never invent state.** Everything sent to the app comes from an engine snapshot or an engine event.
7. **Every close can be explained later.** The row keeps what the trader saw, what was sent, what the engine answered, the final outcome and the times.

## What a reconnecting app gets

The app sends the last `seq` it applied (`clientSeq`) and the epoch (`clientEpoch`). `oldest` is the oldest `seq` in our buffer, or `head + 1` when it is empty. First match wins; the order is the brief's precedence (reset, snapshot, replay, live):

| Row | Rule | When | Action |
|---|---|---|---|
| 1 | 4 | `clientSeq !== null` and `clientEpoch !== epoch` (a missing epoch counts as different) | reset |
| 2 | 4 | `clientSeq !== null && clientSeq > head` | reset |
| 3 | 3 | `clientSeq === null` | snapshot |
| 4 | 3 | `clientSeq + 1 < oldest` | snapshot |
| 5 | 2 | `clientSeq < head` | replay |
| 6 | 1 | always | live |

This decision is one pure function with a table (`src/decide.ts`). Keep it pure: no network, no clock, no state. The status it returns is the account's upstream status passed through unchanged, so it can never say `live` while the engine stream is down. A new rule is a new row and a new test, not an `if` somewhere else.

## Order of work

1. The spec (`SPEC.md`, max 2 pages). It must describe what the code does, not what we wish it did. Mark gaps as **[gap]**.
2. The close path.
3. The resync.

If time runs out, cut from the bottom and write down what is missing.

## Tests I require before I accept a change

- Unit tests for the decision table: each rule and the precedence.
- Integration test 1: the engine stream drops mid-change; the app converges by replay, with no snapshot.
- Integration test 2: the engine executes a close but its answer stalls; 20 requests with the same key arrive together; the engine got exactly one close and every request gets the final outcome.
- A test for every branch you add. An assertion must be able to fail: check it by breaking the code once.
- `npm run typecheck` clean (strict mode).

Run only the tests your change can affect while working. Run the whole suite once at the end.

## What you may not do on your own

- Add a runtime dependency. The runtime dependencies are exactly `fastify`, `zod` and `better-sqlite3`; any other needs my agreement.
- Add a retry around the engine's close, anywhere.
- Change the brief's rules or the HTTP answers without telling me what changed and why.
- Change `src/` without telling me first which file and why.
- Push, publish or change repository visibility.
- Use real credentials or real personal data. The mock covers everything.

## How I check your work

- Show the test output as it is. If something fails or was skipped, say so.
- For each change: what the bug or gap was, what you changed, which test proves it.
- If the spec and the code disagree after your change, fix the spec in the same change.
- Keep answers short: code and the minimum of context.
