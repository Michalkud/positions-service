# Agent instructions

Attachment to `AI_USAGE.md`. The agent worked from three files in this repository, not from a list of chat prompts:

1. **The design:** [`docs/superpowers/specs/2026-11-29-positions-resync-design.md`](superpowers/specs/2026-11-29-positions-resync-design.md). The author's decisions D1 to D4, the anti-goals, the architecture, the close path, the test list.
2. **The plan:** [`docs/superpowers/plans/2026-11-29-positions-resync.md`](superpowers/plans/2026-11-29-positions-resync.md). 12 tasks, each with exact interfaces and test cases.
3. **The standing rules:** [`CLAUDE.md`](../CLAUDE.md). Abridged below, with the plan's global constraints.

## Standing rules (from `CLAUDE.md`, abridged)

If a rule and the code disagree, the agent stops and says so; it does not pick one silently.

Rules that must never be broken:

1. A close reaches the engine at most once per idempotency key. The engine has no protection of its own: a partial close sent twice is executed twice.
2. Write the record before calling the engine. The row with the key goes into the database first. If the insert loses, this request is a repeat and must not call the engine.
3. Never retry a close. Not on a timeout, not on an error, not after a restart. Only reads (snapshot, replay, stream) may be retried.
4. A timeout means "unknown", not "failed". Find out what happened from the engine's events. Until then answer `pending`. After the deadline say `unconfirmed`, never guess: never a second close, never "not executed" unless the engine's version proves it.
5. Never say `live` when the engine stream is down. Say `stale`.
6. Never invent state. Everything sent to the app comes from an engine snapshot or an engine event.
7. Every close can be explained later. The row keeps what the trader saw, what was sent, what the engine answered, the final outcome and the times.

The reconnect decision is one pure function with a table (`src/decide.ts`): no network, no clock, no state. A new rule is a new row and a new test.

Tests required before a change is accepted:

- Unit tests for the decision table: each rule and the precedence.
- Integration test 1: the engine stream drops mid-change; the app converges by replay, with no snapshot.
- Integration test 2: the engine executes a close but its answer stalls; 20 requests with the same key arrive together; the engine got exactly one close and every request gets the final outcome.
- A test for every branch added. An assertion must be able to fail: check it by breaking the code once.
- `npm run typecheck` clean (strict mode).

What the agent may not do on its own:

- Add a runtime dependency. The runtime dependencies are exactly `fastify`, `zod` and `better-sqlite3`.
- Add a retry around the engine's close, anywhere.
- Change the rules or the HTTP answers without saying what changed and why.
- Change `src/` without saying first which file and why.
- Push, publish or change repository visibility.
- Use real credentials or real personal data. The mock covers everything.

How the author checks the work: test output shown as it is, failures and skips included; for each change, the bug or gap, the change, and the test that proves it; if the spec and the code disagree after a change, the spec is fixed in the same change.

## Global constraints (from the plan, local paths and the commit identity left out)

- Node >= 24. Erasable TypeScript only: no enums, no parameter properties, no namespaces. Imports use the `.ts` extension.
- Runtime dependencies are exactly `fastify`, `zod`, `better-sqlite3`. Dev: `typescript`, `@types/node`, `@types/better-sqlite3`. Anything else needs the author's agreement.
- The engine's close is called from exactly one place and is never retried. Only reads are retried.
- Every test is written first and seen failing. Every assertion must be able to fail.
- Each test boots its own mock and service on port 0 with a temp database; no fixed ports in tests.
- While working, run only the affected test file (`node --test test/<file>`). The full suite runs once, in the last task.
- Commit after every task. Never push, publish or change visibility.
- Defaults: `PORT` 3000, `TRADECORE_URL` `http://localhost:4010`, `DB_PATH` `positions.db`, `CLOSE_TIMEOUT_MS` 1500, `PENDING_WAIT_MS` 3000, `CLOSE_DEADLINE_MS` 30000. Buffer 1,000 events. Heartbeat 5 s. Backoff 0.1 s doubling to 5 s.

## Per task

1. A fresh implementer agent gets the task's brief from the plan. It asks if anything is unclear, writes each test first and sees it fail for the expected reason, implements, sees it pass, runs the type-check, commits, reviews its own diff and writes a report. It never dispatches its own reviewer.
2. A separate reviewer agent reviews the commit with these rules:
   - Do not trust the implementer's report.
   - Every assertion must be able to fail.
   - The engine's close is called from exactly one place and never retried.
   - Look for the design's anti-goals: a second engine close for one key; telling the trader something that may be false; code the author cannot explain line by line (the design adds: prefer fewer, plainer lines over cleverness).
3. Findings go back to the same implementer, who fixes them, re-runs the covering tests and appends a fix report. The review repeats until it passes.
4. After the last task, one review of the whole branch.
