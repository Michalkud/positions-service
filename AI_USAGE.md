# AI usage

Author: Michal Kudrnáč

I built this with Claude Code and Anthropic's Claude models, using the "superpowers" skills: brainstorming, a written design, a plan, a fresh test-first implementer and a reviewer agent per task with a fix loop, and a final whole-branch review.

The agent first built a study version from the brief alone, so I could learn the problem. I traced it under the Node debugger and discarded it. This repository started from an empty directory, spec first.

Before any code I decided: an unproven close ends `unconfirmed` with an alert, never "not executed" (D1); closing works in every stream state (D2); the must-haves plus rules 4, 5 and 7 (D3); Fastify, Zod and better-sqlite3 on Node 24 (D4). The agent worked from the design, the plan and `CLAUDE.md` ([docs/agent-instructions.md](docs/agent-instructions.md)).

Reviewers did not trust the implementer's report: they checked that every assertion can fail and that the engine's close has one caller, no retry.

Four mistakes mattered. The timeout judge called an executed close `rejected`, so a retry could close twice. Its first fix had a wrong rule (`units >= size` meant our full close) that came from the instructions, not the agent; the next review caught it. After a long restart, the deadline beat the event-log check and a provable close ended `unconfirmed`. A test named "retries with backoff" asserted nothing about the backoff. Also fixed: the mock wrote to an ended stream, a throwing listener hid events, numeric settings went unvalidated, and the mock mislabelled a partial close, which the 20-request test exposed.

I accepted one limit: engine events carry no request key, so another device's identical change looks like ours.

Next time I would write the design decisions for a timed-out close and the judge's truth table before implementing: the costliest findings were all there, where the instructions were vague.
