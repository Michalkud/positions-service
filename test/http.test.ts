import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { boot, closeReq, until } from './helpers.ts';

type Booted = Awaited<ReturnType<typeof boot>>;

async function setup(t: TestContext, opts: Parameters<typeof boot>[0] = {}) {
  const b = await boot(opts);
  t.after(() => b.stop());
  return b;
}

const body = { units: 1000, expected_version: 3 };
const close = (b: Booted, key: string | null, payload: unknown = body) => closeReq(b.url, 'acc_1', 'pos_77', key, payload);

test('integration test 2 over HTTP: 20 concurrent closes with one key, one engine close, one final outcome', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'close_timeout'; // the engine closes at once but answers after our 300 ms close timeout
  const payload = { units: 5000, expected_version: 3 };
  let answers = await Promise.all(Array.from({ length: 20 }, () => close(b, 'k1', payload)));
  // A request answered pending asks again with the same key, as the app would, until the outcome is final.
  for (let round = 0; round < 5 && answers.some((a) => a.http === 202); round++) {
    answers = await Promise.all(answers.map((a) => (a.http === 202 ? close(b, 'k1', payload) : a)));
  }
  assert.equal(b.mock.stats.closeCalls, 1);
  for (const a of answers) assert.deepEqual(a, { http: 200, status: 'closed', close_seq: 1841, resolved_by: 'event_log' });
});

test('the same key with another body answers 422 IDEMPOTENCY_KEY_REUSED', async (t) => {
  const b = await setup(t);
  assert.equal((await close(b, 'k1')).http, 200);
  assert.deepEqual(await close(b, 'k1', { units: 2000, expected_version: 3 }), { http: 422, error: 'IDEMPOTENCY_KEY_REUSED' });
  assert.equal(b.mock.stats.closeCalls, 1);
});

