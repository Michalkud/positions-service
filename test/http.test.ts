import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { boot, closeReq, until } from './helpers.ts';

type Booted = Awaited<ReturnType<typeof boot>>;

async function setup(t: TestContext, opts: Parameters<typeof boot>[0] = {}) {
  const b = await boot(opts);
  t.after(() => b.stop());
  return b;
}

const body = { units: 1000, expected_version: 3 };
const close = (b: Booted, key: string | null, payload: unknown = body) => closeReq(b.url, 'acc_1', 'pos_77', key, payload);

// The engine's close times out and the account's stream is blocked, so the outcome stays unknown.
// With `executed` the close really runs on the engine first (its event never reaches us).
async function lostClose(b: Booted, executed: boolean) {
  const acc = await b.svc.accounts.get('acc_1');
  await until(() => acc.status === 'live');
  b.scenario.value = 'rate_limited';
  acc.reconnect();
  const original = b.svc.tc.close.bind(b.svc.tc);
  b.svc.tc.close = async (...args) => {
    if (executed) await original(...args);
    return { kind: 'timeout' };
  };
}

test('closed answers 200 with close_seq', async (t) => {
  const b = await setup(t);
  assert.deepEqual(await close(b, 'k1'), { http: 200, status: 'closed', close_seq: 1841, resolved_by: 'response' });
});

test('pending answers 202 with retry_after_ms', async (t) => {
  const b = await setup(t, { pendingWaitMs: 50 });
  await lostClose(b, false);
  assert.deepEqual(await close(b, 'k1'), { http: 202, status: 'pending', retry_after_ms: 1000 });
});

test('rejected answers 409 with current and as_of_seq', async (t) => {
  const b = await setup(t);
  const res = await close(b, 'k1', { units: 1000, expected_version: 2 });
  assert.equal(res.http, 409);
  assert.equal(res.status, 'rejected');
  assert.equal(res.error, 'VERSION_MISMATCH');
  assert.equal(res.as_of_seq, 1840);
  assert.equal((res.current as { version: number }).version, 3);
  assert.equal(res.current_version, 3);
});

test('market closed answers 422 with only status and error', async (t) => {
  const b = await setup(t);
  await b.svc.accounts.get('acc_1'); // so the scenario refuses the close, not the first snapshot
  b.scenario.value = 'market_closed';
  assert.deepEqual(await close(b, 'k1'), { http: 422, status: 'rejected', error: 'MARKET_CLOSED' });
});

test('an oversized partial close answers 422 INVALID_UNITS in the same shape', async (t) => {
  const b = await setup(t);
  // pos_77 has 10000 units in the mock's seed
  assert.deepEqual(await close(b, 'k1', { units: 20000, expected_version: 3 }), { http: 422, status: 'rejected', error: 'INVALID_UNITS' });
});

test('an engine failure answers 502 not_executed', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'close_error';
  assert.deepEqual(await close(b, 'k1'), { http: 502, status: 'not_executed', error: 'INTERNAL' });
});

test('executed but never seen answers 409 unconfirmed after the deadline', async (t) => {
  const b = await setup(t, { deadlineMs: 300 });
  await lostClose(b, true);
  const res = await close(b, 'k1');
  assert.equal(res.http, 409);
  assert.equal(res.status, 'unconfirmed');
  assert.equal(res.error, 'UNCONFIRMED');
});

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

test('bad requests answer 400 before anything is stored or sent', async (t) => {
  const b = await setup(t);
  assert.deepEqual(await close(b, null), { http: 400, error: 'IDEMPOTENCY_KEY_REQUIRED' });
  assert.deepEqual(await close(b, ''), { http: 400, error: 'IDEMPOTENCY_KEY_REQUIRED' });
  assert.deepEqual(await close(b, 'k2', { units: 0, expected_version: 3 }), { http: 400, error: 'INVALID_BODY' });
  assert.deepEqual(await close(b, 'k3', 'not json'), { http: 400, error: 'INVALID_BODY' });
  assert.equal(b.mock.stats.closeCalls, 0);
  for (const key of ['k2', 'k3']) assert.equal(b.svc.store.get(key), undefined);
});

test('an unreachable engine answers 503, then the same key works', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'rate_limited';
  assert.deepEqual(await close(b, 'k1'), { http: 503, error: 'UPSTREAM_UNAVAILABLE' });
  assert.equal(b.svc.store.get('k1'), undefined);
  b.scenario.value = 'none';
  assert.deepEqual(await close(b, 'k1'), { http: 200, status: 'closed', close_seq: 1841, resolved_by: 'response' });
});

test('an unexpected error answers 500 INTERNAL and is logged', async (t) => {
  const lines: object[] = [];
  const b = await setup(t, { log: (line) => lines.push(line) });
  b.svc.closes.close = async () => {
    throw new Error('boom');
  };
  assert.deepEqual(await close(b, 'k1'), { http: 500, error: 'INTERNAL' });
  assert.equal(lines.length, 1);
});

test('an unknown route answers 404 NOT_FOUND', async (t) => {
  const b = await setup(t);
  const res = await fetch(`${b.url}/v1/nothing`);
  assert.equal(res.status, 404);
  assert.deepEqual(await res.json(), { error: 'NOT_FOUND' });
});

test('stop waits for a running close, which finishes against an open database', async (t) => {
  const b = await boot({ pendingWaitMs: 5000, closeTimeoutMs: 200 });
  await lostClose(b, false);
  const running = close(b, 'k1');
  await until(() => b.svc.store.get('k1')?.status === 'unknown');
  await b.stop();
  assert.equal((await running).http, 202);
});

// A POST over the given agent, so the connection is kept alive as an app's would be.
const keepAlivePost = (url: string, agent: http.Agent, key: string) =>
  new Promise<{ status: number; body: Record<string, unknown> }>((resolve, reject) => {
    const req = http.request(`${url}/v1/accounts/acc_1/positions/pos_77/close`, {
      method: 'POST', agent, headers: { 'content-type': 'application/json', 'idempotency-key': key },
    }, (res) => {
      let text = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => (text += chunk));
      res.on('end', () => resolve({ status: res.statusCode ?? 0, body: JSON.parse(text) }));
    });
    req.on('error', reject);
    req.end(JSON.stringify(body));
  });

test('stop does not wait for the keep-alive timeout of a connection whose close was in flight', { timeout: 10000 }, async (t) => {
  const b = await boot();
  const agent = new http.Agent({ keepAlive: true });
  t.after(async () => {
    agent.destroy();
    await b.mock.stop();
  });
  const gate = Promise.withResolvers<void>();
  let sent = false;
  const original = b.svc.tc.close.bind(b.svc.tc);
  b.svc.tc.close = async (...args) => {
    const reply = await original(...args);
    sent = true;
    await gate.promise; // the engine's answer is held until stop() has begun
    return reply;
  };
  const answered = keepAlivePost(b.url, agent, 'k1');
  await until(() => sent);
  const stopped = b.svc.stop();
  // By now app.close() has closed the connections that were idle when it began; ours becomes idle only after.
  await sleep(100);
  gate.resolve();
  const released = Date.now();
  await stopped;
  assert.ok(Date.now() - released < 3000, `stop took ${Date.now() - released} ms after the engine answered`);
  assert.deepEqual(await answered, { status: 200, body: { status: 'closed', close_seq: 1841, resolved_by: 'response' } });
});
