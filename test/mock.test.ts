import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { startMock } from '../mock/tradecore.ts';

let mock: Awaited<ReturnType<typeof startMock>>;
before(async () => {
  mock = await startMock();
});
after(() => mock.stop());

let n = 0;
// A fresh account per test keeps the tests independent.
const newAccount = () => `acc_t${++n}`;

const get = (path: string, headers: Record<string, string> = {}) =>
  fetch(mock.url + path, { headers });
const close = (id: string, body: object, headers: Record<string, string> = {}) =>
  fetch(`${mock.url}/v1/positions/${id}/close`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });

test('snapshot returns as_of_seq 1840 and the two seed positions', async () => {
  const acc = newAccount();
  const snap = await (await get(`/v1/accounts/${acc}/positions`)).json();
  assert.equal(snap.as_of_seq, 1840);
  assert.deepEqual(snap.positions.map((p: { position_id: string }) => p.position_id).sort(), ['pos_12', 'pos_77']);
});

test('inject MODIFY_SL gives seq 1841 and version 4, and replay returns it', async () => {
  const acc = newAccount();
  const ev = mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  assert.equal(ev.seq, 1841);
  assert.equal(ev.type, 'POSITION_MODIFIED');
  assert.equal(ev.type === 'POSITION_MODIFIED' && ev.position.version, 4);
  const replay = await (await get(`/v1/accounts/${acc}/events?after_seq=1840`)).json();
  assert.equal(replay.head_seq, 1841);
  assert.deepEqual(replay.events, [ev]);
});

test('replay_gone answers 410 REPLAY_WINDOW_EXCEEDED', async () => {
  const res = await get(`/v1/accounts/${newAccount()}/events?after_seq=1840`, {
    'x-mock-scenario': 'replay_gone',
  });
  assert.equal(res.status, 410);
  assert.equal((await res.json()).error, 'REPLAY_WINDOW_EXCEEDED');
});

test('full close executes once, the identical repeat is 404', async () => {
  const acc = newAccount();
  const body = { account_id: acc, units: 'ALL', expected_version: 5 };
  const first = await close('pos_12', body);
  assert.equal(first.status, 200);
  const ok = await first.json();
  assert.equal(ok.status, 'CLOSED');
  assert.equal(ok.close_seq, 1841);
  const second = await close('pos_12', body);
  assert.equal(second.status, 404);
  assert.equal((await second.json()).error, 'POSITION_NOT_FOUND');
});

test('a repeated partial close executes twice', async () => {
  const acc = newAccount();
  const a = await close('pos_77', { account_id: acc, units: 2000, expected_version: 3 });
  assert.equal(a.status, 200);
  const b = await close('pos_77', { account_id: acc, units: 2000, expected_version: 4 });
  assert.equal(b.status, 200);
  const snap = await (await get(`/v1/accounts/${acc}/positions`)).json();
  const pos = snap.positions.find((p: { position_id: string }) => p.position_id === 'pos_77');
  assert.equal(pos.units, 6000);
  assert.equal(pos.version, 5);
});

// The service's resolver tells its own close from others' by these reasons (Task 7).
test('a close through the route logs PARTIAL_CLOSE for a partial and CLIENT for ALL', async () => {
  const acc = newAccount();
  await close('pos_77', { account_id: acc, units: 1000, expected_version: 3 });
  await close('pos_12', { account_id: acc, units: 'ALL', expected_version: 5 });
  const replay = await (await get(`/v1/accounts/${acc}/events?after_seq=1840`)).json();
  assert.deepEqual(
    replay.events.map((e: { type: string; reason: string }) => [e.type, e.reason]),
    [['POSITION_MODIFIED', 'PARTIAL_CLOSE'], ['POSITION_CLOSED', 'CLIENT']],
  );
});

test('a numeric close of the whole size logs POSITION_CLOSED with reason CLIENT', async () => {
  const acc = newAccount();
  await close('pos_77', { account_id: acc, units: 10000, expected_version: 3 });
  const replay = await (await get(`/v1/accounts/${acc}/events?after_seq=1840`)).json();
  assert.deepEqual(replay.events.map((e: { type: string; reason: string }) => [e.type, e.reason]), [['POSITION_CLOSED', 'CLIENT']]);
});

test('wrong version is 409 with current_version', async () => {
  const res = await close('pos_77', { account_id: newAccount(), units: 'ALL', expected_version: 2 });
  assert.equal(res.status, 409);
  assert.deepEqual(await res.json(), { error: 'VERSION_MISMATCH', current_version: 3 });
});

test('close_error answers 500 and leaves units unchanged', async () => {
  const acc = newAccount();
  const res = await close(
    'pos_77',
    { account_id: acc, units: 2000, expected_version: 3 },
    { 'x-mock-scenario': 'close_error' },
  );
  assert.equal(res.status, 500);
  const snap = await (await get(`/v1/accounts/${acc}/positions`)).json();
  const pos = snap.positions.find((p: { position_id: string }) => p.position_id === 'pos_77');
  assert.equal(pos.units, 10000);
  assert.equal(snap.as_of_seq, 1840);
});

test('market_closed answers 422 and does not execute', async () => {
  const acc = newAccount();
  const res = await close(
    'pos_12',
    { account_id: acc, units: 'ALL', expected_version: 5 },
    { 'x-mock-scenario': 'market_closed' },
  );
  assert.equal(res.status, 422);
  assert.equal((await res.json()).error, 'MARKET_CLOSED');
  assert.equal((await (await get(`/v1/accounts/${acc}/positions`)).json()).positions.length, 2);
});

test('rate_limited answers 429 with Retry-After 2', async () => {
  const res = await get(`/v1/accounts/${newAccount()}/positions`, { 'x-mock-scenario': 'rate_limited' });
  assert.equal(res.status, 429);
  assert.equal(res.headers.get('retry-after'), '2');
});

test('close_timeout executes the close but stalls the response', async () => {
  const slow = await startMock({ stallMs: 300 });
  try {
    const acc = newAccount();
    const t0 = Date.now();
    const res = await fetch(`${slow.url}/v1/positions/pos_12/close`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-mock-scenario': 'close_timeout' },
      body: JSON.stringify({ account_id: acc, units: 'ALL', expected_version: 5 }),
    });
    assert.equal(res.status, 200);
    assert.ok(Date.now() - t0 >= 300);
    const snap = await (await fetch(`${slow.url}/v1/accounts/${acc}/positions`)).json();
    assert.equal(snap.positions.length, 1);
  } finally {
    await slow.stop();
  }
});

test('stats count calls', async () => {
  const before = { ...mock.stats };
  await get(`/v1/accounts/${newAccount()}/positions`);
  await get(`/v1/accounts/${newAccount()}/events?after_seq=1840`);
  await close('pos_77', { account_id: newAccount(), units: 'ALL', expected_version: 3 });
  assert.equal(mock.stats.snapshotCalls, before.snapshotCalls + 1);
  assert.equal(mock.stats.replayCalls, before.replayCalls + 1);
  assert.equal(mock.stats.closeCalls, before.closeCalls + 1);
  const viaHttp = await (await get('/mock/stats')).json();
  assert.deepEqual(viaHttp, mock.stats);
});

// Reads SSE text until `until` matches or the stream ends.
async function readStream(res: Response, until: (text: string) => boolean): Promise<string> {
  const reader = res.body!.getReader();
  const decoder = new TextDecoder();
  let text = '';
  while (!until(text)) {
    const { done, value } = await reader.read();
    if (done) break;
    text += decoder.decode(value, { stream: true });
  }
  await reader.cancel();
  return text;
}

test('stream delivers an injected event with id 1841', async () => {
  const acc = newAccount();
  const res = await get(`/v1/accounts/${acc}/events/stream?after_seq=1840`);
  assert.equal(res.headers.get('content-type'), 'text/event-stream');
  const ev = mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  const text = await readStream(res, (t) => t.includes('\n\n'));
  assert.ok(text.includes('id: 1841\n'));
  assert.ok(text.includes(`data: ${JSON.stringify(ev)}`));
});

test('stream_drop closes the stream after 3 events, all flushed', async () => {
  const acc = newAccount();
  const res = await get(`/v1/accounts/${acc}/events/stream?after_seq=1840`, {
    'x-mock-scenario': 'stream_drop',
  });
  for (let i = 0; i < 4; i++) mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  const text = await readStream(res, () => false);
  assert.deepEqual([...text.matchAll(/^id: (\d+)$/gm)].map((m) => m[1]), ['1841', '1842', '1843']);
});

test('seq_gap skips the 2nd event', async () => {
  const acc = newAccount();
  const res = await get(`/v1/accounts/${acc}/events/stream?after_seq=1840`, {
    'x-mock-scenario': 'seq_gap',
  });
  for (let i = 0; i < 3; i++) mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  const text = await readStream(res, (t) => t.includes('id: 1843'));
  assert.deepEqual([...text.matchAll(/^id: (\d+)$/gm)].map((m) => m[1]), ['1841', '1843']);
  const replay = await (await get(`/v1/accounts/${acc}/events?after_seq=1840`)).json();
  assert.equal(replay.events.length, 3);
});

test('duplicate resends the last 2 events after the 3rd', async () => {
  const acc = newAccount();
  const res = await get(`/v1/accounts/${acc}/events/stream?after_seq=1840`, {
    'x-mock-scenario': 'duplicate',
  });
  for (let i = 0; i < 3; i++) mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  const text = await readStream(res, (t) => (t.match(/^id: /gm) ?? []).length >= 5);
  assert.deepEqual(
    [...text.matchAll(/^id: (\d+)$/gm)].map((m) => m[1]),
    ['1841', '1842', '1843', '1842', '1843'],
  );
});

test('stream_drop with a long backlog ends cleanly after 3 events', async () => {
  const acc = newAccount();
  for (let i = 0; i < 5; i++) mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  const res = await get(`/v1/accounts/${acc}/events/stream?after_seq=1840`, {
    'x-mock-scenario': 'stream_drop',
  });
  const text = await readStream(res, () => false);
  assert.deepEqual([...text.matchAll(/^id: (\d+)$/gm)].map((m) => m[1]), ['1841', '1842', '1843']);
  assert.equal((await get(`/v1/accounts/${acc}/positions`)).status, 200);
});

test('partial close and order trigger inject emit the right events', () => {
  const acc = newAccount();
  const partial = mock.inject(acc, { type: 'PARTIAL_CLOSE', position_id: 'pos_77', units: 4000 });
  assert.equal(partial.type === 'POSITION_MODIFIED' && partial.position.units, 6000);
  const opened = mock.inject(acc, { type: 'ORDER_TRIGGERED' });
  assert.equal(opened.type, 'POSITION_OPENED');
  assert.equal(opened.reason, 'ORDER_TRIGGERED');
  const stop = mock.inject(acc, { type: 'STOP_LOSS_HIT', position_id: 'pos_12' });
  assert.equal(stop.type, 'POSITION_CLOSED');
  assert.equal(stop.reason, 'STOP_LOSS');
});
