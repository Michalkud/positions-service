import { test, after, before } from 'node:test';
import assert from 'node:assert/strict';
import { startMock } from '../mock/tradecore.ts';
import { TradeCore, ReplayGone, UpstreamError } from '../src/tradecore.ts';
import { until } from './helpers.ts';

let mock: Awaited<ReturnType<typeof startMock>>;
before(async () => {
  mock = await startMock({ stallMs: 3000 });
});
after(() => mock.stop());

let n = 0;
const newAccount = () => `acc_tc${++n}`;
const withScenario = (s: string) => new TradeCore(mock.url, { closeTimeoutMs: 100, headers: () => ({ 'x-mock-scenario': s }) });
const plain = () => new TradeCore(mock.url);

test('snapshot parses positions and as_of_seq', async () => {
  const snap = await plain().snapshot(newAccount());
  assert.equal(snap.as_of_seq, 1840);
  assert.deepEqual(snap.positions.map((p) => p.position_id).sort(), ['pos_12', 'pos_77']);
});

test('rate limited snapshot rejects with UpstreamError 429', async () => {
  await assert.rejects(withScenario('rate_limited').snapshot(newAccount()), (err) => {
    assert.ok(err instanceof UpstreamError);
    assert.equal(err.status, 429);
    return true;
  });
});

test('replay returns the events after a seq', async () => {
  const acc = newAccount();
  const ev = mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  assert.deepEqual(await plain().replay(acc, 1840), [ev]);
});

test('replay_gone rejects with ReplayGone', async () => {
  await assert.rejects(withScenario('replay_gone').replay(newAccount(), 1840), ReplayGone);
});

test('openStream yields an injected event and ends cleanly on abort', async () => {
  const acc = newAccount();
  const ev = mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  const ctrl = new AbortController();
  const stream = plain().openStream(acc, 1840, ctrl.signal);
  const first = await stream.next();
  assert.deepEqual(first.value, ev);
  const live = mock.inject(acc, { type: 'OPEN_RANDOM' });
  assert.deepEqual((await stream.next()).value, live);
  ctrl.abort();
  assert.equal((await stream.next()).done, true);
});

test('openStream returns normally when the server ends the stream', async () => {
  const acc = newAccount();
  const ctrl = new AbortController();
  const stream = withScenario('stream_drop').openStream(acc, 1840, ctrl.signal);
  const seen: number[] = [];
  const pending = (async () => {
    for await (const ev of stream) seen.push(ev.seq);
  })();
  // Give the stream time to connect, then feed three events; the third makes the mock end it.
  await new Promise((r) => setTimeout(r, 100));
  for (let i = 0; i < 3; i++) mock.inject(acc, { type: 'OPEN_RANDOM' });
  await pending;
  assert.deepEqual(seen, [1841, 1842, 1843]);
});

test('openStream throws UpstreamError when not 200', async () => {
  const stream = withScenario('rate_limited').openStream(newAccount(), 1840, new AbortController().signal);
  await assert.rejects(stream.next(), (err) => err instanceof UpstreamError && err.status === 429);
});

test('openStream calls onOpen once when the stream opens, before any event', async () => {
  const acc = newAccount();
  const ctrl = new AbortController();
  let opened = 0;
  const stream = plain().openStream(acc, 1840, ctrl.signal, () => opened++);
  const first = stream.next();
  await until(() => opened === 1);
  const ev = mock.inject(acc, { type: 'MODIFY_SL', position_id: 'pos_77' });
  assert.deepEqual((await first).value, ev);
  assert.equal(opened, 1);
  ctrl.abort();
  assert.equal((await stream.next()).done, true);
});

test('openStream does not call onOpen when not 200', async () => {
  let opened = 0;
  const stream = withScenario('rate_limited').openStream(newAccount(), 1840, new AbortController().signal, () => opened++);
  await assert.rejects(stream.next(), UpstreamError);
  assert.equal(opened, 0);
});

test('openStream calls onActivity for heartbeats, before any event', async (t) => {
  const fast = await startMock({ heartbeatMs: 20 });
  const ctrl = new AbortController();
  t.after(async () => {
    ctrl.abort(); // first, so a failing test leaves no stream reading from a stopped mock
    await fast.stop();
  });
  let activity = 0;
  const stream = new TradeCore(fast.url).openStream(newAccount(), 1840, ctrl.signal, undefined, () => activity++);
  const first = stream.next();
  await until(() => activity >= 3); // only heartbeats: nothing was injected
  assert.equal(fast.stats.heartbeats >= 3, true);
  ctrl.abort();
  assert.equal((await first).done, true);
});

test('a caller signal cancels snapshot and replay reads', async () => {
  const ctrl = new AbortController();
  const before = mock.stats.snapshotCalls;
  const started = Date.now();
  const slow = withScenario('slow_snapshot').snapshot(newAccount(), ctrl.signal); // the mock holds it 3 s
  await until(() => mock.stats.snapshotCalls === before + 1);
  ctrl.abort();
  await assert.rejects(slow, UpstreamError);
  assert.ok(Date.now() - started < 1000, `snapshot took ${Date.now() - started} ms`);
  await assert.rejects(plain().replay(newAccount(), 1840, ctrl.signal), UpstreamError);
});

test('close returns the response, then 404 for the gone position', async () => {
  const acc = newAccount();
  const tc = plain();
  const body = { account_id: acc, units: 'ALL' as const, expected_version: 3 };
  const first = await tc.close('pos_77', body);
  assert.equal(first.kind, 'response');
  assert.equal(first.kind === 'response' && first.status, 200);
  assert.equal(first.kind === 'response' && first.body.status, 'CLOSED');
  const second = await tc.close('pos_77', body);
  assert.equal(second.kind === 'response' && second.status, 404);
});

test('close_timeout gives kind timeout in under 1 s, one engine call', async () => {
  const before = mock.stats.closeCalls;
  const started = Date.now();
  const reply = await withScenario('close_timeout').close('pos_77', { account_id: newAccount(), units: 'ALL', expected_version: 3 });
  assert.deepEqual(reply, { kind: 'timeout' });
  assert.ok(Date.now() - started < 1000);
  assert.equal(mock.stats.closeCalls - before, 1);
});

test('close against a dead port is a timeout', async () => {
  const dead = await startMock();
  const url = dead.url;
  await dead.stop();
  const reply = await new TradeCore(url, { closeTimeoutMs: 100 }).close('pos_77', { account_id: 'a', units: 'ALL', expected_version: 3 });
  assert.deepEqual(reply, { kind: 'timeout' });
});
