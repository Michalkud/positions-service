import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { startMock } from '../mock/tradecore.ts';
import { TradeCore, UpstreamError } from '../src/tradecore.ts';
import { Account, Accounts, applyEvent } from '../src/account.ts';
import type { EngineEvent, Position, StreamMessage } from '../src/types.ts';
import { until } from './helpers.ts';

// Each test gets its own mock; `requests` counts engine requests (snapshot 1, then one per stream open).
async function setup(t: TestContext, initial = 'none', opts: { heartbeatMs?: number; heartbeatTimeoutMs?: number } = {}) {
  const mock = await startMock({ heartbeatMs: opts.heartbeatMs });
  const ctx = { mock, scenario: initial, requests: 0, refusedAt: [] as number[], accounts: null as unknown as Accounts };
  const tc = new TradeCore(mock.url, {
    headers: () => {
      ctx.requests++;
      if (ctx.scenario === 'rate_limited') ctx.refusedAt.push(Date.now());
      return { 'x-mock-scenario': ctx.scenario };
    },
  });
  ctx.accounts = new Accounts(tc, { heartbeatTimeoutMs: opts.heartbeatTimeoutMs });
  // Stop the pumps before the mock, so a leaked stream cannot hide behind closeAllConnections.
  t.after(async () => {
    await ctx.accounts.stopAll();
    await mock.stop();
  });
  return ctx;
}

test('start takes the snapshot, then the stream opens and the status goes live', async (t) => {
  const { accounts } = await setup(t);
  const acc = await accounts.get('acc_1001');
  assert.equal(acc.head, 1840);
  assert.deepEqual([...acc.positions.keys()].sort(), ['pos_12', 'pos_77']);
  assert.equal(acc.status, 'resyncing');
  await until(() => acc.status === 'live');
});

test('events after head are applied, buffered and found for the resolver', async (t) => {
  const { mock, accounts } = await setup(t);
  const acc = await accounts.get('acc_1001');
  assert.equal(acc.oldest, 1841);
  assert.equal(acc.covers(1839), false);

  mock.inject('acc_1001', { type: 'MODIFY_SL', position_id: 'pos_77' });
  await until(() => acc.head === 1841);
  assert.equal(acc.positions.get('pos_77')?.version, 4);
  assert.deepEqual(acc.eventsFor('pos_77', 1840).map((e) => e.seq), [1841]);
  assert.deepEqual(acc.eventsFor('pos_77', 1841), []);
  assert.deepEqual(acc.eventsFor('pos_12', 1840), []);
  assert.equal(acc.covers(1840), true);
  assert.equal(acc.covers(1839), false);
  assert.equal(acc.oldest, 1841);

  mock.inject('acc_1001', { type: 'STOP_LOSS_HIT', position_id: 'pos_12' });
  await until(() => acc.head === 1842);
  assert.equal(acc.positions.has('pos_12'), false);
  assert.equal(acc.positions.size, 1);
});

test('duplicates are dropped and counted (rule 6)', async (t) => {
  const { mock, accounts } = await setup(t, 'duplicate');
  const acc = await accounts.get('acc_1002');
  await until(() => acc.status === 'live');
  for (let i = 0; i < 3; i++) mock.inject('acc_1002', { type: 'OPEN_RANDOM' });
  // head reaches 1843 before the re-sent events arrive, so wait on the counter.
  await until(() => acc.metrics.dropped === 2);
  assert.equal(acc.head, 1843);
  assert.equal(acc.positions.size, 5);
});

test('applyEvent ignores a close for a position it does not hold', () => {
  const pos: Position = {
    position_id: 'pos_1', instrument: 'EUR_USD', side: 'BUY', units: 1, open_price: '1.0',
    stop_loss: null, take_profit: null, version: 1, opened_at: '2026-11-13T09:00:00.000Z',
  };
  const positions = new Map([[pos.position_id, pos]]);
  const ev: EngineEvent = {
    type: 'POSITION_CLOSED', seq: 5, account_id: 'a', reason: 'CLIENT', occurred_at: '2026-11-13T09:00:00.000Z',
    position_id: 'pos_missing', version: 2, closed_units: 1, close_price: '1.0',
  };
  applyEvent(positions, ev);
  assert.deepEqual([...positions.entries()], [['pos_1', pos]]);
});

test('onEvent fires once per applied event and not after unsubscribe', async (t) => {
  const { mock, accounts } = await setup(t);
  const acc = await accounts.get('acc_1003');
  const seen: number[] = [];
  const unsubscribe = acc.onEvent((ev) => seen.push(ev.seq));
  mock.inject('acc_1003', { type: 'OPEN_RANDOM' });
  await until(() => acc.head === 1841);
  assert.deepEqual(seen, [1841]);
  unsubscribe();
  mock.inject('acc_1003', { type: 'OPEN_RANDOM' });
  await until(() => acc.head === 1842);
  assert.deepEqual(seen, [1841]);
});

test('a failed start is not cached; the next get starts again', async (t) => {
  const ctx = await setup(t, 'rate_limited');
  await assert.rejects(ctx.accounts.get('acc_1004'), (err) => err instanceof UpstreamError && err.status === 429);
  ctx.scenario = 'none';
  const acc = await ctx.accounts.get('acc_1004');
  assert.equal(acc.head, 1840);
  assert.equal(ctx.mock.stats.snapshotCalls, 1); // the 429 is answered before the route counts
});

test('concurrent gets share one start', async (t) => {
  const { mock, accounts } = await setup(t);
  const [a, b] = await Promise.all([accounts.get('acc_1005'), accounts.get('acc_1005')]);
  assert.equal(a, b);
  assert.equal(await accounts.get('acc_1005'), a);
  assert.equal(mock.stats.snapshotCalls, 1);
});

test('reconnect opens a new stream in the same pump and events keep arriving', async (t) => {
  const ctx = await setup(t);
  const acc = await ctx.accounts.get('acc_1006');
  await until(() => acc.status === 'live');
  assert.equal(ctx.requests, 2);
  const seen: number[] = [];
  acc.onEvent((ev) => seen.push(ev.seq));

  acc.reconnect();
  await until(() => ctx.requests === 3);
  ctx.mock.inject('acc_1006', { type: 'MODIFY_SL', position_id: 'pos_77' });
  await until(() => acc.head === 1841);
  assert.deepEqual(seen, [1841]);
  assert.equal(acc.metrics.dropped, 0); // a second live stream would deliver 1841 twice
  assert.equal(ctx.requests, 3);
});

test('a refused stream is retried with backoff and events from the outage arrive', async (t) => {
  const ctx = await setup(t);
  const acc = await ctx.accounts.get('acc_1008');
  await until(() => acc.status === 'live');
  ctx.scenario = 'rate_limited';
  acc.reconnect();
  // reconnect() reopens at once; after each refusal the wait starts at 0.1 s and doubles.
  await until(() => ctx.refusedAt.length >= 3);
  const [first, second, third] = ctx.refusedAt;
  assert.ok(second - first >= 90, `first wait ${second - first} ms`);
  assert.ok(third - second >= 190, `second wait ${third - second} ms`);
  ctx.mock.inject('acc_1008', { type: 'OPEN_RANDOM' });
  ctx.scenario = 'none';
  await until(() => acc.head === 1841);
});

test('a throwing listener neither starves the others nor breaks the stream', async (t) => {
  const ctx = await setup(t);
  const acc = await ctx.accounts.get('acc_1009');
  await until(() => acc.status === 'live');
  const seen: number[] = [];
  acc.onEvent(() => {
    throw new Error('bad listener');
  });
  acc.onEvent((ev) => seen.push(ev.seq));
  ctx.mock.inject('acc_1009', { type: 'OPEN_RANDOM' });
  await until(() => acc.head === 1841);
  ctx.mock.inject('acc_1009', { type: 'OPEN_RANDOM' });
  await until(() => acc.head === 1842);
  assert.deepEqual(seen, [1841, 1842]);
  assert.equal(acc.metrics.listenerErrors, 2);
  assert.equal(ctx.requests, 2); // snapshot and the one stream: no reconnect
});

test('a second start is refused and starts no second pump', async (t) => {
  const ctx = await setup(t);
  const acc = await ctx.accounts.get('acc_1010');
  await until(() => acc.status === 'live');
  await assert.rejects(acc.start(), /already started/);
  assert.equal(ctx.requests, 2);
});

test('after stop nothing is applied', async (t) => {
  const { mock, accounts } = await setup(t);
  const other = new Accounts(new TradeCore(mock.url));
  t.after(() => other.stopAll());
  const stopped = await accounts.get('acc_1007');
  const running = await other.get('acc_1007');
  await until(() => stopped.status === 'live' && running.status === 'live');

  stopped.stop();
  mock.inject('acc_1007', { type: 'OPEN_RANDOM' });
  await until(() => running.head === 1841);
  assert.equal(stopped.head, 1840);
});

test('stop lets the process exit', async () => {
  const script = `
    import { startMock } from './mock/tradecore.ts';
    import { TradeCore } from './src/tradecore.ts';
    import { Accounts } from './src/account.ts';
    const mock = await startMock();
    const accounts = new Accounts(new TradeCore(mock.url));
    const acc = await accounts.get('acc_exit');
    while (acc.status !== 'live') await new Promise((r) => setTimeout(r, 10));
    await accounts.stopAll();
    await mock.stop();
  `;
  // A pump that keeps reconnecting would keep the child alive until the timeout kills it.
  await promisify(execFile)(process.execPath, ['--input-type=module', '-e', script], {
    cwd: new URL('..', import.meta.url),
    timeout: 5000,
  });
});

// Status messages as a subscriber sees them, starting with the one subscribe() sends.
function statusesOf(acc: Account, all: StreamMessage[] = []): StreamMessage[] {
  const seen: StreamMessage[] = [];
  acc.subscribe(null, null, (m) => {
    all.push(m);
    if (m.type === 'status') seen.push(m);
  });
  return seen;
}

const opened = (seq: number): EngineEvent => ({
  type: 'POSITION_OPENED', seq, account_id: 'acc_stub', reason: 'CLIENT', occurred_at: '2026-11-29T00:00:00.000Z',
  position: {
    position_id: `pos_s${seq}`, instrument: 'EUR_USD', side: 'BUY', units: 1, open_price: '1.0',
    stop_loss: null, take_profit: null, version: 1, opened_at: '2026-11-29T00:00:00.000Z',
  },
});

// An engine stand-in with exact control over the order of things. Snapshots answer the next seq of
// `snapshots` (1840 for the start). The first stream opens, waits for release(), yields `events`, then either
// ends (the engine went away while a gap was filled) or sends a heartbeat and stays open. Later streams
// connect but stay silent and never open, so the account stays as the first stream left it.
// A replay answering null hangs until the caller's signal aborts it.
function stubEngine(opts: { events: number[]; replay: (after: number) => number[] | null; snapshots?: number[]; thenEnd: boolean }) {
  const calls = { snapshot: 0, replay: [] as number[], opens: 0, cancelled: 0 };
  const snapshots = [1840, ...(opts.snapshots ?? [])];
  let release = () => {};
  const released = new Promise<void>((resolve) => (release = resolve));
  const aborted = (signal: AbortSignal) => new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
  const tc = {
    async snapshot() {
      return { as_of_seq: snapshots[calls.snapshot++], positions: [] };
    },
    async replay(_id: string, after: number, signal?: AbortSignal) {
      calls.replay.push(after);
      const seqs = opts.replay(after);
      if (seqs === null) {
        await aborted(signal as AbortSignal); // without a signal this throws, and `cancelled` stays 0
        calls.cancelled++;
        throw new Error('aborted');
      }
      return seqs.map(opened);
    },
    async *openStream(_id: string, _after: number, signal: AbortSignal, onOpen?: () => void, onActivity?: () => void) {
      if (calls.opens++ > 0) return void (await aborted(signal));
      onOpen?.();
      await released;
      for (const seq of opts.events) yield opened(seq);
      if (opts.thenEnd) return;
      onActivity?.();
      await aborted(signal);
    },
  };
  return { tc: tc as unknown as TradeCore, calls, release };
}

async function stubAccount(t: TestContext, engine: ReturnType<typeof stubEngine>) {
  const acc = new Account('acc_stub', engine.tc);
  t.after(() => acc.stop());
  await acc.start();
  await until(() => acc.status === 'live');
  return acc;
}

test('a stream that ends while a gap is filled goes from resyncing to stale, never live in between', async (t) => {
  const engine = stubEngine({ events: [1841, 1843], replay: () => [1842, 1843], thenEnd: true });
  const acc = await stubAccount(t, engine);
  const statuses = statusesOf(acc);
  engine.release();
  await until(() => statuses.length >= 3 && engine.calls.opens === 2);
  assert.deepEqual(statuses, [
    { type: 'status', status: 'live' },
    { type: 'status', status: 'resyncing', reason: 'upstream_gap' },
    { type: 'status', status: 'stale', reason: 'upstream_unavailable' },
  ]);
  assert.equal(acc.head, 1843); // the fill itself was applied
});

test('after a gap fill the account is live again once the stream is heard from', async (t) => {
  const engine = stubEngine({ events: [1841, 1843], replay: () => [1842, 1843], thenEnd: false });
  const acc = await stubAccount(t, engine);
  const statuses = statusesOf(acc);
  engine.release();
  await until(() => statuses.length === 3);
  assert.deepEqual(statuses.map((m) => m.type === 'status' && m.status), ['live', 'resyncing', 'live']);
  assert.equal(engine.calls.opens, 1);
});

test('a gap is filled page by page up to the event before the trigger, then the trigger is applied', async (t) => {
  // One page per replay: the first ends at 1843, the second at 1844, just before the trigger 1845.
  const pages: Record<number, number[]> = { 1841: [1842, 1843], 1843: [1844] };
  const engine = stubEngine({ events: [1841, 1845], replay: (after) => pages[after] ?? [], thenEnd: false });
  const acc = await stubAccount(t, engine);
  const seen: number[] = [];
  acc.onEvent((ev) => seen.push(ev.seq));
  engine.release();
  await until(() => acc.status === 'live' && acc.head === 1845);
  assert.deepEqual(seen, [1841, 1842, 1843, 1844, 1845]);
  assert.deepEqual(engine.calls.replay, [1841, 1843]);
  assert.equal(engine.calls.snapshot, 1);
  assert.equal(acc.metrics.gaps, 1);
});

test('stop cancels a gap fill read in flight', async (t) => {
  const engine = stubEngine({ events: [1841, 1843], replay: () => null, thenEnd: false });
  const acc = await stubAccount(t, engine);
  engine.release();
  await until(() => engine.calls.replay.length === 1);
  acc.stop();
  await until(() => engine.calls.cancelled === 1);
  assert.equal(acc.head, 1841);
  assert.equal(engine.calls.snapshot, 1); // an aborted fill does not fall back to a snapshot
});

test('a replay that brings nothing falls back to a reset snapshot that covers the trigger', async (t) => {
  const engine = stubEngine({ events: [1841, 1845], replay: () => [], snapshots: [1845], thenEnd: false });
  const acc = await stubAccount(t, engine);
  const seen: number[] = [];
  acc.onEvent((ev) => seen.push(ev.seq));
  const messages: StreamMessage[] = [];
  statusesOf(acc, messages);
  engine.release();
  await until(() => acc.status === 'live' && acc.head === 1845);
  assert.deepEqual(seen, [1841]); // the trigger is in the snapshot, so it is not applied again
  assert.deepEqual(engine.calls.replay, [1841]);
  assert.equal(engine.calls.snapshot, 2);
  const reset = messages.find((m) => m.type === 'snapshot' && m.reset);
  assert.ok(reset?.type === 'snapshot');
  assert.equal(reset.as_of_seq, 1845);
  assert.equal(acc.oldest, 1846);
});

test('an engine stream silent past the heartbeat deadline goes stale, then reopens (rule 7)', async (t) => {
  const ctx = await setup(t, 'none', { heartbeatTimeoutMs: 150 }); // the mock heartbeats only every 5 s
  const acc = await ctx.accounts.get('acc_1011');
  await until(() => acc.status === 'live');
  const statuses = statusesOf(acc);
  await until(() => statuses.length >= 3);
  assert.deepEqual(statuses.slice(0, 3), [
    { type: 'status', status: 'live' },
    { type: 'status', status: 'stale', reason: 'upstream_unavailable' },
    { type: 'status', status: 'live' },
  ]);
  assert.ok(ctx.requests >= 3, `${ctx.requests} engine requests`); // snapshot, the silent stream, the reopened one
});

test('heartbeats alone keep a quiet engine stream live', async (t) => {
  const ctx = await setup(t, 'none', { heartbeatMs: 30, heartbeatTimeoutMs: 200 });
  const acc = await ctx.accounts.get('acc_1012');
  await until(() => acc.status === 'live');
  const statuses = statusesOf(acc);
  const from = ctx.mock.stats.heartbeats;
  await until(() => ctx.mock.stats.heartbeats >= from + 15); // about 450 ms without an event, past the 200 ms deadline
  assert.deepEqual(statuses, [{ type: 'status', status: 'live' }]);
  assert.equal(ctx.requests, 2);
});
