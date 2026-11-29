import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import Database from 'better-sqlite3';
import { startMock } from '../mock/tradecore.ts';
import { TradeCore } from '../src/tradecore.ts';
import type { CloseReply } from '../src/tradecore.ts';
import { Accounts } from '../src/account.ts';
import type { Account } from '../src/account.ts';
import { Store } from '../src/store.ts';
import { Closes, KeyReuse, UpstreamUnavailable } from '../src/closes.ts';
import type { CloseRequest } from '../src/closes.ts';
import { until } from './helpers.ts';

type Mock = Awaited<ReturnType<typeof startMock>>;
type Opts = { closeTimeoutMs?: number; pendingWaitMs?: number; deadlineMs?: number; Engine?: typeof TradeCore };

const tempFile = () => path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'ps-close-')), 'test.db');

// The service side on a given mock and database file. Two engine clients on one mock: Closes' requests
// carry `engine`, the account's snapshot and stream carry `stream`, so a test can stall the close and
// block the stream at the same time (only one scenario header fits a request). In production they are one client.
function service(t: TestContext, mock: Mock, file: string, opts: Opts = {}) {
  const s = { engine: 'none', stream: 'none', logs: [] as object[] };
  const tc = new (opts.Engine ?? TradeCore)(mock.url, {
    closeTimeoutMs: opts.closeTimeoutMs ?? 300,
    headers: () => ({ 'x-mock-scenario': s.engine }),
  });
  const accounts = new Accounts(new TradeCore(mock.url, { headers: () => ({ 'x-mock-scenario': s.stream }) }));
  const store = new Store(file);
  const closes = new Closes(store, tc, accounts, {
    pendingWaitMs: opts.pendingWaitMs ?? 2000,
    deadlineMs: opts.deadlineMs ?? 10000,
    log: (line) => s.logs.push(line),
  });
  t.after(async () => {
    closes.stop();
    await accounts.stopAll();
    store.close();
  });
  return Object.assign(s, { tc, accounts, store, closes });
}

// stallMs 1000: a stalled close answers after the client gave up, and the timer does not outlive the file.
async function setup(t: TestContext, opts: Opts = {}) {
  const mock = await startMock({ stallMs: 1000 });
  t.after(() => mock.stop());
  const file = tempFile();
  return Object.assign(service(t, mock, file, opts), { mock, file });
}

const req = (over: Partial<CloseRequest> = {}): CloseRequest => ({
  key: 'k1', accountId: 'acc_1', positionId: 'pos_77', units: 1000, expectedVersion: 3, ...over,
});

test('a partial close is sent once and closed by the response (rule A)', async (t) => {
  const { mock, store, closes } = await setup(t);
  assert.deepEqual(await closes.close(req()), { status: 'closed', close_seq: 1841, resolved_by: 'response' });
  const row = store.get('k1');
  assert.equal(row?.engine_status, 200);
  assert.equal(row?.units_at_send, 10000);
  assert.equal(row?.head_at_send, 1840);
  assert.equal(mock.stats.closeCalls, 1);
});

test('the same key again returns the first result without a second engine call (rule B)', async (t) => {
  const { mock, closes } = await setup(t);
  const first = await closes.close(req());
  assert.deepEqual(await closes.close(req()), first);
  assert.equal(mock.stats.closeCalls, 1);
  await assert.rejects(closes.close(req({ units: 2000 })), KeyReuse);
  await assert.rejects(closes.close(req({ expectedVersion: 4 })), KeyReuse);
  await assert.rejects(closes.close(req({ positionId: 'pos_12' })), KeyReuse);
  assert.equal(mock.stats.closeCalls, 1);
});

test('a stale version is rejected with the current position (rule C)', async (t) => {
  const ctx = await setup(t);
  const acc = await ctx.accounts.get('acc_1');
  ctx.mock.inject('acc_1', { type: 'MODIFY_SL', position_id: 'pos_77' });
  await until(() => acc.head === 1841);
  const result = await ctx.closes.close(req());
  assert.equal(result.status, 'rejected');
  assert.equal(result.status === 'rejected' && result.error, 'VERSION_MISMATCH');
  assert.equal(result.status === 'rejected' && result.as_of_seq, 1841);
  assert.equal(result.status === 'rejected' && result.current?.version, 4);
  assert.equal(result.status === 'rejected' && result.current_version, 4); // from the engine's answer
  assert.equal(ctx.store.get('k1')?.units_at_send, null); // our copy is at v4, so its size is not the size at v3
});

test('a 422 passes the engine error through: an oversized partial is not reported as market closed', async (t) => {
  const { closes } = await setup(t);
  const result = await closes.close(req({ units: 20000 }));
  assert.equal(result.status === 'rejected' && result.error, 'INVALID_UNITS');
});

test('an unknown position is rejected with current null (rule C)', async (t) => {
  const { closes } = await setup(t);
  assert.deepEqual(await closes.close(req({ positionId: 'pos_999' })), {
    status: 'rejected', error: 'POSITION_NOT_FOUND', as_of_seq: 1840, current: null,
  });
});

test('an engine 500 is not executed; market closed is rejected', async (t) => {
  const ctx = await setup(t);
  ctx.engine = 'close_error';
  assert.deepEqual(await ctx.closes.close(req({ key: 'k1' })), { status: 'not_executed', error: 'INTERNAL' });
  ctx.engine = 'market_closed';
  const result = await ctx.closes.close(req({ key: 'k2' }));
  assert.equal(result.status === 'rejected' && result.error, 'MARKET_CLOSED');
  assert.equal(ctx.store.get('k2')?.engine_status, 422);
});

// An error answer without a body.
class BareError extends TradeCore {
  status = 503;
  async close(): Promise<CloseReply> {
    return { kind: 'response', status: this.status, body: {} };
  }
}

test('an engine error without a body is not executed with ENGINE_<status>, even a 404 or a 422', async (t) => {
  const { tc, closes } = await setup(t, { Engine: BareError });
  assert.deepEqual(await closes.close(req()), { status: 'not_executed', error: 'ENGINE_503' });
  (tc as BareError).status = 404; // fails its schema, so it does not prove a rejection
  assert.deepEqual(await closes.close(req({ key: 'k2' })), { status: 'not_executed', error: 'ENGINE_404' });
  (tc as BareError).status = 422; // names no reason, so it is not reported as market closed
  assert.deepEqual(await closes.close(req({ key: 'k3' })), { status: 'not_executed', error: 'ENGINE_422' });
});

test('integration test 2: close_timeout, 20 concurrent requests with one key, one engine close, all get the outcome', async (t) => {
  const ctx = await setup(t, { closeTimeoutMs: 300, pendingWaitMs: 5000 });
  ctx.engine = 'close_timeout';
  const r = req({ units: 5000 });
  const started = Date.now();
  const results = await Promise.all(Array.from({ length: 20 }, () => ctx.closes.close(r)));
  // Waiters are woken by the outcome (about 300 ms), not by their own 5 s pending timer.
  assert.ok(Date.now() - started < 2500);
  assert.equal(ctx.mock.stats.closeCalls, 1);
  for (const result of results) assert.deepEqual(result, { status: 'closed', close_seq: 1841, resolved_by: 'event_log' });
  assert.deepEqual(await ctx.closes.close(r), results[0]);
  const row = ctx.store.get('k1');
  assert.deepEqual(
    [row?.expected_version, row?.units, row?.head_at_send, row?.status, row?.close_seq],
    [3, '5000', 1840, 'closed', 1841],
  );
  assert.equal(ctx.mock.stats.closeCalls, 1);
});

test('a different body under a key still in flight is refused (rule B)', async (t) => {
  const ctx = await setup(t, { closeTimeoutMs: 300 });
  ctx.engine = 'close_timeout';
  const first = ctx.closes.close(req({ units: 5000 }));
  await until(() => ctx.store.get('k1')?.status === 'in_flight');
  await assert.rejects(ctx.closes.close(req({ units: 1000 })), KeyReuse);
  assert.equal((await first).status, 'closed');
  assert.equal(ctx.mock.stats.closeCalls, 1);
});

// Blocks the account's engine stream: the reopen is refused (429) and retried with backoff.
async function blockStream(ctx: ReturnType<typeof service>, accountId: string) {
  const acc = await ctx.accounts.get(accountId);
  await until(() => acc.status === 'live');
  ctx.stream = 'rate_limited';
  acc.reconnect();
  return acc;
}

test('rule C with a stale copy: a version mismatch does not send back the version the trader already had', async (t) => {
  const ctx = await setup(t);
  await blockStream(ctx, 'acc_1');
  ctx.mock.inject('acc_1', { type: 'MODIFY_SL', position_id: 'pos_77' }); // v4, which our copy never sees
  assert.deepEqual(await ctx.closes.close(req()), {
    status: 'rejected', error: 'VERSION_MISMATCH', as_of_seq: 1840, current: null, current_version: 4,
  });
});

test('rule C with a stale copy: a position the engine has closed is not sent back', async (t) => {
  const ctx = await setup(t);
  await blockStream(ctx, 'acc_1');
  ctx.mock.inject('acc_1', { type: 'STOP_LOSS_HIT', position_id: 'pos_12' }); // our copy still holds pos_12
  assert.deepEqual(await ctx.closes.close(req({ positionId: 'pos_12', units: 'ALL', expectedVersion: 5 })), {
    status: 'rejected', error: 'POSITION_NOT_FOUND', as_of_seq: 1840, current: null,
  });
});

// Clears the block; reconnect so the test does not depend on where the backoff is.
function unblockStream(ctx: ReturnType<typeof service>, acc: Account) {
  ctx.stream = 'none';
  acc.reconnect();
}

test('a timed-out close answers pending, then the event settles it and the same key gets closed', async (t) => {
  const ctx = await setup(t, { closeTimeoutMs: 200, pendingWaitMs: 50 });
  const acc = await blockStream(ctx, 'acc_1');
  ctx.engine = 'close_timeout';
  assert.deepEqual(await ctx.closes.close(req()), { status: 'pending', retry_after_ms: 1000 });
  assert.equal(ctx.store.get('k1')?.status, 'unknown');
  unblockStream(ctx, acc);
  await until(() => ctx.store.get('k1')?.status === 'closed');
  assert.deepEqual(await ctx.closes.close(req()), { status: 'closed', close_seq: 1841, resolved_by: 'event_log' });
  assert.equal(ctx.mock.stats.closeCalls, 1);
});

// A close lost on the way: never reaches the engine and reports a timeout. `calls` counts the attempts.
class LostClose extends TradeCore {
  calls = 0;
  async close(): Promise<CloseReply> {
    this.calls++;
    return { kind: 'timeout' };
  }
}

// Starts a close that times out, makes an engine-side change while it waits, and returns its result.
async function againstUs(t: TestContext, r: CloseRequest, change: Parameters<Mock['inject']>[1]) {
  const ctx = await setup(t, { Engine: LostClose });
  const result = ctx.closes.close(r);
  await until(() => ctx.store.get(r.key)?.status === 'unknown');
  ctx.mock.inject(r.accountId, change);
  return { ctx, result: await result };
}

test('resolved against us: a stop loss closed the position first', async (t) => {
  const { ctx, result } = await againstUs(t, req({ units: 'ALL' }), { type: 'STOP_LOSS_HIT', position_id: 'pos_77' });
  assert.deepEqual(result, { status: 'rejected', error: 'POSITION_NOT_FOUND', as_of_seq: 1841, current: null });
  assert.equal(ctx.store.get('k1')?.resolved_by, 'event_log');
  assert.equal((ctx.tc as LostClose).calls, 1);
  assert.equal(ctx.mock.stats.closeCalls, 0);
});

test('resolved against us: another modification came first', async (t) => {
  const { result } = await againstUs(t, req({ positionId: 'pos_12', expectedVersion: 5 }), { type: 'MODIFY_SL', position_id: 'pos_12' });
  assert.equal(result.status === 'rejected' && result.error, 'VERSION_MISMATCH');
  assert.equal(result.status === 'rejected' && result.current?.version, 6);
});

test('resolved against us: another device partially closed different units', async (t) => {
  const { ctx, result } = await againstUs(t, req(), { type: 'PARTIAL_CLOSE', position_id: 'pos_77', units: 3000 });
  assert.equal(result.status === 'rejected' && result.error, 'VERSION_MISMATCH');
  assert.equal(ctx.store.get('k1')?.status, 'rejected');
});

test('deadline: no events and the position unchanged proves not executed', async (t) => {
  const ctx = await setup(t, { Engine: LostClose, pendingWaitMs: 50, deadlineMs: 200 });
  assert.equal((await ctx.closes.close(req())).status, 'pending');
  await until(() => ctx.store.get('k1')?.status === 'not_executed');
  assert.equal(ctx.store.get('k1')?.resolved_by, 'deadline');
  assert.deepEqual(await ctx.closes.close(req()), { status: 'not_executed', error: 'UNCONFIRMED_AFTER_DEADLINE' });
  assert.equal((ctx.tc as LostClose).calls, 1);
});

test('deadline: executed but never seen ends unconfirmed, alerts once and stays unconfirmed (D1)', async (t) => {
  const ctx = await setup(t, { closeTimeoutMs: 200, pendingWaitMs: 50, deadlineMs: 400 });
  await blockStream(ctx, 'acc_1');
  ctx.engine = 'close_timeout';
  assert.equal((await ctx.closes.close(req())).status, 'pending');
  await until(() => ctx.store.get('k1')?.status === 'unconfirmed');
  assert.deepEqual(ctx.logs, [{ level: 'error', event: 'close_unconfirmed', key: 'k1', account_id: 'acc_1', position_id: 'pos_77' }]);
  assert.equal(ctx.closes.metrics.unconfirmed, 1);
  const again = await ctx.closes.close(req());
  assert.equal(again.status === 'unconfirmed' && again.error, 'UNCONFIRMED');
  assert.equal(ctx.mock.stats.closeCalls, 1);
  assert.equal(ctx.closes.metrics.unconfirmed, 1);
});

// Holds the deadline's snapshot until the test opens the gate, so an event can settle the row first.
class HeldSnapshot extends LostClose {
  gate = Promise.withResolvers<void>();
  held = false;
  returned = false;
  async snapshot(accountId: string) {
    this.held = true;
    await this.gate.promise;
    const snap = await super.snapshot(accountId);
    this.returned = true;
    return snap;
  }
}

test('final is final: the deadline answering after an event settled the row changes nothing', async (t) => {
  const ctx = await setup(t, { Engine: HeldSnapshot, deadlineMs: 100 });
  const stub = ctx.tc as HeldSnapshot;
  const result = ctx.closes.close(req());
  await until(() => stub.held);
  ctx.mock.inject('acc_1', { type: 'MODIFY_SL', position_id: 'pos_77' });
  assert.equal((await result).status, 'rejected');
  stub.gate.resolve(); // the snapshot now shows v4, which alone would mean unconfirmed
  await until(() => stub.returned);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(ctx.store.get('k1')?.status, 'rejected');
  assert.equal(ctx.store.get('k1')?.resolved_by, 'event_log');
  assert.equal(ctx.closes.metrics.unconfirmed, 0);
  assert.deepEqual(ctx.logs, []);
});

// Sends the close for real, then answers with `status` and no body.
class NoCloseSeq extends TradeCore {
  status = 200;
  async close(positionId: string, body: Parameters<TradeCore['close']>[1]): Promise<CloseReply> {
    const reply = await super.close(positionId, body);
    return reply.kind === 'response' ? { kind: 'response', status: this.status, body: {} } : reply;
  }
}

test('a 2xx without close_seq proves nothing and is resolved from the events', async (t) => {
  const { mock, tc, store, closes } = await setup(t, { Engine: NoCloseSeq });
  assert.deepEqual(await closes.close(req()), { status: 'closed', close_seq: 1841, resolved_by: 'event_log' });
  assert.equal(store.get('k1')?.engine_status, 200);
  (tc as NoCloseSeq).status = 202;
  const r = req({ key: 'k2', positionId: 'pos_12', units: 'ALL', expectedVersion: 5 });
  assert.deepEqual(await closes.close(r), { status: 'closed', close_seq: 1842, resolved_by: 'event_log' });
  assert.equal(store.get('k2')?.engine_status, 202);
  assert.equal(mock.stats.closeCalls, 2);
});

test('a numeric close of the whole size that ran is closed, never rejected', async (t) => {
  const ctx = await setup(t, { closeTimeoutMs: 200 });
  ctx.engine = 'close_timeout';
  // The engine logs POSITION_CLOSED/CLIENT for it, not POSITION_MODIFIED.
  assert.deepEqual(await ctx.closes.close(req({ units: 10000 })), { status: 'closed', close_seq: 1841, resolved_by: 'event_log' });
});

test('resolved against us: another client closed the whole position while our partial was lost', async (t) => {
  const ctx = await setup(t, { Engine: LostClose, pendingWaitMs: 50 });
  assert.equal((await ctx.closes.close(req())).status, 'pending');
  // POSITION_CLOSED/CLIENT at v4 with closed_units 10000: our close asked for 1000, so it was not ours.
  await engineClose(ctx.mock, 'pos_77', { account_id: 'acc_1', units: 'ALL', expected_version: 3 });
  await until(() => ctx.store.get('k1')?.status === 'rejected');
  assert.equal(ctx.store.get('k1')?.error, 'POSITION_NOT_FOUND');
});

test('an event the judge cannot tell apart decides nothing: the row ends unconfirmed, not rejected', async (t) => {
  const { mock, store, file } = await setup(t);
  // With the size unknown (units_at_send null) a modification at v4 cannot be checked against our units.
  leftRow(store, { position_id: 'pos_77', units: '1000', expected_version: 3, units_at_send: null });
  const fresh = service(t, mock, file, { deadlineMs: 600 });
  fresh.closes.recover();
  const acc = await fresh.accounts.get('acc_1');
  await until(() => acc.status === 'live');
  mock.inject('acc_1', { type: 'MODIFY_SL', position_id: 'pos_77' });
  await until(() => acc.head === 1841);
  assert.equal(fresh.store.get('key-r1')?.status, 'unknown');
  await until(() => fresh.store.get('key-r1')?.status === 'unconfirmed');
  assert.equal(fresh.store.get('key-r1')?.resolved_by, 'deadline');
});

// A row left by a process that died after the insert, as if the close may have been sent.
const leftRow = (store: Store, over: Partial<Parameters<Store['insert']>[0]> = {}) =>
  store.insert({
    key: 'key-r1', account_id: 'acc_1', position_id: 'pos_12', units: 'ALL',
    expected_version: 5, head_at_send: 1840, units_at_send: 5000, ...over,
  });

const engineClose = (mock: Mock, positionId: string, body: object) =>
  fetch(`${mock.url}/v1/positions/${positionId}/close`, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
  });

test('restart: recover resolves a left row from the engine log without sending again', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  await engineClose(mock, 'pos_12', { account_id: 'acc_1', units: 'ALL', expected_version: 5 });
  const fresh = service(t, mock, file);
  fresh.closes.recover();
  await until(() => fresh.store.get('key-r1')?.status === 'closed');
  assert.equal(fresh.store.get('key-r1')?.resolved_by, 'event_log');
  assert.equal(fresh.store.get('key-r1')?.close_seq, 1841);
  assert.equal(mock.stats.closeCalls, 1);
});

test('restart: replay gone and the position unchanged ends not executed at the deadline', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store, { head_at_send: 1830 });
  const fresh = service(t, mock, file, { deadlineMs: 300 });
  fresh.engine = 'replay_gone';
  fresh.closes.recover();
  await until(() => fresh.store.get('key-r1')?.status === 'not_executed');
  assert.equal(fresh.store.get('key-r1')?.resolved_by, 'deadline');
  assert.equal(mock.stats.closeCalls, 0);
});

test('restart: engine unreachable and the row past its deadline ends unconfirmed', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  // Backdate the row: a deadline counted from recover() would take the full 10 s and miss the until.
  const db = new Database(file);
  db.prepare('UPDATE closes SET created_at = ? WHERE key = ?').run(new Date(Date.now() - 60000).toISOString(), 'key-r1');
  db.close();
  const fresh = service(t, mock, file);
  fresh.engine = fresh.stream = 'rate_limited';
  fresh.closes.recover();
  await until(() => fresh.store.get('key-r1')?.status === 'unconfirmed');
  assert.equal(fresh.closes.metrics.unconfirmed, 1);
  assert.equal(mock.stats.closeCalls, 0);
});

// Replay answers 200 ms late, so a deadline that does not wait for the look-back always snapshots first.
class SlowReplay extends TradeCore {
  async replay(accountId: string, afterSeq: number) {
    await new Promise((resolve) => setTimeout(resolve, 200));
    return super.replay(accountId, afterSeq);
  }
}

test('restart: a row past its deadline is looked up before the deadline decides', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  await engineClose(mock, 'pos_12', { account_id: 'acc_1', units: 'ALL', expected_version: 5 });
  const db = new Database(file);
  db.prepare('UPDATE closes SET created_at = ? WHERE key = ?').run(new Date(Date.now() - 60000).toISOString(), 'key-r1');
  db.close();
  const fresh = service(t, mock, file, { Engine: SlowReplay });
  fresh.closes.recover();
  await until(() => fresh.store.get('key-r1')?.status !== 'unknown');
  assert.equal(fresh.store.get('key-r1')?.status, 'closed');
  assert.equal(fresh.store.get('key-r1')?.resolved_by, 'event_log');
  assert.deepEqual(fresh.logs, []);
  assert.equal(fresh.closes.metrics.unconfirmed, 0);
});

test('restart: recover returns at once and keeps retrying the account load', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  await engineClose(mock, 'pos_12', { account_id: 'acc_1', units: 'ALL', expected_version: 5 });
  const fresh = service(t, mock, file);
  fresh.stream = 'rate_limited';
  let loads = 0;
  const get = fresh.accounts.get.bind(fresh.accounts);
  fresh.accounts.get = (id) => (loads++, get(id));
  fresh.closes.recover();
  assert.equal(fresh.store.get('key-r1')?.status, 'unknown');
  await until(() => loads >= 3); // two refused loads, each followed by a backoff wait
  fresh.stream = 'none';
  await until(() => fresh.store.get('key-r1')?.status === 'closed');
  assert.equal(fresh.store.get('key-r1')?.resolved_by, 'event_log');
});

test('a resolver failure is logged, not an unhandled rejection', async (t) => {
  const ctx = await setup(t, { Engine: LostClose, pendingWaitMs: 50, deadlineMs: 100 });
  assert.equal((await ctx.closes.close(req())).status, 'pending');
  ctx.store.update = () => {
    throw new Error('disk full');
  };
  await until(() => ctx.logs.length === 1);
  assert.deepEqual(ctx.logs, [{ level: 'error', event: 'close_resolver_failed', key: 'k1', error: 'Error: disk full' }]);
});

test('restart: only an engine failure is retried; another load error is logged', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  const fresh = service(t, mock, file);
  fresh.accounts.get = () => Promise.reject(new Error('bug'));
  fresh.closes.recover();
  await until(() => fresh.logs.length === 1);
  assert.deepEqual(fresh.logs, [{ level: 'error', event: 'close_resolver_failed', key: 'key-r1', error: 'Error: bug' }]);
});

test('restart: the deadline ends the row even when its look-back fails', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  const fresh = service(t, mock, file, { deadlineMs: 100 });
  fresh.accounts.get = () => Promise.reject(new Error('bug'));
  fresh.closes.recover();
  await until(() => fresh.store.get('key-r1')?.status !== 'unknown');
  // The snapshot still works and shows pos_12 at v5, so the close provably did not run.
  assert.equal(fresh.store.get('key-r1')?.status, 'not_executed');
  assert.equal(fresh.logs.length, 2); // the boot load and the deadline's look-back
});

test('only the version right after expected decides: first seen at expected + 2 ends unconfirmed, not rejected', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store, { position_id: 'pos_77', units: '1000', expected_version: 3, units_at_send: 10000 });
  // v4 happens before the restart and replay is gone, so the deciding change is never seen.
  mock.inject('acc_1', { type: 'MODIFY_SL', position_id: 'pos_77' });
  const fresh = service(t, mock, file, { deadlineMs: 600 });
  fresh.engine = 'replay_gone';
  fresh.closes.recover();
  const acc = await fresh.accounts.get('acc_1');
  await until(() => acc.status === 'live');
  mock.inject('acc_1', { type: 'MODIFY_SL', position_id: 'pos_77' }); // v5, seen live
  await until(() => acc.head === 1842);
  assert.equal(fresh.store.get('key-r1')?.status, 'unknown');
  await until(() => fresh.store.get('key-r1')?.status === 'unconfirmed');
  assert.equal(acc.metrics.listenerErrors, 0);
});

test('two keys closing one position: two engine closes, one closed, one rejected', async (t) => {
  const { mock, closes } = await setup(t);
  const r = req({ positionId: 'pos_12', units: 'ALL', expectedVersion: 5 });
  const results = await Promise.all([closes.close({ ...r, key: 'k1' }), closes.close({ ...r, key: 'k2' })]);
  assert.equal(mock.stats.closeCalls, 2);
  assert.deepEqual(results.map((x) => x.status).sort(), ['closed', 'rejected']);
  const rejected = results.find((x) => x.status === 'rejected');
  assert.ok(rejected?.status === 'rejected' && ['POSITION_NOT_FOUND', 'VERSION_MISMATCH'].includes(rejected.error));
});

test('stop clears the waiters, timers and listeners of a resolver still waiting, so the process exits', async () => {
  const script = `
    import { startMock } from './mock/tradecore.ts';
    import { TradeCore } from './src/tradecore.ts';
    import { Accounts } from './src/account.ts';
    import { Store } from './src/store.ts';
    import { Closes } from './src/closes.ts';
    class LostClose extends TradeCore { async close() { return { kind: 'timeout' }; } }
    const mock = await startMock();
    const accounts = new Accounts(new TradeCore(mock.url));
    const store = new Store(':memory:');
    const closes = new Closes(store, new LostClose(mock.url), accounts, { pendingWaitMs: 60000, deadlineMs: 60000 });
    const result = closes.close({ key: 'k1', accountId: 'acc_1', positionId: 'pos_77', units: 'ALL', expectedVersion: 3 });
    while (store.get('k1')?.status !== 'unknown') await new Promise((r) => setTimeout(r, 10));
    closes.stop();
    process.stdout.write(JSON.stringify(await result));
    await accounts.stopAll();
    store.close();
    await mock.stop();
  `;
  // A timer, waiter or retry loop left running would keep the child alive until the timeout kills it.
  const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', script], {
    cwd: new URL('..', import.meta.url),
    timeout: 5000,
  });
  assert.deepEqual(JSON.parse(stdout), { status: 'pending', retry_after_ms: 1000 });
});

// Sends the close for real, then holds the engine's answer until the test opens the gate.
class HeldClose extends TradeCore {
  gate = Promise.withResolvers<void>();
  sent = false;
  async close(positionId: string, body: Parameters<TradeCore['close']>[1]): Promise<CloseReply> {
    const reply = await super.close(positionId, body);
    this.sent = true;
    await this.gate.promise;
    return reply;
  }
}

// Starts a close, stops the service while the engine holds the answer, then lets the answer through.
async function answerAfterStop(t: TestContext, r: CloseRequest) {
  const ctx = await setup(t, { Engine: HeldClose });
  const engine = ctx.tc as HeldClose;
  const result = ctx.closes.close(r);
  await until(() => engine.sent);
  ctx.closes.stop();
  engine.gate.resolve();
  return { ctx, result: await result };
}

test('stop while the engine holds a close: its 200 is still stored and answered', async (t) => {
  const { ctx, result } = await answerAfterStop(t, req());
  assert.deepEqual(result, { status: 'closed', close_seq: 1841, resolved_by: 'response' });
  const row = ctx.store.get('k1');
  assert.deepEqual([row?.status, row?.engine_status], ['closed', 200]);
  assert.equal(JSON.parse(row?.engine_body ?? '{}').close_seq, 1841);
});

test('stop while the engine holds a close: its 409 is still stored and answered', async (t) => {
  const { ctx, result } = await answerAfterStop(t, req({ expectedVersion: 2 }));
  assert.equal(result.status === 'rejected' && result.error, 'VERSION_MISMATCH');
  const row = ctx.store.get('k1');
  assert.deepEqual([row?.status, row?.engine_status], ['rejected', 409]);
  assert.equal(JSON.parse(row?.engine_body ?? '{}').current_version, 3);
});

test('a timeout after stop began leaves the row unknown for recovery and starts no resolver', async () => {
  const script = `
    import { startMock } from './mock/tradecore.ts';
    import { TradeCore } from './src/tradecore.ts';
    import { Accounts } from './src/account.ts';
    import { Store } from './src/store.ts';
    import { Closes } from './src/closes.ts';
    const held = Promise.withResolvers();
    class HeldTimeout extends TradeCore { async close() { await held.promise; return { kind: 'timeout' }; } }
    const mock = await startMock();
    const accounts = new Accounts(new TradeCore(mock.url));
    const store = new Store(':memory:');
    const closes = new Closes(store, new HeldTimeout(mock.url), accounts, { pendingWaitMs: 60000, deadlineMs: 60000 });
    const result = closes.close({ key: 'k1', accountId: 'acc_1', positionId: 'pos_77', units: 'ALL', expectedVersion: 3 });
    while (store.get('k1')?.status !== 'in_flight') await new Promise((r) => setTimeout(r, 10));
    closes.stop();
    held.resolve();
    const answer = await result;
    process.stdout.write(JSON.stringify({ answer, status: store.get('k1').status }));
    await accounts.stopAll();
    store.close();
    await mock.stop();
  `;
  // A resolver started after stop() would leave its 60 s deadline timer behind and keep the child alive.
  const { stdout } = await promisify(execFile)(process.execPath, ['--input-type=module', '-e', script], {
    cwd: new URL('..', import.meta.url),
    timeout: 5000,
  });
  assert.deepEqual(JSON.parse(stdout), { answer: { status: 'pending', retry_after_ms: 1000 }, status: 'unknown' });
});

test('stop while the deadline reads its snapshot: the row stays unknown for the next boot', async (t) => {
  const ctx = await setup(t, { Engine: HeldSnapshot, deadlineMs: 100 });
  const stub = ctx.tc as HeldSnapshot;
  const result = ctx.closes.close(req());
  await until(() => stub.held);
  ctx.closes.stop();
  stub.gate.resolve(); // the snapshot shows v3, which alone would mean not executed
  await until(() => stub.returned);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(await result, { status: 'pending', retry_after_ms: 1000 });
  assert.equal(ctx.store.get('k1')?.status, 'unknown');
});

// Holds the look-back's replay until the test opens the gate.
class HeldReplay extends TradeCore {
  gate = Promise.withResolvers<void>();
  held = false;
  returned = false;
  async replay(accountId: string, afterSeq: number) {
    this.held = true;
    await this.gate.promise;
    const events = await super.replay(accountId, afterSeq);
    this.returned = true;
    return events;
  }
}

test('stop while the look-back reads the replay: its events decide nothing', async (t) => {
  const { mock, store, file } = await setup(t);
  leftRow(store);
  // Closed before the account loads, so the event is not in its buffer and the look-back asks the replay.
  await engineClose(mock, 'pos_12', { account_id: 'acc_1', units: 'ALL', expected_version: 5 });
  const fresh = service(t, mock, file, { Engine: HeldReplay });
  const engine = fresh.tc as HeldReplay;
  fresh.closes.recover();
  await until(() => engine.held);
  fresh.closes.stop();
  engine.gate.resolve(); // the replay brings our close, which alone would mean closed
  await until(() => engine.returned);
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(fresh.store.get('key-r1')?.status, 'unknown');
});

test('engine unreachable before the account is loaded: UpstreamUnavailable and nothing stored', async (t) => {
  const ctx = await setup(t);
  ctx.stream = 'rate_limited';
  await assert.rejects(ctx.closes.close(req()), UpstreamUnavailable);
  assert.equal(ctx.store.get('k1'), undefined);
  assert.equal(ctx.mock.stats.closeCalls, 0);
});
