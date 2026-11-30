import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { startMock } from '../mock/tradecore.ts';
import { TradeCore } from '../src/tradecore.ts';
import type { CloseReply } from '../src/tradecore.ts';
import { Accounts } from '../src/account.ts';
import type { Account } from '../src/account.ts';
import { Store } from '../src/store.ts';
import { Closes, KeyReuse } from '../src/closes.ts';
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

// Blocks the account's engine stream: the reopen is refused (429) and retried with backoff.
async function blockStream(ctx: ReturnType<typeof service>, accountId: string) {
  const acc = await ctx.accounts.get(accountId);
  await until(() => acc.status === 'live');
  ctx.stream = 'rate_limited';
  acc.reconnect();
  return acc;
}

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

