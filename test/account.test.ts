import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { startMock } from '../mock/tradecore.ts';
import { TradeCore } from '../src/tradecore.ts';
import { Accounts } from '../src/account.ts';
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

