import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { TradeCore } from '../src/tradecore.ts';
import type { Position } from '../src/types.ts';
import { boot, SimClient, until } from './helpers.ts';

const ACC = 'acc_1';

async function setup(t: TestContext, opts: Parameters<typeof boot>[0] = {}, mockOpts: Parameters<typeof boot>[1] = {}) {
  const b = await boot(opts, mockOpts);
  t.after(() => b.stop());
  return b;
}

// The account loaded and its engine stream open, so the first status a client gets is live.
async function liveAccount(b: Awaited<ReturnType<typeof boot>>) {
  const account = await b.svc.accounts.get(ACC);
  await until(() => account.status === 'live');
  return account;
}

function client(t: TestContext, url: string) {
  const app = new SimClient(url, ACC);
  t.after(() => app.disconnect());
  return app;
}

const eventSeqs = (app: SimClient, from = 0) =>
  app.messages.slice(from).flatMap((m) => (m.type === 'event' ? [m.event.seq] : []));
const byId = (ps: Iterable<Position>) => [...ps].sort((x, y) => x.position_id.localeCompare(y.position_id));
const enginePositions = async (b: Awaited<ReturnType<typeof boot>>) => byId((await new TradeCore(b.mock.url).snapshot(ACC)).positions);

test('integration test 1: a dropped client resumes by replay, with no snapshot', async (t) => {
  const b = await setup(t);
  const account = await liveAccount(b);
  let opens = 0;
  const open = b.svc.tc.openStream.bind(b.svc.tc);
  b.svc.tc.openStream = (...args) => {
    opens++;
    return open(...args);
  };
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.statuses.length === 1);

  b.scenario.value = 'stream_drop'; // the engine ends each stream after three events
  account.reconnect(); // the engine stream reopens under the scenario
  b.mock.inject(ACC, { type: 'MODIFY_SL', position_id: 'pos_77' });
  await until(() => app.lastSeq === 1841);

  app.disconnect();
  await until(() => account.subscriberCount === 0);
  b.mock.inject(ACC, { type: 'STOP_LOSS_HIT', position_id: 'pos_12' });
  b.mock.inject(ACC, { type: 'PARTIAL_CLOSE', position_id: 'pos_77', units: 4000 });
  // The engine ends the stream after 1843, mid-change for the app, and the service reopens it after head.
  await until(() => opens === 2);
  b.mock.inject(ACC, { type: 'OPEN_RANDOM' }); // 1844, only on the reopened stream
  await until(() => account.head === 1844);

  const before = app.messages.length;
  await app.connect({ resume: true });
  await until(() => app.lastSeq === 1844 && app.messages.length === before + 4);

  assert.deepEqual(app.messages.slice(before).map((m) => m.type), ['event', 'event', 'event', 'status']);
  assert.deepEqual(eventSeqs(app, before), [1842, 1843, 1844]);
  assert.equal(app.snapshots, 1);
  assert.equal(app.lastEventId, `${app.epoch}:1844`);
  assert.equal(account.metrics.decisions.replay, 1);
  assert.equal(b.mock.stats.snapshotCalls, 1); // before enginePositions, which asks the mock for one
  assert.deepEqual(byId(app.positions.values()), await enginePositions(b));
});

// A second service in its own process: EPOCH is per process, so an in-process restart keeps it.
async function restartedService(t: TestContext, tradecore: string): Promise<string> {
  const db = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'ps-restart-')), 'test.db');
  const script = `
    import { startService } from './src/server.ts';
    const svc = await startService({ port: 0, tradecore: process.env.TC, db: process.env.DB, log: () => {} });
    process.on('SIGTERM', () => void svc.stop().then(() => process.exit(0)));
    process.stdout.write(svc.url + '\\n');
  `;
  const child = spawn(process.execPath, ['--input-type=module', '-e', script], {
    cwd: new URL('..', import.meta.url),
    env: { ...process.env, TC: tradecore, DB: db },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  const exited = once(child, 'exit');
  t.after(async () => {
    child.kill('SIGTERM');
    await exited;
  });
  const died = exited.then(() => Promise.reject(new Error('the restarted service exited before listening')));
  const [url] = (await Promise.race([once(createInterface({ input: child.stdout }), 'line'), died])) as [string];
  return url;
}

test('rule 4: after a restart the old epoch gets a reset snapshot', async (t) => {
  const b = await boot();
  let svcStopped = false;
  t.after(async () => {
    if (!svcStopped) await b.svc.stop();
    await b.mock.stop();
  });
  await liveAccount(b);
  const old = client(t, b.url);
  await old.connect();
  await until(() => old.statuses.length === 1);
  old.disconnect();
  await b.svc.stop();
  svcStopped = true;

  const url = await restartedService(t, b.mock.url);
  const app = client(t, url);
  await app.connect({ lastEventId: `${old.epoch}:${old.lastSeq}` }); // at head, so only the epoch differs
  // The new process's engine stream may still be opening: resyncing, then live, can both arrive.
  await until(() => app.statuses.length >= 1);
  const snap = app.messages[0];
  assert.ok(snap.type === 'snapshot');
  assert.equal(snap.reset, true);
  assert.notEqual(snap.epoch, old.epoch);
  assert.equal(app.snapshots, 1);
});

const LIVE = { type: 'status', status: 'live' };
const STALE = { type: 'status', status: 'stale', reason: 'upstream_unavailable' };
const statusMessages = (app: SimClient) => app.messages.filter((m) => m.type === 'status');

// The second, the stop loss on pos_12, is the one seq_gap skips.
function injectThree(b: Awaited<ReturnType<typeof boot>>) {
  b.mock.inject(ACC, { type: 'MODIFY_SL', position_id: 'pos_77' });
  b.mock.inject(ACC, { type: 'STOP_LOSS_HIT', position_id: 'pos_12' });
  b.mock.inject(ACC, { type: 'OPEN_RANDOM' });
}

test('rule 5: a gap in the engine stream is filled by replay, each event once and in order', async (t) => {
  const b = await setup(t, {}, { heartbeatMs: 20 }); // after the fill, live waits for the next engine heartbeat
  b.scenario.value = 'seq_gap'; // the account's engine stream opens under it
  const account = await liveAccount(b);
  const seen: number[] = [];
  account.onEvent((ev) => seen.push(ev.seq));
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.statuses.length === 1);

  injectThree(b);
  await until(() => app.lastSeq === 1843 && app.statuses.length === 3);

  assert.deepEqual(eventSeqs(app), [1841, 1842, 1843]);
  assert.deepEqual(seen, [1841, 1842, 1843]);
  assert.deepEqual(statusMessages(app), [LIVE, { type: 'status', status: 'resyncing', reason: 'upstream_gap' }, LIVE]);
  assert.equal(account.metrics.gaps, 1);
  assert.equal(b.mock.stats.replayCalls, 1);
  assert.equal(app.snapshots, 1);
  assert.deepEqual(byId(app.positions.values()), await enginePositions(b));
});

test('rule 7: an engine stream that ends goes stale, reopens after head and loses nothing', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'stream_drop'; // the engine ends each stream after three events
  const account = await liveAccount(b);
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.statuses.length === 1);

  injectThree(b);
  // Stale lasts only the 0.1 s backoff, so a poll may first see the live after it.
  await until(() => app.statuses.length >= 2);
  b.mock.inject(ACC, { type: 'PARTIAL_CLOSE', position_id: 'pos_77', units: 4000 }); // usually while no stream is open
  await until(() => app.lastSeq === 1844 && app.statuses.length === 3);

  assert.deepEqual(statusMessages(app), [LIVE, STALE, LIVE]);
  assert.deepEqual(eventSeqs(app), [1841, 1842, 1843, 1844]);
  assert.equal(account.metrics.dropped, 0);
  assert.equal(b.mock.stats.snapshotCalls, 1); // reopened after head, without a new snapshot
  assert.deepEqual(byId(app.positions.values()), await enginePositions(b));
});
