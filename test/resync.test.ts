import { test } from 'node:test';
import type { TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { setImmediate as tick, setTimeout as sleep } from 'node:timers/promises';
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

test('first connect: one snapshot without reset, then the status', async (t) => {
  const b = await setup(t);
  const account = await liveAccount(b);
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.statuses.length === 1);

  const [snap, status] = app.messages;
  assert.equal(app.messages.length, 2);
  assert.ok(snap.type === 'snapshot');
  assert.equal(snap.reset, false);
  assert.equal(snap.as_of_seq, 1840);
  assert.deepEqual(snap.positions.map((p) => p.position_id).sort(), ['pos_12', 'pos_77']);
  assert.deepEqual(status, { type: 'status', status: 'live' });
  assert.equal(app.lastEventId, `${snap.epoch}:1840`);
  assert.equal(account.metrics.decisions.snapshot, 1);
});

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

test('resume by Last-Event-ID replays without a snapshot, and the header wins over the query', async (t) => {
  const b = await setup(t);
  const account = await liveAccount(b);
  const first = client(t, b.url);
  await first.connect();
  await until(() => first.statuses.length === 1);
  const resumeId = first.lastEventId as string; // the snapshot's id: <epoch>:1840

  b.mock.inject(ACC, { type: 'MODIFY_SL', position_id: 'pos_77' });
  await until(() => account.head === 1841);

  const other = client(t, b.url);
  other.epoch = 'another-epoch'; // the query alone would be a reset
  other.lastSeq = 5;
  await other.connect({ resume: true, lastEventId: resumeId });
  await until(() => other.statuses.length === 1);
  assert.deepEqual(other.messages.map((m) => m.type), ['event', 'status']);
  assert.deepEqual(eventSeqs(other), [1841]);
  assert.equal(other.snapshots, 0);
  assert.equal(account.metrics.decisions.replay, 1);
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

test('a resume seq that is not a non-negative integer answers 400 before the account loads', async (t) => {
  const b = await setup(t);
  const stream = `${b.url}/v1/accounts/${ACC}/positions/stream`;
  for (const [query, header] of [['?last_seq=abc', ''], ['?last_seq=1.5', ''], ['?last_seq=-1', ''], ['', 'e1:x'], ['', 'e1:-3']]) {
    const res = await fetch(stream + query, { headers: header ? { 'last-event-id': header } : {} });
    assert.equal(res.status, 400, `${query}${header}`);
    assert.deepEqual(await res.json(), { error: 'INVALID_RESUME' });
  }
  assert.equal(b.mock.stats.snapshotCalls, 0);
});

test('an engine that cannot give the first snapshot answers 503', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'rate_limited';
  const res = await fetch(`${b.url}/v1/accounts/${ACC}/positions/stream`);
  assert.equal(res.status, 503);
  assert.deepEqual(await res.json(), { error: 'UPSTREAM_UNAVAILABLE' });
});

test('a client that disconnects leaves no subscriber behind', async (t) => {
  const b = await setup(t);
  const account = await liveAccount(b);
  const app = client(t, b.url);
  await app.connect();
  await until(() => account.subscriberCount === 1);
  app.disconnect();
  await until(() => account.subscriberCount === 0);
});

test('a client that gives up while the first snapshot loads is never subscribed', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'slow_snapshot';
  const conn = new AbortController();
  const req = fetch(`${b.url}/v1/accounts/${ACC}/positions/stream`, { signal: conn.signal }).catch(() => {});
  await until(() => b.mock.stats.snapshotCalls === 1);
  conn.abort();
  await req;
  const account = await b.svc.accounts.get(ACC); // resolves once the slow snapshot is in
  await tick(); // the route's own continuation has run by now
  assert.equal(account.subscriberCount, 0);
});

test('heartbeats carry the head', async (t) => {
  const b = await setup(t, { heartbeatMs: 50 });
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.messages.some((m) => m.type === 'heartbeat'));
  assert.deepEqual(app.messages.find((m) => m.type === 'heartbeat'), { type: 'heartbeat', head_seq: 1840 });
});

// A stream that never ended would keep stop() waiting until the test's timeout.
test('stop ends open streams', { timeout: 5000 }, async () => {
  const b = await boot();
  const res = await fetch(`${b.url}/v1/accounts/${ACC}/positions/stream`);
  const body = res.text();
  await b.stop();
  assert.match(await body, /event: status/);
});

test('stop ends a stream that opens after stop began, without waiting for the client', { timeout: 5000 }, async () => {
  const b = await boot();
  let loading = false;
  const load = b.svc.accounts.get.bind(b.svc.accounts);
  b.svc.accounts.get = async (id) => {
    loading = true;
    await sleep(150);
    return load(id);
  };
  const body = fetch(`${b.url}/v1/accounts/${ACC}/positions/stream`).then((res) => res.text());
  await until(() => loading);
  const started = Date.now();
  await b.stop();
  // Left to keep-alive, the ended stream's connection held stop() for seconds.
  assert.ok(Date.now() - started < 2000, `stop took ${Date.now() - started} ms`);
  assert.match(await body, /event: snapshot/);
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

test('rule 5 fallback: a gap the engine can no longer replay is closed by a reset snapshot', async (t) => {
  const b = await setup(t, {}, { heartbeatMs: 20 }); // after the fill, live waits for the next engine heartbeat
  b.scenario.value = 'seq_gap';
  const account = await liveAccount(b);
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.statuses.length === 1);

  b.scenario.value = 'replay_gone'; // the open engine stream keeps its seq_gap; the replay now answers 410
  injectThree(b);
  await until(() => app.statuses.length === 3);

  assert.deepEqual(app.messages.slice(2).map((m) => m.type), ['event', 'status', 'snapshot', 'status']);
  assert.deepEqual(eventSeqs(app), [1841]);
  const reset = app.messages[4];
  assert.ok(reset.type === 'snapshot');
  assert.equal(reset.reset, true);
  assert.equal(reset.as_of_seq, 1843);
  assert.deepEqual(statusMessages(app), [LIVE, { type: 'status', status: 'resyncing', reason: 'upstream_gap' }, LIVE]);
  assert.equal(app.lastSeq, 1843);
  assert.equal(account.head, 1843);
  assert.equal(account.oldest, 1844); // the buffer was cleared: it no longer holds an unbroken history
  assert.equal(b.mock.stats.replayCalls, 1);
  assert.equal(b.mock.stats.snapshotCalls, 2);
  assert.deepEqual(byId(app.positions.values()), await enginePositions(b));
});

test('rule 5: a gap the engine can neither replay nor snapshot goes stale and is filled by the reopened stream', async (t) => {
  const b = await setup(t);
  b.scenario.value = 'seq_gap';
  const account = await liveAccount(b);
  const app = client(t, b.url);
  await app.connect();
  await until(() => app.statuses.length === 1);

  b.scenario.value = 'rate_limited'; // replay and snapshot both answer 429, and so does the next stream
  injectThree(b);
  await until(() => app.statuses.length === 3);
  b.scenario.value = 'none';
  await until(() => app.lastSeq === 1843 && app.statuses.length === 4);

  assert.deepEqual(statusMessages(app), [LIVE, { type: 'status', status: 'resyncing', reason: 'upstream_gap' }, STALE, LIVE]);
  assert.deepEqual(eventSeqs(app), [1841, 1842, 1843]);
  assert.equal(app.snapshots, 1);
  assert.equal(account.head, 1843);
  assert.deepEqual(byId(app.positions.values()), await enginePositions(b));
});

test('rule 7: while the engine refuses the stream the account is stale, never live, and nothing is lost', async (t) => {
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

  b.scenario.value = 'rate_limited';
  account.reconnect();
  await until(() => opens >= 3); // the reconnect and two retries, all refused
  b.mock.inject(ACC, { type: 'MODIFY_SL', position_id: 'pos_77' });
  b.mock.inject(ACC, { type: 'STOP_LOSS_HIT', position_id: 'pos_12' });
  const late = client(t, b.url);
  await late.connect();
  await until(() => late.statuses.length === 1);
  assert.deepEqual(late.messages.map((m) => m.type), ['snapshot', 'status']);
  assert.deepEqual(late.messages[1], STALE);

  b.scenario.value = 'none';
  await until(() => app.lastSeq === 1842 && late.lastSeq === 1842);
  assert.deepEqual(statusMessages(app), [LIVE, STALE, LIVE]);
  assert.deepEqual(statusMessages(late), [STALE, LIVE]);
  assert.deepEqual(eventSeqs(app), [1841, 1842]);
  assert.deepEqual(eventSeqs(late), [1841, 1842]);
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
