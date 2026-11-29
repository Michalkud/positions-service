import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { startMock } from '../mock/tradecore.ts';
import { startService } from '../src/server.ts';
import type { Position, StreamMessage } from '../src/types.ts';

// Polls instead of sleeping: resolves as soon as cond() is true, rejects after ms.
export const until = async (cond: () => boolean, ms = 3000): Promise<void> => {
  const deadline = Date.now() + ms;
  while (!cond()) {
    if (Date.now() > deadline) throw new Error(`until: condition not met within ${ms} ms`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
};

type ServiceOpts = Partial<Pick<Parameters<typeof startService>[0], 'closeTimeoutMs' | 'pendingWaitMs' | 'deadlineMs' | 'heartbeatMs' | 'log'>>;

// A mock and a service on free ports with a temp database. `scenario.value` is sent to the mock as
// x-mock-scenario on every engine request. Small timeouts keep failing tests quick.
export async function boot(opts: ServiceOpts = {}, mockOpts: { heartbeatMs?: number } = {}) {
  const mock = await startMock({ stallMs: 1000, ...mockOpts });
  const scenario = { value: 'none' };
  const db = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'ps-http-')), 'test.db');
  const svc = await startService({
    port: 0, tradecore: mock.url, db, closeTimeoutMs: 300, pendingWaitMs: 3000, deadlineMs: 30000,
    headers: () => ({ 'x-mock-scenario': scenario.value }), log: () => {}, ...opts,
  });
  return {
    mock, svc, url: svc.url, scenario,
    async stop() {
      await svc.stop();
      await mock.stop();
    },
  };
}

// POST a close. A null key sends no Idempotency-Key header; a string body is sent as is (to test bad JSON).
export const closeReq = async (
  url: string, account: string, position: string, key: string | null, body: unknown,
): Promise<{ http: number } & Record<string, unknown>> => {
  const res = await fetch(`${url}/v1/accounts/${account}/positions/${position}/close`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', ...(key === null ? {} : { 'idempotency-key': key }) },
    body: typeof body === 'string' ? body : JSON.stringify(body),
  });
  return { http: res.status, ...(await res.json() as Record<string, unknown>) };
};

// A trading app on the position stream: keeps its own copy from snapshots and events, and resumes
// from the last seq it applied. Every message is recorded as received, before it is applied.
export class SimClient {
  positions = new Map<string, Position>();
  lastSeq: number | null = null;
  epoch: string | null = null;
  lastEventId: string | null = null;
  messages: StreamMessage[] = [];
  statuses: string[] = [];
  snapshots = 0;
  #url: string;
  #conn: AbortController | null = null;

  constructor(url: string, accountId: string) {
    this.#url = `${url}/v1/accounts/${encodeURIComponent(accountId)}/positions/stream`;
  }

  // Resolves when the stream is open; messages are read in the background.
  async connect(opts: { resume?: boolean; lastEventId?: string } = {}): Promise<void> {
    this.disconnect();
    const conn = new AbortController();
    this.#conn = conn;
    const query = new URLSearchParams();
    if (opts.resume && this.lastSeq !== null) {
      if (this.epoch !== null) query.set('epoch', this.epoch);
      query.set('last_seq', String(this.lastSeq));
    }
    const res = await fetch(`${this.#url}?${query}`, {
      headers: opts.lastEventId ? { 'last-event-id': opts.lastEventId } : {},
      signal: conn.signal,
    });
    if (res.status !== 200 || !res.body) throw new Error(`stream answered ${res.status}`);
    void this.#read(res.body).catch(() => {}); // an abort ends the read
  }

  disconnect(): void {
    this.#conn?.abort();
    this.#conn = null;
  }

  async #read(body: NonNullable<Response['body']>): Promise<void> {
    let buffer = '';
    let data: string[] = [];
    for await (const chunk of body.pipeThrough(new TextDecoderStream())) {
      buffer += chunk;
      let nl: number;
      while ((nl = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, nl);
        buffer = buffer.slice(nl + 1);
        if (line === '') {
          if (data.length > 0) this.#receive(JSON.parse(data.join('\n')) as StreamMessage);
          data = [];
        } else if (line.startsWith('data: ')) data.push(line.slice(6));
        else if (line.startsWith('id: ')) this.lastEventId = line.slice(4);
      }
    }
  }

  #receive(m: StreamMessage): void {
    this.messages.push(m);
    if (m.type === 'snapshot') {
      this.snapshots++;
      this.positions = new Map(m.positions.map((p) => [p.position_id, p]));
      this.epoch = m.epoch;
      this.lastSeq = m.as_of_seq;
    } else if (m.type === 'event') {
      const ev = m.event;
      if (ev.type === 'POSITION_CLOSED') this.positions.delete(ev.position_id);
      else this.positions.set(ev.position.position_id, ev.position);
      this.epoch = m.epoch;
      this.lastSeq = ev.seq;
    } else if (m.type === 'status') this.statuses.push(m.status);
  }
}
