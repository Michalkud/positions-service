import Fastify from 'fastify';
import { Accounts, EPOCH } from './account.ts';
import { Closes, KeyReuse, UpstreamUnavailable } from './closes.ts';
import type { CloseResult } from './closes.ts';
import { Store } from './store.ts';
import { TradeCore, UpstreamError } from './tradecore.ts';
import { CloseBodySchema } from './types.ts';
import type { StreamMessage } from './types.ts';

export interface ServiceOptions {
  port: number;
  tradecore: string;
  db: string;
  closeTimeoutMs?: number;
  pendingWaitMs?: number;
  deadlineMs?: number;
  heartbeatMs?: number;
  headers?: () => Record<string, string>;
  log?: (line: object) => void;
}

const stderrLog = (line: object) => console.error(JSON.stringify(line));

// The design's result table. Every body is the result itself except a 422 (market closed, invalid units), which has no position to show.
function answer(result: CloseResult): { code: number; body: object } {
  switch (result.status) {
    case 'closed': return { code: 200, body: result };
    case 'pending': return { code: 202, body: result };
    case 'not_executed': return { code: 502, body: result };
    case 'unconfirmed': return { code: 409, body: result };
    case 'rejected':
      return result.error === 'MARKET_CLOSED' || result.error === 'INVALID_UNITS'
        ? { code: 422, body: { status: result.status, error: result.error } }
        : { code: 409, body: result };
  }
}

// Last-Event-ID (`<epoch>:<seq>`) wins over ?epoch=&last_seq=. Null when the seq is not a non-negative integer.
function resumePoint(header: unknown, query: Record<string, unknown>): { seq: number | null; epoch: string | null } | null {
  let epoch: string | null = typeof query.epoch === 'string' ? query.epoch : null;
  let seq = query.last_seq;
  if (typeof header === 'string' && header !== '') {
    const colon = header.lastIndexOf(':');
    epoch = colon < 0 ? null : header.slice(0, colon);
    seq = header.slice(colon + 1);
  }
  if (seq === undefined) return { seq: null, epoch };
  if (typeof seq !== 'string' || !/^\d+$/.test(seq) || !Number.isSafeInteger(Number(seq))) return null;
  return { seq: Number(seq), epoch };
}

// The id is the resume token, so only the messages that move the client's seq carry one.
function frame(m: StreamMessage): string {
  const seq = m.type === 'snapshot' ? m.as_of_seq : m.type === 'event' ? m.event.seq : null;
  return `${seq === null ? '' : `id: ${EPOCH}:${seq}\n`}event: ${m.type}\ndata: ${JSON.stringify(m)}\n\n`;
}

export async function startService(opts: ServiceOptions) {
  const log = opts.log ?? stderrLog;
  const tc = new TradeCore(opts.tradecore, { closeTimeoutMs: opts.closeTimeoutMs, headers: opts.headers });
  const accounts = new Accounts(tc);
  const store = new Store(opts.db);
  const closes = new Closes(store, tc, accounts, {
    pendingWaitMs: opts.pendingWaitMs ?? 3000,
    deadlineMs: opts.deadlineMs ?? 30000,
    log,
  });

  const app = Fastify({ logger: false });

  // The body arrives as text, so bad JSON is ours to answer instead of Fastify's own error.
  app.addContentTypeParser('application/json', { parseAs: 'string' }, (_req, text, done) => done(null, text));

  app.setNotFoundHandler((_req, reply) => reply.code(404).send({ error: 'NOT_FOUND' }));
  app.setErrorHandler((err: Error & { statusCode?: number }, _req, reply) => {
    // Client mistakes Fastify finds itself, such as an unsupported content type or a body too large.
    if (err.statusCode && err.statusCode >= 400 && err.statusCode < 500) {
      return reply.code(err.statusCode).send({ error: 'INVALID_BODY' });
    }
    log({ level: 'error', event: 'unexpected_error', message: err.message, stack: err.stack });
    return reply.code(500).send({ error: 'INTERNAL' });
  });

  const heartbeatMs = opts.heartbeatMs ?? 5000;
  const streams = new Set<() => void>();
  let stopping = false;

  // app.close() closes only the connections idle when it begins. One that answers later would stay open for the
  // keep-alive timeout (about 70 s) and hold stop(), so an answer sent while stopping closes its connection.
  app.addHook('onSend', async (_req, reply, payload) => {
    if (stopping) reply.header('connection', 'close');
    return payload;
  });

  app.get<{ Params: { accountId: string }; Querystring: Record<string, unknown> }>(
    '/v1/accounts/:accountId/positions/stream',
    async (req, reply) => {
      const resume = resumePoint(req.headers['last-event-id'], req.query);
      if (!resume) return reply.code(400).send({ error: 'INVALID_RESUME' });
      let account;
      try {
        account = await accounts.get(req.params.accountId);
      } catch (err) {
        if (err instanceof UpstreamError) return reply.code(503).send({ error: 'UPSTREAM_UNAVAILABLE' });
        throw err;
      }
      const res = reply.raw;
      reply.hijack();
      if (res.destroyed) return; // gone while the account loaded: its close event has already fired
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
      res.flushHeaders();
      const { unsubscribe } = account.subscribe(resume.seq, resume.epoch, (m) => void res.write(frame(m)));
      const heartbeat = setInterval(() => res.write(frame({ type: 'heartbeat', head_seq: account.head })), heartbeatMs);
      const end = () => {
        if (!streams.delete(end)) return;
        unsubscribe();
        clearInterval(heartbeat);
        // Close the connection too: an idle keep-alive socket left after stop() began would hold app.close() open.
        res.end();
        res.socket?.end();
      };
      streams.add(end);
      res.on('close', end);
      if (stopping) end(); // stop() began while the account loaded
    },
  );

  app.post<{ Params: { accountId: string; positionId: string } }>(
    '/v1/accounts/:accountId/positions/:positionId/close',
    async (req, reply) => {
      const key = String(req.headers['idempotency-key'] ?? '').trim();
      if (!key) return reply.code(400).send({ error: 'IDEMPOTENCY_KEY_REQUIRED' });
      let json: unknown;
      try {
        json = JSON.parse(typeof req.body === 'string' ? req.body : '');
      } catch {
        return reply.code(400).send({ error: 'INVALID_BODY' });
      }
      const body = CloseBodySchema.safeParse(json);
      if (!body.success) return reply.code(400).send({ error: 'INVALID_BODY' });
      try {
        const result = await closes.close({
          key, accountId: req.params.accountId, positionId: req.params.positionId,
          units: body.data.units, expectedVersion: body.data.expected_version,
        });
        const { code, body: out } = answer(result);
        return reply.code(code).send(out);
      } catch (err) {
        if (err instanceof KeyReuse) return reply.code(422).send({ error: 'IDEMPOTENCY_KEY_REUSED' });
        if (err instanceof UpstreamUnavailable) return reply.code(503).send({ error: 'UPSTREAM_UNAVAILABLE' });
        throw err; // the error handler answers 500 and logs it
      }
    },
  );

  closes.recover();
  await app.listen({ port: opts.port, host: '127.0.0.1' });
  const address = app.server.address();
  const port = typeof address === 'object' && address ? address.port : opts.port;

  return {
    url: `http://127.0.0.1:${port}`,
    tc, accounts, store, closes,
    async stop(): Promise<void> {
      // Stop accepting, wake requests waiting for an outcome, and let running ones finish before the database closes.
      // Open streams never finish by themselves, so they are ended here or app.close() would wait forever.
      stopping = true;
      const closing = app.close();
      for (const end of streams) end();
      closes.stop();
      try {
        await closing;
      } finally {
        await accounts.stopAll();
        store.close();
      }
    },
  };
}
