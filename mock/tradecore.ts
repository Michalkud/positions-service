import Fastify from 'fastify';
import type { EngineEvent, Position } from '../src/types.ts';

type InjectBody = {
  type: 'OPEN_RANDOM' | 'ORDER_TRIGGERED' | 'STOP_LOSS_HIT' | 'TAKE_PROFIT_HIT' | 'PARTIAL_CLOSE' | 'MODIFY_SL';
  position_id?: string;
  units?: number;
};

type Account = {
  seq: number;
  positions: Map<string, Position>;
  log: EngineEvent[];
  listeners: Set<(ev: EngineEvent) => void>;
};

// Omit does not distribute over a union, so spell it out.
type NewEvent = EngineEvent extends infer E ? (E extends unknown ? Omit<E, 'seq' | 'account_id' | 'occurred_at'> : never) : never;

const LOG_SIZE = 1000;
const HEARTBEAT_MS = 5000;
const CLOSE_PRICE = '1.08391';
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

const seedPositions = (): Position[] => [
  {
    position_id: 'pos_77', instrument: 'EUR_USD', side: 'BUY', units: 10000,
    open_price: '1.08412', stop_loss: '1.08000', take_profit: null, version: 3,
    opened_at: '2026-11-13T09:12:04.120Z',
  },
  {
    position_id: 'pos_12', instrument: 'USD_JPY', side: 'SELL', units: 5000,
    open_price: '151.800', stop_loss: null, take_profit: null, version: 5,
    opened_at: '2026-11-13T08:40:00.000Z',
  },
];

export async function startMock(opts: { port?: number; stallMs?: number; heartbeatMs?: number } = {}) {
  const stallMs = opts.stallMs ?? 10000;
  const heartbeatMs = opts.heartbeatMs ?? HEARTBEAT_MS;
  const stats = { snapshotCalls: 0, replayCalls: 0, closeCalls: 0, heartbeats: 0 };
  const accounts = new Map<string, Account>();
  let randomCount = 0;

  // Accounts are created on first use, each starting from the same state.
  const account = (id: string): Account => {
    let acc = accounts.get(id);
    if (!acc) {
      acc = {
        seq: 1840,
        positions: new Map(seedPositions().map((p) => [p.position_id, p])),
        log: [],
        listeners: new Set(),
      };
      accounts.set(id, acc);
    }
    return acc;
  };

  const emit = (accountId: string, acc: Account, ev: NewEvent): EngineEvent => {
    const full = { ...ev, seq: ++acc.seq, account_id: accountId, occurred_at: new Date().toISOString() } as EngineEvent;
    acc.log.push(full);
    if (acc.log.length > LOG_SIZE) acc.log.shift();
    for (const listener of acc.listeners) listener(full);
    return full;
  };

  const closePosition = (accountId: string, acc: Account, pos: Position, units: number, reason: string) => {
    if (units >= pos.units) {
      acc.positions.delete(pos.position_id);
      return emit(accountId, acc, {
        type: 'POSITION_CLOSED', reason, position_id: pos.position_id,
        version: pos.version + 1, closed_units: pos.units, close_price: CLOSE_PRICE,
      });
    }
    const after = { ...pos, units: pos.units - units, version: pos.version + 1 };
    acc.positions.set(pos.position_id, after);
    return emit(accountId, acc, { type: 'POSITION_MODIFIED', reason, position: after });
  };

  const openPosition = (accountId: string, acc: Account, reason: string) => {
    const pos: Position = {
      position_id: `pos_r${++randomCount}`, instrument: 'GBP_USD', side: 'BUY', units: 1000,
      open_price: '1.27000', stop_loss: null, take_profit: null, version: 1,
      opened_at: new Date().toISOString(),
    };
    acc.positions.set(pos.position_id, pos);
    return emit(accountId, acc, { type: 'POSITION_OPENED', reason, position: pos });
  };

  function inject(accountId: string, body: InjectBody): EngineEvent {
    const acc = account(accountId);
    if (body.type === 'OPEN_RANDOM') return openPosition(accountId, acc, 'CLIENT');
    if (body.type === 'ORDER_TRIGGERED') return openPosition(accountId, acc, 'ORDER_TRIGGERED');
    const pos = body.position_id ? acc.positions.get(body.position_id) : undefined;
    if (!pos) throw new Error(`unknown position ${body.position_id}`);
    switch (body.type) {
      case 'STOP_LOSS_HIT':
        return closePosition(accountId, acc, pos, pos.units, 'STOP_LOSS');
      case 'TAKE_PROFIT_HIT':
        return closePosition(accountId, acc, pos, pos.units, 'TAKE_PROFIT');
      case 'PARTIAL_CLOSE':
        if (!body.units) throw new Error('PARTIAL_CLOSE needs units');
        return closePosition(accountId, acc, pos, body.units, 'PARTIAL_CLOSE');
      case 'MODIFY_SL': {
        const after = { ...pos, stop_loss: '1.07500', version: pos.version + 1 };
        acc.positions.set(pos.position_id, after);
        return emit(accountId, acc, { type: 'POSITION_MODIFIED', reason: 'MODIFY_SL', position: after });
      }
    }
  }

  const app = Fastify({ logger: false });
  const scenarioOf = (headers: Record<string, unknown>) => String(headers['x-mock-scenario'] ?? 'none');

  app.addHook('onRequest', async (req, reply) => {
    if (scenarioOf(req.headers) === 'rate_limited' && req.url.startsWith('/v1/')) {
      return reply.code(429).header('Retry-After', '2').send({ error: 'RATE_LIMITED' });
    }
  });

  app.get('/mock/stats', async () => stats);

  app.get<{ Params: { id: string } }>('/v1/accounts/:id/positions', async (req) => {
    stats.snapshotCalls++;
    if (scenarioOf(req.headers) === 'slow_snapshot') await sleep(3000);
    const acc = account(req.params.id);
    return { account_id: req.params.id, as_of_seq: acc.seq, positions: [...acc.positions.values()] };
  });

  app.get<{ Params: { id: string }; Querystring: { after_seq?: string; limit?: string } }>(
    '/v1/accounts/:id/events',
    async (req, reply) => {
      stats.replayCalls++;
      const acc = account(req.params.id);
      const afterSeq = Number(req.query.after_seq ?? 0);
      const limit = Number(req.query.limit ?? 500);
      const oldest = acc.log[0]?.seq ?? acc.seq + 1;
      if (scenarioOf(req.headers) === 'replay_gone' || afterSeq < oldest - 1) {
        return reply.code(410).send({ error: 'REPLAY_WINDOW_EXCEEDED', oldest_available_seq: oldest });
      }
      return { head_seq: acc.seq, events: acc.log.filter((e) => e.seq > afterSeq).slice(0, limit) };
    },
  );

  app.get<{ Params: { id: string }; Querystring: { after_seq?: string } }>(
    '/v1/accounts/:id/events/stream',
    async (req, reply) => {
      const acc = account(req.params.id);
      const afterSeq = Number(req.query.after_seq ?? acc.seq);
      const scenario = scenarioOf(req.headers);
      const res = reply.raw;
      reply.hijack();
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
      res.flushHeaders();

      let sent = 0;
      let gapDone = false;
      const recent: EngineEvent[] = [];
      const write = (ev: EngineEvent) => res.write(`id: ${ev.seq}\ndata: ${JSON.stringify(ev)}\n\n`);
      const stop = () => {
        acc.listeners.delete(onEvent);
        clearInterval(heartbeat);
      };
      let ended = false;
      const onEvent = (ev: EngineEvent) => {
        if (ended) return;
        sent++;
        if (scenario === 'seq_gap' && sent === 2 && !gapDone) {
          gapDone = true; // the skipped event stays in the log for replay
          return;
        }
        write(ev);
        recent.push(ev);
        if (scenario === 'duplicate' && sent === 3) recent.slice(-2).forEach(write);
        if (scenario === 'stream_drop' && sent === 3) {
          ended = true;
          stop();
          res.end(); // end() flushes what was written first
        }
      };
      const heartbeat = setInterval(() => {
        stats.heartbeats++;
        res.write(': heartbeat\n\n');
      }, heartbeatMs);
      heartbeat.unref();
      req.raw.on('close', stop);

      // Listener is registered before the backlog is read, so nothing slips between them.
      acc.listeners.add(onEvent);
      for (const ev of acc.log.filter((e) => e.seq > afterSeq)) onEvent(ev);
    },
  );

  app.post<{
    Params: { id: string };
    Body: { account_id: string; units: 'ALL' | number; expected_version: number };
  }>('/v1/positions/:id/close', async (req, reply) => {
    stats.closeCalls++;
    const scenario = scenarioOf(req.headers);
    if (scenario === 'close_error') return reply.code(500).send({ error: 'INTERNAL' });
    if (scenario === 'market_closed') return reply.code(422).send({ error: 'MARKET_CLOSED' });

    const { account_id, units, expected_version } = req.body;
    const acc = account(account_id);
    const pos = acc.positions.get(req.params.id);
    if (!pos) return reply.code(404).send({ error: 'POSITION_NOT_FOUND' });
    if (pos.version !== expected_version) {
      return reply.code(409).send({ error: 'VERSION_MISMATCH', current_version: pos.version });
    }
    if (units !== 'ALL' && units > pos.units) return reply.code(422).send({ error: 'INVALID_UNITS' });

    const n = units === 'ALL' ? pos.units : units;
    const ev = closePosition(account_id, acc, pos, n, n < pos.units ? 'PARTIAL_CLOSE' : 'CLIENT');
    if (scenario === 'close_timeout') await sleep(stallMs);
    return {
      request_id: `tc_${ev.seq}`, status: 'CLOSED', position_id: pos.position_id,
      close_seq: ev.seq, close_price: CLOSE_PRICE,
    };
  });

  app.post<{ Params: { id: string }; Body: InjectBody }>('/mock/accounts/:id/inject', async (req) =>
    inject(req.params.id, req.body),
  );

  await app.listen({ port: opts.port ?? 0, host: '127.0.0.1' });
  const address = app.server.address();
  const port = typeof address === 'object' && address ? address.port : 0;

  return {
    url: `http://127.0.0.1:${port}`,
    stats,
    inject,
    async stop() {
      // Open SSE connections would otherwise keep close() waiting.
      app.server.closeAllConnections();
      await app.close();
    },
  };
}
