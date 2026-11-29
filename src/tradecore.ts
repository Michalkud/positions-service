import { EngineEventSchema, ReplaySchema, SnapshotSchema } from './types.ts';
import type { EngineEvent, Position } from './types.ts';

export class ReplayGone extends Error {}

export class UpstreamError extends Error {
  status: number | null;
  constructor(message: string, status: number | null = null) {
    super(message);
    this.status = status;
  }
}

export type CloseReply =
  | { kind: 'response'; status: number; body: Record<string, unknown> }
  | { kind: 'timeout' };

const READ_TIMEOUT_MS = 5000;

// The only module that talks to the engine.
export class TradeCore {
  #base: string;
  #closeTimeoutMs: number;
  #headers: () => Record<string, string>;

  constructor(base: string, opts: { closeTimeoutMs?: number; headers?: () => Record<string, string> } = {}) {
    this.#base = base;
    this.#closeTimeoutMs = opts.closeTimeoutMs ?? 1500;
    this.#headers = opts.headers ?? (() => ({}));
  }

  // A network failure or timeout on a read is an upstream error without a status.
  async #read(path: string, signal: AbortSignal): Promise<Response> {
    try {
      return await fetch(this.#base + path, { headers: this.#headers(), signal });
    } catch (err) {
      throw new UpstreamError(`engine unreachable: ${(err as Error).message}`);
    }
  }

  // A caller's signal (optional) ends the read early, as the timeout does.
  async #readJson(path: string, signal: AbortSignal | undefined, gone?: Error): Promise<unknown> {
    const timeout = AbortSignal.timeout(READ_TIMEOUT_MS);
    const res = await this.#read(path, signal ? AbortSignal.any([timeout, signal]) : timeout);
    if (gone && res.status === 410) throw gone;
    if (res.status !== 200) throw new UpstreamError(`engine answered ${res.status}`, res.status);
    try {
      return await res.json();
    } catch (err) {
      throw new UpstreamError(`engine body unreadable: ${(err as Error).message}`, 200);
    }
  }

  async snapshot(accountId: string, signal?: AbortSignal): Promise<{ as_of_seq: number; positions: Position[] }> {
    const json = await this.#readJson(`/v1/accounts/${encodeURIComponent(accountId)}/positions`, signal);
    const parsed = SnapshotSchema.safeParse(json);
    if (!parsed.success) throw new UpstreamError('snapshot has the wrong shape', 200);
    return { as_of_seq: parsed.data.as_of_seq, positions: parsed.data.positions };
  }

  async replay(accountId: string, afterSeq: number, signal?: AbortSignal): Promise<EngineEvent[]> {
    const json = await this.#readJson(
      `/v1/accounts/${encodeURIComponent(accountId)}/events?after_seq=${afterSeq}`,
      signal,
      new ReplayGone('replay window exceeded'),
    );
    const parsed = ReplaySchema.safeParse(json);
    if (!parsed.success) throw new UpstreamError('replay has the wrong shape', 200);
    return parsed.data.events;
  }

  // Ends when the server ends the stream or the signal aborts; throws only on a bad answer.
  // onOpen says the stream is open; the first event may come much later. onActivity says the engine sent
  // something, a heartbeat included, so a caller can tell a quiet stream from a dead one.
  async *openStream(
    accountId: string, afterSeq: number, signal: AbortSignal, onOpen?: () => void, onActivity?: () => void,
  ): AsyncGenerator<EngineEvent> {
    let res: Response;
    try {
      res = await this.#read(`/v1/accounts/${encodeURIComponent(accountId)}/events/stream?after_seq=${afterSeq}`, signal);
    } catch (err) {
      if (signal.aborted) return;
      throw err;
    }
    if (res.status !== 200 || !res.body) {
      await res.body?.cancel();
      throw new UpstreamError(`stream answered ${res.status}`, res.status);
    }
    onOpen?.();

    const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = '';
    let data: string[] = [];
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) return;
        onActivity?.();
        buffer += value;
        let nl: number;
        while ((nl = buffer.indexOf('\n')) !== -1) {
          const line = buffer.slice(0, nl).replace(/\r$/, '');
          buffer = buffer.slice(nl + 1);
          if (line === '') {
            // A blank line ends the event; heartbeats leave no data lines.
            if (data.length > 0) yield parseEvent(data.join('\n'));
            data = [];
          } else if (line.startsWith('data:')) {
            data.push(line.slice(5).replace(/^ /, ''));
          }
          // `id:` is not needed (the event carries seq); lines starting with `:` are comments.
        }
      }
    } catch (err) {
      if (signal.aborted) return;
      if (err instanceof UpstreamError) throw err;
      throw new UpstreamError(`stream failed: ${(err as Error).message}`);
    } finally {
      reader.cancel().catch(() => {});
    }
  }

  // Never throws and never retries: a timeout, abort or network error says only that we do not know.
  async close(
    positionId: string,
    body: { account_id: string; units: 'ALL' | number; expected_version: number },
  ): Promise<CloseReply> {
    try {
      const res = await fetch(`${this.#base}/v1/positions/${encodeURIComponent(positionId)}/close`, {
        method: 'POST',
        headers: { ...this.#headers(), 'content-type': 'application/json' },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(this.#closeTimeoutMs),
      });
      const json: unknown = await res.json().catch(() => ({}));
      const isObject = typeof json === 'object' && json !== null && !Array.isArray(json);
      return { kind: 'response', status: res.status, body: isObject ? (json as Record<string, unknown>) : {} };
    } catch {
      return { kind: 'timeout' };
    }
  }
}

function parseEvent(text: string): EngineEvent {
  let json: unknown;
  try {
    json = JSON.parse(text);
  } catch {
    throw new UpstreamError('stream event is not JSON');
  }
  const parsed = EngineEventSchema.safeParse(json);
  if (!parsed.success) throw new UpstreamError('stream event has the wrong shape');
  return parsed.data;
}
