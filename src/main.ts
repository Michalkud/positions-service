import { intEnv } from './env.ts';
import { startService } from './server.ts';

const env = process.env;
let config: { port: number; closeTimeoutMs: number; pendingWaitMs: number; deadlineMs: number };
try {
  config = {
    port: intEnv(env, 'PORT', 3000),
    closeTimeoutMs: intEnv(env, 'CLOSE_TIMEOUT_MS', 1500),
    pendingWaitMs: intEnv(env, 'PENDING_WAIT_MS', 3000),
    deadlineMs: intEnv(env, 'CLOSE_DEADLINE_MS', 30000),
  };
} catch (err) {
  console.error((err as Error).message);
  process.exit(1);
}

const svc = await startService({
  ...config,
  tradecore: env.TRADECORE_URL ?? 'http://localhost:4010',
  db: env.DB_PATH ?? 'positions.db',
});
console.error(JSON.stringify({ level: 'info', event: 'listening', url: svc.url }));

let stopping = false;
const shutdown = () => {
  if (stopping) return;
  stopping = true;
  svc.stop().then(() => process.exit(0), (err) => {
    console.error(err);
    process.exit(1);
  });
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
