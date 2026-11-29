import Database from 'better-sqlite3';

export type CloseStatus = 'in_flight' | 'unknown' | 'closed' | 'rejected' | 'not_executed' | 'unconfirmed';

export const FINAL: ReadonlySet<CloseStatus> = new Set<CloseStatus>(['closed', 'rejected', 'not_executed', 'unconfirmed']);

export interface CloseRecord {
  key: string;
  account_id: string;
  position_id: string;
  units: string; // 'ALL' or the number as a string
  expected_version: number;
  units_at_send: number | null;
  head_at_send: number;
  status: CloseStatus;
  engine_status: number | null;
  engine_body: string | null;
  error: string | null;
  close_seq: number | null;
  resolved_by: 'response' | 'event_log' | 'deadline' | null;
  created_at: string;
  resolved_at: string | null;
}

type NewRecord = Pick<CloseRecord, 'key' | 'account_id' | 'position_id' | 'units' | 'expected_version' | 'units_at_send' | 'head_at_send'>;
type Changes = Partial<Pick<CloseRecord, 'status' | 'engine_status' | 'engine_body' | 'error' | 'close_seq' | 'resolved_by' | 'resolved_at'>>;

// The only columns update may touch. SQL is built from this list, never from caller keys.
const UPDATABLE = ['status', 'engine_status', 'engine_body', 'error', 'close_seq', 'resolved_by', 'resolved_at'] as const;

export class Store {
  #db: Database.Database;

  constructor(file: string) {
    this.#db = new Database(file);
    this.#db.pragma('journal_mode = WAL');
    this.#db.exec(`CREATE TABLE IF NOT EXISTS closes (
      key TEXT PRIMARY KEY,
      account_id TEXT NOT NULL,
      position_id TEXT NOT NULL,
      units TEXT NOT NULL,
      expected_version INTEGER NOT NULL,
      units_at_send INTEGER,
      head_at_send INTEGER NOT NULL,
      status TEXT NOT NULL,
      engine_status INTEGER,
      engine_body TEXT,
      error TEXT,
      close_seq INTEGER,
      resolved_by TEXT,
      created_at TEXT NOT NULL,
      resolved_at TEXT
    )`);
  }

  // One synchronous statement: of many callers with one key, exactly one gets true.
  insert(r: NewRecord): boolean {
    const result = this.#db
      .prepare(
        `INSERT INTO closes (key, account_id, position_id, units, expected_version, units_at_send, head_at_send, status, created_at)
         VALUES (@key, @account_id, @position_id, @units, @expected_version, @units_at_send, @head_at_send, 'in_flight', @created_at)
         ON CONFLICT(key) DO NOTHING`,
      )
      .run({ ...r, created_at: new Date().toISOString() });
    return result.changes === 1;
  }

  get(key: string): CloseRecord | undefined {
    return this.#db.prepare('SELECT * FROM closes WHERE key = ?').get(key) as CloseRecord | undefined;
  }

  // Final is final: only a row still in_flight or unknown is changed. True when a row was.
  update(key: string, fields: Changes): boolean {
    const cols = UPDATABLE.filter((c) => c in fields);
    if (cols.length === 0) return false;
    const sets = cols.map((c) => `${c} = @${c}`).join(', ');
    const values = Object.fromEntries(cols.map((c) => [c, fields[c] ?? null]));
    const sql = `UPDATE closes SET ${sets} WHERE key = @key AND status IN ('in_flight', 'unknown')`;
    return this.#db.prepare(sql).run({ ...values, key }).changes === 1;
  }

  unresolved(): CloseRecord[] {
    return this.#db.prepare("SELECT * FROM closes WHERE status IN ('in_flight', 'unknown') ORDER BY created_at").all() as CloseRecord[];
  }

  close(): void {
    this.#db.close();
  }
}
