import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { Store, FINAL } from '../src/store.ts';

function tempFile(): string {
  return path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'ps-')), 'test.db');
}

const base = {
  key: 'k1',
  account_id: 'acc',
  position_id: 'pos',
  units: 'ALL',
  expected_version: 3,
  units_at_send: 100,
  head_at_send: 42,
};

test('first insert wins and stores an in_flight row', () => {
  const s = new Store(tempFile());
  assert.equal(s.insert(base), true);
  const row = s.get('k1');
  assert.equal(row?.status, 'in_flight');
  assert.equal(row?.units, 'ALL');
  assert.equal(row?.units_at_send, 100);
  assert.equal(row?.head_at_send, 42);
  assert.equal(row?.resolved_at, null);
  assert.ok(row && !Number.isNaN(Date.parse(row.created_at)));
  s.close();
});

test('second insert with the same key returns false and leaves the row alone', () => {
  const s = new Store(tempFile());
  s.insert(base);
  const before = s.get('k1');
  assert.equal(s.insert({ ...base, units: '5', units_at_send: null }), false);
  assert.deepEqual(s.get('k1'), before);
  s.close();
});

test('units_at_send may be null', () => {
  const s = new Store(tempFile());
  s.insert({ ...base, units_at_send: null });
  assert.equal(s.get('k1')?.units_at_send, null);
  s.close();
});

test('get returns undefined for an unknown key', () => {
  const s = new Store(tempFile());
  assert.equal(s.get('nope'), undefined);
  s.close();
});

test('update writes the given fields only', () => {
  const s = new Store(tempFile());
  s.insert(base);
  s.update('k1', { status: 'closed', engine_status: 200, engine_body: '{"a":1}', close_seq: 7, resolved_by: 'response', resolved_at: '2026-01-01T00:00:00.000Z' });
  const row = s.get('k1');
  assert.equal(row?.status, 'closed');
  assert.equal(row?.engine_status, 200);
  assert.equal(row?.engine_body, '{"a":1}');
  assert.equal(row?.close_seq, 7);
  assert.equal(row?.resolved_by, 'response');
  assert.equal(row?.resolved_at, '2026-01-01T00:00:00.000Z');
  assert.equal(row?.error, null);
  assert.equal(row?.position_id, 'pos');
  s.close();
});

test('update ignores keys outside the allow-list', () => {
  const s = new Store(tempFile());
  s.insert(base);
  s.update('k1', { status: 'unknown', position_id: 'evil', 'error = 1; --': 'x' } as never);
  const row = s.get('k1');
  assert.equal(row?.status, 'unknown');
  assert.equal(row?.position_id, 'pos');
  s.close();
});

test('update changes only a row not yet final, and says whether it changed one', () => {
  const s = new Store(tempFile());
  s.insert(base);
  assert.equal(s.update('k1', { status: 'unknown' }), true);
  assert.equal(s.update('k1', { status: 'closed', close_seq: 7 }), true);
  assert.equal(s.update('k1', { status: 'rejected', error: 'VERSION_MISMATCH' }), false); // final is final
  const row = s.get('k1');
  assert.deepEqual([row?.status, row?.close_seq, row?.error], ['closed', 7, null]);
  assert.equal(s.update('nope', { status: 'unknown' }), false);
  s.close();
});

test('unresolved returns only in_flight and unknown rows', () => {
  const s = new Store(tempFile());
  const statuses = ['in_flight', 'unknown', 'closed', 'rejected', 'not_executed', 'unconfirmed'] as const;
  for (const st of statuses) {
    s.insert({ ...base, key: st });
    s.update(st, { status: st });
  }
  assert.deepEqual(s.unresolved().map((r) => r.key).sort(), ['in_flight', 'unknown']);
  s.close();
});

test('FINAL holds exactly the four final statuses', () => {
  assert.deepEqual([...FINAL].sort(), ['closed', 'not_executed', 'rejected', 'unconfirmed']);
});

test('a second Store on the same file sees the row', () => {
  const file = tempFile();
  const a = new Store(file);
  a.insert(base);
  a.update('k1', { status: 'unknown' });
  a.close();
  const b = new Store(file);
  assert.equal(b.get('k1')?.status, 'unknown');
  assert.equal(b.unresolved().length, 1);
  assert.equal(b.insert(base), false);
  b.close();
});
