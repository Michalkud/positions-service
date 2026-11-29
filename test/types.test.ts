import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  CloseBodySchema,
  EngineEventSchema,
  positionIdOf,
  versionOf,
} from '../src/types.ts';

const fullPosition = {
  position_id: 'pos_77',
  instrument: 'EUR_USD',
  side: 'BUY',
  units: 10000,
  open_price: '1.08412',
  stop_loss: '1.08000',
  take_profit: null,
  version: 3,
  opened_at: '2026-11-13T09:12:04.120Z',
};

const modified = {
  seq: 1841,
  account_id: 'acc_1001',
  type: 'POSITION_MODIFIED',
  reason: 'PARTIAL_CLOSE',
  occurred_at: '2026-11-13T09:20:11.004Z',
  position: fullPosition,
};

const closed = {
  seq: 1842,
  account_id: 'acc_1001',
  type: 'POSITION_CLOSED',
  reason: 'STOP_LOSS',
  occurred_at: '2026-11-13T09:21:40.877Z',
  position_id: 'pos_12',
  version: 6,
  closed_units: 5000,
  close_price: '151.220',
};

test('CloseBodySchema accepts ALL and a positive integer', () => {
  assert.ok(CloseBodySchema.safeParse({ units: 'ALL', expected_version: 3 }).success);
  assert.ok(CloseBodySchema.safeParse({ units: 5000, expected_version: 3 }).success);
});

test('CloseBodySchema rejects bad bodies', () => {
  const bad = [
    { units: 0, expected_version: 3 },
    { units: 1.5, expected_version: 3 },
    { units: 'all', expected_version: 3 },
    { units: 'ALL' },
    { units: 'ALL', expected_version: 3, extra: 1 },
  ];
  for (const body of bad) {
    assert.equal(CloseBodySchema.safeParse(body).success, false, JSON.stringify(body));
  }
});

test('EngineEventSchema parses both event shapes', () => {
  assert.deepEqual(EngineEventSchema.parse(modified), modified);
  assert.deepEqual(EngineEventSchema.parse(closed), closed);
});

test('EngineEventSchema requires the full position', () => {
  const shortened = { ...modified, position: { position_id: 'pos_77', units: 10000, version: 3 } };
  assert.equal(EngineEventSchema.safeParse(shortened).success, false);
});

test('positionIdOf and versionOf read the right field for each shape', () => {
  const ev1 = EngineEventSchema.parse(modified);
  const ev2 = EngineEventSchema.parse(closed);
  assert.equal(positionIdOf(ev1), 'pos_77');
  assert.equal(versionOf(ev1), 3);
  assert.equal(positionIdOf(ev2), 'pos_12');
  assert.equal(versionOf(ev2), 6);
});
