import { test } from 'node:test';
import assert from 'node:assert/strict';
import { decide } from '../src/decide.ts';
import type { Action, DecideInput } from '../src/decide.ts';

const base: DecideInput = { clientSeq: 1842, clientEpoch: 'e1', epoch: 'e1', head: 1842, oldest: 1800, upstream: 'live' };

const cases: [string, Partial<DecideInput>, Action, number][] = [
  ['at head', {}, 'live', 1],
  ['behind head, in the buffer', { clientSeq: 1840 }, 'replay', 2],
  ['edge of the window: needs 1800, the buffer holds 1800', { clientSeq: 1799 }, 'replay', 2],
  ['one past the window', { clientSeq: 1798 }, 'snapshot', 3],
  ['no seq and no epoch', { clientSeq: null, clientEpoch: null }, 'snapshot', 3],
  ['ahead of head', { clientSeq: 1900 }, 'reset', 4],
  ['another epoch', { clientEpoch: 'old' }, 'reset', 4],
  ['a seq without an epoch', { clientSeq: 1842, clientEpoch: null }, 'reset', 4],
  ['precedence: another epoch and replayable', { clientEpoch: 'old', clientSeq: 1840 }, 'reset', 4],
];

for (const [name, change, action, rule] of cases) {
  test(`${name} -> ${action} (rule ${rule})`, () => {
    assert.deepEqual(decide({ ...base, ...change }), { action, rule, status: 'live' });
  });
}

// The status is the upstream's, whatever the action, so a decision never says live while the engine is down (rule 7).
test('the status is passed through from the upstream', () => {
  assert.equal(decide({ ...base, upstream: 'stale' }).status, 'stale');
  assert.equal(decide({ ...base, clientSeq: 1840, upstream: 'resyncing' }).status, 'resyncing');
});
