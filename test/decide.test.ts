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
  ['precedence: another epoch and too old', { clientEpoch: 'old', clientSeq: 5 }, 'reset', 4],
  ['empty buffer, behind head', { oldest: 1843, clientSeq: 1841 }, 'snapshot', 3],
  ['empty buffer, at head', { oldest: 1843 }, 'live', 1],
];

for (const [name, change, action, rule] of cases) {
  test(`${name} -> ${action} (rule ${rule})`, () => {
    assert.deepEqual(decide({ ...base, ...change }), { action, rule, status: 'live' });
  });
}

// One input per action; the status is the upstream's, whatever the action (rule 7).
const perAction: [Action, Partial<DecideInput>][] = [
  ['live', {}],
  ['replay', { clientSeq: 1840 }],
  ['snapshot', { clientSeq: null, clientEpoch: null }],
  ['reset', { clientEpoch: 'old' }],
];

for (const [action, change] of perAction) {
  for (const upstream of ['stale', 'resyncing'] as const) {
    test(`${action} with upstream ${upstream} reports ${upstream}`, () => {
      const d = decide({ ...base, ...change, upstream });
      assert.equal(d.action, action);
      assert.equal(d.status, upstream);
    });
  }
}
