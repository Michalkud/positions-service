import { test } from 'node:test';
import assert from 'node:assert/strict';
import { intEnv } from '../src/env.ts';

test('unset or empty means the default; a positive integer is used', () => {
  assert.equal(intEnv({}, 'PORT', 3000), 3000);
  assert.equal(intEnv({ PORT: '' }, 'PORT', 3000), 3000);
  assert.equal(intEnv({ PORT: '1500' }, 'PORT', 3000), 1500);
});

test('anything else throws and names the variable', () => {
  for (const bad of ['abc', '0', '-5', '1.5', '12abc']) {
    assert.throws(
      () => intEnv({ CLOSE_DEADLINE_MS: bad }, 'CLOSE_DEADLINE_MS', 30000),
      { message: `CLOSE_DEADLINE_MS must be a positive integer, got "${bad}"` },
    );
  }
});
