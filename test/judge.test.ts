import { test } from 'node:test';
import assert from 'node:assert/strict';
import { judge } from '../src/judge.ts';
import type { Verdict } from '../src/judge.ts';
import type { EngineEvent } from '../src/types.ts';

const base = { seq: 1841, account_id: 'acc_1', occurred_at: '2026-11-29T10:00:00.000Z' };
// The whole position (10000) unless closed_units says otherwise.
const closed = (reason: string, version = 4, closed_units = 10000): EngineEvent => ({
  ...base, type: 'POSITION_CLOSED', reason, position_id: 'pos_77', version, closed_units, close_price: '1.08391',
});
const modified = (reason: string, units: number, version = 4, position_id = 'pos_77'): EngineEvent => ({
  ...base, type: 'POSITION_MODIFIED', reason,
  position: {
    position_id, instrument: 'EUR_USD', side: 'BUY', units, open_price: '1.08412',
    stop_loss: null, take_profit: null, version, opened_at: '2026-11-13T09:12:04.120Z',
  },
});
// The trader saw pos_77 at v3; `held` is units_at_send (our copy's size at v3, or null).
const row = (units: string, held: number | null) => ({ position_id: 'pos_77', units, expected_version: 3, units_at_send: held });

const cases: Array<[string, ReturnType<typeof row>, EngineEvent, Verdict]> = [
  ['ALL, closed by the client: ours', row('ALL', 10000), closed('CLIENT'), 'ours'],
  ['ALL, stop loss first', row('ALL', 10000), closed('STOP_LOSS'), 'not_ours'],
  ['ALL, modified first', row('ALL', 10000), modified('MODIFY_SL', 10000), 'not_ours'],
  ['another position decides nothing', row('ALL', 10000), modified('MODIFY_SL', 10000, 4, 'pos_12'), 'undecided'],
  ['partial, reduced by our units: ours', row('1000', 10000), modified('PARTIAL_CLOSE', 9000), 'ours'],
  ['partial, reduced by other units', row('1000', 10000), modified('PARTIAL_CLOSE', 7000), 'not_ours'],
  ['partial, units unchanged', row('1000', 10000), modified('MODIFY_SL', 10000), 'not_ours'],
  ['partial, change at v+2 decides nothing', row('1000', 10000), modified('PARTIAL_CLOSE', 9000, 5), 'undecided'],
  ['size unknown, a partial of unknown amount: cannot tell', row('1000', null), modified('PARTIAL_CLOSE', 4000), 'undecided'],
];

for (const [name, r, ev, verdict] of cases) {
  test(name, () => assert.equal(judge(ev, r), verdict));
}
