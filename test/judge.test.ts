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
  ['ALL, size unknown, closed by the client: ours', row('ALL', null), closed('CLIENT'), 'ours'],
  ['ALL, stop loss first', row('ALL', 10000), closed('STOP_LOSS'), 'not_ours'],
  ['ALL, modified first', row('ALL', 10000), modified('MODIFY_SL', 10000), 'not_ours'],
  ['ALL, another partial first', row('ALL', 10000), modified('PARTIAL_CLOSE', 7000), 'not_ours'],
  ['ALL, change at v+2 decides nothing', row('ALL', 10000), closed('CLIENT', 5), 'undecided'],
  ['another position decides nothing', row('ALL', 10000), modified('MODIFY_SL', 10000, 4, 'pos_12'), 'undecided'],
  ['partial, reduced by our units: ours', row('1000', 10000), modified('PARTIAL_CLOSE', 9000), 'ours'],
  ['partial, reduced by other units', row('1000', 10000), modified('PARTIAL_CLOSE', 7000), 'not_ours'],
  ['partial, units unchanged', row('1000', 10000), modified('MODIFY_SL', 10000), 'not_ours'],
  ['partial, stop loss first', row('1000', 10000), closed('STOP_LOSS'), 'not_ours'],
  ['partial, a client closed other units', row('1000', 10000), closed('CLIENT'), 'not_ours'],
  ['partial, our units but another reason: cannot tell', row('1000', 10000), modified('CLIENT', 9000), 'undecided'],
  ['partial, units grew: cannot tell', row('1000', 10000), modified('MODIFY_SL', 12000), 'undecided'],
  ['partial, change at v+2 decides nothing', row('1000', 10000), modified('PARTIAL_CLOSE', 9000, 5), 'undecided'],
  ['units equal to the size, closed by the client: ours', row('10000', 10000), closed('CLIENT'), 'ours'],
  ['units equal to the size, take profit first', row('10000', 10000), closed('TAKE_PROFIT'), 'not_ours'],
  // The engine refuses more units than the size (422) before anything runs, so this close was someone else's.
  ['units larger than the size, closed by a client', row('20000', 10000), closed('CLIENT'), 'not_ours'],
  ['units equal to the size, partial first', row('10000', 10000), modified('PARTIAL_CLOSE', 7000), 'not_ours'],
  ['size unknown, a partial of unknown amount: cannot tell', row('1000', null), modified('PARTIAL_CLOSE', 4000), 'undecided'],
  ['size unknown, a client closed our units: ours', row('1000', null), closed('CLIENT', 4, 1000), 'ours'],
  ['size unknown, a client closed other units', row('1000', null), closed('CLIENT'), 'not_ours'],
  ['size unknown, stop loss first', row('1000', null), closed('STOP_LOSS'), 'not_ours'],
  ['size unknown, another modification: cannot tell', row('1000', null), modified('MODIFY_SL', 10000), 'undecided'],
];

for (const [name, r, ev, verdict] of cases) {
  test(name, () => assert.equal(judge(ev, r), verdict));
}
