import type { CloseRecord } from './store.ts';
import { positionIdOf, versionOf } from './types.ts';
import type { EngineEvent } from './types.ts';

export type Verdict = 'ours' | 'not_ours' | 'undecided';

// What one engine event proves about a close whose outcome we do not know. Only the change right after the
// version the trader saw can decide. 'not_ours' needs positive evidence; what we cannot tell apart is
// 'undecided', and the deadline ends such a row.
//
// Accepted limit: engine events carry no request key. Another device's change with exactly the same effect
// at the same version (a full CLIENT close, or a partial leaving the same units) cannot be told apart from
// ours and is reported as ours. The position ends in the same state either way.
export function judge(ev: EngineEvent, row: Pick<CloseRecord, 'position_id' | 'units' | 'expected_version' | 'units_at_send'>): Verdict {
  if (positionIdOf(ev) !== row.position_id || versionOf(ev) !== row.expected_version + 1) return 'undecided';
  const units = row.units === 'ALL' ? null : Number(row.units);
  const before = row.units_at_send; // the size at expected_version, or null if we did not know it
  if (ev.type === 'POSITION_CLOSED') {
    if (ev.reason !== 'CLIENT') return 'not_ours'; // stop loss or take profit closed it first
    // ALL closes whatever is left; a numeric close closes exactly the units it asked for, or nothing.
    return units === null || ev.closed_units === units ? 'ours' : 'not_ours';
  }
  if (units === null) return 'not_ours'; // ALL: a change came first, so ours failed its version check
  if (before === null) return 'undecided'; // without the size, another device's partial of other units looks the same
  const after = ev.position.units;
  if (after === before - units) return ev.reason === 'PARTIAL_CLOSE' ? 'ours' : 'undecided';
  return after <= before ? 'not_ours' : 'undecided'; // unchanged, or reduced by other units
}
