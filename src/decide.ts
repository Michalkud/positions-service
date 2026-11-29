import type { StreamStatus } from './types.ts';

export type Action = 'reset' | 'snapshot' | 'replay' | 'live';

export interface DecideInput {
  clientSeq: number | null;
  clientEpoch: string | null;
  epoch: string;
  head: number;
  oldest: number; // oldest seq in the buffer, head + 1 when it is empty
  upstream: StreamStatus;
}

export interface Decision { action: Action; rule: 1 | 2 | 3 | 4; status: StreamStatus }

type Row = { rule: Decision['rule']; action: Action; when: (i: DecideInput) => boolean };

// First match wins; the order is the brief's precedence. A missing epoch counts as another epoch.
const TABLE: Row[] = [
  { rule: 4, action: 'reset', when: (i) => i.clientSeq !== null && i.clientEpoch !== i.epoch },
  { rule: 4, action: 'reset', when: (i) => i.clientSeq !== null && i.clientSeq > i.head },
  { rule: 3, action: 'snapshot', when: (i) => i.clientSeq === null },
  { rule: 3, action: 'snapshot', when: (i) => i.clientSeq !== null && i.clientSeq + 1 < i.oldest },
  { rule: 2, action: 'replay', when: (i) => i.clientSeq !== null && i.clientSeq < i.head },
  { rule: 1, action: 'live', when: () => true },
];

// The status is the upstream's, passed through: never live unless the engine stream is (rule 7).
export function decide(i: DecideInput): Decision {
  const row = TABLE.find((r) => r.when(i)) as Row; // the last row always matches
  return { action: row.action, rule: row.rule, status: i.upstream };
}
