import { z } from 'zod';

// Prices are decimal strings, as the engine sends them.
export const PositionSchema = z.object({
  position_id: z.string(),
  instrument: z.string(),
  side: z.enum(['BUY', 'SELL']),
  units: z.number().int(),
  open_price: z.string(),
  stop_loss: z.string().nullable(),
  take_profit: z.string().nullable(),
  version: z.number().int(),
  opened_at: z.string(),
});
export type Position = z.infer<typeof PositionSchema>;

const eventBase = {
  seq: z.number().int(),
  account_id: z.string(),
  reason: z.string(),
  occurred_at: z.string(),
};

export const EngineEventSchema = z.discriminatedUnion('type', [
  z.object({
    ...eventBase,
    type: z.enum(['POSITION_OPENED', 'POSITION_MODIFIED']),
    position: PositionSchema,
  }),
  z.object({
    ...eventBase,
    type: z.literal('POSITION_CLOSED'),
    position_id: z.string(),
    version: z.number().int(),
    closed_units: z.number().int(),
    close_price: z.string(),
  }),
]);
export type EngineEvent = z.infer<typeof EngineEventSchema>;

export const SnapshotSchema = z.object({
  account_id: z.string(),
  as_of_seq: z.number().int(),
  positions: z.array(PositionSchema),
});
export type Snapshot = z.infer<typeof SnapshotSchema>;

export const ReplaySchema = z.object({
  head_seq: z.number().int(),
  events: z.array(EngineEventSchema),
});
export type Replay = z.infer<typeof ReplaySchema>;

export const CloseBodySchema = z.strictObject({
  units: z.union([z.literal('ALL'), z.number().int().positive()]),
  expected_version: z.number().int(),
});
export type CloseBody = z.infer<typeof CloseBodySchema>;

export type StreamStatus = 'live' | 'resyncing' | 'stale';

export type StreamMessage =
  | { type: 'snapshot'; epoch: string; as_of_seq: number; reset: boolean; positions: Position[] }
  | { type: 'event'; epoch: string; event: EngineEvent }
  | { type: 'status'; status: StreamStatus; reason?: string }
  | { type: 'heartbeat'; head_seq: number };

export const positionIdOf = (ev: EngineEvent): string =>
  ev.type === 'POSITION_CLOSED' ? ev.position_id : ev.position.position_id;

export const versionOf = (ev: EngineEvent): number =>
  ev.type === 'POSITION_CLOSED' ? ev.version : ev.position.version;
