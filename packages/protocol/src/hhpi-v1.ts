import { z } from 'zod'

/**
 * HHPI v1 Wire Protocol Specification (`@dsh-remote/protocol/hhpi-v1`)
 *
 * Design Philosophy:
 * 1. Thin Durable Envelope: Uniform 4-tuple addressing (`hhpi:<machineId>:<sourceId>:<engine>:<nativeId>`),
 *    byte-budgeted dependency-aware paging (`SourcePage`), monotonic delta journal (`SourceChanges`),
 *    and durable 3-state write-ahead idempotency receipts (`SourceOperation` / `SourceReceipt`).
 * 2. First-Class Engine Specialization ("特判即一等公民"): Preserves engine-specific facets
 *    (`session.codex`, `session.agent`) and zero-translation native passthrough (`hhpi/nativeCall`,
 *    `hhpi/nativeEvents`, `hhpi/nativeCapabilities`) for maximum performance and zero feature loss.
 */

export const HHPI_PROTOCOL_VERSION = 1 as const

export interface SourceIdentity {
  machineId: string
  sourceId: string
  engine: string
  nativeId: string
}

export function sourceSessionId(source: SourceIdentity): string {
  return `hhpi:${[source.machineId, source.sourceId, source.engine, source.nativeId].map(encodeURIComponent).join(':')}`
}

export function isSourceSessionId(value: string): boolean {
  return value.startsWith('hhpi:')
}

export function parseSourceSessionId(value: string): SourceIdentity {
  const parts = value.split(':')
  if (parts.length !== 5 || parts.shift() !== 'hhpi') throw new Error('Invalid source session identity')
  let decoded: string[]
  try {
    decoded = parts.map(decodeURIComponent)
  } catch {
    throw new Error('Invalid source session identity')
  }
  if (decoded.some(part => part.length === 0 || part.includes('\0'))) {
    throw new Error('Invalid source session identity')
  }
  const [machineId, sourceId, engine, nativeId] = decoded as [string, string, string, string]
  const identity = { machineId, sourceId, engine, nativeId }
  if (sourceSessionId(identity) !== value) throw new Error('Non-canonical source session identity')
  return identity
}

export interface SourceCapabilities {
  send: boolean
  steer: boolean
  cancel: boolean
  approve: boolean
  files: boolean
  images?: boolean | undefined
}

export interface SourceApproval {
  id: string
  method: string
  turnId: string | null
  itemId: string | null
  params: Record<string, unknown>
}

/** First-class Codex engine specialization facet (zero lossy translation). */
export interface SourceCodexFacet {
  model: string | null
  reasoningEffort: string | null
  parentThreadId: string | null
  agentNickname: string | null
  settings?: Record<string, unknown> | undefined
}

export interface SourceContextPressure {
  pressureTokens?: number | undefined
  contextWindow?: number | undefined
}

export interface SourceAvailableCommand {
  name: string
  description?: string | undefined
}

/** First-class ACP / CLI agent specialization facet (Antigravity, Claude). */
export interface SourceAgentFacet {
  provider: string
  model: string
  reasoningEffort?: string | undefined
  parentNativeId?: string | undefined
  agentRole?: string | undefined
  mode?: string | undefined
  contextPressure?: SourceContextPressure | undefined
  availableCommands?: SourceAvailableCommand[] | undefined
}

export interface SourceSession extends SourceIdentity {
  id: string
  title: string
  cwd: string
  updatedAt: number
  status: 'idle' | 'running' | 'waiting' | 'offline'
  activeTurnId: string | null
  connection?: { state: 'online' | 'offline'; observedAt: number } | undefined
  capabilities: SourceCapabilities
  pendingRequests: SourceApproval[]
  codex?: SourceCodexFacet | undefined
  agent?: SourceAgentFacet | undefined
  legacyOrigin?: { hubId: string; sessionId: string } | undefined
}

export interface SourceTurnSummary {
  turn: number
  anchorSeq: number
  title: string
  toolCount: number
  time: number
}

export interface SourceWireEvent {
  seq: number
  type: string
  time: number
  data: unknown
  [key: string]: unknown
}

export interface SourceWireEntry {
  type: 'event'
  event: SourceWireEvent
}

export interface SourceReadRequest {
  sessionId: string
  before?: number
  after?: number
  around?: number
  limit?: number
  epoch?: string
}

export interface SourcePage<TEntry = SourceWireEntry> {
  session: SourceSession
  epoch: string
  version: number
  entries: TEntry[]
  before: number | null
  after: number | null
  hasBefore: boolean
  hasAfter: boolean
  context: number[]
  turns?: SourceTurnSummary[] | undefined
}

export interface SourceChangesRequest {
  sessionId: string
  epoch: string
  version: number
}

export interface SourceChanges<TEntry = SourceWireEntry> {
  session: SourceSession
  epoch: string
  base: number
  version: number
  reset: boolean
  upserts: TEntry[]
  removed: number[]
}

export interface SourceOperation {
  sessionId: string
  operationId: string
  kind: 'send' | 'steer' | 'cancel' | 'approve'
  text?: string
  turnId?: string
  requestId?: string
  response?: Record<string, unknown>
  files?: string[]
  images?: Array<{ mediaType: 'image/png' | 'image/jpeg' | 'image/webp' | 'image/gif'; data: string }>
  decision?: 'accept' | 'acceptForSession' | 'decline' | 'cancel'
}

export interface SourceReceipt {
  operationId: string
  sessionId: string
  status: 'accepted' | 'rejected' | 'indeterminate'
  message: string
  turnId?: string
  retryable?: true
  observed?: { epoch: string; seq: number }
  ownerAdmission?: { localId: string; state: 'queued' | 'dispatching' | 'indeterminate' | 'consumed' }
}

export interface SourceUploadRequest {
  sessionId: string
  operationId: string
  name: string
  data: string
}

export interface SourceResourceRequest {
  sessionId: string
  path: string
}

export interface SourceCreateRequest {
  sourceId: string
  operationId: string
  cwd?: string
}

export interface SourceCreationReceipt {
  sourceId: string
  operationId: string
  status: 'accepted' | 'rejected' | 'indeterminate'
  message: string
  session?: SourceSession
}

export interface SourceCatalog {
  protocol: 1
  legacyHapi: boolean
  storageScope?: string
  sessions: SourceSession[]
  sources: Array<{ id: string; machineId: string; engine: string; online: boolean; create: boolean }>
}

/** Zero-translation Engine-Native Passthrough Plane (`hhpi/native*`) */
export interface NativePassthroughCall {
  sourceId: string
  method: string
  params: Record<string, unknown> | null
  operationId?: string
}

export interface NativePassthroughResult {
  status: 'accepted' | 'rejected' | 'indeterminate'
  message: string
  result?: unknown
  error?: { code: number; message: string; data?: unknown }
  resultUnavailable?: true
  retryable?: true
}

export interface NativePassthroughEvent {
  sequence: number
  generation: number
  method: string
  params: Record<string, unknown>
}

export interface NativePassthroughPendingRequest {
  id: string
  method: string
  params: Record<string, unknown>
  generation: number
}

export interface NativePassthroughEvents {
  generation: number
  cursor: number
  reset: boolean
  events: NativePassthroughEvent[]
  pending: NativePassthroughPendingRequest[]
}

export interface NativePassthroughEventsRequest {
  sourceId: string
  generation?: number
  after?: number
}

export interface NativePassthroughReply {
  sourceId: string
  operationId: string
  requestId: string
  result: unknown
}

export type SourceSyncTier = 'baseline' | 'lifecycle-bridged'

export interface SourceCapabilityTraits {
  steer: 'turn-boundary' | 'in-step-inject'
  approval: 'preauthorized-only' | 'interactive-bridge'
  externalSync: 'eventual-mtime' | 'lease-coordinated'
  configApply: 'turn-boundary' | 'hot-apply'
  continuation?: 'turn-respawn' | 'in-loop-continue' | undefined
}

export interface NativePassthroughCapabilities {
  protocolVersion: string
  runtime: string
  syncTier?: SourceSyncTier | undefined
  traits?: SourceCapabilityTraits | undefined
  methods: Record<string, 'read' | 'write'>
  unavailable: Record<string, string>
}

// Zod Wire Schemas
const id = z.string().min(1).max(2048).refine(value => !value.includes('\0'))
const seq = z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER)
const approval = z.strictObject({
  id,
  method: z.string(),
  turnId: id.nullable(),
  itemId: id.nullable(),
  params: z.record(z.string(), z.unknown()),
})

export const sourceTurnSummarySchema = z.strictObject({
  turn: z.number().int().nonnegative(),
  anchorSeq: z.number().int().nonnegative(),
  title: z.string(),
  toolCount: z.number().int().nonnegative(),
  time: z.number(),
})

export const sourceSessionSchema: z.ZodType<SourceSession> = z.strictObject({
  id,
  sourceId: id,
  machineId: id,
  engine: z.string(),
  nativeId: id,
  title: z.string(),
  cwd: z.string(),
  updatedAt: z.number().finite(),
  status: z.enum(['idle', 'running', 'waiting', 'offline']),
  activeTurnId: id.nullable(),
  connection: z.strictObject({ state: z.enum(['online', 'offline']), observedAt: z.number().finite() }).optional(),
  capabilities: z.strictObject({
    send: z.boolean(),
    steer: z.boolean(),
    cancel: z.boolean(),
    approve: z.boolean(),
    files: z.boolean(),
    images: z.boolean().optional(),
  }),
  pendingRequests: z.array(approval),
  codex: z.strictObject({
    model: z.string().nullable(),
    reasoningEffort: z.string().nullable(),
    parentThreadId: z.string().nullable(),
    agentNickname: z.string().nullable(),
    settings: z.record(z.string(), z.unknown()).optional(),
  }).optional(),
  agent: z.strictObject({
    provider: id,
    model: z.string(),
    reasoningEffort: z.string().optional(),
    parentNativeId: z.string().optional(),
    agentRole: z.string().optional(),
    mode: z.string().optional(),
    contextPressure: z.strictObject({
      pressureTokens: seq.optional(),
      contextWindow: z.number().int().positive().max(Number.MAX_SAFE_INTEGER).optional(),
    }).optional(),
    availableCommands: z.array(z.strictObject({
      name: z.string().min(1).max(256),
      description: z.string().max(2048).optional(),
    })).max(256).optional(),
  }).optional(),
  legacyOrigin: z.strictObject({ hubId: id, sessionId: id }).optional(),
})

export const sourceWireEntrySchema = z.strictObject({
  type: z.literal('event'),
  event: z.object({ seq, type: z.string().min(1), time: z.number().finite(), data: z.unknown() }).passthrough(),
})

export const sourcePageSchema = z.strictObject({
  session: sourceSessionSchema,
  epoch: id,
  version: seq,
  entries: z.array(sourceWireEntrySchema),
  before: seq.nullable(),
  after: seq.nullable(),
  hasBefore: z.boolean(),
  hasAfter: z.boolean(),
  context: z.array(seq),
  turns: z.array(sourceTurnSummarySchema).optional(),
})
