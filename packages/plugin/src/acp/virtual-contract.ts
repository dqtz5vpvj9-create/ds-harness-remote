import type {
  AcpSessionModels,
  AgentAcpFrameData,
  AgentAcpStreamClosedData,
  AgentAcpStreamOpenParams,
} from '@dsh-remote/protocol'
import { ACP_TOOL_CALL_ENDPOINTS } from '@dsh-remote/protocol'
import type { AcpImage } from './image-content.js'
import type { AcpCatalogBackend, AcpModelSelection } from './virtual-catalog.js'

export interface TypertGatewayRequest {
  namespace: string
  method: string
  args: Readonly<Record<string, unknown>>
  signal?: AbortSignal
  peer?: unknown
  uplink?: AsyncIterable<unknown>
}

export type TypertRpcResult =
  | { ok: true; value?: unknown; attachments?: readonly { path: readonly (string | number)[]; bytes: Uint8Array }[] }
  | { ok: false; error: { code: string; message: string; details: Record<string, unknown> } }

export interface RemoteTypertGatewayTarget {
  invoke(request: TypertGatewayRequest): Promise<unknown>
  dispatch(endpoint: string, payload: unknown, signal: AbortSignal): Promise<TypertRpcResult>
  open(endpoint: string, payload: unknown, signal: AbortSignal, uplink?: AsyncIterable<unknown>): Promise<AsyncIterable<unknown>>
}

export type AcpTurnPhase =
  | { kind: 'idle' }
  | { kind: 'running'; turnId?: string; runId?: string; operationId?: string }
  | { kind: 'waiting_background'; turnId?: string; runId?: string; operationId?: string }
  | { kind: 'waiting_approval'; requestId: string; turnId?: string; runId?: string }

export { nativeAcpId, sessionPrefix, formatBackendSessionId, parseAcpSessionId, toNativeSessionId, toAcpSessionKey } from './session-id-codec.js'

export type JsonRecord = Record<string, unknown>

export interface AcpTurnOutcomeRecord {
  kind: 'completed' | 'interrupted' | 'aborted' | 'error'
  reason: JsonRecord
  outcome?: PiTurnOutcome
  completed?: boolean
  updatedAt: number
}

export type PiTurnOutcome = { kind: 'completed' } | { kind: 'max-tokens' }
  | { kind: 'aborted'; reason: { kind: 'user' | 'disposed' } }
  | { kind: 'error'; error: { code: string; message: string } }

export function piStreamOutcome(reason: AgentAcpStreamClosedData['reason'], label = 'Pi'): PiTurnOutcome {
  if (reason === 'completed') return { kind: 'completed' }
  if (reason === 'cancelled' || reason === 'peer-disconnected') return { kind: 'aborted', reason: { kind: reason === 'cancelled' ? 'user' : 'disposed' } }
  return { kind: 'error', error: { code: 'ACP_STREAM_FAILED', message: `${label} reply stream failed.` } }
}

export function piPromptOutcome(kind: string, update: JsonRecord, label = 'Pi'): PiTurnOutcome {
  if (update.stopReason === 'cancelled' || update.stopReason === 'canceled') return { kind: 'aborted', reason: { kind: 'user' } }
  if (kind === 'prompt_failed' || update.stopReason === 'error') return {
    kind: 'error', error: { code: string(update.code) ?? `${label.toUpperCase()}_PROMPT_FAILED`, message: string(update.message) ?? `${label} reply failed.` },
  }
  if (update.stopReason === 'max_tokens') return { kind: 'max-tokens' }
  return { kind: 'completed' }
}

/** Shared authoritative turn/end classification across cold restore, Broker settlement, and live wire completion. */
export function classifyTurnEndEvent(data: JsonRecord): { kind: string; isNonCompleted: boolean } {
  const reasonKind = string(record(data.reason).kind) ?? ''
  const stopReason = string(data.stopReason) ?? ''
  const kind = reasonKind || stopReason || 'completed'
  const isNonCompleted = kind === 'interrupted'
    || kind === 'error'
    || kind === 'aborted'
    || kind === 'failed'
    || kind === 'cancelled'
    || kind === 'canceled'
  return { kind, isNonCompleted }
}

export interface AcpDiscoveredSession {
  conversationId: string
  title: string
  createdAt: number
  updatedAt: number
  parentNativeId?: string
  agentRole?: string
  cwd?: string
  workspaces?: string[]
}

export interface AcpPromptSubmission {
  id?: string
  text?: string
  images: AcpImage[]
  imageBlocks: JsonRecord[]
  requestId?: string
  structuredInput?: JsonRecord[]
}

export type AcpGoalStatus = 'active' | 'paused' | 'blocked' | 'usageLimited' | 'budgetLimited' | 'complete'

export interface AcpGoalState {
  revision: number
  usageAfterSeq?: number
  /** Auxiliary optimistic expiry while waiting for native `/goal` transcript confirmation. */
  optimisticUntil?: number
  threadId: string
  objective: string
  status: AcpGoalStatus
  tokenBudget: number | null
  tokensUsed: number
  tokensEstimated?: boolean
  timeUsedSeconds: number
  startedAt: number
  roundsStarted?: number
  maxGoalRounds?: number
}

export interface AcpLastTurnError {
  promptText?: string
  rpcId?: string
  startedAt: number
  failedAt: number
  code: string
  message: string
}

export interface AcpBackgroundWaitTask {
  processId: string
  kind: 'command' | 'subagent' | 'timer' | 'workflow' | 'swarm'
  turn?: number
  title: string | null
  command: string
  startedAt: number | null
  endedAt?: number | null
  autoWakeup?: boolean
  reason?: 'engine_restarted' | 'server_restart' | 'user_force_cancellation' | 'task_canceled' | 'provider_error'
}

export interface AcpBackgroundWaitLedger {
  turn: number
  engineKey?: string
  engineGeneration?: string
  enginePid?: number | null
  updatedAt: number
  tasks: AcpBackgroundWaitTask[]
}

export interface AcpInterruptedBackgroundState {
  turn: number
  interruptedAt: number
  updatedAt?: number
  interruptionId?: string
  cause: 'engine_restarted' | 'user_canceled' | 'task_canceled' | 'provider_error'
  dismissed?: boolean
  dismissedUpTo?: number
  dismissedIds?: string[]
  tasks: Array<AcpBackgroundWaitTask & {
    endedAt: number | null
    reason: 'engine_restarted' | 'server_restart' | 'user_force_cancellation' | 'task_canceled' | 'provider_error'
  }>
}

export interface AcpBackgroundActivity {
  state: 'running' | 'interrupted'
  runningCount: number
  interruptedCount: number
  awaitingWakeup: boolean
  cause?: 'engine_restarted' | 'user_canceled' | 'task_canceled' | 'provider_error'
  interruptionId?: string
  summary?: string
  updatedAt: number
}

export interface CanceledTurnTarget {
  /** 1-based turn number captured before calling client.cancel(). */
  turn: number
  /** Captured active turnId (e.g. `turn:196`) if known. */
  turnId?: string
  /** Unique per-run token for the canceled prompt submission, if started locally. */
  runId?: string
  /** Request rpcId of the canceled prompt submission, if known. */
  requestId?: string
  /** Native user/message id (e.g. `user:16123`) anchoring external Desktop/disk turns. */
  userMessageId?: string
  /** Timestamp when cancel was initiated (used only as endTime floor for this exact turn). */
  canceledAt: number
  /** True while an upstream cancel receipt for this target has not yet been observed. */
  receiptPending: boolean
}

export interface AcpSessionState {
  goal?: AcpGoalState | null
  goalRevisionCounter?: number
  goalClearedAtSeq?: number
  goalClearedAt?: number
  autoDrainPaused?: boolean
  promptBaseLength?: number
  failedTail?: { baseLength: number; entries: AcpSessionState['events'] }
  lastTurnError?: AcpLastTurnError
  metadata?: JsonRecord
  collaborationMode?: { mode: 'default' | 'plan'; settings?: JsonRecord }
  acpMode?: string
  pendingCollaborationMode?: { mode: 'default' | 'plan'; settings?: JsonRecord }
  pendingAcpMode?: string
  pendingModel?: AcpModelSelection
  contextPressure?: { pressureTokens?: number; contextWindow?: number }
  /** Internal monotonicity / compaction-epoch trackers (not persisted or emitted on wire). */
  lastTranscriptPressure?: number
  lastTranscriptPressureSeq?: number
  compactedInCurrentTurn?: boolean
  availableCommands?: Array<{ name: string; description?: string }>
  sessionId: string
  acpSessionId: string
  cwd: string
  title?: string
  parentNativeId?: string
  forkedFromNativeId?: string
  forkBoundaryTurn?: number
  forkContextPrelude?: string
  forkedEvents?: Array<{ type: 'event'; event: NativeEvent }>
  forkedEventsExternal?: boolean
  forkedEventsTruncated?: boolean
  forkedEventsTotalCount?: number
  forkedFirstEventSeq?: number
  agentRole?: string
  titleOverridden?: boolean
  titleFromPrompt?: boolean
  hydrated?: boolean
  staleHistory?: boolean
  blank: boolean
  running: boolean
  turnPhase?: AcpTurnPhase
  activeTurnId?: string
  /** Unique runtime token for the currently active prompt submission on this session. */
  activeRunId?: string
  /** Authoritative Broker SessionExecutor runId (distinct from Host's internal `activeRunId`). */
  activeExecutorRunId?: string
  /** Highest applied Broker SessionExecutor per-session revision (prevents out-of-order snapshots resurrecting finished runs). */
  lastExecutorRevision?: number
  /** Bounded set of already-settled Broker SessionExecutor runIds (belt-and-suspenders guard against stale snapshot resurrection). */
  settledExecutorRunIds?: string[]
  /** Set when an early terminal `run_settled(false)` arrived before this Host learned the run's `runId`, triggering durable SQLite recovery from SessionExecutor. */
  hadUnmatchedBrokerSettlement?: boolean
  /** Exact `runId` awaiting durable SQLite outcome recovery; cleared ONLY when that run's terminal settlement is applied. */
  pendingRecoveryRunId?: string
  /** Request rpcId for the currently active prompt submission on this session. */
  activeRequestId?: string
  /** Stable idempotency operationId passed to Engine Broker for the active prompt. */
  activeOperationId?: string
  /** Transient marker when Broker `run_settled(completed)` arrived right before local `prompt_completed`. */
  brokerCompletedOperationId?: string
  /** Authoritative Broker waiting_background state for the active turn. */
  brokerWaitingBackground?: boolean
  /** Pending steer target awaiting real engine cancel confirmation before draining. */
  pendingSteerAfterCancel?: { itemId?: string; expectedOperationId?: string; expectedTurn?: number }
  /** Strict turn-bound cancel targets replacing clock watermarks and numeric abortedTurns counters. */
  canceledTurnTargets?: CanceledTurnTarget[]
  turnCounter?: number
  brokerInFlight?: boolean
  pendingEndTurnOnBackgroundDrain?: boolean
  liveWireUpdatedAt?: number
  liveWireTimeByIndex?: Record<number, number>
  liveWireTimeBySlot?: Record<string, number>
  historyRevision?: number
  committedRevision?: number
  committedDiskCount?: number
  committedDiskAnchor?: NativeEvent
  recentCommittedOffset?: number
  recentCommittedEvents?: Array<{ type: 'event'; event: NativeEvent }>
  unsettledDiskCount?: number
  committedTurnMax?: number
  committedSeqMax?: number
  committedLastEventTime?: number
  committedHasUserPrompt?: boolean
  catalogUpdatedAt?: number
  committedLatestTurnId?: string
  committedInFlightTurn?: {
    inFlight: boolean
    activeTurnId?: string
    turn?: number
    userMessageId?: string
  }
  committedLatestTurnEnd?: {
    turn: number
    kind: string
    isNonCompleted: boolean
    reason?: JsonRecord
  }
  queuedPromptTexts?: Map<string, string>
  lastPromptStartedAt?: number
  dbNotFullyIdle?: boolean
  backgroundWait?: AcpBackgroundWaitLedger
  interruptedBackground?: AcpInterruptedBackgroundState
  /** Turn zero holds a Broker settlement until a write binds its native turn number. */
  turnOutcomes?: Record<number, AcpTurnOutcomeRecord>
  createdAt: number
  updatedAt: number
  auxiliaryFaults?: Record<string, { stage: string; errorName: string; message: string; at: number }>
  events: Array<{ type: 'event'; event: NativeEvent }>
}

export const LIVE_WIRE_EVENT_TIME = Symbol('dsh.liveWireEventTime')

export interface NativeEvent {
  type: string
  seq: number
  time: number
  data: unknown
  surfaceOp?: 'append' | { op: 'replace'; start: number; end: number }
  [LIVE_WIRE_EVENT_TIME]?: number
}

interface AssistantStreamAttempt {
  attemptId: string
  startedAfterSeq: number
  nextIndex: number
  stream: Array<{ type: 'chunk'; time: number; chunk: JsonRecord }>
}

export interface FollowState {
  sessionId: string
  acpSessionId: string
  subscribers: Set<AsyncValueQueue>
  retainForPrompts: boolean
  nextSeq: number
  turn: number
  stepOpen: boolean
  streamActive: boolean
  turnHasLiveContent?: boolean
  blockIndex?: number
  reasoningBlockIndex?: number
  assistantStreamRevision: number
  assistantAttempt?: AssistantStreamAttempt
  accumulatedText: string
  activeToolCalls: Map<string, number>
  activeToolMeta?: Map<string, { name: string; args: JsonRecord }>
  recentToolCalls?: Map<string, { turn: number; step: number; name: string; args: JsonRecord }>
  piToolOutputs: Map<string, { text: string; overflow: boolean }>
  piToolCalls: Map<string, { name: string; input?: unknown }>
  step?: number
  afterTools?: boolean
  reasoning?: string
  /** Runtime token of the active prompt submission bound to this follow stream. */
  activeRunId?: string
  close?: () => Promise<void>
}

export interface PendingApproval {
  requestHandle: string
  sessionId: string
  method?: string
  params?: JsonRecord
}

export interface AcpClientLike {
  readonly isDirectHostClient?: boolean
  call?(method: string, params?: Record<string, unknown>, signal?: AbortSignal): Promise<unknown>
  supportsArchive?(backend: string): boolean
  archiveSession?(sessionId: string, backend: string, signal?: AbortSignal): Promise<unknown>
  onSessionArchived?(handler: (data: { backend: 'opencode'; sessionId: string; archived: true }) => void): () => void
  sessionModels?(sessionId: string, backend: AcpCatalogBackend, signal?: AbortSignal): Promise<AcpSessionModels>
  selectModel?(sessionId: string, backend: AcpCatalogBackend, selection: AcpModelSelection, signal?: AbortSignal): Promise<AcpModelSelection & { deferred?: boolean; applied?: AcpModelSelection }>
  selectPermission?(sessionId: string, backend: AcpCatalogBackend, preset: string, signal?: AbortSignal): Promise<unknown>
  workspaceToolCall?(sessionId: string, backend: AcpCatalogBackend, endpoint: typeof ACP_TOOL_CALL_ENDPOINTS[number], args: JsonRecord, signal?: AbortSignal): Promise<unknown>
  createSession(
    cwd: string,
    mode?: "agent" | "plan" | "ask",
    backend?: AcpCatalogBackend,
    signal?: AbortSignal,
  ): Promise<{ sessionId: string; cwd?: string }>
  prompt(sessionId: string, text: string, signal?: AbortSignal, images?: AcpImage[], backend?: AcpCatalogBackend): Promise<unknown>
  cancel(sessionId: string, signal?: AbortSignal, target?: { expectedOperationId?: string; expectedRunId?: string }): Promise<unknown>
  listDirectory(path: string, signal?: AbortSignal): Promise<unknown>
  listWorkspaces?(
    backend?: string,
    signal?: AbortSignal,
    knownRuns?: ReadonlyArray<{ sourceSessionId?: string; runId?: string; operationId?: string }>,
  ): Promise<Array<{ path: string; title?: string; sessionCount?: number }>>
  syncKnownRuns?(
    backend: string | undefined,
    knownRuns: ReadonlyArray<{ sourceSessionId?: string; runId?: string; operationId?: string }>,
    signal?: AbortSignal,
  ): Promise<void>
  listSessions?(path: string, backend?: string, limit?: number, signal?: AbortSignal): Promise<AcpDiscoveredSession[]>
  loadSessionHistory?(sessionId: string, backend?: string, signal?: AbortSignal): Promise<unknown[]>
  openStream(
    sessionId: string,
    onFrame: (frame: AgentAcpFrameData) => void,
    onClosed?: (closed: AgentAcpStreamClosedData) => void,
    signal?: AbortSignal,
    tool?: AgentAcpStreamOpenParams['tool'],
  ): Promise<{ close(): Promise<void> }>
  respond(
    requestHandle: string,
    decision: 'allow-once' | 'allow-always' | 'reject-once' | 'reject-always' | 'cancel',
    result?: unknown,
    signal?: AbortSignal,
  ): Promise<unknown>
}

export function extractSearchableEventText(event: NativeEvent): string {
  const data = record(event.data)
  const argumentText = (value: unknown) => typeof value === 'string' ? value : value == null ? '' : JSON.stringify(value)
  if (event.type === 'tool/call') return [data.name, argumentText(data.arguments)].filter(Boolean).join(' ')
  if (event.type === 'system') {
    const direct = string(data.text) ?? string(data.message) ?? (typeof data.content === 'string' ? data.content : undefined)
    if (direct) return direct
  }
  if (!['user/message', 'assistant/message', 'tool/result', 'system'].includes(event.type)) return ''
  const content = event.type === 'user/message' || event.type === 'system' ? data.content : record(data.message).content
  function partText(raw: unknown): string {
    if (typeof raw === 'string') return raw
    const part = record(raw)
    if (part.type === 'tool-result') return array(part.content).map(partText).filter(Boolean).join(' ')
    if (part.type === 'tool-call') return [part.name, argumentText(part.arguments)].filter(Boolean).join(' ')
    return string(part.text) ?? string(part.thinking) ?? ''
  }
  return array(content).map(partText).filter(Boolean).join(' ')
}

export function extractPromptText(content: unknown[]): string | undefined {
  const parts = content.flatMap(part => {
    const item = record(part)
    if (item.type === 'text' && typeof item.text === 'string') return [item.text]
    return []
  })
  const text = parts.join('')
  return text.trim().length === 0 ? undefined : text
}

export function extractText(update: JsonRecord): string | undefined {
  const content = update.content
  if (typeof content === 'string') return content
  if (isRecord(content) && typeof content.text === 'string') return content.text
  if (Array.isArray(content)) {
    const parts = content
      .map(part => (isRecord(part) && typeof part.text === 'string' ? part.text : undefined))
      .filter((part): part is string => part !== undefined)
    return parts.length === 0 ? undefined : parts.join('')
  }
  return typeof update.text === 'string' ? update.text : undefined
}

export function summarizeQuestions(params: JsonRecord): string | undefined {
  if (!Array.isArray(params.questions)) return undefined
  const lines = params.questions
    .map(question => (isRecord(question) ? string(question.prompt) : undefined))
    .filter((line): line is string => line !== undefined)
  return lines.length === 0 ? undefined : lines.join('\n')
}

function sessionIdFromAddress(address: JsonRecord): string {
  if (typeof address.sessionId === 'string' && address.sessionId.length > 0) return address.sessionId
  if (typeof address.childSessionId === 'string' && address.childSessionId.length > 0) return address.childSessionId
  if (address.kind === 'session' && typeof address.sessionId === 'string' && address.sessionId.length > 0) {
    return address.sessionId
  }
  throw new Error('The sessionId is required.')
}

export function extractSessionId(request: JsonRecord): string {
  if (typeof request.sessionId === 'string' && request.sessionId.length > 0) return request.sessionId
  if (isRecord(request.address)) return sessionIdFromAddress(request.address)
  throw new Error('The sessionId is required.')
}

export function isSurfaceEvent(type: string): boolean {
  return type === 'user/message' || type === 'assistant/message' || type === 'tool/result'
}

export function carrierArgs(payload: unknown): JsonRecord {
  return record(record(payload).args)
}

export function requestArg(args: JsonRecord): JsonRecord {
  return record(args.request ?? args._request ?? args)
}

export function success(value: unknown): { ok: true; value: unknown } {
  return { ok: true, value }
}

export function failure(code: string, message: string, details: JsonRecord = {}): { ok: false; error: { code: string; message: string; details: JsonRecord } } {
  return { ok: false, error: { code, message, details } }
}

export function business(value: unknown): TypertRpcResult {
  if (isRecord(value) && value.ok === false && isRecord(value.error)) {
    return {
      ok: false, error: {
        code: string(value.error.code) ?? 'internal',
        message: string(value.error.message) ?? 'The virtual Harness request failed.',
        details: isRecord(value.error.details) ? value.error.details : {},
      }
    }
  }
  if (isRecord(value) && value.ok === true) return { ok: true, value: value.value }
  return { ok: true, value }
}

export function fail(code: string, message: string, details: JsonRecord = {}): TypertRpcResult {
  return { ok: false, error: { code, message, details } }
}

export function failFrom(error: unknown): TypertRpcResult {
  const source = error instanceof Error ? error : new Error(String(error))
  const code = 'code' in source && typeof source.code === 'string' ? source.code : 'internal'
  return fail(code, source.message)
}

export function record(value: unknown): JsonRecord {
  return isRecord(value) ? value : {}
}

export function isRecord(value: unknown): value is JsonRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

export function array(value: unknown): unknown[] {
  return Array.isArray(value) ? value : []
}

export function string(value: unknown): string | undefined {
  return typeof value === 'string' ? value : undefined
}

function integer(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : undefined
}

export function optionalInteger(value: unknown): number | undefined {
  if (value === undefined) return undefined
  const parsed = integer(value)
  if (parsed === undefined) throw new Error('The History cursor is invalid.')
  return parsed
}

export function optionalPositiveInteger(value: unknown): number | undefined {
  const parsed = optionalInteger(value)
  if (parsed !== undefined && parsed <= 0) throw new Error('The History page size is invalid.')
  return parsed
}

export function requiredString(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new Error(`The ${field} is required.`)
  return value
}

export class AsyncValueQueue implements AsyncIterable<unknown> {
  private readonly values: unknown[] = []
  private readonly waiters: Array<(result: IteratorResult<unknown>) => void> = []
  private closed = false
  private readonly onAbort: () => void

  constructor(private readonly signal: AbortSignal) {
    this.onAbort = () => this.close()
    signal.addEventListener('abort', this.onAbort, { once: true })
    if (signal.aborted) this.close()
  }

  push(value: unknown): void {
    if (this.closed) return
    const waiter = this.waiters.shift()
    if (waiter === undefined) this.values.push(value)
    else waiter({ done: false, value })
  }

  close(): void {
    if (this.closed) return
    this.closed = true
    this.signal.removeEventListener('abort', this.onAbort)
    for (const waiter of this.waiters.splice(0)) waiter({ done: true, value: undefined })
  }

  iterate(dispose: () => void): AsyncIterable<unknown> {
    const queue = this
    return {
      async *[Symbol.asyncIterator](): AsyncIterator<unknown> {
        try {
          yield* queue
        } finally {
          dispose()
          queue.close()
        }
      },
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<unknown> {
    while (true) {
      if (this.values.length > 0) {
        yield this.values.shift()
        continue
      }
      if (this.closed) return
      const next = await new Promise<IteratorResult<unknown>>(resolve => this.waiters.push(resolve))
      if (next.done) return
      yield next.value
    }
  }
}

export type AcpPermissionPreset = 'workspace-write' | 'danger-full-access'

export function isAcpPermissionPreset(value: string): value is AcpPermissionPreset {
  return value === 'workspace-write' || value === 'danger-full-access'
}

export function acpPermissionsProjection(preset: AcpPermissionPreset | undefined): unknown {
  return {
    options: [
      {
        value: 'workspace-write',
        name: 'workspace-write',
        description: 'Interactive one-time approval for tool executions and commands.',
      },
      {
        value: 'danger-full-access',
        name: 'danger-full-access',
        description: 'Auto-approve tool requests for subsequent turns in this session.',
      },
    ],
    currentValue: preset ?? 'Host settings (not reported)',
  }
}

export function freezeAcpEvent<T>(value: T): T {
  if (!value || typeof value !== 'object' || Object.isFrozen(value)) return value
  Object.freeze(value)
  for (const child of Object.values(value as Record<string, unknown>)) {
    freezeAcpEvent(child)
  }
  return value
}

export interface DeriveTurnPhaseOptions {
  brokerOwned?: boolean
  transcriptInFlight?: boolean
  awaitingBackgroundWakeup?: boolean
}

export function deriveSessionTurnPhase(
  session: AcpSessionState,
  pendingApprovalId?: string,
  options?: DeriveTurnPhaseOptions,
): AcpTurnPhase {
  const brokerOwned = options?.brokerOwned ?? Boolean(session.brokerInFlight || session.brokerWaitingBackground)
  const transcriptInFlight = options?.transcriptInFlight ?? false
  const awaitingBg = options?.awaitingBackgroundWakeup ?? false
  const waitingBackground = session.brokerWaitingBackground === true
    || Boolean(session.backgroundWait?.tasks.some(t => t.autoWakeup === true))
    || awaitingBg
    || (session.running && session.pendingEndTurnOnBackgroundDrain === true && !session.brokerInFlight)
  const isRunning = session.running || brokerOwned || transcriptInFlight
  const hasApproval = typeof pendingApprovalId === 'string' && pendingApprovalId.length > 0

  if (!hasApproval && !waitingBackground && !isRunning) {
    return { kind: 'idle' }
  }

  const runId = session.activeExecutorRunId ?? session.activeRunId
  const operationId = session.activeOperationId
  let turnId = session.activeTurnId
  if (!turnId && (brokerOwned || transcriptInFlight || session.running || waitingBackground)) {
    for (let i = session.events.length - 1; i >= 0; i--) {
      const ev = session.events[i]!.event
      if (!brokerOwned && !waitingBackground && ev.type === 'turn/end') break
      if (ev.type === 'turn/start') {
        const d = record(ev.data)
        const tid = string(d.turnId)
        const tnum = typeof d.turn === 'number' && d.turn > 0 ? d.turn : undefined
        turnId = tid ?? (tnum !== undefined ? `turn:${tnum}` : session.acpSessionId)
        break
      }
    }
    turnId ??= session.committedLatestTurnId
      ?? (typeof session.turnCounter === 'number' && session.turnCounter > 0 ? `turn:${session.turnCounter}` : session.acpSessionId)
  }
  turnId ??= session.acpSessionId

  if (hasApproval) {
    return {
      kind: 'waiting_approval',
      requestId: pendingApprovalId!,
      ...(turnId ? { turnId } : {}),
      ...(runId ? { runId } : {}),
    }
  }
  if (waitingBackground) {
    return {
      kind: 'waiting_background',
      ...(turnId ? { turnId } : {}),
      ...(runId ? { runId } : {}),
      ...(operationId ? { operationId } : {}),
    }
  }
  return {
    kind: 'running',
    ...(turnId ? { turnId } : {}),
    ...(runId ? { runId } : {}),
    ...(operationId ? { operationId } : {}),
  }
}

export function syncSessionTurnPhase(
  session: AcpSessionState,
  pendingApprovalId?: string,
  options?: DeriveTurnPhaseOptions,
): AcpTurnPhase {
  const phase = deriveSessionTurnPhase(session, pendingApprovalId, options)
  session.turnPhase = phase
  return phase
}
