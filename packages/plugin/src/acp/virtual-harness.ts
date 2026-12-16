import { projectCanonicalTurnEvents, type BackgroundSettlementEvidence } from './turn-projection.js'
import { sharedAgyAccounts } from './adapters/antigravity/accounts.js'
import { turnOutcome } from './acp-ledger-db.js'
import { toNativeSessionId } from './session-id-codec.js'
import { readFileSync } from 'node:fs'
import { lstat, readFile } from 'node:fs/promises'
import { createHash } from 'node:crypto'
import { isDeepStrictEqual } from 'node:util'
import { dirname, join } from 'node:path'
import { hasNonNegatedFailureClause, isSubagentInterimOrQuestion, sliceSubagentMessageSegment, sliceTaskReceiptSegment } from './adapters/antigravity/background-tasks.js'
import { resolveAntigravityConversationRootSync } from './adapters/antigravity/roots.js'
import { AGY_IMAGE_ROOT, readAgyImage, stripAgyImageReferences } from './adapters/antigravity/image-store.js'
import { recordP0SessionInterruption, type P0InterruptionSite, type UnexpectedInterruptionIncident } from './p0-interruption-trace.js'
import type { AcpSessionModels } from '@dsh-remote/protocol'
import { ACP_TOOL_CALL_ENDPOINTS, ACP_TOOL_STREAM_ENDPOINTS } from '@dsh-remote/protocol'
import type { AcpImage } from './image-content.js'
import { AGY_MAX_IMAGES, acpImageContent, acpImageLimits, parseAcpImage } from './image-content.js'
import type { AcpCatalogBackend, AcpModelSelection, AcpVirtualWorkspaceView } from './virtual-catalog.js'
import { acpBackendLabel, createAcpWorkspaceView, modelCatalog, nativeWorkspace, recreateWorkspaceFromId } from './virtual-catalog.js'
import type {
  AcpBackgroundActivity,
  AcpBackgroundWaitTask,
  AcpClientLike,
  AcpDiscoveredSession,
  AcpPermissionPreset,
  AcpPromptSubmission,
  AcpSessionState,
  AcpTurnPhase,
  CanceledTurnTarget,
  FollowState,
  JsonRecord,
  NativeEvent,
  PendingApproval,
  PiTurnOutcome,
  RemoteTypertGatewayTarget,
  TypertGatewayRequest,
  TypertRpcResult,
} from './virtual-contract.js'
import {
  acpPermissionsProjection,
  array,
  AsyncValueQueue,
  business,
  carrierArgs,
  classifyTurnEndEvent,
  deriveSessionTurnPhase,
  extractPromptText,
  extractSearchableEventText,
  extractSessionId,
  fail,
  failFrom,
  failure,
  freezeAcpEvent,
  isAcpPermissionPreset,
  isRecord,
  LIVE_WIRE_EVENT_TIME,
  nativeAcpId,
  optionalInteger,
  optionalPositiveInteger,
  record,
  requestArg,
  requiredString,
  parseAcpSessionId,
  formatBackendSessionId,
  string,
  success,
  syncSessionTurnPhase,
} from './virtual-contract.js'
import { AcpEventCarrier } from './virtual-event-carrier.js'
import { AcpLiveProjection } from './virtual-live.js'
import { dispatchAcpPrimitive, parseInputToContent, type AcpPrimitivesContext } from './virtual-primitives.js'
import {
  AcpDurableStateStore,
  assertSessionCapabilityInvariants,
  resolveAcpCapabilityTraits,
  resolveAcpUnavailableMethods,
  type PersistedAcpSessionState,
} from './virtual-state-machine.js'
import { AcpSessionTitles } from './virtual-titles.js'
import type { TranscriptPathOverrides } from './adapters/transcript-surgery.js'
import {
  createSessionExecutor,
  materializePromptBlocksForDispatch,
  resolveExecutorSessionKeyString,
  type SessionExecutor,
} from './session-executor.js'

const TRANSCRIPT_MUTATIONS = new Set([
  'thread/archive', 'thread/delete',
])

function epochMilliseconds(value: number): number {
  return Number.isFinite(value) ? Math.trunc(value) : 0
}

const SUBAGENT_START_TOOLS = new Set([
  'subagent', 'invoke_subagent', 'default_api:invoke_subagent',
])
const BG_MANAGE_TASK_TOOLS = new Set([
  'manage_task', 'default_api:manage_task',
  'job_list', 'job_output', 'job_kill',
])

function hasUnclosedTurnEvent(entries: AcpSessionState['events'], expectedTurn?: number): boolean {
  if (expectedTurn !== undefined) {
    let sawStart = false
    for (let i = entries.length - 1; i >= 0; i--) {
      const ev = entries[i]!.event
      if (ev.type === 'turn/end' && record(ev.data).turn === expectedTurn) return false
      if (ev.type === 'turn/start' && record(ev.data).turn === expectedTurn) sawStart = true
    }
    return sawStart
  }
  let maxNumericStartTurn = -1
  const seenNumericStartTurns = new Set<number>()
  const endedNumericTurns = new Set<number>()
  let trailingUnnumberedOpen = false
  for (let i = 0; i < entries.length; i++) {
    const ev = entries[i]!.event
    if (ev.type === 'turn/start') {
      const t = record(ev.data).turn
      if (typeof t === 'number') {
        seenNumericStartTurns.add(t)
        if (t > maxNumericStartTurn) maxNumericStartTurn = t
      } else {
        trailingUnnumberedOpen = true
      }
    } else if (ev.type === 'turn/end') {
      const t = record(ev.data).turn
      if (typeof t === 'number') {
        endedNumericTurns.add(t)
        // A late turn/end for an earlier numbered turn/start MUST NOT close a newer unnumbered open turn!
        if (!seenNumericStartTurns.has(t)) trailingUnnumberedOpen = false
      } else {
        trailingUnnumberedOpen = false
      }
    }
  }
  if (trailingUnnumberedOpen) return true
  if (maxNumericStartTurn >= 0) {
    return !endedNumericTurns.has(maxNumericStartTurn)
  }
  return false
}

const canonicalEventBodyCache = new WeakMap<NativeEvent, string>()

function canonicalEventBody(ev: NativeEvent): string {
  const cached = canonicalEventBodyCache.get(ev)
  if (cached !== undefined) return cached
  const { seq: _seq, ...rest } = ev
  const json = JSON.stringify(rest)
  if (Object.isFrozen(ev)) canonicalEventBodyCache.set(ev, json)
  return json
}

function hasInFlightTranscriptTurn(entries: AcpSessionState['events'], now = Date.now()): boolean {
  const time = entries.at(-1)?.event.time
  if (time === undefined || !Number.isFinite(time) || now - time >= 15 * 60_000 || time - now >= 60_000) return false
  return hasUnclosedTurnEvent(entries)
}

function normalizedPrompt(text: string): string {
  return text.replace(/\r\n?/g, '\n').trim()
}

function humanPromptText(event: NativeEvent): string | undefined {
  if (event.type !== 'user/message') return undefined
  const data = record(event.data)
  if (data.role !== 'user' || record(data.source).kind !== 'user') return undefined
  return normalizedPrompt(extractPromptText(array(data.content)) ?? '')
}

function findTurnUserAnchor(
  events: AcpSessionState['events'],
  turnNum: number,
): { userMessageId?: string; requestId?: string } {
  let startIdx = -1
  for (let i = events.length - 1; i >= 0; i--) {
    const ev = events[i]!.event
    if (ev.type === 'turn/start' && record(ev.data).turn === turnNum) {
      startIdx = i
      break
    }
  }
  if (startIdx < 0) return {}
  for (let i = startIdx + 1; i < events.length; i++) {
    const ev = events[i]!.event
    if (ev.type === 'turn/start') break
    if (ev.type === 'user/message') {
      const d = record(ev.data)
      const userMessageId = string(d.id)
      const requestId = string(record(d.source).rpcId)
      return {
        ...(userMessageId ? { userMessageId } : {}),
        ...(requestId ? { requestId } : {}),
      }
    }
  }
  return {}
}

function parseTurnNumberFromId(turnId: string | undefined): number | undefined {
  if (!turnId) return undefined
  const m = /^turn:(\d+)$/.exec(turnId.trim())
  if (!m?.[1]) return undefined
  const n = Number(m[1])
  return Number.isInteger(n) && n >= 1 ? n : undefined
}

/**
 * Reconcile durable ID-bound `operationId` (`rpcId`), `failedTail`, `lastTurnError`, and `canceledTurnTargets`
 * onto disk-hydrated events. NEVER backfills `rpcId` by matching prompt text or counting occurrences!
 */
function reconcileDiskTurnMetadata(
  session: AcpSessionState,
  rows: AcpSessionState['events'],
  operationBindings?: Readonly<Record<string, string>>,
  diskOffset = 0,
): AcpSessionState['events'] {
  const hasBindings = Boolean(operationBindings && Object.keys(operationBindings).length > 0)
  if (!hasBindings && !session.failedTail && !session.lastTurnError && !session.canceledTurnTargets?.length) {
    return rows
  }
  const entries = rows.map(row => {
    if (row.event.type !== 'user/message') return row
    const data = record(row.event.data)
    const source = record(data.source)
    if (source.rpcId) return row
    const anchorId = string(data.id)
    const boundRpcId = anchorId && operationBindings ? operationBindings[anchorId] : undefined
    if (!boundRpcId) return row
    return {
      ...row,
      event: freezeAcpEvent({
        ...row.event,
        data: {
          ...data,
          source: { ...(Object.keys(source).length > 0 ? source : { kind: 'user' }), rpcId: boundRpcId },
        },
      }),
    }
  })
  const tail = session.failedTail
  if (tail) {
    const localUser = tail.entries.find(row => row.event.type === 'user/message')
    const operationId = string(record(record(localUser?.event.data).source).rpcId)
    const persisted = operationId
      ? entries.some(({ event }) => event.type === 'user/message' && record(record(event.data).source).rpcId === operationId)
      : diskOffset + rows.length > tail.baseLength
    if (persisted) {
      delete session.failedTail
    } else {
      let lastSeq = entries.at(-1)?.event.seq ?? session.committedSeqMax ?? -1
      for (const row of tail.entries) {
        lastSeq = Math.max(lastSeq + 1, row.event.seq)
        entries.push(row.event.seq === lastSeq ? row : { ...row, event: freezeAcpEvent({ ...row.event, seq: lastSeq }) })
      }
    }
  }
  // Reconcile durable prompt_failed error onto a disk-hydrated turn whose USER_INPUT
  // hit transcript.jsonl before upstream rejected (e.g. HTTP 429 quota exhausted), so
  // transcript-loader's synthetic `aborted/system` never masks the real failure message.
  const lastTurnError = session.lastTurnError
  if (lastTurnError && entries.length > 0) {
    let lastTurnStartIdx = -1
    for (let i = entries.length - 1; i >= 0; i--) {
      if (entries[i]!.event.type === 'turn/start') { lastTurnStartIdx = i; break }
    }
    if (lastTurnStartIdx >= 0) {
      let sawAssistant = false
      let lastUserText: string | undefined
      let lastUserRpcId: string | undefined
      let lastUserTime: number | undefined
      let lastStepEndIdx = -1
      let lastTurnEndIdx = -1
      for (let i = lastTurnStartIdx + 1; i < entries.length; i++) {
        const ev = entries[i]!.event
        if (ev.type === 'assistant/message') sawAssistant = true
        else if (ev.type === 'user/message') {
          const evData = record(ev.data)
          const evSource = record(evData.source)
          lastUserText = humanPromptText(ev) ?? (evSource.kind === 'system' ? undefined : normalizedPrompt(extractPromptText(array(evData.content)) ?? ''))
          lastUserRpcId = string(evSource.rpcId)
          if (typeof ev.time === 'number') lastUserTime = ev.time
        } else if (ev.type === 'step/end') lastStepEndIdx = i
        else if (ev.type === 'turn/end') lastTurnEndIdx = i
      }
      if (sawAssistant || (lastUserTime !== undefined && lastUserTime > lastTurnError.failedAt + 5_000)) {
        delete session.lastTurnError
      } else if (lastTurnEndIdx >= 0) {
        const turnEnd = entries[lastTurnEndIdx]!.event
        const endData = record(turnEnd.data)
        const endReason = record(endData.reason)
        const isSyntheticSystemAbort = endReason.kind === 'aborted' && record(endReason.reason).kind === 'system'
        const rpcMatched = Boolean(lastTurnError.rpcId && lastUserRpcId && lastTurnError.rpcId === lastUserRpcId)
        const textAndTimeMatched = lastTurnError.promptText !== undefined
          && lastUserText === normalizedPrompt(lastTurnError.promptText)
          && (lastUserTime === undefined || Math.abs(lastUserTime - lastTurnError.startedAt) <= 60_000)
        const timeOnlyMatched = !lastTurnError.promptText && lastUserTime !== undefined
          && Math.abs(lastUserTime - lastTurnError.startedAt) <= 15_000
        if (isSyntheticSystemAbort && (rpcMatched || textAndTimeMatched || timeOnlyMatched)) {
          const settledAt = Math.max(turnEnd.time, lastTurnError.failedAt)
          if (lastStepEndIdx >= 0 && lastStepEndIdx < lastTurnEndIdx) {
            const stepEnd = entries[lastStepEndIdx]!.event
            entries[lastStepEndIdx] = { ...entries[lastStepEndIdx]!, event: freezeAcpEvent({ ...stepEnd, time: settledAt }) }
          }
          entries[lastTurnEndIdx] = {
            ...entries[lastTurnEndIdx]!,
            event: freezeAcpEvent({
              ...turnEnd,
              time: settledAt,
              data: {
                ...endData,
                reason: {
                  kind: 'error',
                  error: { code: lastTurnError.code, message: lastTurnError.message },
                },
              },
            }),
          }
        }
      }
    }
  }
  const canceledTargets = session.canceledTurnTargets
  if (canceledTargets?.length && hasInFlightTranscriptTurn(entries)) {
    let lastTurnStartIdx = -1
    for (let i = entries.length - 1; i >= 0; i--) {
      if (entries[i]!.event.type === 'turn/start') { lastTurnStartIdx = i; break }
    }
    if (lastTurnStartIdx >= 0) {
      const turnData = record(entries[lastTurnStartIdx]!.event.data)
      const turnNum = typeof turnData.turn === 'number' ? turnData.turn : 1
      const { userMessageId, requestId } = findTurnUserAnchor(entries, turnNum)
      const matchedTarget = canceledTargets.find(target => {
        if (target.turn !== turnNum) return false
        if (target.requestId && requestId && target.requestId !== requestId) return false
        if (target.userMessageId && userMessageId && !/^user:\d{13}$/.test(target.userMessageId) && target.userMessageId !== userMessageId) {
          return false
        }
        return true
      })
      if (matchedTarget) {
        let openStep: number | undefined
        for (let i = lastTurnStartIdx + 1; i < entries.length; i++) {
          const ev = entries[i]!.event
          if (ev.type === 'step/start') openStep = typeof record(ev.data).step === 'number' ? Number(record(ev.data).step) : 1
          else if (ev.type === 'step/end') openStep = undefined
        }
        const endTime = Math.max(matchedTarget.canceledAt, entries.at(-1)?.event.time ?? matchedTarget.canceledAt)
        if (openStep !== undefined) {
          entries.push({
            type: 'event',
            event: freezeAcpEvent({ seq: entries.length, time: endTime, type: 'step/end', data: { turn: turnNum, step: openStep } }) as AcpSessionState['events'][number]['event'],
          })
        }
        entries.push({
          type: 'event',
          event: freezeAcpEvent({
            seq: entries.length,
            time: endTime,
            type: 'turn/end',
            data: { turn: turnNum, reason: { kind: 'aborted', reason: { kind: 'user' } } },
          }) as AcpSessionState['events'][number]['event'],
        })
      }
    }
  }
  return entries
}

/**
 * Browser-safe, in-memory Harness projection for the independent Agent ACP domain. Projects
 * cwd workspaces and ACP sessions onto the native DSH Workspace / Session /
 * Composer surface without writing DSH SessionStore.
 */
function normalizeTurnEndReason(raw: JsonRecord): JsonRecord {
  const kind = string(raw.kind)
  if (kind === 'aborted') {
    const inner = isRecord(raw.reason) && typeof raw.reason.kind === 'string' && raw.reason.kind
      ? { ...raw.reason }
      : { kind: 'user' }
    return { kind: 'aborted', reason: inner }
  }
  if (kind === 'error') {
    const err = isRecord(raw.error) && typeof raw.error.message === 'string' && raw.error.message
      ? { ...raw.error }
      : { code: 'TURN_ERROR', message: 'Turn ended with an error.' }
    return { kind: 'error', error: err }
  }
  if (kind === 'interrupted') return { kind: 'interrupted' }
  if (kind === 'completed') return { kind: 'completed' }
  return { ...raw }
}

export class AcpVirtualHarness implements RemoteTypertGatewayTarget {
  private readonly live: AcpLiveProjection
  private readonly events: AcpEventCarrier
  private readonly titles: AcpSessionTitles


  private readonly workspaceById = new Map<string, AcpVirtualWorkspaceView>()
  private readonly sessions = new Map<string, AcpSessionState>()
  private promptRunSeq = 0
  private readonly workspaceStreams = new Set<AsyncValueQueue>()
  private readonly controlStreams = new Set<AsyncValueQueue>()
  private readonly eventStreams = new Map<string, AsyncValueQueue>()
  private readonly follows = new Set<FollowState>()
  private readonly pendingApprovals = new Map<string, PendingApproval & { params?: JsonRecord }>()
  private readonly historyTurns = new WeakMap<AcpSessionState['events'], { count: number; max: number }>()
  private readonly promptAdmissions = new WeakMap<AcpSessionState, Promise<void>>()
  private readonly submittingPrompts = new WeakMap<AcpSessionState, AcpPromptSubmission>()
  private readonly drainingPrompts = new WeakMap<AcpSessionState, AcpPromptSubmission>()
  private readonly startingQueueItems = new Set<string>()
  private readonly pendingHistory = new Map<string, Promise<AcpSessionState['events'] | undefined>>()
  private selectedWorkspaceId?: string
  private lastOpenedSessionId?: string
  private readonly openedWorkspaceSessions = new Map<string, string>()
  private readonly configRevisions = new Map<string, number>()
  private readonly inFlightModelSelections = new Map<string, { revision: number; target: AcpModelSelection }>()
  private readonly selectedModels = new Map<string, AcpModelSelection>()
  private readonly pendingModels = new Map<string, AcpModelSelection>()
  private readonly modelDefaults = new Map<string, { defaultModel: string; defaultEffort?: string }>()
  private readonly selectedPermissions = new Map<string, AcpPermissionPreset>()
  private readonly approvalModes = new Map<string, 'auto' | 'read-only' | 'on-request'>()
  private readonly durableStore: AcpDurableStateStore
  private embeddedExecutor?: SessionExecutor
  private nextEmbeddedWireId = 0
  private readonly embeddedActiveReservations = new Map<string, {
    execKey: string
    runId: string
    itemId: string
    operationId: string
    isDirectIdleEnqueue: boolean
  }>()
  private readonly persistedSessions = new Map<string, PersistedAcpSessionState>()
  private readonly restoredActivityPending = new Map<string, number>()
  private readonly pendingLegacyQueueMigrations: Array<{
    sid: string
    rawId: string
    engineKey: string
    operationId: string
    itemId: string
    seedUnverified: boolean
    payload: Record<string, unknown>
  }> = []
  private flushingLegacyQueueMigrations = false
  private commandSeq = 0
  private lastProjectionSeq = 0
  private readonly imageAttachments = new Map<string, { sessionId: string; attachment: unknown; data: string }>()
  private readonly knownImageAttachmentRefs = new Map<string, { attachment: unknown; path?: string }>()
  private readonly rawDiskSettledOffsets = new WeakMap<AcpSessionState, number>()
  private readonly terminatedBackgroundTerminals = new Set<string>()
  private readonly externalDrainTimers = new Map<string, ReturnType<typeof setInterval>>()
  private readonly pendingRunRecoveryTimers = new Map<string, ReturnType<typeof setTimeout>>()
  private pendingRunRecoveryTokenSeq = 0
  private readonly pendingRunRecoveryInFlight = new Map<string, number>()
  private pendingRunRecoveryBaseDelayMs = 60
  private pendingRunRecoveryMaxDelayMs = 30_000
  private readonly transcriptMutations = new Set<AcpSessionState>()
  private transcriptOverrides?: TranscriptPathOverrides
  private homeDirOverride?: string
  private closed = false
  private readonly archivedSessionIds = new Set<string>()
  private readonly deletedSessionIds = new Set<string>()

  constructor(
    private readonly client: AcpClientLike,
    private readonly host: { deviceId: string; name: string },
    readonly backend: AcpCatalogBackend = 'antigravity',
    /**
     * Host gateway used for endpoints this virtual Harness does not project
     * (settings, plugins, models, credentials, …). A real Harness workspace
     * serves them from the Host; without this fallback the native Client would
     * see `method-not-found` for every global surface and can fail its render.
     */
    private readonly hostCarrier?: RemoteTypertGatewayTarget,
    _unusedHistoryCache?: unknown,
    private readonly stateFilePath?: string,
    homeDirOverride?: string,
  ) {
    if (homeDirOverride) this.homeDirOverride = homeDirOverride
    this.titles = new AcpSessionTitles(backend, client, this.sessions,
      (sessionId, title) => this.events.publishProjection(sessionId, 'title', title))
    const clientWithProvider = client as unknown as {
      setKnownWaitingRunsProvider?: (fn: () => Array<{ sourceSessionId?: string; runId?: string; operationId?: string }>) => void
    }
    if (typeof clientWithProvider.setKnownWaitingRunsProvider === 'function') {
      clientWithProvider.setKnownWaitingRunsProvider(() => this.collectKnownWaitingRuns())
    }
    this.durableStore = new AcpDurableStateStore(this.stateFilePath)
    const loadedDurable = this.durableStore.load()
    if (loadedDurable) {
      let migratedLegacyQueues = false
      for (const archivedId of loadedDurable.archivedSessionIds) {
        this.archivedSessionIds.add(archivedId)
      }
      for (const deletedId of loadedDurable.deletedSessionIds ?? []) {
        this.deletedSessionIds.add(deletedId)
      }
      for (const [sid, snap] of Object.entries(loadedDurable.sessions)) {
        const rawId = nativeAcpId(sid, this.backend)
        // One-time startup migration of any legacy persisted `inFlightQueuedItem` / `queuedPrompts`
        // from `acp-ledger-db.ts` into the single `SessionExecutor` SQLite queue (marking unverified
        // `inFlightQueuedItem` as `unverified` rather than auto-resending, per Astra's audit!).
        const rawLegacyInFlight = isRecord(snap.inFlightQueuedItem)
          ? (isRecord(snap.inFlightQueuedItem.item)
            ? (snap.inFlightQueuedItem.item as unknown as AcpPromptSubmission)
            : ('text' in snap.inFlightQueuedItem || 'id' in snap.inFlightQueuedItem || 'requestId' in snap.inFlightQueuedItem
              ? (snap.inFlightQueuedItem as unknown as AcpPromptSubmission)
              : undefined))
          : undefined
        if (this.backend !== 'antigravity' && (rawLegacyInFlight || snap.queuedPrompts?.length)) {
          const usesHostClient = this.client.isDirectHostClient === true
          const execKey = resolveExecutorSessionKeyString(rawId, this.backend)
          const engineKey = this.backend
          if (usesHostClient && typeof this.client.call === 'function') {
            if (rawLegacyInFlight) {
              const inf = rawLegacyInFlight
              const opId = inf.requestId ?? inf.id ?? `legacy-inflight:${rawId}:${Date.now()}`
              const itemId = inf.id ?? `queue:${opId}`
              this.pendingLegacyQueueMigrations.push({
                sid,
                rawId,
                engineKey,
                operationId: opId,
                itemId,
                seedUnverified: true,
                payload: {
                  prompt: [
                    ...(inf.text ? [{ type: 'text', text: inf.text }] : []),
                    ...(inf.images ?? []).map(img => ({ type: 'image', mimeType: img.mimeType, data: img.data })),
                  ],
                  ...(snap.cwd ? { cwd: snap.cwd } : {}),
                  ...(inf.text !== undefined ? { text: inf.text } : {}),
                  ...(inf.structuredInput ? { structuredInput: inf.structuredInput } : {}),
                },
              })
            }
            if (snap.queuedPrompts?.length) {
              for (let qi = 0; qi < snap.queuedPrompts.length; qi++) {
                const q = snap.queuedPrompts[qi]!
                const opId = q.requestId ?? q.id ?? `legacy-queued:${rawId}:${qi}:${Date.now()}`
                const itemId = q.id ?? `queue:${opId}`
                this.pendingLegacyQueueMigrations.push({
                  sid,
                  rawId,
                  engineKey,
                  operationId: opId,
                  itemId,
                  seedUnverified: false,
                  payload: {
                    prompt: [
                      ...(q.text ? [{ type: 'text', text: q.text }] : []),
                      ...(q.images ?? []).map(img => ({ type: 'image', mimeType: img.mimeType, data: img.data })),
                    ],
                    ...(snap.cwd ? { cwd: snap.cwd } : {}),
                    ...(q.text !== undefined ? { text: q.text } : {}),
                    ...(q.structuredInput ? { structuredInput: q.structuredInput } : {}),
                  },
                })
              }
            }
          } else {
            const exec = this.getEmbeddedExecutor()
            if (rawLegacyInFlight) {
              const inf = rawLegacyInFlight
              const opId = inf.requestId ?? inf.id ?? `legacy-inflight:${rawId}:${Date.now()}`
              const itemId = inf.id ?? `queue:${opId}`
              exec.seedLegacyUnverifiedItem({
                sessionId: execKey,
                nativeSessionId: rawId,
                engineKey,
                itemId,
                operationId: opId,
                payload: {
                  prompt: [
                    ...(inf.text ? [{ type: 'text', text: inf.text }] : []),
                    ...(inf.images ?? []).map(img => ({ type: 'image', mimeType: img.mimeType, data: img.data })),
                  ],
                  ...(snap.cwd ? { cwd: snap.cwd } : {}),
                  ...(inf.text !== undefined ? { text: inf.text } : {}),
                  ...(inf.structuredInput ? { structuredInput: inf.structuredInput } : {}),
                },
              })
              delete snap.inFlightQueuedItem
              migratedLegacyQueues = true
            }
            if (snap.queuedPrompts?.length) {
              for (let qi = 0; qi < snap.queuedPrompts.length; qi++) {
                const q = snap.queuedPrompts[qi]!
                const opId = q.requestId ?? q.id ?? `legacy-queued:${rawId}:${qi}:${Date.now()}`
                const itemId = q.id ?? `queue:${opId}`
                exec.enqueue({
                  operationId: opId,
                  itemId,
                  sessionId: execKey,
                  nativeSessionId: rawId,
                  engineKey,
                  holdInQueue: true,
                  payload: {
                    prompt: [
                      ...(q.text ? [{ type: 'text', text: q.text }] : []),
                      ...(q.images ?? []).map(img => ({ type: 'image', mimeType: img.mimeType, data: img.data })),
                    ],
                    ...(snap.cwd ? { cwd: snap.cwd } : {}),
                    ...(q.text !== undefined ? { text: q.text } : {}),
                    ...(q.structuredInput ? { structuredInput: q.structuredInput } : {}),
                  },
                })
              }
              delete snap.queuedPrompts
              migratedLegacyQueues = true
            }
          }
        }
        this.persistedSessions.set(sid, snap)
        if (!this.deletedSessionIds.has(sid) && typeof snap.cwd === 'string' && snap.cwd.length > 0) {
          const registered = this.registerSession(rawId, snap.cwd, snap.customTitle, snap.createdAt ?? Date.now(), snap.updatedAt ?? Date.now(), snap.blank ?? true)
          this.restoredActivityPending.set(sid, registered.updatedAt)
          if (snap.collaborationMode) registered.collaborationMode = snap.collaborationMode
          if (snap.acpMode) registered.acpMode = snap.acpMode
          if (snap.contextPressure) registered.contextPressure = { ...snap.contextPressure }
          if (snap.availableCommands?.length) registered.availableCommands = [...snap.availableCommands]
          if (!this.archivedSessionIds.has(sid)) {
            this.attachSessionToWorkspace(snap.cwd, sid)
          }
        }
        if (snap.selectedModel) {
          this.selectedModels.set(sid, snap.selectedModel)
        }
        if (snap.pendingModel) {
          this.pendingModels.set(sid, snap.pendingModel)
        }
        if (typeof snap.configRevision === 'number' && Number.isFinite(snap.configRevision)) {
          this.configRevisions.set(sid, Math.max(0, Math.trunc(snap.configRevision)))
        }
        if (snap.permissionPreset) {
          this.selectedPermissions.set(sid, snap.permissionPreset)
        }
        if (snap.approvalMode) {
          this.approvalModes.set(sid, snap.approvalMode)
        }
      }
      if (migratedLegacyQueues) {
        this.durableStore.save({
          version: 1,
          archivedSessionIds: [...this.archivedSessionIds],
          deletedSessionIds: [...this.deletedSessionIds],
          sessions: Object.fromEntries(this.persistedSessions),
        })
      }
    }
    const owner = this
    // Keep the native permission payload alongside the handle owned by the live projection.
    class SourceLiveProjection extends AcpLiveProjection {
      override acceptApproval(follow: FollowState, params: JsonRecord, method: string): void {
        super.acceptApproval(follow, params, method)
        const pending = owner.pendingApprovals.get(String(params.requestHandle))
        if (pending?.sessionId === follow.sessionId && (method === 'session/request_permission' || method === 'elicitation/create')) {
          pending.method = method
          pending.params = params
        }
      }
    }
    this.live = new SourceLiveProjection({
      ensureSessionRegistered: (...args) => owner.ensureSessionRegistered(...args),
      get sessions() { return owner.sessions },
      hydrateSession: (...args) => owner.hydrateSession(...args),
      historyPage: (...args) => owner.historyPage(...args),
      persistDurableState: () => owner.persistDurableState(),
      get follows() { return owner.follows },
      get backend() { return owner.backend },
      modelSelectionProjection: (...args) => owner.modelSelectionProjection(...args),
      get client() { return owner.client },
      emitRemoteEvent: (event, args) => {
        owner.events.emitRemoteEvent(event, args)
      },
      get selectedModels() { return owner.selectedModels },
      publishProjection: (...args) => owner.events.publishProjection(...args),
      nextProjectionSeq: (...args) => owner.nextProjectionSeq(...args),
      refreshSessionTitle: (...args) => owner.titles.refresh(...args),
      applySessionTitle: (...args) => owner.titles.applyNative(...args),
      publishWorkspaceBaseline: () => owner.publishWorkspaceBaseline(),
      get pendingApprovals() { return owner.pendingApprovals },
      emitApproval: (...args) => owner.events.emitApproval(...args),
      modelSelection: (...args) => owner.modelSelection(...args),
      permissionsProjection: (...args) => owner.permissionsProjection(...args),
      permissionSelection: (...args) => owner.permissionSelection(...args),
      getApprovalMode: id => owner.getApprovalMode(id),
      rememberOpenedSession: sessionId => owner.rememberOpenedSession(sessionId),
      syncSessionCache: session => owner.syncSessionCache(session),
      markSessionCacheStale: () => undefined,
      drainQueuedPrompt: (session, follow) => owner.drainQueuedPrompt(session, follow),
      onLiveTurnProgress: session => owner.handleEmbeddedLiveTurnProgress(session),
      onLiveTurnSettled: (session, follow, info) => owner.handleEmbeddedLiveTurnSettled(session, follow, info),
      enqueueGoalContinuation: (session, text, itemId) => owner.enqueueGoalContinuation(session, text, itemId),
      hasQueuedItems: session => owner.hasEmbeddedQueuedItems(session),
      acceptUpstreamModelUpdate: (sessionId, candidate) =>
        owner.acceptUpstreamModelUpdate(sessionId, candidate),
      clearPendingModel: sessionId => owner.clearPendingModel(sessionId),
      flushPendingModelUpstream: (sessionId, acpSessionId) =>
        owner.flushPendingModelUpstream(sessionId, acpSessionId),
      onEngineLifecycleUpdate: (sessionId, kind, update) => owner.handleEngineLifecycleUpdate(sessionId, kind, update),
      onTerminalState: (sessionId, update) => { const session = owner.sessions.get(sessionId); if (session) owner.applyTerminalState(session, update) },
      clearBackgroundWaitOnTurnEnd: (session, outcome, turn) => owner.clearBackgroundWaitOnTurnEnd(session, outcome, turn),
      recordInterruptedTurn: (session, turn) => owner.recordInterruptedTurn(session, turn),
      recordTurnOutcome: (session, turn, reason) => owner.recordTurnOutcome(session, turn, reason),
      recordTurnReceipt: (session, turn, outcome, completed) =>
        owner.recordTurnReceipt(session, turn, outcome, completed),
      refreshOutOfTurnSession: session => owner.refreshOutOfTurnSession(session),
    })
    this.events = new AcpEventCarrier({
      get archivedSessionIds() { return owner.archivedSessionIds },
      get workspaceStreams() { return owner.workspaceStreams },
      visibleWorkspaces: (...args) => owner.visibleWorkspaces(...args),
      get controlStreams() { return owner.controlStreams },
      get eventStreams() { return owner.eventStreams },
      get selectedWorkspaceId() { return owner.selectedWorkspaceId },
      get workspaceById() { return owner.workspaceById },
      backendLabel: (...args) => owner.backendLabel(...args),
      get pendingApprovals() { return owner.pendingApprovals },
      get client() { return owner.client },
      get sessions() { return owner.sessions },
      nextProjectionSeq: (...args) => owner.nextProjectionSeq(...args),
    })
  }

  private firstPendingApprovalId(sessionId: string): string | undefined {
    for (const approval of this.pendingApprovals.values()) {
      if (approval.sessionId === sessionId && approval.params !== undefined) return approval.requestHandle
    }
    return undefined
  }

  private isDesktopSession(session: AcpSessionState): boolean {
    return this.backend === 'antigravity'
      && resolveAntigravityConversationRootSync(session.acpSessionId, undefined, this.homeDirOverride).kind === 'desktop'
  }

  private readonly terminalStates = new WeakMap<AcpSessionState, JsonRecord>()

  private applyTerminalState(session: AcpSessionState, state: JsonRecord): void {
    if (this.backend !== 'antigravity' || typeof state.phase !== 'string') return
    const previous = this.terminalStates.get(session)
    if (previous?.runtimeEpoch === state.runtimeEpoch && typeof state.revision === 'number'
      && typeof previous?.revision === 'number' && state.revision < previous.revision) return
    this.terminalStates.set(session, state)
    const active = state.phase === 'running' || state.phase === 'awaiting_approval' || state.phase === 'awaiting_question'
    const terminalIdle = state.phase === 'idle' || state.phase === 'dead'
    // Clear stale pending approvals/questions once the native terminal has moved
    // on to idle, running, or dead (e.g. approved directly in tmux or dismissed).
    let clearedApprovals = false
    if (state.phase === 'idle' || state.phase === 'running' || state.phase === 'dead') {
      for (const [handle, pending] of this.pendingApprovals) {
        if (pending.sessionId === session.sessionId) {
          this.pendingApprovals.delete(handle)
          clearedApprovals = true
        }
      }
    }
    // Transient `unknown` / `booting` / `trust_prompt` captures must never mark an idle session as running.
    const running = active ? true : terminalIdle ? false : Boolean(session.running)
    const changed = clearedApprovals || previous?.phase !== state.phase || previous?.inputIssue !== state.inputIssue || previous?.turnId !== state.turnId || previous?.mode !== state.mode
      || previous?.model !== state.model || previous?.effort !== state.effort || session.running !== running
    session.running = running
    // Old persisted execution guesses have no authority over the native pane.
    delete session.brokerInFlight
    delete session.brokerWaitingBackground
    delete session.backgroundWait
    delete session.dbNotFullyIdle
    delete session.activeExecutorRunId
    if (running && string(state.turnId)) session.activeTurnId = string(state.turnId)
    else delete session.activeTurnId
    if (typeof state.mode === 'string') session.acpMode = state.mode
    if (isRecord(state.selection) && typeof state.selection.model === 'string') {
      this.selectedModels.set(session.sessionId, {
        provider: 'antigravity', model: state.selection.model,
        ...(typeof state.selection.reasoningEffort === 'string' ? { reasoningEffort: state.selection.reasoningEffort } : {}),
      })
    }
    this.syncTurnPhase(session)
    this.syncSessionCache(session)
    if (changed) {
      this.events.emitRemoteEvent('api-session/status', [session.sessionId, running])
      this.publishWorkspaceBaseline()
    }
    if (state.phase === 'idle' || state.phase === 'running') {
      if (this.pendingModels.has(session.sessionId)) {
        void this.flushPendingModelUpstream(session.sessionId, session.acpSessionId)
      }
      if (session.pendingAcpMode && this.client.call) {
        const modeId = session.pendingAcpMode
        void this.client.call('session/set_mode', { backend: this.backend, sessionId: session.acpSessionId, modeId })
          .then(res => {
            if (record(res).deferred !== true && session.pendingAcpMode === modeId) {
              delete session.pendingAcpMode
              delete session.pendingCollaborationMode
              session.acpMode = modeId
              this.persistDurableState()
              this.syncSessionCache(session)
            }
          })
          .catch(() => undefined)
      }
    }
  }

  private async admitTerminalPrompt(session: AcpSessionState, request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    if (this.isDesktopSession(session)) return failure('read-only', '桌面版会话仅支持阅读。')
    if (!this.client.call) return failure('method-not-supported', 'The source does not expose terminal input.')
    if (request.queue === true || request.queued === true) {
      return failure('method-not-supported', 'Queueing is managed by this client.')
    }
    const content = array(request.content)
    if (content.some(part => record(part).type !== 'text')) {
      return failure('attachment-error', 'Upload attachments to the source workspace before sending their paths.')
    }
    const text = extractPromptText(content)
    if (!text?.trim()) return failure('invalid-message', 'The prompt is empty.')
    signal.throwIfAborted()
    await this.live.ensureFollow(session)
    signal.throwIfAborted()
    if (this.pendingModels.has(session.sessionId)) {
      await this.flushPendingModelUpstream(session.sessionId, session.acpSessionId).catch(() => undefined)
    }
    if (session.pendingAcpMode) {
      const modeId = session.pendingAcpMode
      const res = record(await this.client.call('session/set_mode', { backend: this.backend, sessionId: session.acpSessionId, modeId }, signal).catch(() => undefined))
      if (res.deferred !== true && session.pendingAcpMode === modeId) {
        delete session.pendingAcpMode
        delete session.pendingCollaborationMode
        session.acpMode = modeId
        this.persistDurableState()
      }
    }
    const prelude = session.forkContextPrelude
    const wireText = prelude ? `${prelude}\n\n[Current user message]\n${text}` : text
    const accepted = record(await this.client.call('session/prompt', {
      sessionId: session.acpSessionId, cwd: session.cwd,
      prompt: [{ type: 'text', text: wireText }],
      ...(request.steer === true ? {
        steer: true,
        ...(request.expectedTurnId !== undefined ? { expectedTurnId: request.expectedTurnId } : {}),
      } : {}),
      ...(typeof request.requestId === 'string' ? { operationId: request.requestId } : {}),
    }, signal))
    if (accepted.accepted !== true) return failure('delivery-unconfirmed', 'The terminal did not confirm this submission.')
    if (isRecord(accepted.runtimeState)) this.applyTerminalState(session, accepted.runtimeState)
    session.staleHistory = true
    session.updatedAt = Date.now()
    this.restoredActivityPending.delete(session.sessionId)
    if (prelude && session.forkContextPrelude === prelude) {
      delete session.forkContextPrelude
      this.persistDurableState()
    }
    this.syncSessionCache(session)
    return success({ ...accepted, accepted: true, queued: false })
  }

  private syncTurnPhase(session: AcpSessionState, awaitingBgOverride?: boolean): AcpTurnPhase {
    const brokerOwned = this.isBrokerOwnedActive(session)
    const transcriptInFlight = false
    const awaitingBg = awaitingBgOverride ?? (() => {
      const bg = this.computeBackgroundActivity(session)
      return this.backend !== 'antigravity' && Boolean(bg?.state === 'running' && bg.awaitingWakeup)
    })()
    return syncSessionTurnPhase(session, this.firstPendingApprovalId(session.sessionId), {
      brokerOwned,
      transcriptInFlight,
      awaitingBackgroundWakeup: awaitingBg,
    })
  }

  private isSessionWaiting(session: AcpSessionState): boolean {
    return this.syncTurnPhase(session).kind === 'waiting_approval'
  }

  private isSessionBusyForSurgery(session: AcpSessionState): boolean {
    return this.syncTurnPhase(session).kind !== 'idle'
  }

  private persistedSessionsReconciled = false

  private syncPersistedSessionEntry(sid: string, session: AcpSessionState | undefined): void {
    if (!session) {
      if (this.deletedSessionIds.has(sid)) this.persistedSessions.delete(sid)
      return
    }
    const selectedModel = this.selectedModels.get(sid)
    const pendingModel = this.pendingModels.get(sid) ?? session.pendingModel
    const configRevision = this.configRevisions.get(sid)
    const permissionPreset = this.selectedPermissions.get(sid)
    const approvalMode = this.approvalModes.get(sid)
    const customTitle = session.titleOverridden ? session.title : undefined
    const blank = session.blank && session.events.length === 0 && (session.committedDiskCount ?? 0) === 0
    const prevPersisted = this.persistedSessions.get(sid)
    const hasPendingLegacyMigration = this.pendingLegacyQueueMigrations.some(m => m.sid === sid)
    const unmigratedInFlight = hasPendingLegacyMigration ? prevPersisted?.inFlightQueuedItem : undefined
    const unmigratedQueued = hasPendingLegacyMigration && prevPersisted?.queuedPrompts?.length
      ? prevPersisted.queuedPrompts
      : undefined
    if (
      blank ||
      this.archivedSessionIds.has(sid) ||
      unmigratedInFlight !== undefined ||
      unmigratedQueued !== undefined ||
      customTitle !== undefined ||
      selectedModel !== undefined ||
      pendingModel !== undefined ||
      configRevision !== undefined ||
      permissionPreset !== undefined ||
      approvalMode !== undefined ||
      session.collaborationMode !== undefined ||
      session.acpMode !== undefined ||
      session.contextPressure !== undefined ||
      Boolean(session.availableCommands?.length) ||
      Boolean(session.goal) ||
      session.goalRevisionCounter !== undefined ||
      session.goalClearedAtSeq !== undefined ||
      session.goalClearedAt !== undefined ||
      Boolean(session.forkedFromNativeId) ||
      session.forkBoundaryTurn !== undefined ||
      Boolean(session.forkContextPrelude) ||
      Boolean(session.forkedEvents?.length) ||
      session.forkedEventsExternal === true ||
      Boolean(session.forkedEventsTruncated) ||
      Boolean(session.lastTurnError) ||
      Boolean(session.backgroundWait?.tasks.length) ||
      session.brokerWaitingBackground === true ||
      Boolean(session.activeOperationId) ||
      Boolean(session.activeExecutorRunId) ||
      session.lastExecutorRevision !== undefined ||
      Boolean(session.settledExecutorRunIds?.length) ||
      session.pendingEndTurnOnBackgroundDrain === true ||
      session.autoDrainPaused === true ||
      Boolean(session.interruptedBackground && (session.interruptedBackground.tasks.length > 0 || session.interruptedBackground.dismissed || (session.interruptedBackground.dismissedIds?.length ?? 0) > 0 || (session.interruptedBackground.dismissedUpTo ?? 0) > 0)) ||
      Boolean(session.turnOutcomes && Object.keys(session.turnOutcomes).length > 0) ||
      session.metadata !== undefined
    ) {
      const MAX_PERSISTED_FORK_EVENTS = 50_000
      const forkExceedsCap = Boolean(session.forkedEvents && session.forkedEvents.length > MAX_PERSISTED_FORK_EVENTS)
      const forkEventsTruncated = Boolean(session.forkedEventsTruncated || forkExceedsCap)
      const persistedForkEventsTotalCount = forkExceedsCap && !session.forkedEventsTruncated
        ? session.forkedEvents!.length
        : (forkEventsTruncated ? session.forkedEventsTotalCount : undefined)
      const persistedForkFirstEventSeq = forkExceedsCap && !session.forkedEventsTruncated
        ? session.forkedEvents![0]?.event.seq
        : (forkEventsTruncated ? session.forkedFirstEventSeq : undefined)
      const persistedForkEvents = session.forkedEvents?.length
        ? (session.forkedEvents.length > MAX_PERSISTED_FORK_EVENTS
          ? session.forkedEvents.slice(-MAX_PERSISTED_FORK_EVENTS)
          : session.forkedEvents)
        : undefined
      const snap: PersistedAcpSessionState = {
        cwd: session.cwd, createdAt: session.createdAt, updatedAt: session.updatedAt, blank,
        ...(unmigratedInFlight !== undefined ? { inFlightQueuedItem: unmigratedInFlight } : {}),
        ...(unmigratedQueued !== undefined ? { queuedPrompts: unmigratedQueued } : {}),
        ...(customTitle !== undefined ? { customTitle } : {}),
        ...(selectedModel !== undefined ? { selectedModel } : {}),
        ...(pendingModel !== undefined ? { pendingModel } : {}),
        ...(configRevision !== undefined ? { configRevision } : {}),
        ...(permissionPreset !== undefined ? { permissionPreset } : {}),
        ...(approvalMode !== undefined ? { approvalMode } : {}),
        ...(session.collaborationMode !== undefined ? { collaborationMode: session.collaborationMode } : {}),
        ...(session.acpMode !== undefined ? { acpMode: session.acpMode } : {}),
        ...(session.contextPressure !== undefined ? { contextPressure: { ...session.contextPressure } } : {}),
        ...(session.availableCommands?.length ? { availableCommands: [...session.availableCommands] } : {}),
        ...(session.goal ? { goal: { ...session.goal } } : {}),
        ...(session.goalRevisionCounter !== undefined ? { goalRevisionCounter: session.goalRevisionCounter } : {}),
        ...(session.goalClearedAtSeq !== undefined ? { goalClearedAtSeq: session.goalClearedAtSeq } : {}),
        ...(session.goalClearedAt !== undefined ? { goalClearedAt: session.goalClearedAt } : {}),
        ...(session.forkedFromNativeId ? { forkedFromNativeId: session.forkedFromNativeId } : {}),
        ...(session.forkBoundaryTurn !== undefined ? { forkBoundaryTurn: session.forkBoundaryTurn } : {}),
        ...(session.forkContextPrelude ? { forkContextPrelude: session.forkContextPrelude } : {}),
        ...(persistedForkEvents ? { forkedEvents: persistedForkEvents } : session.forkedEventsExternal ? { forkedEventsExternal: true } : {}),
        ...(forkEventsTruncated ? { forkedEventsTruncated: true } : {}),
        ...(persistedForkEventsTotalCount !== undefined ? { forkedEventsTotalCount: persistedForkEventsTotalCount } : {}),
        ...(persistedForkFirstEventSeq !== undefined ? { forkedFirstEventSeq: persistedForkFirstEventSeq } : {}),
        ...(session.lastTurnError ? { lastTurnError: { ...session.lastTurnError } } : {}),
        ...(session.backgroundWait?.tasks.length ? { backgroundWait: structuredClone(session.backgroundWait) } : {}),
        ...(session.brokerWaitingBackground === true ? { brokerWaitingBackground: true } : {}),
        ...(session.activeOperationId ? { activeOperationId: session.activeOperationId } : {}),
        ...(session.activeExecutorRunId ? { activeExecutorRunId: session.activeExecutorRunId } : {}),
        ...(session.lastExecutorRevision !== undefined ? { lastExecutorRevision: session.lastExecutorRevision } : {}),
        ...(session.settledExecutorRunIds?.length ? { settledExecutorRunIds: [...session.settledExecutorRunIds] } : {}),
        ...(session.pendingEndTurnOnBackgroundDrain === true ? { pendingEndTurnOnBackgroundDrain: true } : {}),
        ...(session.autoDrainPaused === true ? { autoDrainPaused: true } : {}),
        ...(session.interruptedBackground && (session.interruptedBackground.tasks.length > 0 || session.interruptedBackground.dismissed || (session.interruptedBackground.dismissedIds?.length ?? 0) > 0 || (session.interruptedBackground.dismissedUpTo ?? 0) > 0) ? { interruptedBackground: structuredClone(session.interruptedBackground) } : {}),
        ...(session.turnOutcomes && Object.keys(session.turnOutcomes).length > 0 ? { turnOutcomes: structuredClone(session.turnOutcomes) } : {}),
        ...(session.metadata !== undefined ? { metadata: { ...session.metadata } } : {}),
      }
      this.persistedSessions.set(sid, snap)
    } else {
      this.persistedSessions.delete(sid)
    }
  }

  persistDurableState(targetSessionId?: string): void {
    const canSingleSave = targetSessionId !== undefined
      && this.persistedSessionsReconciled
      && !this.stateFilePath?.endsWith('.json')
    if (targetSessionId !== undefined && this.persistedSessionsReconciled) {
      this.syncPersistedSessionEntry(targetSessionId, this.sessions.get(targetSessionId))
    } else {
      for (const [sid, session] of this.sessions) {
        this.syncPersistedSessionEntry(sid, session)
      }
      for (const sid of this.deletedSessionIds) {
        this.persistedSessions.delete(sid)
      }
      this.persistedSessionsReconciled = true
    }
    const singleEntry = canSingleSave ? this.persistedSessions.get(targetSessionId!) : undefined
    this.durableStore.save(
      {
        version: 1,
        archivedSessionIds: [...this.archivedSessionIds],
        deletedSessionIds: [...this.deletedSessionIds],
        sessions: canSingleSave
          ? (singleEntry !== undefined ? { [targetSessionId!]: singleEntry } : {})
          : Object.fromEntries(this.persistedSessions),
      },
      canSingleSave ? targetSessionId : undefined,
    )
  }

  private syncDurableOverridesFromDisk(): void {
    const loaded = this.durableStore.loadIfChanged()
    if (!loaded) return
    const nextArchived = new Set(loaded.archivedSessionIds)
    for (const sid of nextArchived) {
      if (!this.archivedSessionIds.has(sid)) {
        this.archivedSessionIds.add(sid)
        for (const [workspaceId, workspace] of this.workspaceById) {
          if (!workspace.sessionIds.includes(sid)) continue
          const sessionIds = workspace.sessionIds.filter(id => id !== sid)
          this.workspaceById.set(workspaceId, { ...workspace, sessionIds, sessionCount: sessionIds.length })
        }
      }
    }
    for (const sid of [...this.archivedSessionIds]) {
      if (!nextArchived.has(sid)) {
        this.archivedSessionIds.delete(sid)
        const session = this.sessions.get(sid)
        if (session) this.attachSessionToWorkspace(session.cwd, sid)
      }
    }
    for (const sid of loaded.deletedSessionIds ?? []) {
      this.deletedSessionIds.add(sid)
      this.sessions.delete(sid)
      this.persistedSessions.delete(sid)
    }
    for (const [sid, snap] of Object.entries(loaded.sessions)) {
      this.persistedSessions.set(sid, snap)
      const existing = this.sessions.get(sid)
      if (existing) {
        if (snap.customTitle !== undefined) {
          existing.title = snap.customTitle
          existing.titleOverridden = true
        }
        if (snap.metadata !== undefined) existing.metadata = structuredClone(snap.metadata)
        existing.turnOutcomes = snap.turnOutcomes ? structuredClone(snap.turnOutcomes) : undefined
      } else if (!this.deletedSessionIds.has(sid) && typeof snap.cwd === 'string' && snap.cwd.length > 0) {
        const rawId = nativeAcpId(sid, this.backend)
        const registered = this.registerSession(rawId, snap.cwd, snap.customTitle, snap.createdAt ?? Date.now(), snap.updatedAt ?? Date.now(), snap.blank ?? true)
        this.restoredActivityPending.set(sid, registered.updatedAt)
        if (!this.archivedSessionIds.has(sid)) this.attachSessionToWorkspace(snap.cwd, sid)
      }
      if (snap.selectedModel) {
        this.selectedModels.set(sid, snap.selectedModel)
      }
      if (snap.pendingModel) {
        this.pendingModels.set(sid, snap.pendingModel)
        if (existing) existing.pendingModel = structuredClone(snap.pendingModel)
      } else {
        this.pendingModels.delete(sid)
        if (existing) delete existing.pendingModel
      }
      if (typeof snap.configRevision === 'number' && Number.isFinite(snap.configRevision)) {
        this.configRevisions.set(sid, Math.max(0, Math.trunc(snap.configRevision)))
      }
    }
  }

  setPathOverrides({ homeDir, ...transcriptOverrides }: TranscriptPathOverrides & { homeDir?: string }): void {
    this.homeDirOverride = homeDir
    this.transcriptOverrides = transcriptOverrides
  }

  sourceCapabilities() {
    const capabilities = resolveAcpCapabilityTraits(
      this.backend,
      true,
    )
    const unavailable = resolveAcpUnavailableMethods(this.backend)
    return Object.keys(unavailable).length > 0 ? { ...capabilities, unavailable } : capabilities
  }

  get openedSessionId(): string | undefined {
    return this.lastOpenedSessionId
  }

  get openedSessions(): ReadonlyMap<string, string> {
    return new Map(this.openedWorkspaceSessions)
  }

  private rememberOpenedSession(sessionId: string): void {
    if (this.closed) return
    this.lastOpenedSessionId = sessionId
    for (const workspace of this.workspaceById.values()) {
      if (!workspace.sessionIds.includes(sessionId)) continue
      this.openedWorkspaceSessions.delete(workspace.workspaceId)
      this.openedWorkspaceSessions.set(workspace.workspaceId, sessionId)
      if (this.openedWorkspaceSessions.size > 64) {
        this.openedWorkspaceSessions.delete(this.openedWorkspaceSessions.keys().next().value!)
      }
    }
  }

  async workspaces(): Promise<AcpVirtualWorkspaceView[]> {
    for (const workspace of this.workspaceById.values()) this.sortWorkspaceSessions(workspace)
    return [...this.workspaceById.values()]
  }

  private catalogFlight?: Promise<void>
  private unscopedCatalogUnsupported = false

  /** Source-side consumers share this projection with the official Remote UI.
   * Discovery never creates a session or selects a global current workspace. */
  async sourceCatalog() {
    this.syncDurableOverridesFromDisk()
    const knownRuns = this.collectKnownWaitingRuns()
    if (knownRuns.length && this.client.syncKnownRuns) {
      await this.client.syncKnownRuns(this.backend, knownRuns).catch(() => undefined)
    }
    await this.discoverCatalog()
    for (const [id, saved] of this.persistedSessions) {
      if (!saved.cwd && this.sessions.get(id)?.cwd) this.persistDurableState(id)
    }
    return [...this.sessions.values()].filter(session => !this.archivedSessionIds.has(session.sessionId) && !this.deletedSessionIds.has(session.sessionId)).map(session => this.describeSession(session))
  }

  private async discoverCatalog() {
    if (this.catalogFlight) return this.catalogFlight
    const run = (async () => {
      if (!this.client.listWorkspaces) throw new Error('The backend has no workspace catalog.')
      let usedSinglePass = false
      if (this.backend === 'antigravity' && this.client.listSessions && !this.unscopedCatalogUnsupported) {
        let unscoped: AcpDiscoveredSession[] | undefined
        for (const backoff of [0, 40, 80, 160]) {
          if (backoff) await new Promise(resolve => setTimeout(resolve, backoff))
          try {
            unscoped = await this.client.listSessions('', this.backend, 10000)
            break
          } catch (error) {
            if ((error as { code?: string })?.code !== 'HISTORY_INCOMPLETE') throw error
          }
        }
        const scopedItems = unscoped?.filter((item): item is AcpDiscoveredSession & { cwd: string } => typeof item.cwd === 'string' && item.cwd.length > 0)
        if (scopedItems !== undefined && scopedItems.length > 0) {
          usedSinglePass = true
          const previousTitles = new Map([...this.sessions].map(([id, session]) => [id, session.title]))
          const touchedWorkspaces = new Map<string, { workspace: AcpVirtualWorkspaceView; attached: Set<string> }>()
          const ensureWorkspace = (cwd: string) => {
            const view = createAcpWorkspaceView(cwd, this.backend)
            if (!this.workspaceById.has(view.workspaceId)) this.workspaceById.set(view.workspaceId, view)
            const workspace = this.workspaceById.get(view.workspaceId)!
            let entry = touchedWorkspaces.get(workspace.workspaceId)
            if (!entry) {
              entry = { workspace, attached: new Set(workspace.sessionIds) }
              touchedWorkspaces.set(workspace.workspaceId, entry)
            }
            return entry
          }
          for (const item of (scopedItems ?? []).slice(0, 10000)) {
            const cwds = item.workspaces && item.workspaces.length > 0 ? item.workspaces : [item.cwd!]
            for (const cwd of cwds) {
              const { workspace, attached } = ensureWorkspace(cwd)
              this.applyDiscoveredSessionToWorkspace(workspace, attached, item, previousTitles)
            }
          }
          const nowIso = new Date().toISOString()
          for (const { workspace } of touchedWorkspaces.values()) {
            workspace.sessionCount = workspace.sessionIds.length
            this.sortWorkspaceSessions(workspace)
            workspace.updatedAt = nowIso
          }
        } else if (unscoped !== undefined && unscoped.length > 0) {
          this.unscopedCatalogUnsupported = true
        }
      }
      const knownRuns = this.collectKnownWaitingRuns()
      if (!usedSinglePass) {
        const workspaces = new Map<string, AcpVirtualWorkspaceView>()
        for (const item of await this.client.listWorkspaces(this.backend, undefined, knownRuns)) {
          const workspace = createAcpWorkspaceView(item.path, this.backend)
          if (!this.workspaceById.has(workspace.workspaceId)) this.workspaceById.set(workspace.workspaceId, workspace)
          workspaces.set(workspace.workspaceId, this.workspaceById.get(workspace.workspaceId)!)
        }
        const pending = [...workspaces.values()]
        const discoverOne = async (workspace: AcpVirtualWorkspaceView) => {
          for (const backoff of [0, 40, 80, 160]) {
            if (backoff) await new Promise(resolve => setTimeout(resolve, backoff))
            try {
              await this.discoverAndAttachSessions(workspace, 10000)
              break
            } catch (error) {
              if ((error as { code?: string })?.code !== 'HISTORY_INCOMPLETE') throw error
              // Keep known sessions if the transcript is still being written after all retries.
            }
          }
        }
        if (pending.length > 0) {
          await discoverOne(pending[0]!)
        }
        let next = 1
        await Promise.all(Array.from({ length: Math.min(4, Math.max(0, pending.length - 1)) }, async () => {
          while (next < pending.length) {
            const workspace = pending[next++]!
            await discoverOne(workspace)
          }
        }))
      }
      for (const [sid] of this.persistedSessions) {
        if (!this.sessions.has(sid) && !this.deletedSessionIds.has(sid)) {
          await this.resolveMissingNativeSession(nativeAcpId(sid, this.backend), false)
        }
      }
    })().finally(() => {
      if (this.catalogFlight === run) delete this.catalogFlight
    })
    this.catalogFlight = run
    return run
  }

  private sessionPendingRequests(sessionId: string) {
    const session = this.sessions.get(sessionId)
    const fallbackTurnId = session?.activeTurnId
      ?? (session?.turnPhase && session.turnPhase.kind !== 'idle' ? session.turnPhase.turnId ?? null : null)
    return [...this.pendingApprovals.values()].flatMap(approval => approval.sessionId === sessionId && approval.params
      ? [{
          id: approval.requestHandle,
          method: approval.method === 'elicitation/create' ? 'mcpServer/elicitation/request' : (approval.method ?? 'session/request_permission'),
          turnId: fallbackTurnId,
          itemId: null,
          params: approval.params,
        }]
      : [])
  }

  private describeSession(session: AcpSessionState) {
    const selected = this.selectedModels.get(session.sessionId)
    const label = this.backendLabel()
    let title = session.title && session.title !== label ? session.title : session.agentRole || label
    if (title === label && !session.titleOverridden && session.hydrated && (session.events.length > 0 || (session.committedDiskCount ?? 0) > 0)
      && this.backend === 'antigravity'
      && !session.committedHasUserPrompt
      && !session.events.some(({ event }) => event.type === 'user/message' && extractPromptText(array(record(event.data).content))?.trim())) {
      const directory = session.cwd.split(/[\\/]/).filter(Boolean).at(-1)
      if (directory) title = `${label} · ${directory}`
    }
    const pendingRequests = this.sessionPendingRequests(session.sessionId)
    const backgroundActivity = this.computeBackgroundActivity(session)
    const awaitingBg = this.backend !== 'antigravity' && Boolean(backgroundActivity?.state === 'running' && backgroundActivity.awaitingWakeup)
    const transcriptInFlight = false
    const brokerOwned = this.isBrokerOwnedActive(session)
    const phase = syncSessionTurnPhase(session, pendingRequests[0]?.id, {
      brokerOwned,
      transcriptInFlight,
      awaitingBackgroundWakeup: awaitingBg,
    })
    const waiting = phase.kind === 'waiting_approval'
    const running = phase.kind === 'running'
      || phase.kind === 'waiting_background'
      || (waiting && (session.running || brokerOwned || transcriptInFlight || awaitingBg))
    const externalOnly = false
    const status = waiting ? 'waiting' : running ? 'running' : 'idle'
    const activeTurnId = phase.kind === 'idle' ? null : this.backend === 'antigravity'
      ? session.activeTurnId ?? null : phase.turnId ?? session.acpSessionId
    const steerSupported = !externalOnly
    assertSessionCapabilityInvariants({
      running,
      waiting,
      externalOnly,
      allowPendingTurnId: this.backend === 'antigravity',
      steerSupported,
      status,
      activeTurnId,
    })
    const effectivePressure = this.effectiveContextPressure(session)
    const effectiveMode = session.acpMode ?? (session.collaborationMode?.mode === 'plan' ? 'plan' : undefined)
    const pendingModel = this.pendingModels.get(session.sessionId)
    const configRevision = this.configRevisions.get(session.sessionId)
    return { nativeId: session.acpSessionId, cwd: session.cwd, title, pendingRequests,
      ...(this.backend === 'antigravity' ? { readonly: this.isDesktopSession(session), queueOwner: this.isDesktopSession(session) ? 'none' as const : 'client' as const, imageDelivery: 'remote-path' as const } : {}),
      approveSupported: true,
      steerSupported,
      activeTurnId,
      turnPhase: phase,
      ...(session.parentNativeId && { parentNativeId: session.parentNativeId }),
      ...(session.agentRole && { agentRole: session.agentRole }),
      ...(!running && this.terminalStates.get(this.sessions.get(session.sessionId) ?? session)?.inputIssue === 'quota_exhausted'
        ? { inputIssue: 'quota_exhausted' as const } : {}),
      ...(effectiveMode && { mode: effectiveMode }),
      ...(effectivePressure && { contextPressure: effectivePressure }),
      ...(session.availableCommands?.length && { availableCommands: session.availableCommands }),
      ...(backgroundActivity ? { backgroundActivity } : {}),
      ...(typeof session.lastExecutorRevision === 'number' && Number.isInteger(session.lastExecutorRevision) && session.lastExecutorRevision >= 0 ? { queueRevision: session.lastExecutorRevision } : {}),
      createdAt: epochMilliseconds(session.createdAt), updatedAt: epochMilliseconds(session.updatedAt),
      running,
      selection: selected?.model === 'host-settings' ? undefined : selected,
      ...(pendingModel ? { pendingModel } : {}),
      ...(configRevision !== undefined ? { configRevision } : {}),
      ...(selected?.model === 'host-settings' ? this.modelDefaults.get(session.sessionId) : undefined) }
  }

  private lastEngineGeneration?: string
  private lastEnginePid?: number | null
  private readonly lastEngineGenerationByKey = new Map<string, string>()
  private readonly lastEnginePidByKey = new Map<string, number>()

  private resolveSessionEngineKey(session: AcpSessionState): string | undefined {
    if (session.backgroundWait?.engineKey) return session.backgroundWait.engineKey
    if (this.backend !== 'antigravity') return undefined
    try {
      const root = resolveAntigravityConversationRootSync(session.acpSessionId, undefined, this.homeDirOverride)
      return root.kind === 'desktop' ? 'antigravity-desktop' : 'antigravity'
    } catch {
      return 'antigravity'
    }
  }
  private readonly outOfTurnRefreshInFlight = new Set<string>()
  private readonly outOfTurnRefreshPending = new Set<string>()
  private computeBackgroundActivity(session: AcpSessionState): AcpBackgroundActivity | undefined {
    if (this.backend === 'antigravity') return undefined
    const runningTasks = session.backgroundWait?.tasks ?? []
    const interrupted = session.interruptedBackground
    const activeInterruptedTasks = interrupted && !interrupted.dismissed ? interrupted.tasks : []
    const interruptedCount = activeInterruptedTasks.length
    const interruptionId = interruptedCount > 0
      ? (interrupted!.interruptionId ?? `${interrupted!.turn}:${interrupted!.updatedAt ?? interrupted!.interruptedAt}`)
      : undefined
    if (runningTasks.length > 0) {
      const lead = runningTasks[0]
      const summary = lead?.title || lead?.command || undefined
      return {
        state: 'running',
        runningCount: runningTasks.length,
        interruptedCount,
        awaitingWakeup: runningTasks.some(t => t.autoWakeup === true),
        ...(interruptedCount > 0 ? { cause: interrupted!.cause, interruptionId } : {}),
        ...(summary ? { summary: summary.slice(0, 240) } : {}),
        // Include interrupted.updatedAt even after interruptedCount drops to 0 so dismissing the last interrupted item
        // in a mixed running+interrupted session produces a strictly monotonic updatedAt (never regressing to backgroundWait.updatedAt!).
        updatedAt: Math.max(
          session.backgroundWait?.updatedAt ?? session.updatedAt,
          interrupted ? (interrupted.updatedAt ?? interrupted.interruptedAt) : 0,
        ),
      }
    }
    if (interruptedCount > 0) {
      const lead = activeInterruptedTasks[0]
      const summary = lead?.title || lead?.command || undefined
      return {
        state: 'interrupted',
        runningCount: 0,
        interruptedCount,
        awaitingWakeup: false,
        cause: interrupted!.cause,
        interruptionId,
        ...(summary ? { summary: summary.slice(0, 240) } : {}),
        updatedAt: interrupted!.updatedAt ?? interrupted!.interruptedAt,
      }
    }
    if (session.dbNotFullyIdle === true) {
      // Observed non-idle DB state without a tracked wait task: surface running activity honestly without fabricating auto-wakeup.
      return {
        state: 'running',
        runningCount: 0,
        interruptedCount: 0,
        awaitingWakeup: false,
        updatedAt: session.updatedAt,
      }
    }
    return undefined
  }

  private freezeBareDismissedIds(
    prevIb: AcpSessionState['interruptedBackground'] | undefined,
  ): string[] | undefined {
    const prevIds = prevIb?.dismissedIds
    if (!prevIds?.length) return undefined
    // Match ecosystem-discovery.ts legacyBareCutoff verbatim: dismissedUpTo takes precedence over interruptedAt!
    const prevCutoff = prevIb?.dismissedUpTo || prevIb?.interruptedAt || 0
    return [...new Set(prevIds.map(entry =>
      !entry.includes('@') && prevCutoff > 0 ? `${entry}@<=${prevCutoff}` : entry,
    ))]
  }

  private recordInterruptedTurn(session: AcpSessionState, turn: number): void {
    if (!Number.isInteger(turn) || turn < 1) return
    const outcomes = session.turnOutcomes ??= {}
    if (!outcomes[turn] || outcomes[turn].completed) outcomes[turn] = turnOutcome({kind:'interrupted'}, Date.now())
  }

  private recordTurnOutcome(session: AcpSessionState, turn: number, reason: JsonRecord, deferPersist = false): void {
    if (!Number.isInteger(turn) || turn < 1) return
    ;(session.turnOutcomes ??= {})[turn] = turnOutcome(normalizeTurnEndReason(reason), Date.now())
    if (!deferPersist) this.persistDurableState(session.sessionId)
  }

  private recordTurnReceipt(
    session: AcpSessionState,
    turn: number,
    outcome: PiTurnOutcome,
    completed: boolean,
    deferPersist = false,
  ): void {
    if (!Number.isInteger(turn) || turn < 1) return
    const outcomes = session.turnOutcomes ??= {}
    if (completed && outcomes[turn]?.completed === false) return
    outcomes[turn] = turnOutcome(normalizeTurnEndReason(outcome), Date.now(), structuredClone(outcome))
    if (session.backgroundWait?.turn === turn && session.backgroundWait.tasks.length) {
      if (completed) {
        session.running = true
        session.pendingEndTurnOnBackgroundDrain = true
      } else {
        this.promoteBackgroundWaitToInterrupted(session, AcpVirtualHarness.classifyBackgroundInterruptionCause(outcome), true, turn)
      }
    }
    if (!completed) session.autoDrainPaused = true
    if (!deferPersist) this.persistDurableState(session.sessionId)
  }

  private static classifyBackgroundInterruptionCause(
    outcome: PiTurnOutcome,
  ): 'engine_restarted' | 'user_canceled' | 'task_canceled' | 'provider_error' {
    if (outcome.kind === 'aborted') return 'user_canceled'
    if (outcome.kind === 'error') {
      const code = outcome.error?.code ?? ''
      const isEngineDeath =
        code === 'ANTIGRAVITY_EXITED'
        || code === 'ACP_STREAM_CLOSED'
        || code === 'ANTIGRAVITY_CLOSED'
        || code.startsWith('BROKER_')
      return isEngineDeath ? 'engine_restarted' : 'provider_error'
    }
    return 'task_canceled'
  }

  private traceP0Interruption(
    session: AcpSessionState,
    site: P0InterruptionSite,
    turn: number,
    reasonKind: string,
    cause: string,
    detail: string,
    extraContext?: Partial<UnexpectedInterruptionIncident['context']>,
  ): void {
    const lastEv = session.events.at(-1)?.event
    const activeTasks = (session.backgroundWait?.tasks ?? session.interruptedBackground?.tasks ?? [])
      .slice(0, 8)
      .map(t => ({
        processId: t.processId,
        kind: t.kind,
        reason: 'reason' in t ? t.reason : undefined,
        turn: t.turn,
      }))
    recordP0SessionInterruption({
      backend: this.backend,
      sessionId: session.sessionId,
      nativeId: session.acpSessionId,
      turn,
      site,
      reasonKind,
      cause,
      detail,
      context: {
        running: session.running,
        brokerInFlight: session.brokerInFlight,
        dbNotFullyIdle: session.dbNotFullyIdle,
        pendingEndTurnOnBackgroundDrain: session.pendingEndTurnOnBackgroundDrain,
        engineKey: session.backgroundWait?.engineKey,
        engineGeneration: session.backgroundWait?.engineGeneration,
        lastEventSeq: lastEv?.seq,
        lastEventType: lastEv?.type,
        lastEventTime: lastEv?.time,
        ...(activeTasks.length ? { activeTasks } : {}),
        ...extraContext,
      },
    }, this.stateFilePath ? dirname(this.stateFilePath) : undefined)
  }

  private promoteBackgroundWaitToInterrupted(
    session: AcpSessionState,
    cause: 'engine_restarted' | 'user_canceled' | 'task_canceled' | 'provider_error',
    deferPersist = false,
    targetTurn?: number,
  ): boolean {
    const ledger = session.backgroundWait
    if (!ledger || ledger.tasks.length === 0) return false
    const matchingTasks = targetTurn !== undefined
      ? ledger.tasks.filter(t => (t.turn ?? ledger.turn) === targetTurn)
      : ledger.tasks
    if (matchingTasks.length === 0) return false
    const remainingTasks = targetTurn !== undefined
      ? ledger.tasks.filter(t => (t.turn ?? ledger.turn) !== targetTurn)
      : []
    const effectiveTurn = targetTurn ?? ledger.turn
    const now = Date.now()
    const itemReason = cause === 'user_canceled'
      ? 'user_force_cancellation'
      : cause === 'task_canceled'
        ? 'task_canceled'
        : cause === 'provider_error'
          ? 'provider_error'
          : 'engine_restarted'
    const prevIb = session.interruptedBackground
    // Freeze any legacy unbounded bare IDs at the OLD interruptedAt before advancing interruptedAt = now,
    // so promoting an unrelated task can NEVER move the cutoff of an older dismissed ID!
    const existingDismissedIds = this.freezeBareDismissedIds(prevIb)
    const existingDismissedUpTo = prevIb?.dismissedUpTo
    // Preserve any unacknowledged interrupted tasks from an earlier batch so a second interruption never erases the first!
    const priorActiveTasks = prevIb && !prevIb.dismissed
      ? prevIb.tasks
      : []
    const mergedById = new Map<string, NonNullable<AcpSessionState['interruptedBackground']>['tasks'][number]>()
    for (const prev of priorActiveTasks) mergedById.set(`${prev.processId}@${prev.startedAt ?? 0}`, prev)
    for (const t of matchingTasks) {
      mergedById.set(`${t.processId}@${t.startedAt ?? 0}`, {
        ...t,
        endedAt: t.endedAt ?? now,
        reason: itemReason,
      })
    }
    const prevVersion = Math.max(
      prevIb?.updatedAt ?? prevIb?.interruptedAt ?? 0,
      ledger.updatedAt ?? 0,
    )
    const nextVersion = Math.max(prevVersion + 1, now)
    session.interruptedBackground = {
      turn: effectiveTurn,
      interruptedAt: now,
      updatedAt: nextVersion,
      interruptionId: `${effectiveTurn}:${nextVersion}`,
      cause,
      dismissed: false,
      ...(existingDismissedIds?.length ? { dismissedIds: existingDismissedIds } : {}),
      ...(existingDismissedUpTo ? { dismissedUpTo: existingDismissedUpTo } : {}),
      tasks: [...mergedById.values()],
    }
    this.recordInterruptedTurn(session, effectiveTurn)
    if (cause !== 'user_canceled') {
      this.traceP0Interruption(
        session,
        'promote_bg_wait_interrupted',
        effectiveTurn,
        'interrupted',
        cause,
        `Promoted ${matchingTasks.length} background wait task(s) to interrupted (${cause})`,
        {
          activeTasks: matchingTasks.slice(0, 8).map(t => ({
            processId: t.processId,
            kind: t.kind,
            reason: itemReason,
            turn: t.turn ?? ledger.turn,
          })),
        },
      )
    }
    if (remainingTasks.length > 0) {
      const nextLedgerTurn = Math.max(...remainingTasks.map(t => t.turn ?? ledger.turn))
      session.backgroundWait = {
        ...ledger,
        turn: nextLedgerTurn,
        updatedAt: now,
        tasks: remainingTasks,
      }
    } else {
      delete session.backgroundWait
      delete session.pendingEndTurnOnBackgroundDrain
    }
    session.autoDrainPaused = true
    session.dbNotFullyIdle = false
    session.brokerInFlight = false
    session.updatedAt = now
    if (!deferPersist) this.persistDurableState(session.sessionId)
    return true
  }

  private closeOpenTurnWithReason(
    session: AcpSessionState,
    kind: 'completed' | 'interrupted',
    settledAt = Date.now(),
    expectedTurn?: number,
    reasonOverride?: JsonRecord,
  ): boolean {
    if (!hasUnclosedTurnEvent(session.events, expectedTurn)) return false
    let lastTurnStart = -1
    let turnNum = expectedTurn ?? 1
    let stepNum = 1
    if (expectedTurn !== undefined) {
      for (let i = session.events.length - 1; i >= 0; i--) {
        const ev = session.events[i]!.event
        if (ev.type === 'turn/start' && record(ev.data).turn === expectedTurn) {
          lastTurnStart = i
          turnNum = expectedTurn
          break
        }
      }
    } else {
      const startIndexByTurn = new Map<number, number>()
      const endedNumericTurns = new Set<number>()
      let trailingUnnumberedStartIdx = -1
      let maxSeenNumericTurn = 0
      for (let i = 0; i < session.events.length; i++) {
        const ev = session.events[i]!.event
        if (ev.type === 'turn/start') {
          const t = record(ev.data).turn
          if (typeof t === 'number') {
            startIndexByTurn.set(t, i)
            if (t > maxSeenNumericTurn) maxSeenNumericTurn = t
          } else {
            trailingUnnumberedStartIdx = i
          }
        } else if (ev.type === 'turn/end') {
          const t = record(ev.data).turn
          if (typeof t === 'number') {
            endedNumericTurns.add(t)
            if (t > maxSeenNumericTurn) maxSeenNumericTurn = t
            if (!startIndexByTurn.has(t)) trailingUnnumberedStartIdx = -1
          } else {
            trailingUnnumberedStartIdx = -1
          }
        }
      }
      if (trailingUnnumberedStartIdx >= 0) {
        lastTurnStart = trailingUnnumberedStartIdx
        const activeTurnFromId = session.activeTurnId?.startsWith('turn:')
          ? Number(session.activeTurnId.slice(5))
          : undefined
        const bgTurn = session.backgroundWait?.turn ?? session.interruptedBackground?.turn
        turnNum =
          (typeof bgTurn === 'number' && Number.isInteger(bgTurn) && bgTurn > maxSeenNumericTurn ? bgTurn : undefined)
          ?? (typeof activeTurnFromId === 'number' && Number.isInteger(activeTurnFromId) && activeTurnFromId > maxSeenNumericTurn ? activeTurnFromId : undefined)
          ?? (maxSeenNumericTurn >= 1 ? maxSeenNumericTurn + 1 : 1)
      } else {
        let bestOpenTurn = -1
        for (const [t, idx] of startIndexByTurn) {
          if (!endedNumericTurns.has(t) && t > bestOpenTurn) {
            bestOpenTurn = t
            lastTurnStart = idx
          }
        }
        if (bestOpenTurn >= 0) turnNum = bestOpenTurn
      }
    }
    if (lastTurnStart < 0) return false
    if (reasonOverride) {
      this.recordTurnOutcome(session, turnNum, reasonOverride)
    } else if (kind === 'interrupted') {
      this.recordInterruptedTurn(session, turnNum)
      this.traceP0Interruption(
        session,
        'close_open_turn_as_interrupted',
        turnNum,
        'interrupted',
        session.interruptedBackground?.cause ?? 'open_turn_closed_interrupted',
        `Closed unclosed turn ${turnNum} as interrupted`,
      )
    }
    for (let i = lastTurnStart + 1; i < session.events.length; i++) {
      const ev = session.events[i]!.event
      if (ev.type === 'step/start') {
        const d = record(ev.data)
        if (d.turn !== undefined && d.turn !== turnNum) continue
        const s = d.step
        if (typeof s === 'number') stepNum = s
      } else if (ev.type === 'turn/start' && record(ev.data).turn !== turnNum) {
        break
      }
    }
    const baseCount = session.committedDiskCount ?? 0
    const lastEvent = session.events.at(-1)?.event
    const baseSeq = typeof lastEvent?.seq === 'number' ? lastEvent.seq : (session.committedSeqMax ?? 0)
    const nextSeq = Math.max(baseCount + session.events.length, baseSeq + 1)
    const stepEndEntry = { type: 'event' as const, event: { seq: nextSeq, type: 'step/end', time: settledAt, data: { turn: turnNum, step: stepNum } } }
    const turnEndEntry = { type: 'event' as const, event: { seq: nextSeq + 1, type: 'turn/end', time: settledAt, data: { turn: turnNum, reason: reasonOverride ? normalizeTurnEndReason(reasonOverride) : { kind } } } }
    session.events = [...session.events, stepEndEntry, turnEndEntry]
    for (const f of this.follows) {
      if (f.sessionId !== session.sessionId) continue
      f.nextSeq = Math.max(f.nextSeq, nextSeq + 2)
      for (const sub of f.subscribers) {
        sub.push(stepEndEntry)
        sub.push(turnEndEntry)
      }
    }
    return true
  }

  private latestClosedTurnEnd(
    events: AcpSessionState['events'],
    session?: AcpSessionState,
  ): { turn: number; kind: string; isNonCompleted: boolean; reason: JsonRecord } | undefined {
    let maxStartTurn = -1
    const seenNumericStartTurns = new Set<number>()
    const endByTurn = new Map<number, { turn: number; kind: string; isNonCompleted: boolean; reason: JsonRecord }>()
    let fallbackLatestEnd: { turn: number; kind: string; isNonCompleted: boolean; reason: JsonRecord } | undefined
    let trailingUnnumberedOpen = false
    for (let i = 0; i < events.length; i++) {
      const ev = events[i]!.event
      if (ev.type === 'turn/start') {
        const t = record(ev.data).turn
        if (typeof t === 'number') {
          seenNumericStartTurns.add(t)
          if (t > maxStartTurn) maxStartTurn = t
        } else {
          trailingUnnumberedOpen = true
        }
        fallbackLatestEnd = undefined
      } else if (ev.type === 'turn/end') {
        const d = record(ev.data)
        const turnVal = typeof d.turn === 'number' ? d.turn : 0
        const classified = classifyTurnEndEvent(d)
        const r = record(d.reason)
        const reason = Object.keys(r).length > 0 ? structuredClone(r) : { kind: classified.kind }
        const info = { turn: turnVal, kind: classified.kind, isNonCompleted: classified.isNonCompleted, reason }
        if (typeof d.turn === 'number') {
          endByTurn.set(turnVal, info)
          if (turnVal > maxStartTurn) maxStartTurn = turnVal
          if (!seenNumericStartTurns.has(turnVal)) trailingUnnumberedOpen = false
        } else {
          trailingUnnumberedOpen = false
        }
        fallbackLatestEnd = info
      }
    }
    if (trailingUnnumberedOpen) return undefined
    if (maxStartTurn >= 0) {
      return endByTurn.get(maxStartTurn)
    }
    if (fallbackLatestEnd) return fallbackLatestEnd
    if (events.length === 0 && session?.committedLatestTurnEnd) {
      return {
        ...session.committedLatestTurnEnd,
        reason: session.committedLatestTurnEnd.reason ?? { kind: session.committedLatestTurnEnd.kind },
      }
    }
    return undefined
  }

  private static isInterruptedOrFailedTurnEndKind(kind: string): boolean {
    return kind === 'interrupted'
      || kind === 'error'
      || kind === 'aborted'
      || kind === 'failed'
      || kind === 'cancelled'
      || kind === 'canceled'
  }

  private closeOpenTurnAsInterrupted(session: AcpSessionState, settledAt = Date.now()): boolean {
    return this.closeOpenTurnWithReason(session, 'interrupted', settledAt)
  }

  private clearPendingRunRecovery(session: AcpSessionState): void {
    const existing = this.pendingRunRecoveryTimers.get(session.sessionId)
    if (existing) {
      clearTimeout(existing)
      this.pendingRunRecoveryTimers.delete(session.sessionId)
    }
    this.pendingRunRecoveryInFlight.delete(session.sessionId)
    delete session.pendingRecoveryRunId
  }

  private triggerPendingRunRecovery(session: AcpSessionState, runId: string, attempt = 0): void {
    if (this.closed || !runId) return
    if (session.settledExecutorRunIds?.includes(runId)) {
      this.clearPendingRunRecovery(session)
      delete session.hadUnmatchedBrokerSettlement
      return
    }
    // P1 #2 (Round 33): Keep strictly ONE recovery loop per `(sessionId, runId)` so repeated live
    // `run_dispatched(B)` echoes from Broker/Adapter reuse the active loop/backoff instead of spinning at attempt=0!
    if (
      attempt === 0
      && session.pendingRecoveryRunId === runId
      && (this.pendingRunRecoveryTimers.has(session.sessionId) || this.pendingRunRecoveryInFlight.has(session.sessionId))
    ) {
      return
    }
    const existingTimer = this.pendingRunRecoveryTimers.get(session.sessionId)
    if (existingTimer) {
      clearTimeout(existingTimer)
      this.pendingRunRecoveryTimers.delete(session.sessionId)
    }
    session.pendingRecoveryRunId = runId
    const token = ++this.pendingRunRecoveryTokenSeq
    this.pendingRunRecoveryInFlight.set(session.sessionId, token)
    const knownRuns = this.collectKnownWaitingRuns()
    if (!knownRuns.some(r => r.runId === runId)) {
      knownRuns.push({
        sourceSessionId: session.acpSessionId,
        runId,
        ...(session.activeOperationId ? { operationId: session.activeOperationId } : {}),
      })
    }
    const scheduleNext = () => {
      if (this.pendingRunRecoveryInFlight.get(session.sessionId) !== token) return
      this.pendingRunRecoveryInFlight.delete(session.sessionId)
      if (this.closed || this.sessions.get(session.sessionId) !== session) return
      if (session.pendingRecoveryRunId !== runId || session.activeExecutorRunId !== runId) return
      if (session.settledExecutorRunIds?.includes(runId)) {
        this.clearPendingRunRecovery(session)
        delete session.hadUnmatchedBrokerSettlement
        return
      }
      const delayMs = Math.min(
        this.pendingRunRecoveryMaxDelayMs,
        this.pendingRunRecoveryBaseDelayMs * Math.pow(2, Math.min(attempt, 10)),
      )
      const timer = setTimeout(() => {
        this.pendingRunRecoveryTimers.delete(session.sessionId)
        if (this.closed || this.sessions.get(session.sessionId) !== session) return
        if (session.pendingRecoveryRunId !== runId || session.activeExecutorRunId !== runId) return
        this.triggerPendingRunRecovery(session, runId, attempt + 1)
      }, delayMs)
      timer.unref?.()
      this.pendingRunRecoveryTimers.set(session.sessionId, timer)
    }
    const syncPromise = typeof this.client.syncKnownRuns === 'function'
      ? Promise.resolve(this.client.syncKnownRuns(this.backend, knownRuns)).catch(() => undefined)
      : Promise.resolve()
    void (async () => {
      try {
        // Query durable `executor_run_outcomes` directly via `dsh/executorSnapshot({ lookupRunId })`
        // AND await `syncKnownRuns` started synchronously above!
        const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', {
          sessionId: session.acpSessionId,
          lookupRunId: runId,
        }).catch(() => null)
        const rawSnapOutcome = snapRes && snapRes.ok === true && isRecord(snapRes.snapshot) && isRecord(snapRes.snapshot.runOutcome)
          ? snapRes.snapshot.runOutcome
          : (snapRes && snapRes.ok === true && isRecord(snapRes.runOutcome) ? snapRes.runOutcome : null)
        const lookup = rawSnapOutcome
          ? { found: true, ...rawSnapOutcome }
          : (snapRes && snapRes.ok === true && isRecord(snapRes.runLookup) ? snapRes.runLookup : null)
        if (lookup && lookup.found === true && !this.closed && this.sessions.get(session.sessionId) === session) {
          this.handleEngineLifecycleUpdate(session.sessionId, 'broker_executor_event', {
            event: 'run_settled',
            sourceSessionId: session.acpSessionId,
            runId: string(lookup.runId) ?? runId,
            ...(typeof lookup.operationId === 'string' && lookup.operationId ? { operationId: lookup.operationId } : {}),
            ...(typeof lookup.itemId === 'string' && lookup.itemId ? { itemId: lookup.itemId } : {}),
            terminalKind: string(lookup.terminalKind) ?? 'completed',
            terminalSource: string(lookup.terminalSource) ?? 'engine_confirmed',
            waitingBackground: false,
            ...(typeof lookup.revision === 'number' ? { revision: lookup.revision } : {}),
            replayed: true,
          })
          if (session.settledExecutorRunIds?.includes(runId)) return
        }
        await syncPromise
      } finally {
        scheduleNext()
      }
    })()
  }

  private handleEngineLifecycleUpdate(
    sessionId: string,
    kind: 'engine_identity' | 'engine_exited' | 'broker_in_flight' | 'broker_prompt_settled' | 'broker_executor_event',
    update: JsonRecord,
  ): void {
    const engineKey = string(update.key)
    const engineGeneration = string(update.engineGeneration)
    const enginePid = typeof update.pid === 'number' ? update.pid : null
    if (kind === 'engine_identity') {
      const effectiveKey = engineKey ?? (this.backend === 'antigravity' ? 'antigravity' : undefined)
      const previousGen = effectiveKey ? this.lastEngineGenerationByKey.get(effectiveKey) : this.lastEngineGeneration
      if (engineGeneration) {
        if (effectiveKey) this.lastEngineGenerationByKey.set(effectiveKey, engineGeneration)
        if (!engineKey || engineKey === 'antigravity') this.lastEngineGeneration = engineGeneration
      }
      if (enginePid !== null) {
        if (effectiveKey) this.lastEnginePidByKey.set(effectiveKey, enginePid)
        if (!engineKey || engineKey === 'antigravity') this.lastEnginePid = enginePid
      }
      const inFlightIds = new Set(
        Array.isArray(update.inFlightSessionIds)
          ? update.inFlightSessionIds.filter((v): v is string => typeof v === 'string')
          : [],
      )
      const waitingBgIds = new Set(
        Array.isArray(update.waitingBackgroundSessionIds)
          ? update.waitingBackgroundSessionIds.filter((v): v is string => typeof v === 'string')
          : [],
      )
      const targetEngineKeyForCache = engineKey ?? (this.backend === 'antigravity' ? 'antigravity' : undefined)
      for (const [cachedId, cachedEntry] of this.knownBrokerActiveSessions) {
        if (targetEngineKeyForCache && cachedEntry.engineKey && cachedEntry.engineKey !== targetEngineKeyForCache) continue
        if (!inFlightIds.has(cachedId) && !waitingBgIds.has(cachedId)) {
          this.knownBrokerActiveSessions.delete(cachedId)
        }
      }
      for (const id of inFlightIds) {
        const prev = this.knownBrokerActiveSessions.get(id)
        this.knownBrokerActiveSessions.set(id, {
          ...prev,
          inFlight: true,
          waitingBackground: false,
          ...(targetEngineKeyForCache ? { engineKey: targetEngineKeyForCache } : {}),
          ...(engineGeneration ? { engineGeneration } : {}),
        })
      }
      for (const id of waitingBgIds) {
        const prev = this.knownBrokerActiveSessions.get(id)
        this.knownBrokerActiveSessions.set(id, {
          ...prev,
          inFlight: false,
          waitingBackground: true,
          ...(targetEngineKeyForCache ? { engineKey: targetEngineKeyForCache } : {}),
          ...(engineGeneration ? { engineGeneration } : {}),
        })
      }
      for (const session of this.sessions.values()) {
        const sessionKey = this.resolveSessionEngineKey(session)
        const targetEngineKey = engineKey ?? (this.backend === 'antigravity' ? 'antigravity' : undefined)
        if (targetEngineKey && sessionKey && sessionKey !== targetEngineKey) continue
        if (inFlightIds.has(session.acpSessionId)) {
          session.brokerInFlight = true
          if (session.backgroundWait && engineGeneration && !session.backgroundWait.engineGeneration) {
            session.backgroundWait.engineGeneration = engineGeneration
          }
          if (session.backgroundWait && engineKey && !session.backgroundWait.engineKey) {
            session.backgroundWait.engineKey = engineKey
          }
          continue
        }
        // P0 #1: Broker's live attach snapshot already reconciled this session as `waiting_background`
        // (clearing stale A's `backgroundWait` on A->B); NEVER let `engine_identity` close or pause live B!
        if (waitingBgIds.has(session.acpSessionId)) {
          continue
        }
        const recordedGen = session.backgroundWait?.engineGeneration ?? previousGen
        if (session.backgroundWait?.tasks.length && engineGeneration && recordedGen && recordedGen !== engineGeneration) {
          this.promoteBackgroundWaitToInterrupted(session, 'engine_restarted')
          this.closeOpenTurnAsInterrupted(session, Date.now())
          delete session.pendingEndTurnOnBackgroundDrain
          session.autoDrainPaused = true
          session.running = false
          delete session.activeTurnId
          this.settleOrphanedEmbeddedReservation(session, 'failed', 'ENGINE_RESTARTED')
          this.persistDurableState(session.sessionId)
          this.syncSessionCache(session)
          this.events.emitRemoteEvent('api-session/status', [session.sessionId, false])
          this.publishWorkspaceBaseline()
        }
      }
      return
    }
    if (kind === 'engine_exited') {
      const exitedIds = new Set(
        Array.isArray(update.inFlightSessionIds)
          ? update.inFlightSessionIds.filter((v): v is string => typeof v === 'string')
          : [],
      )
      for (const id of exitedIds) {
        this.knownBrokerActiveSessions.delete(id)
      }
      for (const session of this.sessions.values()) {
        const sessionKey = this.resolveSessionEngineKey(session)
        const targetEngineKey = engineKey ?? (this.backend === 'antigravity' ? 'antigravity' : undefined)
        if (targetEngineKey && sessionKey && sessionKey !== targetEngineKey) continue
        const genMismatch = Boolean(
          engineGeneration
          && session.backgroundWait?.engineGeneration
          && session.backgroundWait.engineGeneration !== engineGeneration,
        )
        if (genMismatch) continue
        const genMatches = Boolean(
          engineGeneration
          && session.backgroundWait?.engineGeneration
          && session.backgroundWait.engineGeneration === engineGeneration,
        )
        if ((session.backgroundWait?.tasks.length && genMatches) || exitedIds.has(session.acpSessionId)) {
          this.traceP0Interruption(
            session,
            'engine_exited_in_flight',
            session.backgroundWait?.turn ?? session.turnCounter ?? 1,
            'interrupted',
            'engine_restarted',
            `Engine exited while session was ${exitedIds.has(session.acpSessionId) ? 'in-flight' : 'waiting on background tasks'}`,
            {
              engineKey: engineKey ?? sessionKey,
              engineGeneration,
              lastExitedGeneration: engineGeneration,
            },
          )
          const promoted = this.promoteBackgroundWaitToInterrupted(session, 'engine_restarted')
          const closed = this.closeOpenTurnAsInterrupted(session, Date.now())
          if (promoted || closed || session.brokerInFlight) {
            delete session.pendingEndTurnOnBackgroundDrain
            session.autoDrainPaused = true
            session.running = false
            session.brokerInFlight = false
            delete session.activeTurnId
            this.settleOrphanedEmbeddedReservation(session, 'failed', 'ENGINE_EXITED')
            this.persistDurableState(session.sessionId)
            this.syncSessionCache(session)
            this.events.emitRemoteEvent('api-session/status', [session.sessionId, false])
            this.publishWorkspaceBaseline()
          }
        }
      }
      return
    }
    const rawNativeId = string(update.sourceSessionId)
      ?? toNativeSessionId(sessionId)
    if (this.backend === 'antigravity' && rawNativeId) {
      if (kind === 'broker_in_flight') {
        const prev = this.knownBrokerActiveSessions.get(rawNativeId)
        this.knownBrokerActiveSessions.set(rawNativeId, { ...prev, inFlight: true })
      } else if (kind === 'broker_executor_event') {
        const eventName = string(update.event)
        const incomingRev = typeof update.revision === 'number' && Number.isFinite(update.revision) ? update.revision : undefined
        const opId = string(update.operationId)
        const execRunId = string(update.runId)
        const prev = this.knownBrokerActiveSessions.get(rawNativeId)
        const isStale = incomingRev !== undefined && prev?.revision !== undefined && incomingRev < prev.revision
        if (!isStale) {
          if (eventName === 'run_dispatched') {
            this.knownBrokerActiveSessions.set(rawNativeId, {
              inFlight: true,
              waitingBackground: false,
              ...(execRunId ? { runId: execRunId } : {}),
              ...(opId ? { operationId: opId } : {}),
              ...(incomingRev !== undefined ? { revision: incomingRev } : {}),
              ...(engineKey ? { engineKey } : {}),
              ...(engineGeneration ? { engineGeneration } : {}),
            })
          } else if (eventName === 'run_waiting_background') {
            this.knownBrokerActiveSessions.set(rawNativeId, {
              inFlight: false,
              waitingBackground: true,
              ...(execRunId ? { runId: execRunId } : {}),
              ...(opId ? { operationId: opId } : {}),
              ...(incomingRev !== undefined ? { revision: incomingRev } : {}),
              ...(engineKey ? { engineKey } : {}),
              ...(engineGeneration ? { engineGeneration } : {}),
            })
          } else if (eventName === 'run_settled') {
            if (update.waitingBackground === true) {
              this.knownBrokerActiveSessions.set(rawNativeId, {
                ...prev,
                inFlight: false,
                waitingBackground: true,
                ...(execRunId ? { runId: execRunId } : {}),
                ...(opId ? { operationId: opId } : {}),
                ...(incomingRev !== undefined ? { revision: incomingRev } : {}),
              })
            } else if (!prev || (!execRunId || !prev.runId || prev.runId === execRunId)) {
              this.knownBrokerActiveSessions.delete(rawNativeId)
            }
          }
        }
      }
    }
    const session = this.sessions.get(sessionId)
    if (!session) return
    if (kind === 'broker_in_flight') {
      session.brokerInFlight = true
      session.updatedAt = Date.now()
      this.events.emitRemoteEvent('api-session/status', [session.sessionId, true])
      this.publishWorkspaceBaseline()
      return
    }
    if (kind === 'broker_executor_event') {
      const eventName = string(update.event)
      const incomingRev = typeof update.revision === 'number' && Number.isFinite(update.revision) ? update.revision : undefined
      const isRunAlreadySettled = (runId?: string): boolean => Boolean(runId && session.settledExecutorRunIds?.includes(runId))
      const recordSettledRunId = (runId?: string): void => {
        if (!runId) return
        const prev = session.settledExecutorRunIds ?? []
        if (!prev.includes(runId)) {
          session.settledExecutorRunIds = [...prev.slice(-31), runId]
        }
      }
      const advanceRevision = (): void => {
        if (incomingRev !== undefined) {
          session.lastExecutorRevision = Math.max(session.lastExecutorRevision ?? 0, incomingRev)
        }
      }
      if (eventName === 'queue_changed') {
        if (incomingRev !== undefined && (session.lastExecutorRevision === undefined || incomingRev > session.lastExecutorRevision)) {
          session.lastExecutorRevision = incomingRev
          this.publishWorkspaceBaseline()
        }
        return
      }
      if (eventName === 'run_dispatched') {
        const opId = string(update.operationId)
        const execRunId = string(update.runId)
        const isAuthoritative = update.authoritative === true
        // P0 #1: Monotonic per-session revision + settled-run fence FIRST!
        // A stale/delayed snapshot (lower revision than already confirmed by `sessionResolve` or prior events,
        // or an already-settled run) MUST NEVER bind or consume stashed settlements!
        if (incomingRev !== undefined && session.lastExecutorRevision !== undefined && incomingRev < session.lastExecutorRevision) return
        if (isRunAlreadySettled(execRunId)) return
        const prevOpId = session.activeOperationId
        const prevRunId = session.activeExecutorRunId
        const transitioned = Boolean((opId && prevOpId && opId !== prevOpId) || (execRunId && prevRunId && execRunId !== prevRunId))
        const genChanged = Boolean(engineGeneration && session.backgroundWait?.engineGeneration && session.backgroundWait.engineGeneration !== engineGeneration)
        if (execRunId || opId || incomingRev !== undefined) {
          this.brokerManagedSessions.add(session.acpSessionId)
        }
        if (opId && this.pendingForegroundDispatches.has(opId) && !isAuthoritative && update.autoDrained !== true) {
          if (execRunId) session.activeExecutorRunId = execRunId
          session.activeOperationId = opId
          advanceRevision()
          if ((session.hadUnmatchedBrokerSettlement || Boolean((session as { hadEvictedUnmatchedSettlement?: boolean }).hadEvictedUnmatchedSettlement)) && execRunId) {
            this.triggerPendingRunRecovery(session, execRunId)
          }
          return
        }
        if (transitioned && session.activeRunId) {
          // Broker atomically dispatched a DIFFERENT run (e.g. auto-drain or steer_item) that THIS Host
          // did NOT initiate via local foreground `promptTurn`. Close any prior local turn still waiting on
          // a superseded RPC reply and clear stale `activeRunId` so the new run's `run_settled` settles cleanly!
          // P1 #7: NEVER clear `activeRunId` for A's own initial `run_dispatched(A)` — require genuine transition!
          const priorKind = session.turnOutcomes?.[0]?.kind
          delete session.turnOutcomes?.[0]
          if (priorKind) {
            this.closeOpenTurnWithReason(
              session,
              'interrupted',
              Date.now(),
              session.turnCounter,
              { kind: priorKind },
            )
          }
          delete session.activeRunId
          delete session.activeTurnId
          delete session.activeRequestId
        }
        session.brokerInFlight = true
        session.running = true
        delete session.brokerWaitingBackground
        if (transitioned || genChanged) delete session.turnOutcomes?.[0]
        if (isAuthoritative) {
          // P0 #2: Authoritative foreground attach snapshot reconciles stale local A -> live foreground B
          // ONLY clearing stale `backgroundWait`/`pendingEndTurnOnBackgroundDrain`/`autoDrainPaused` when
          // the run or engine generation genuinely changed (same-run reconnect MUST preserve cancel pause & tasks!).
          if (opId) session.activeOperationId = opId
          else delete session.activeOperationId
          if (execRunId) session.activeExecutorRunId = execRunId
          else delete session.activeExecutorRunId
        } else {
          if (opId) session.activeOperationId = opId
          if (execRunId) session.activeExecutorRunId = execRunId
        }
        if (transitioned || genChanged) {
          delete session.backgroundWait
          delete session.pendingEndTurnOnBackgroundDrain
          delete session.autoDrainPaused
        }
        const isAutoDrainedOrExternalDispatch = (update.inProcessExecutor === true && update.autoDrained === true)
          || (!isAuthoritative && opId !== undefined && !this.pendingForegroundDispatches.has(opId))
        if (isAutoDrainedOrExternalDispatch && opId && (transitioned || !prevOpId) && !session.activeRunId) {
          const follow = [...this.follows].find(f => f.sessionId === session.sessionId)
          if (follow) {
            const nextTurn = typeof update.turn === 'number' && update.turn > follow.turn
              ? update.turn
              : this.computeNextTurnNumber(session, follow)
            const runToken = `run:${nextTurn}:${++this.promptRunSeq}`
            follow.turn = nextTurn
            follow.activeRunId = runToken
            follow.stepOpen = true
            follow.turnHasLiveContent = false
            session.turnCounter = nextTurn
            session.activeTurnId = `turn:${nextTurn}`
            session.activeRunId = runToken
            session.activeRequestId = opId
            const promptText = string(update.promptText) ?? session.queuedPromptTexts?.get(opId) ?? ''
            this.live.pushEvent(follow, 'turn/start', { turn: nextTurn, turnId: session.activeTurnId })
            this.live.pushEvent(follow, 'step/start', { turn: nextTurn, step: 1 })
            this.live.pushEvent(follow, 'user/message', {
              id: `user:${Date.now()}`,
              role: 'user',
              content: promptText ? [{ type: 'text', text: promptText }] : [],
              source: { kind: 'user', rpcId: opId },
            })
          }
        }
        advanceRevision()
        session.updatedAt = Date.now()
        this.persistDurableState(session.sessionId)
        this.events.emitRemoteEvent('api-session/status', [session.sessionId, true])
        this.publishWorkspaceBaseline()
        // If an early unmatched terminal settlement arrived before `run_dispatched` bound `execRunId`,
        // deterministically recover B's terminal outcome from `SessionExecutor` SQLite (`executor_run_outcomes` / `syncKnownRuns`)!
        if ((session.hadUnmatchedBrokerSettlement || Boolean((session as { hadEvictedUnmatchedSettlement?: boolean }).hadEvictedUnmatchedSettlement)) && execRunId) {
          this.triggerPendingRunRecovery(session, execRunId)
        }
      } else if (eventName === 'run_waiting_background') {
        const waitOpId = string(update.operationId)
        const waitRunId = string(update.runId)
        const isAuthoritative = update.authoritative === true
        // P0 #1: Monotonic per-session revision + settled-run fence FIRST!
        if (incomingRev !== undefined && session.lastExecutorRevision !== undefined && incomingRev < session.lastExecutorRevision) return
        if (isRunAlreadySettled(waitRunId)) return
        // P0 #1: Authoritative Broker attach snapshot reconciles stale local A -> live B!
        // Non-authoritative incremental events still check identity BEFORE mutating ANY session flag.
        if (!isAuthoritative && (
          (waitOpId && session.activeOperationId && waitOpId !== session.activeOperationId)
          || (waitRunId && session.activeExecutorRunId && waitRunId !== session.activeExecutorRunId)
        )) {
          return
        }
        if (isAuthoritative) {
          const prevOpId = session.activeOperationId
          const prevRunId = session.activeExecutorRunId
          const transitioned = Boolean((waitOpId && waitOpId !== prevOpId) || (waitRunId && waitRunId !== prevRunId))
          const genChanged = Boolean(engineGeneration && session.backgroundWait?.engineGeneration && session.backgroundWait.engineGeneration !== engineGeneration)
          if (waitOpId) session.activeOperationId = waitOpId
          else delete session.activeOperationId
          if (waitRunId) session.activeExecutorRunId = waitRunId
          else delete session.activeExecutorRunId
          // P0 #1: Unbind stale A's `backgroundWait` and old engine generation so subsequent `engine_identity`
          // in the SAME handshake NEVER misattributes A's dead generation to live B!
          if (transitioned || genChanged) {
            delete session.backgroundWait
            delete session.autoDrainPaused
          }
        } else {
          if (waitOpId && !session.activeOperationId) session.activeOperationId = waitOpId
          if (waitRunId && !session.activeExecutorRunId) session.activeExecutorRunId = waitRunId
        }
        if (waitRunId || waitOpId || incomingRev !== undefined) this.brokerManagedSessions.add(session.acpSessionId)
        advanceRevision()
        session.brokerInFlight = false
        session.running = true
        session.brokerWaitingBackground = true
        session.pendingEndTurnOnBackgroundDrain = true
        session.updatedAt = Date.now()
        this.persistDurableState(session.sessionId)
        this.events.emitRemoteEvent('api-session/status', [session.sessionId, true])
        this.publishWorkspaceBaseline()
        if ((session.hadUnmatchedBrokerSettlement || Boolean((session as { hadEvictedUnmatchedSettlement?: boolean }).hadEvictedUnmatchedSettlement)) && waitRunId) {
          this.triggerPendingRunRecovery(session, waitRunId)
        }
      } else if (eventName === 'run_settled') {
        const settledOpId = string(update.operationId)
        const settledRunId = string(update.runId)
        const waitingBg = update.waitingBackground === true
        if (waitingBg && isRunAlreadySettled(settledRunId)) return
        if (incomingRev !== undefined && session.lastExecutorRevision !== undefined && incomingRev < session.lastExecutorRevision) return
        // P1-2: Check identity BEFORE clearing `brokerInFlight` / `brokerWaitingBackground` so stale `run_settled(A)` NEVER corrupts B!
        if ((settledOpId && session.activeOperationId && settledOpId !== session.activeOperationId)
          || (settledRunId && session.activeExecutorRunId && settledRunId !== session.activeExecutorRunId)) {
          return
        }
        const hasEventIdentity = Boolean(settledRunId || settledOpId)
        const matchesTrackedRun = Boolean(
          (settledRunId && session.activeExecutorRunId === settledRunId)
          || (settledOpId && session.activeOperationId === settledOpId),
        )
        if (!waitingBg && hasEventIdentity && !matchesTrackedRun) {
          if (!session.running && !session.activeExecutorRunId && !session.activeOperationId) {
            session.brokerInFlight = false
            recordSettledRunId(settledRunId)
            advanceRevision()
            return
          }
          // Zero in-memory settlement stash: mark `hadUnmatchedBrokerSettlement` so when `run_dispatched` /
          // `run_waiting_background` / `dsh/sessionResolve` binds the run's `runId`, `triggerPendingRunRecovery`
          // queries `SessionExecutor`'s durable `executor_run_outcomes` SQLite record deterministically!
          if (settledRunId) {
            session.hadUnmatchedBrokerSettlement = true
          }
          return
        }
        const wasBrokerTracked = Boolean(session.brokerInFlight || session.brokerWaitingBackground || session.pendingEndTurnOnBackgroundDrain)
        session.brokerInFlight = false
        if (waitingBg) {
          if (settledOpId && !session.activeOperationId) session.activeOperationId = settledOpId
          if (settledRunId && !session.activeExecutorRunId) session.activeExecutorRunId = settledRunId
          session.brokerWaitingBackground = true
          session.pendingEndTurnOnBackgroundDrain = true
        } else {
          recordSettledRunId(settledRunId)
          if (settledRunId && session.pendingRecoveryRunId === settledRunId) {
            this.clearPendingRunRecovery(session)
            delete session.hadUnmatchedBrokerSettlement
            delete (session as { hadEvictedUnmatchedSettlement?: boolean }).hadEvictedUnmatchedSettlement
          }
          delete session.brokerWaitingBackground
          const termKind = string(update.terminalKind)
          const reasonKind = termKind === 'aborted' || termKind === 'error' || termKind === 'interrupted' ? termKind : 'completed'
          const outcomeReason: JsonRecord = reasonKind === 'aborted'
            ? { kind: 'aborted', reason: { kind: 'user' } }
            : { kind: reasonKind }
          const localForegroundPromptInFlight = Boolean(
            this.submittingPrompts.has(session) && session.activeRunId && !session.pendingEndTurnOnBackgroundDrain,
          )
          if (reasonKind === 'completed' && settledOpId) {
            session.brokerCompletedOperationId = settledOpId
          }
          const belongsToLiveTurn = matchesTrackedRun
            || (!hasEventIdentity && (wasBrokerTracked || localForegroundPromptInFlight || Boolean(session.backgroundWait?.tasks.length)))
          const targetTurn = typeof update.turn === 'number' ? update.turn : session.backgroundWait?.turn ?? session.turnCounter
          if (reasonKind === 'aborted' && targetTurn !== undefined && session.canceledTurnTargets?.length) {
            for (const ct of session.canceledTurnTargets) {
              if (ct.turn === targetTurn) ct.receiptPending = false
            }
          }
          if (belongsToLiveTurn) {
            if (typeof targetTurn === 'number' && Number.isInteger(targetTurn) && targetTurn >= 1) {
              delete session.turnOutcomes?.[0]
              this.recordTurnOutcome(session, targetTurn, outcomeReason)
            } else if (reasonKind !== 'completed') {
              (session.turnOutcomes ??= {})[0] = turnOutcome(outcomeReason, Date.now())
            }
            if (session.backgroundWait && targetTurn === session.backgroundWait.turn) {
              delete session.backgroundWait
              if (this.refreshTurnProjection(session)) session.historyRevision = (session.historyRevision ?? 0) + 1
            }
            if (reasonKind !== 'completed' && this.hasEmbeddedQueuedItems(session)) {
              session.autoDrainPaused = true
            }
          }
          // P0 #3A: When THIS Host has its own live foreground `promptTurn` (`submittingPrompts` active, not waiting_background),
          // Broker emits `run_settled` IMMEDIATELY BEFORE the raw `session/prompt` RPC reply (`prompt_completed`).
          // Keep `running: true` for that handoff so `prompt_completed` NEVER misclassifies `!session.running` as
          // `cancelledByUser` (preserving active `goal` and auto-draining queued B once!).
          // For Broker-dispatched runs (`!submittingPrompts.has(session)`), waiting_background completions, AND
          // foreign-Broker/restarted foreground runs, close the turn and clear `running` immediately!
          if ((wasBrokerTracked || matchesTrackedRun) && belongsToLiveTurn && !localForegroundPromptInFlight && !session.backgroundWait?.tasks.length) {
            delete session.pendingEndTurnOnBackgroundDrain
            if (targetTurn !== undefined && targetTurn > 0) {
              let closedViaFollow = false
              const followOutcome: PiTurnOutcome = reasonKind === 'completed'
                ? { kind: 'completed' }
                : reasonKind === 'aborted'
                  ? { kind: 'aborted', reason: { kind: 'user' } }
                  : reasonKind === 'error'
                    ? { kind: 'error', error: { code: 'TURN_ERROR', message: 'Turn ended with an error.' } }
                    : { kind: 'aborted', reason: { kind: 'disposed' } }
              for (const f of this.follows) {
                if (f.sessionId !== session.sessionId) continue
                if (!closedViaFollow && reasonKind !== 'interrupted' && f.turn === targetTurn && (f.stepOpen || f.streamActive || f.assistantAttempt !== undefined)) {
                  this.live.closeFollowAfterRemoteStreamClosed(f, followOutcome, false)
                  closedViaFollow = true
                } else if (reasonKind === 'interrupted' && f.turn === targetTurn) {
                  f.stepOpen = false
                  f.turnHasLiveContent = false
                  f.activeToolCalls.clear()
                  f.activeToolMeta?.clear()
                }
                delete f.activeRunId
              }
              if (!closedViaFollow) {
                this.closeOpenTurnWithReason(
                  session,
                  reasonKind === 'completed' ? 'completed' : 'interrupted',
                  Date.now(),
                  targetTurn,
                  outcomeReason,
                )
              }
            }
            session.running = false
            delete session.activeTurnId
            delete session.activeRunId
            delete session.activeExecutorRunId
            delete session.activeRequestId
            delete session.activeOperationId
            delete session.pendingSteerAfterCancel
            this.syncSessionCache(session)
            if (reasonKind !== 'completed' && this.hasEmbeddedQueuedItems(session)) {
              session.autoDrainPaused = true
            }
            let drainedNext = false
            if (reasonKind === 'completed' && !session.autoDrainPaused && !this.brokerManagedSessions.has(session.acpSessionId) && this.hasEmbeddedQueuedItems(session)) {
              let activeFollow: FollowState | undefined
              for (const f of this.follows) {
                if (f.sessionId === session.sessionId) { activeFollow = f; break }
              }
              if (activeFollow) {
                drainedNext = this.drainQueuedPrompt(session, activeFollow)
              } else {
                void this.live.ensureFollow(session).then(f => {
                  if (!this.closed && !session.running && !session.autoDrainPaused) {
                    this.drainQueuedPrompt(session, f)
                  }
                }).catch(() => undefined)
              }
            }
            if (!drainedNext) {
              this.events.emitRemoteEvent('api-session/status', [session.sessionId, false])
            }
          }
        }
        advanceRevision()
        if (this.backend === 'antigravity') {
          session.staleHistory = true
        }
        session.updatedAt = Date.now()
        this.persistDurableState(session.sessionId)
        this.publishWorkspaceBaseline()
        if (!waitingBg && !session.running && this.backend === 'antigravity') {
          this.refreshOutOfTurnSession(session)
        }
      }
      return
    }
    if (kind === 'broker_prompt_settled') {
      if (engineGeneration && session.backgroundWait?.engineGeneration && session.backgroundWait.engineGeneration !== engineGeneration) {
        return
      }
      const settledOpId = string(update.operationId)
      if (settledOpId && session.activeOperationId && settledOpId !== session.activeOperationId) {
        // Stale settlement from an earlier operation MUST NOT close a newer active operation!
        return
      }
      const settledTurn = typeof update.turn === 'number' ? update.turn : undefined
      if (settledTurn !== undefined && session.canceledTurnTargets?.length) {
        const matchedCancel = session.canceledTurnTargets.find(t => t.turn === settledTurn)
        if (matchedCancel && (update.stopReason === 'cancelled' || update.stopReason === 'canceled')) {
          matchedCancel.receiptPending = false
        }
      }
      if (settledTurn !== undefined && session.backgroundWait && session.backgroundWait.turn !== settledTurn) {
        return
      }
      if (settledTurn !== undefined && session.turnCounter && settledTurn !== session.turnCounter) {
        return
      }
      const promptStartedAt = typeof update.startedAt === 'number' ? update.startedAt : undefined
      // Compare promptStartedAt against lastPromptStartedAt (NOT backgroundWait.updatedAt, since tasks launch AFTER prompt start!).
      if (promptStartedAt !== undefined && session.lastPromptStartedAt && promptStartedAt < session.lastPromptStartedAt && !session.brokerInFlight) {
        return
      }
      const stopReason = string(update.stopReason)
      const isCancelledBroker = stopReason === 'cancelled' || stopReason === 'canceled'
      // Untagged cancelled broker settlement when an older turn was canceled MUST NOT kill or pause a newer turn!
      if (settledTurn === undefined && isCancelledBroker && session.canceledTurnTargets?.length) {
        const currentTurn = session.turnCounter ?? 1
        const olderCanceled = [...session.canceledTurnTargets].reverse().find(t => t.turn < currentTurn)
        if (olderCanceled) {
          olderCanceled.receiptPending = false
          return
        }
      }
      // An untagged cross-connection broker_prompt_settled (missing turn) MUST NOT touch a locally running newer turn
      // that was NOT adopted via brokerInFlight — applies to end_turn, error, AND cancelled uniformly!
      const matchedByOpId = Boolean(settledOpId && session.activeOperationId && settledOpId === session.activeOperationId)
      if (settledTurn === undefined && !matchedByOpId && !session.brokerInFlight && (session.running || session.backgroundWait?.tasks.length)) {
        return
      }
      const isNormalEndTurn = stopReason !== 'error' && !isCancelledBroker
      const stopReasonMissing = update.stopReasonMissing === true
      const hadDbNotFullyIdle = Boolean(session.dbNotFullyIdle)
      session.brokerInFlight = false
      if (!(stopReasonMissing && hadDbNotFullyIdle)) {
        session.dbNotFullyIdle = false
      }
      session.staleHistory = true
      session.updatedAt = Date.now()
      const errCode = string(update.errorCode) ?? string(record(update.error).code) ?? ''
      const effectiveInterruptTurn = settledTurn ?? session.turnCounter ?? session.backgroundWait?.turn
      if (isCancelledBroker && session.backgroundWait?.tasks.length) {
        delete session.pendingEndTurnOnBackgroundDrain
        session.autoDrainPaused = true
        session.running = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeRequestId
        delete session.activeOperationId
        this.promoteBackgroundWaitToInterrupted(session, 'user_canceled', false, effectiveInterruptTurn)
        const userAbortedReason: JsonRecord = { kind: 'aborted', reason: { kind: 'user' } }
        if (effectiveInterruptTurn !== undefined) {
          this.recordTurnOutcome(session, effectiveInterruptTurn, userAbortedReason)
        }
        this.closeOpenTurnWithReason(session, 'interrupted', Date.now(), effectiveInterruptTurn, userAbortedReason)
        this.persistDurableState(session.sessionId)
      } else if (stopReason === 'error' && session.backgroundWait?.tasks.length) {
        delete session.pendingEndTurnOnBackgroundDrain
        session.autoDrainPaused = true
        session.running = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeRequestId
        delete session.activeOperationId
        const isEngineDeath = errCode === 'ANTIGRAVITY_EXITED' || errCode === 'ANTIGRAVITY_CLOSED' || errCode === 'ACP_STREAM_CLOSED' || errCode.startsWith('BROKER_')
        this.promoteBackgroundWaitToInterrupted(session, isEngineDeath ? 'engine_restarted' : 'provider_error', false, effectiveInterruptTurn)
        this.closeOpenTurnAsInterrupted(session, Date.now())
        this.persistDurableState(session.sessionId)
      } else if (isNormalEndTurn) {
        const effectiveSettledTurn = typeof update.turn === 'number' && Number.isFinite(update.turn)
          ? update.turn
          : (session.turnCounter ?? 1)
        // Never blindly erase unsettled backgroundWait on end_turn: only prune tasks confirmed settled by tracker/events!
        this.pruneSettledBackgroundWaitFromEvents(session)
        // Guard against double-closure: if pruneSettledBackgroundWaitFromEvents ALREADY closed this turn and drained Q1
        // (advancing session.turnCounter past effectiveSettledTurn), do NOT close the newly started turn!
        if (session.turnCounter !== undefined && effectiveSettledTurn < session.turnCounter) {
          this.publishWorkspaceBaseline()
          return
        }
        // P0-2: Respect `brokerWaitingBackground` & `pendingEndTurnOnBackgroundDrain` on offline replay too
        // (e.g. when `run_settled(waitingBackground: true)` arrived before `__broker/prompt_settled` with `unreadable` DB)!
        if (
          !session.backgroundWait?.tasks.length
          && !session.brokerWaitingBackground
          && !(stopReasonMissing && (hadDbNotFullyIdle || session.pendingEndTurnOnBackgroundDrain))
        ) {
          const latestEnd = this.latestClosedTurnEnd(session.events, session)
          if (latestEnd?.turn === effectiveSettledTurn && latestEnd.isNonCompleted) {
            // A generic Broker completion acknowledges the turn, including its specific failure.
            session.autoDrainPaused = true
            if (!session.turnOutcomes?.[effectiveSettledTurn] || session.turnOutcomes[effectiveSettledTurn]!.completed) {
              this.recordTurnOutcome(session, effectiveSettledTurn, latestEnd.reason, true)
            }
            this.persistDurableState(session.sessionId)
          }
          if (session.running || hasUnclosedTurnEvent(session.events, effectiveSettledTurn)) {
            this.finishDeferredBackgroundEndTurn(session, effectiveSettledTurn, false)
          } else {
            delete session.pendingEndTurnOnBackgroundDrain
          }
        } else {
          session.pendingEndTurnOnBackgroundDrain = true
          this.persistDurableState(session.sessionId)
        }
      } else {
        delete session.pendingEndTurnOnBackgroundDrain
        const effectiveSettledTurn = settledTurn ?? session.turnCounter ?? 1
        const terminalReason: JsonRecord = isCancelledBroker
          ? { kind: 'aborted', reason: { kind: 'user' } }
          : {
              kind: 'error',
              error: {
                code: errCode || 'TURN_ERROR',
                message: string(record(update.error).message) ?? 'Turn ended with an error.',
              },
            }
        if (effectiveSettledTurn >= 1) {
          this.recordTurnOutcome(session, effectiveSettledTurn, terminalReason)
        }
        if (session.running || hasUnclosedTurnEvent(session.events, effectiveSettledTurn)) {
          let closedViaFollow = false
          for (const follow of this.follows) {
            if (follow.sessionId !== session.sessionId) continue
            if (follow.turn === effectiveSettledTurn) {
              this.live.closeFollowAfterRemoteStreamClosed(
                follow,
                isCancelledBroker
                  ? { kind: 'aborted', reason: { kind: 'user' } }
                  : {
                      kind: 'error',
                      error: {
                        code: errCode || 'TURN_ERROR',
                        message: string(record(update.error).message) ?? 'Turn ended with an error.',
                      },
                    },
              )
              closedViaFollow = true
            }
          }
          if (!closedViaFollow) {
            this.closeOpenTurnWithReason(
              session,
              'interrupted',
              Date.now(),
              effectiveSettledTurn,
              terminalReason,
            )
          }
        }
        session.autoDrainPaused = true
        session.running = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeRequestId
        delete session.activeOperationId
        this.persistDurableState(session.sessionId)
      }
      if (!session.running) this.events.emitRemoteEvent('api-session/status', [session.sessionId, false])
      this.publishWorkspaceBaseline()
      this.refreshOutOfTurnSession(session)
    }
  }

  private finishDeferredBackgroundEndTurn(
    session: AcpSessionState,
    turn: number,
    canceledInDrain: boolean,
  ): void {
    // P0-2: Unified closing guard — NEVER close a turn locally while Broker still owns `waiting_background`!
    if (session.brokerWaitingBackground) return
    // Turn-scoped idempotency guard: never let a late closure for an earlier turn close a newer turn!
    if (session.turnCounter !== undefined && turn < session.turnCounter) return
    delete session.pendingEndTurnOnBackgroundDrain
    session.dbNotFullyIdle = false
    let existingTurnEndKind: string | undefined
    let existingTurnEndNonCompleted = false
    for (let i = session.events.length - 1; i >= 0; i--) {
      const ev = session.events[i]!.event
      if (ev.type === 'turn/end' && record(ev.data).turn === turn) {
        const d = record(ev.data)
        const classified = classifyTurnEndEvent(d)
        existingTurnEndKind = classified.kind
        existingTurnEndNonCompleted = classified.isNonCompleted
        break
      }
      if (ev.type === 'turn/start' && record(ev.data).turn === turn) break
    }
    const existingNotCompleted = existingTurnEndKind !== undefined && existingTurnEndNonCompleted
    const knownKind = session.turnOutcomes?.[turn]?.kind
    const terminalKind = session.turnOutcomes?.[0]?.kind ?? knownKind
    const deferredBrokerTerm = terminalKind === 'completed' ? undefined : terminalKind
    delete session.turnOutcomes?.[0]
    const turnWasInterrupted = canceledInDrain || existingNotCompleted || Boolean(deferredBrokerTerm) || Boolean(
      session.interruptedBackground
      && !session.interruptedBackground.dismissed
      && session.interruptedBackground.tasks.length > 0
      && session.interruptedBackground.turn === turn,
    )
    // Authoritative Broker terminal kind (`error` / `aborted` / `interrupted`) takes precedence over
    // any stale local/disk `turn/end` reason (including stale local `interrupted` or `completed`)!
    const settledNonCompletedKind: 'aborted' | 'error' | 'interrupted' =
      deferredBrokerTerm
      ?? (existingNotCompleted && (existingTurnEndKind === 'aborted' || existingTurnEndKind === 'error' || existingTurnEndKind === 'interrupted')
        ? existingTurnEndKind
        : 'interrupted')
    if (turnWasInterrupted) {
      this.traceP0Interruption(
        session,
        'deferred_bg_drain_interrupted',
        turn,
        settledNonCompletedKind,
        session.interruptedBackground?.cause ?? (canceledInDrain ? 'task_canceled' : 'deferred_drain_interrupted'),
        `Deferred background drain settled turn ${turn} as ${settledNonCompletedKind} (canceledInDrain=${canceledInDrain}, existing=${existingTurnEndKind ?? 'none'}, deferredBroker=${deferredBrokerTerm ?? 'none'})`,
      )
      session.autoDrainPaused = true
      if (deferredBrokerTerm && knownKind !== deferredBrokerTerm) {
        this.recordTurnOutcome(session, turn, { kind: deferredBrokerTerm })
      } else if (!knownKind && (canceledInDrain || session.interruptedBackground?.turn === turn)) {
        this.recordInterruptedTurn(session, turn)
      }
    }
    const needsTurnEnd = hasUnclosedTurnEvent(session.events, turn)
    if (!needsTurnEnd || turnWasInterrupted) {
      for (const f of this.follows) {
        if (f.sessionId !== session.sessionId) continue
        f.stepOpen = false
        f.turnHasLiveContent = false
        f.step = 1
        f.afterTools = false
        f.activeToolCalls.clear()
        f.activeToolMeta?.clear()
      }
      if (needsTurnEnd) {
        this.closeOpenTurnWithReason(
          session,
          'interrupted',
          Date.now(),
          turn,
          settledNonCompletedKind === 'interrupted' ? undefined : { kind: settledNonCompletedKind },
        )
      } else if (turnWasInterrupted && (!existingNotCompleted || Boolean(deferredBrokerTerm))) {
        // Late interruption arrived after disk already recorded turn/end: completed for this turn -> upgrade in-place and broadcast!
        for (let i = session.events.length - 1; i >= 0; i--) {
          const entry = session.events[i]!
          if (entry.event.type === 'turn/end' && record(entry.event.data).turn === turn) {
            if (record(record(entry.event.data).reason).kind !== settledNonCompletedKind) {
              const upgraded = {
                type: 'event' as const,
                event: {
                  ...entry.event,
                  time: Date.now(),
                  data: { ...record(entry.event.data), reason: { kind: settledNonCompletedKind } },
                },
              }
              session.events = [...session.events.slice(0, i), upgraded, ...session.events.slice(i + 1)]
              if (typeof session.committedDiskCount === 'number' && i < session.committedDiskCount) {
                session.committedRevision = (session.committedRevision ?? 0) + 1
                if (i === session.committedDiskCount - 1) session.committedDiskAnchor = upgraded.event
              }
              session.historyRevision = (session.historyRevision ?? 0) + 1
              for (const f of this.follows) {
                if (f.sessionId !== session.sessionId) continue
                for (const sub of f.subscribers) sub.push(upgraded)
              }
            }
            break
          }
        }
      }
    } else {
      let closedViaFollow = false
      for (const f of this.follows) {
        if (f.sessionId === session.sessionId) {
          if (f.stepOpen && !closedViaFollow && f.turn === turn) {
            this.live.closeFollowAfterRemoteStreamClosed(f, { kind: 'completed' })
            closedViaFollow = true
          } else {
            f.stepOpen = false
            f.turnHasLiveContent = false
            f.step = 1
            f.afterTools = false
            f.activeToolCalls.clear()
            f.activeToolMeta?.clear()
          }
        }
      }
      if (!closedViaFollow) {
        this.closeOpenTurnWithReason(session, 'completed', Date.now(), turn)
      }
    }
    session.running = false
    delete session.activeTurnId
    session.updatedAt = Date.now()
    const nextReserved = this.settleOrphanedEmbeddedReservation(
      session,
      !turnWasInterrupted && !session.autoDrainPaused ? 'completed' : 'failed',
    )
    this.persistDurableState(session.sessionId)
    this.syncSessionCache(session)
    this.events.emitRemoteEvent('api-session/status', [session.sessionId, false])
    this.publishWorkspaceBaseline()
    if (!turnWasInterrupted && !session.autoDrainPaused && !this.brokerManagedSessions.has(session.acpSessionId)) {
      let activeFollow: FollowState | undefined
      for (const f of this.follows) {
        if (f.sessionId === session.sessionId) { activeFollow = f; break }
      }
      if (nextReserved && !this.isSessionWaiting(session)) {
        if (activeFollow) {
          void this.dispatchEmbeddedReservation(session, nextReserved, new AbortController().signal, false, activeFollow).catch(() => undefined)
        } else {
          void this.live.ensureFollow(session).then(f => {
            if (!this.closed && !session.running && !session.autoDrainPaused) {
              void this.dispatchEmbeddedReservation(session, nextReserved, new AbortController().signal, false, f).catch(() => undefined)
            }
          }).catch(() => undefined)
        }
      } else if (this.hasEmbeddedQueuedItems(session)) {
        if (activeFollow) {
          this.drainQueuedPrompt(session, activeFollow)
        } else {
          void this.live.ensureFollow(session).then(f => {
            if (!this.closed && !session.running && !session.autoDrainPaused) {
              this.drainQueuedPrompt(session, f)
            }
          }).catch(() => undefined)
        }
      }
    }
  }

  private backgroundSettlementEvidence(
    session: AcpSessionState,
    offlineCause?: 'engine_restarted' | 'task_canceled',
    explicitEvents?: AcpSessionState['events'],
  ) {
    if (this.backend === 'antigravity' || this.brokerManagedSessions.has(session.acpSessionId)) return undefined
    const ledger = session.backgroundWait
    if (!ledger || ledger.tasks.length === 0) return undefined
    const scanEvents = explicitEvents ?? session.events
    const completedAtById = new Map<string, number>()
    const canceledAtById = new Map<string, number>()
    const canceledCauseById = new Map<string, 'engine_restarted' | 'user_canceled' | 'provider_error' | 'task_canceled'>()
    const trackerCompletedIds = new Set<string>()
    const trackerInterruptedReason = new Map<string, 'engine_restarted' | 'user_canceled' | 'provider_error' | 'task_canceled'>()
    let latestEmptyListAt = 0

    // 2) Scan projected session events forward from current turn start so tool/call names match tool/result callIds
    // and receipt timestamps are strictly compared against each task's startedAt.
    let turnStartIdx = 0
    for (let i = scanEvents.length - 1; i >= 0; i--) {
      const ev = scanEvents[i]!.event
      if (ev.type === 'turn/start') {
        const t = record(ev.data).turn
        if (typeof t === 'number' && t < ledger.turn) {
          turnStartIdx = i + 1
          break
        }
      }
    }
    const toolMetaByCallId = new Map<string, { name: string; action: string; taskId: string; subagentIds?: string[]; swarmName?: string }>()
    const agentKilledIds = new Set<string>()
    let agentKilledAllSubagents = false
    const failedEventIdxById = new Map<string, number>()
    let lastForegroundEventIdx = -1
    const parseCallArgs = (raw: unknown): JsonRecord => {
      if (isRecord(raw)) return raw
      if (typeof raw === 'string' && raw.trim().startsWith('{')) {
        try { const p = JSON.parse(raw); return isRecord(p) ? p : {} } catch { return {} }
      }
      return {}
    }
    const markTimestamp = (map: Map<string, number>, id: string, time: number): void => {
      const prev = map.get(id)
      if (prev === undefined || time > prev) map.set(id, time)
    }
    for (let i = turnStartIdx; i < scanEvents.length; i++) {
      const ev = scanEvents[i]!.event
      if (ev.type === 'assistant/message') {
        lastForegroundEventIdx = i
        continue
      }
      if (ev.type === 'tool/call') {
        lastForegroundEventIdx = i
        const d = record(ev.data)
        const cid = string(d.callId) || string(d.toolCallId) || string(d.id)
        const tname = (string(d.name) || string(d.toolName) || string(d.tool) || '').toLowerCase()
        const cargs = parseCallArgs(d.arguments ?? d.args)
        const caction = (string(cargs.Action) || string(cargs.action) || '').toLowerCase()
        const ctaskId = string(cargs.TaskId) || string(cargs.job_id) || string(cargs.id) || ''
        const rawSubIds = Array.isArray(cargs.ConversationIds) ? cargs.ConversationIds : (Array.isArray(cargs.conversationIds) ? cargs.conversationIds : undefined)
        const cSubIds = rawSubIds ? rawSubIds.map(v => String(v)).filter(Boolean) : undefined
        const cSwarmName = string(cargs.name) || undefined
        if (cid && tname) {
          toolMetaByCallId.set(cid, {
            name: tname,
            action: caction,
            taskId: ctaskId,
            ...(cSubIds?.length ? { subagentIds: cSubIds } : {}),
            ...(cSwarmName ? { swarmName: cSwarmName } : {}),
          })
        }
        continue
      }
      if (ev.type !== 'tool/result' && ev.type !== 'system') continue
      const txt = extractSearchableEventText(ev)
      if (!txt) continue
      const d = record(ev.data)
      const msg = record(d.message)
      const msgSource = record(msg.source)
      const firstPart = Array.isArray(msg.content) ? record(msg.content[0]) : {}
      const resultCallId = string(d.callId) || string(d.toolCallId) || string(msgSource.callId) || string(firstPart.toolCallId)
      const callMeta = resultCallId ? toolMetaByCallId.get(resultCallId) : undefined
      const lowerResultTool = (callMeta?.name || string(d.name) || string(d.toolName) || string(d.tool) || '').toLowerCase()
      const callAction = callMeta?.action || ''
      const callTaskIdShort = callMeta?.taskId ? (callMeta.taskId.split('/').pop() || callMeta.taskId) : ''
      const resultIsError = Boolean(firstPart.isError || d.isError)
      if (ev.type === 'tool/result' && !resultIsError) {
        if ((lowerResultTool === 'job_kill' || (BG_MANAGE_TASK_TOOLS.has(lowerResultTool) && callAction === 'kill')) && callMeta?.taskId) {
          agentKilledIds.add(callMeta.taskId)
          if (callTaskIdShort) agentKilledIds.add(callTaskIdShort)
        } else if (lowerResultTool === 'manage_subagents' || lowerResultTool === 'default_api:manage_subagents' || (lowerResultTool === 'subagent' && !callMeta?.swarmName)) {
          if (callAction === 'kill_all') agentKilledAllSubagents = true
          else if (callAction === 'kill' && callMeta?.subagentIds) {
            for (const sid of callMeta.subagentIds) agentKilledIds.add(`subagent:${sid}`)
          }
        } else if ((lowerResultTool === 'swarm' || (lowerResultTool === 'subagent' && callMeta?.swarmName)) && callAction === 'kill' && callMeta?.swarmName) {
          agentKilledIds.add(`swarm:${callMeta.swarmName}`)
        }
      }
      const isManageTaskResult = ev.type === 'system'
        || BG_MANAGE_TASK_TOOLS.has(lowerResultTool)
      if (!isManageTaskResult) continue
      const isEmptyListSource = ev.type === 'system'
        || lowerResultTool === 'job_list'
        || ((lowerResultTool === 'manage_task' || lowerResultTool === 'default_api:manage_task') && callAction === 'list')
      if (isEmptyListSource && txt.includes('No background tasks are currently running.')) {
        if (ev.time > latestEmptyListAt) latestEmptyListAt = ev.time
      }
      const mDone = /Task(?:\s+id)?\s+"([^"]+)"\s+(finished|exited)\s+with/gi
      let md: RegExpExecArray | null
      while ((md = mDone.exec(txt)) !== null) {
        const raw = md[1]!.trim()
        const shortId = raw.split('/').pop() || raw
        // Only trust named completion receipts from system messages OR a status/output query targeting THAT exact task!
        if (ev.type !== 'system' && (!callTaskIdShort || (callTaskIdShort !== shortId && callMeta?.taskId !== raw))) continue
        const segment = sliceTaskReceiptSegment(txt, md.index, md[0].length)
        if (/Command exited with (?:code|status)\s+[1-9]\d*|exit(?:ed)? with (?:code|status)\s+[1-9]\d*/i.test(segment)) {
          if ((canceledAtById.get(raw) ?? -1) <= ev.time) canceledCauseById.set(raw, 'provider_error')
          if ((canceledAtById.get(shortId) ?? -1) <= ev.time) canceledCauseById.set(shortId, 'provider_error')
          markTimestamp(canceledAtById, raw, ev.time)
          markTimestamp(canceledAtById, shortId, ev.time)
          failedEventIdxById.set(raw, i)
          failedEventIdxById.set(shortId, i)
        } else {
          markTimestamp(completedAtById, raw, ev.time)
          markTimestamp(completedAtById, shortId, ev.time)
        }
      }
      const mCanceled = /Task(?:\s+id)?\s+"([^"]+)"\s+was canceled\s+with/gi
      let mc: RegExpExecArray | null
      while ((mc = mCanceled.exec(txt)) !== null) {
        const raw = mc[1]!.trim()
        const shortId = raw.split('/').pop() || raw
        if (ev.type !== 'system' && (!callTaskIdShort || (callTaskIdShort !== shortId && callMeta?.taskId !== raw))) continue
        const segment = sliceTaskReceiptSegment(txt, mc.index, mc[0].length).toLowerCase()
        const eventCause: 'engine_restarted' | 'user_canceled' | 'task_canceled' =
          /server[_ ]restart|engine[_ ]restart/.test(segment)
            ? 'engine_restarted'
            : /user[_ ]force[_ ]cancell?ation|user[_ ]cancel/.test(segment)
              ? 'user_canceled'
              : 'task_canceled'
        if ((canceledAtById.get(raw) ?? -1) <= ev.time) canceledCauseById.set(raw, eventCause)
        if ((canceledAtById.get(shortId) ?? -1) <= ev.time) canceledCauseById.set(shortId, eventCause)
        markTimestamp(canceledAtById, raw, ev.time)
        markTimestamp(canceledAtById, shortId, ev.time)
      }
      const mSub = /\[Message\][^\n]*?\bsender=([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\b/gi
      let ms: RegExpExecArray | null
      while ((ms = mSub.exec(txt)) !== null) {
        const subId = `subagent:${ms[1]!}`
        const slice = sliceSubagentMessageSegment(txt, ms.index, ms[0].length)
        if (hasNonNegatedFailureClause(slice)) {
          if ((canceledAtById.get(subId) ?? -1) <= ev.time) canceledCauseById.set(subId, 'provider_error')
          markTimestamp(canceledAtById, subId, ev.time)
          failedEventIdxById.set(subId, i)
        } else if (!isSubagentInterimOrQuestion(slice)) {
          markTimestamp(completedAtById, subId, ev.time)
        }
      }
    }

    const defeatsDeferredWait = session.pendingEndTurnOnBackgroundDrain === true
    const canceledEntries: Array<{ task: AcpBackgroundWaitTask; cause: 'engine_restarted' | 'user_canceled' | 'provider_error' | 'task_canceled' }> = []
    const remaining = ledger.tasks.filter(t => {
      const taskStart = t.startedAt ?? 0
      const killedByForegroundAgent = !defeatsDeferredWait && (
        agentKilledIds.has(t.processId)
        || (agentKilledAllSubagents && t.kind === 'subagent')
      )
      const trackerReason = trackerInterruptedReason.get(t.processId)
      if (trackerReason !== undefined) {
        if (trackerReason === 'task_canceled' && killedByForegroundAgent) return false
        canceledEntries.push({ task: t, cause: trackerReason })
        return false
      }
      const canceledAt = canceledAtById.get(t.processId)
      if (canceledAt !== undefined && canceledAt >= taskStart) {
        const cause = canceledCauseById.get(t.processId) ?? 'task_canceled'
        if (cause === 'task_canceled' && killedByForegroundAgent) return false
        const failIdx = failedEventIdxById.get(t.processId)
        if (cause === 'provider_error' && !defeatsDeferredWait && failIdx !== undefined && lastForegroundEventIdx > failIdx) {
          return false
        }
        canceledEntries.push({ task: t, cause })
        return false
      }
      if (killedByForegroundAgent) return false
      if (trackerCompletedIds.has(t.processId)) return false
      const completedAt = completedAtById.get(t.processId)
      if (completedAt !== undefined && completedAt >= taskStart) return false
      // Only clear via manage_task/system empty-list snapshot if the task was started AT OR BEFORE the empty-list timestamp!
      if (latestEmptyListAt > 0 && t.kind !== 'subagent' && t.kind !== 'swarm' && taskStart <= latestEmptyListAt) {
        return false
      }
      if (offlineCause) {
        canceledEntries.push({task: t, cause: offlineCause})
        return false
      }
      return true
    })
    if (remaining.length === ledger.tasks.length) return undefined
    let interruptedBackground: AcpSessionState['interruptedBackground']
    if (canceledEntries.length > 0) {
      const now = Math.max(ledger.updatedAt ?? 0, scanEvents.at(-1)?.event.time ?? 0)
      const existing = session.interruptedBackground
      const existingDismissedIds = this.freezeBareDismissedIds(existing)
      const priorActive = existing && !existing.dismissed ? existing.tasks : []
      const merged = new Map<string, NonNullable<AcpSessionState['interruptedBackground']>['tasks'][number]>()
      for (const prev of priorActive) merged.set(`${prev.processId}@${prev.startedAt ?? 0}`, prev)
      const batchCause: 'engine_restarted' | 'user_canceled' | 'provider_error' | 'task_canceled' =
        canceledEntries.some(e => e.cause === 'engine_restarted')
          ? 'engine_restarted'
          : canceledEntries.some(e => e.cause === 'user_canceled')
            ? 'user_canceled'
            : canceledEntries.some(e => e.cause === 'provider_error')
              ? 'provider_error'
              : 'task_canceled'
      for (const { task: ct, cause } of canceledEntries) {
        const itemReason = cause === 'user_canceled'
          ? 'user_force_cancellation'
          : cause === 'engine_restarted'
            ? 'engine_restarted'
            : cause === 'provider_error'
              ? 'provider_error'
              : 'task_canceled'
        merged.set(`${ct.processId}@${ct.startedAt ?? 0}`, { ...ct, endedAt: now, reason: itemReason })
      }
      const prevVersion = Math.max(existing?.updatedAt ?? existing?.interruptedAt ?? 0, ledger.updatedAt ?? 0)
      const nextVersion = Math.max(prevVersion + 1, now)
      interruptedBackground = {
        turn: ledger.turn,
        interruptedAt: now,
        updatedAt: nextVersion,
        interruptionId: `${ledger.turn}:${nextVersion}`,
        cause: batchCause,
        dismissed: false,
        ...(existingDismissedIds?.length ? { dismissedIds: existingDismissedIds } : {}),
        ...(existing?.dismissedUpTo ? { dismissedUpTo: existing.dismissedUpTo } : {}),
        tasks: [...merged.values()],
      }
    }
    return {
      turn: ledger.turn,
      backgroundWait: remaining.length ? {...ledger, tasks: remaining} : undefined,
      interruptedBackground,
    }
  }

  private pruneSettledBackgroundWaitFromEvents(session: AcpSessionState): boolean {
    const evidence = this.backgroundSettlementEvidence(session)
    if (!evidence) return false
    const {turn, backgroundWait, interruptedBackground} = evidence
    session.backgroundWait = backgroundWait
    if (interruptedBackground) {
      session.interruptedBackground = interruptedBackground
      this.recordInterruptedTurn(session, turn)
    }
    this.persistDurableState(session.sessionId)

    // Deferred end_turn closure: if end_turn arrived while waiting on background tasks and the last task
    // has now settled (even after Host restart restored pendingEndTurnOnBackgroundDrain with running=false,
    // OR when a late cancel receipt needs to upgrade an existing disk turn/end:completed -> interrupted!),
    // close/upgrade the turn, mark idle, and drain any queued prompts.
    if (
      !backgroundWait
      && session.pendingEndTurnOnBackgroundDrain === true
      && !session.brokerWaitingBackground
    ) {
      this.finishDeferredBackgroundEndTurn(session, turn, Boolean(interruptedBackground))
    }
    return true
  }

  private clearBackgroundWaitOnTurnEnd(session: AcpSessionState, outcome: PiTurnOutcome, turn?: number): boolean {
    if ((outcome.kind === 'error' || outcome.kind === 'aborted') && session.backgroundWait?.tasks.length) {
      this.promoteBackgroundWaitToInterrupted(session, AcpVirtualHarness.classifyBackgroundInterruptionCause(outcome), false, turn)
      this.publishWorkspaceBaseline()
      return false
    }
    if (outcome.kind === 'completed' && session.backgroundWait) {
      const hadPendingDeferred = session.pendingEndTurnOnBackgroundDrain === true
      // Only clear backgroundWait tasks confirmed settled by completion/cancel receipts; keep pending waits visible across end_turn!
      this.pruneSettledBackgroundWaitFromEvents(session)
      const closedDeferredTurn = hadPendingDeferred && session.pendingEndTurnOnBackgroundDrain !== true
      if (!session.backgroundWait) {
        session.dbNotFullyIdle = false
        this.persistDurableState(session.sessionId)
      }
      this.publishWorkspaceBaseline()
      return closedDeferredTurn
    }
    return false
  }

  private refreshOutOfTurnSession(session: AcpSessionState): void {
    if (this.closed) return
    if (this.outOfTurnRefreshInFlight.has(session.sessionId)) {
      this.outOfTurnRefreshPending.add(session.sessionId)
      return
    }
    this.outOfTurnRefreshInFlight.add(session.sessionId)
    void this.hydrateSession(session, true, true, true).then(() => {
      if (!this.closed) this.publishWorkspaceBaseline()
    }).catch(() => { session.staleHistory = true }).finally(() => {
      this.outOfTurnRefreshInFlight.delete(session.sessionId)
      if (!this.closed && this.outOfTurnRefreshPending.delete(session.sessionId)
        && this.sessions.get(session.sessionId) === session) this.refreshOutOfTurnSession(session)
    })
  }

  private effectiveContextPressure(session: AcpSessionState): { pressureTokens?: number; contextWindow?: number } | undefined {
    let transcriptPressure: number | undefined
    let transcriptSeq: number | undefined
    if (!session.compactedInCurrentTurn) {
      for (let i = session.events.length - 1; i >= 0; i--) {
        const ev = session.events[i]!.event
        if (ev.type !== 'assistant/message') continue
        const u = record(record(ev.data).usage)
        if (typeof u.inputTokens === 'number' || typeof u.cacheReadTokens === 'number' || typeof u.cacheWriteTokens === 'number') {
          transcriptPressure = Math.max(
            0,
            Math.round(
              (typeof u.inputTokens === 'number' ? u.inputTokens : 0)
              + (typeof u.cacheReadTokens === 'number' ? u.cacheReadTokens : 0)
              + (typeof u.cacheWriteTokens === 'number' ? u.cacheWriteTokens : 0),
            ),
          )
          transcriptSeq = ev.seq
          break
        }
      }
      if (transcriptPressure !== undefined && transcriptSeq !== undefined) {
        if (
          session.lastTranscriptPressureSeq !== undefined
          && transcriptSeq > session.lastTranscriptPressureSeq
          && session.lastTranscriptPressure !== undefined
          && transcriptPressure < session.lastTranscriptPressure
        ) {
          // Authoritative disk transcript dropped on a newer step => real compaction occurred.
          session.contextPressure = {
            ...(session.contextPressure?.contextWindow !== undefined ? { contextWindow: session.contextPressure.contextWindow } : {}),
            pressureTokens: transcriptPressure,
          }
        }
        if (session.lastTranscriptPressureSeq === undefined || transcriptSeq > session.lastTranscriptPressureSeq) {
          session.lastTranscriptPressure = transcriptPressure
          session.lastTranscriptPressureSeq = transcriptSeq
        }
      }
    }
    const livePressure = session.contextPressure?.pressureTokens
    // Within the same compaction epoch, context occupancy is strictly non-decreasing:
    // combine live usage_update and disk transcript monotonically instead of toggling on session.running.
    const pressureTokens = livePressure !== undefined && transcriptPressure !== undefined
      ? Math.max(livePressure, transcriptPressure)
      : (livePressure ?? transcriptPressure)
    const contextWindow = session.contextPressure?.contextWindow
    if (pressureTokens === undefined && contextWindow === undefined) return undefined
    return {
      ...(pressureTokens !== undefined ? { pressureTokens } : {}),
      ...(contextWindow !== undefined ? { contextWindow } : {}),
    }
  }

  private applyRuntimeSessionMetadata(session: AcpSessionState, raw: JsonRecord): boolean {
    let changed = false
    if (this.backend === 'antigravity' && raw.found === true) {
      this.applyTerminalState(session, isRecord(raw.runtimeState) ? raw.runtimeState : { phase: 'idle' })
    }
    if (typeof raw.mode === 'string' && raw.mode.trim() && raw.mode.trim() !== session.acpMode) {
      session.acpMode = raw.mode.trim()
      session.collaborationMode = { mode: session.acpMode === 'plan' ? 'plan' : 'default' }
      changed = true
    }
    if (isRecord(raw.contextPressure)) {
      const cp = raw.contextPressure
      const used = typeof cp.pressureTokens === 'number' && Number.isFinite(cp.pressureTokens) ? Math.max(0, Math.round(cp.pressureTokens)) : undefined
      const size = typeof cp.contextWindow === 'number' && Number.isFinite(cp.contextWindow) && cp.contextWindow > 0 ? Math.round(cp.contextWindow) : undefined
      if (used !== undefined || size !== undefined) {
        const prev = session.contextPressure
        const nextUsed = used !== undefined
          ? (raw.contextCompacted === true || prev?.pressureTokens === undefined ? used : Math.max(prev.pressureTokens, used))
          : prev?.pressureTokens
        const nextSize = size ?? prev?.contextWindow
        const next = {
          ...(nextUsed !== undefined ? { pressureTokens: nextUsed } : {}),
          ...(nextSize !== undefined ? { contextWindow: nextSize } : {}),
        }
        if (prev?.pressureTokens !== next.pressureTokens || prev?.contextWindow !== next.contextWindow) {
          session.contextPressure = next
          changed = true
        }
      }
    }
    if (Array.isArray(raw.availableCommands)) {
      const cmds = raw.availableCommands.flatMap(c => {
        if (!isRecord(c) || typeof c.name !== 'string' || !c.name.trim()) return []
        const name = c.name.trim().slice(0, 256)
        const description = typeof c.description === 'string' && c.description.trim() ? c.description.trim().slice(0, 2048) : undefined
        return [{ name, ...(description ? { description } : {}) }]
      }).slice(0, 256)
      if (cmds.length > 0 && JSON.stringify(session.availableCommands) !== JSON.stringify(cmds)) {
        session.availableCommands = cmds
        changed = true
      }
    }
    // Restoring mode/usage/commands is an observation, not conversation activity.
    return changed
  }

  /**
   * Crash-consistency fault boundary for auxiliary projections (`goal`, metadata,
   * image cache, title extraction). Core transcript state MUST remain committed
   * and readable even if an auxiliary projection throws; faults are recorded so
   * they remain observable and clear automatically on the next healthy pass.
   */
  private runAuxiliaryProjection(session: AcpSessionState, stage: string, fn: () => void): void {
    try {
      fn()
      if (session.auxiliaryFaults && stage in session.auxiliaryFaults) {
        delete session.auxiliaryFaults[stage]
        if (Object.keys(session.auxiliaryFaults).length === 0) delete session.auxiliaryFaults
      }
    } catch (error) {
      const errorName = error instanceof Error ? error.name : 'Error'
      const message = error instanceof Error ? error.message.slice(0, 512) : String(error).slice(0, 512)
      session.auxiliaryFaults ??= {}
      session.auxiliaryFaults[stage] = { stage, errorName, message, at: Date.now() }
      console.warn('[ds-harness-remote] auxiliary projection isolated fault', JSON.stringify({
        backend: this.backend,
        sessionId: session.sessionId,
        stage,
        errorName,
        message,
      }))
    }
  }

  /**
   * Antigravity natively owns `/goal` via `goal_stop_hook.go` and persists every
   * `/goal <objective>` prompt and `<!-- GOAL_COMPLETE -->` / `<!-- GOAL_CANCELLED -->`
   * marker in `transcript.jsonl`. Reconcile local `session.goal` strictly as an
   * auxiliary cache against that native transcript truth.
   */
  private reconcileAntigravityNativeGoal(session: AcpSessionState, explicitEvents?: AcpSessionState['events']): void {
    if (this.backend !== 'antigravity') return
    const targetEvents = explicitEvents ?? session.events
    const clearedAtSeq = session.goalClearedAtSeq ?? -1
    const clearedAtTime = session.goalClearedAt ?? 0
    let nativeGoal = null as { objective: string; status: 'active' | 'complete'; startedAt: number; usageAfterSeq: number } | null
    let sawGoalEvent = false
    for (const entry of targetEvents) {
      const ev = entry.event
      if (ev.type === 'user/message') {
        const text = extractPromptText(array(record(ev.data).content))?.trim()
        const match = text ? /^\/goal(?:\s+([\s\S]+))$/u.exec(text) : null
        const objective = match?.[1]?.trim()
        if (objective) {
          sawGoalEvent = true
          // Never resurrect a `/goal` that predates an explicit clear tombstone.
          const beforeClearedSeq = clearedAtSeq >= 0 && ev.seq <= clearedAtSeq
          const beforeClearedTime = clearedAtTime > 0 && typeof ev.time === 'number' && ev.time > 0 && ev.time <= clearedAtTime
          if (beforeClearedSeq || beforeClearedTime) {
            nativeGoal = null
          } else {
            nativeGoal = { objective, status: 'active', startedAt: ev.time || Date.now(), usageAfterSeq: ev.seq }
          }
        }
      } else if (ev.type === 'assistant/message') {
        const text = extractSearchableEventText(ev)
        if (text.includes('GOAL_CANCELLED')) {
          sawGoalEvent = true
          nativeGoal = null
        } else if (text.includes('GOAL_COMPLETE')) {
          sawGoalEvent = true
          if (nativeGoal && nativeGoal.status === 'active') {
            nativeGoal = { ...nativeGoal, status: 'complete' }
          } else if (session.goal && session.goal.status === 'active' && ev.seq > (session.goal.usageAfterSeq ?? -1)) {
            nativeGoal = {
              objective: session.goal.objective,
              status: 'complete',
              startedAt: session.goal.startedAt,
              usageAfterSeq: session.goal.usageAfterSeq ?? ev.seq,
            }
          }
        }
      }
    }
    const isFullScan = explicitEvents !== undefined || (session.committedDiskCount ?? 0) === 0
    const now = Date.now()
    const hasPendingQueuedGoal = this.hasQueuedGoalPrompt(session)
    const hasFreshOptimistic = Boolean(session.goal?.optimisticUntil && session.goal.optimisticUntil > now)
    if (nativeGoal) {
      const prior = session.goal
      const sameObjective = prior?.objective === nativeGoal.objective
      const preservedStatuses = new Set(['paused', 'blocked', 'usageLimited', 'budgetLimited', 'complete'])
      const nextStatus = nativeGoal.status === 'complete'
        ? 'complete'
        : sameObjective && prior && preservedStatuses.has(prior.status)
          ? prior.status
          : 'active'
      if (!sameObjective || prior?.status !== nextStatus || prior?.usageAfterSeq !== nativeGoal.usageAfterSeq) {
        const nextRevision = sameObjective
          ? (prior?.revision ?? Math.max(session.goalRevisionCounter ?? 0, 1))
          : Math.max(session.goalRevisionCounter ?? 0, prior?.revision ?? 0) + 1
        session.goalRevisionCounter = Math.max(session.goalRevisionCounter ?? 0, nextRevision)
        session.goal = {
          threadId: session.acpSessionId,
          objective: nativeGoal.objective,
          status: nextStatus,
          tokenBudget: sameObjective ? (prior?.tokenBudget ?? null) : null,
          revision: nextRevision,
          tokensUsed: sameObjective ? (prior?.tokensUsed ?? 0) : 0,
          usageAfterSeq: nativeGoal.usageAfterSeq,
          timeUsedSeconds: sameObjective ? (prior?.timeUsedSeconds ?? 0) : 0,
          startedAt: nativeGoal.startedAt,
          roundsStarted: sameObjective ? (prior?.roundsStarted ?? 0) : 0,
          ...(sameObjective && prior?.maxGoalRounds !== undefined ? { maxGoalRounds: prior.maxGoalRounds } : {}),
        }
      }
    } else if ((isFullScan || sawGoalEvent) && session.goal && !hasPendingQueuedGoal && !hasFreshOptimistic) {
      session.goal = null
    }
  }

  private readonly missingNativeCooldownUntil = new Map<string, number>()

  private async resolveMissingNativeSession(nativeId: string, persist = true): Promise<AcpSessionState | undefined> {
    const id = formatBackendSessionId(this.backend, nativeId)
    if (!nativeId || this.deletedSessionIds.has(id)) return undefined
    if (this.sessions.has(id)) return this.sessions.get(id)
    if ((this.missingNativeCooldownUntil.get(id) ?? 0) > Date.now()) return undefined
    if (this.client.isDirectHostClient !== true || typeof this.client.call !== 'function') return undefined
    const res = record(await this.client.call('dsh/sessionResolve', { sessionId: id, backend: this.backend }).catch(() => ({})))
    if (this.closed || this.deletedSessionIds.has(id)) return undefined
    if (this.sessions.has(id)) return this.sessions.get(id)
    if (res.found === false) {
      this.missingNativeCooldownUntil.set(id, Date.now() + 30_000)
      if (this.missingNativeCooldownUntil.size > 4_096) {
        const oldest = this.missingNativeCooldownUntil.keys().next().value
        if (oldest !== undefined) this.missingNativeCooldownUntil.delete(oldest)
      }
      return undefined
    }
    if (res.found !== true || typeof res.cwd !== 'string' || res.cwd.length === 0) return undefined
    const session = this.registerSession(nativeId, res.cwd, typeof res.title === 'string' ? res.title : undefined,
      typeof res.createdAt === 'number' ? res.createdAt : Date.now(), typeof res.updatedAt === 'number' ? res.updatedAt : Date.now(), res.blank !== false)
    this.applyRuntimeSessionMetadata(session, res)
    this.attachSessionToWorkspace(res.cwd, id)
    if (persist) this.persistDurableState(id)
    return session
  }

  async sourceMetadata(nativeId: string) {
    this.syncDurableOverridesFromDisk()
    if (!nativeId) return undefined
    const id = formatBackendSessionId(this.backend, nativeId)
    if (this.deletedSessionIds.has(id)) return undefined
    if (!this.sessions.has(id)) await this.resolveMissingNativeSession(nativeId)
    if (!this.sessions.has(id) && !(this.sessions.size > 0 && (this.missingNativeCooldownUntil.get(id) ?? 0) > Date.now())) {
      await this.sourceCatalog()
    }
    const session = this.sessions.get(id)
    return session && this.describeSession(session)
  }

  async sourceApprove(
    nativeId: string,
    requestId: string,
    decision: 'accept' | 'acceptForSession' | 'decline' | 'cancel',
    signal = new AbortController().signal,
    response?: Record<string, unknown>,
  ): Promise<void> {
    signal.throwIfAborted()
    const pending = this.pendingApprovals.get(requestId)
    if (!pending?.params || pending.sessionId !== formatBackendSessionId(this.backend, nativeId)) throw new Error('This session has no such pending permission.')
    const value = decision === 'acceptForSession'
      ? 'allowed-always'
      : decision === 'accept'
        ? 'allowed-once'
        : decision === 'cancel'
          ? 'cancelled'
          : 'denied'
    await this.events.answerRemoteEvent({
      eventId: requestId,
      outcome: { kind: 'result', value, ...(response !== undefined ? { result: response } : {}) },
    }, signal)
  }

  async sourceSnapshot(
    nativeId: string,
    options?: {
      knownCount?: number
      anchorEvent?: object
      knownRevision?: number
      committedCount?: number
      committedAnchor?: object
      committedRevision?: number
    },
  ) {
    return (await this.readSourceSession(nativeId, options)).snapshot
  }

  private async readSourceSession(
    nativeId: string,
    options?: {
      knownCount?: number
      anchorEvent?: object
      knownRevision?: number
      committedCount?: number
      committedAnchor?: object
      committedRevision?: number
    },
  ) {
    if (!nativeId) throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
    const id = formatBackendSessionId(this.backend, nativeId)
    if (this.deletedSessionIds.has(id)) throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
    if (!this.sessions.has(id)) await this.resolveMissingNativeSession(nativeId, false)
    if (!this.sessions.has(id) && !(this.sessions.size > 0 && (this.missingNativeCooldownUntil.get(id) ?? 0) > Date.now())) {
      await this.discoverCatalog()
    }
    const session = this.sessions.get(id)
    if (!session) throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
    let offlineCause: 'engine_restarted' | 'task_canceled' | undefined
    let previousEvents = session.events
    let forceHistoryReset = false
    let shouldConsiderQueueDrain = false
    let diskAuthoritative = true
    let rawDiskHasUnclosedTail = false
    let fullSnapshotEntries: AcpSessionState['events'] | undefined
    let fullSnapshotRawDiskRows: unknown[] | undefined
    let fullSnapshotDiskSettledBound: number | undefined
    let fullSnapshotPriorLen: number | undefined
    let incrementalBaseOffset: number | undefined
    let incrementalAnchorSlice: AcpSessionState['events'] | undefined

    if (this.backend === 'antigravity' && !this.transcriptMutations.has(session) && this.client.loadSessionHistory) {
      const baseline = session.events
      const count = baseline.length
      const currentCommittedRev = session.committedRevision ?? 0
      const priorCommittedCount = session.committedDiskCount ?? 0
      const callerCommittedCount = options?.committedCount
      const callerMatchesCurrentAnchor = callerCommittedCount !== undefined
        && callerCommittedCount > 0
        && callerCommittedCount === priorCommittedCount
        && options?.committedAnchor !== undefined
        && options.committedAnchor === session.committedDiskAnchor
      const callerMatchesRecentCommittedAnchor = !callerMatchesCurrentAnchor
        && callerCommittedCount !== undefined
        && callerCommittedCount > 0
        && callerCommittedCount < priorCommittedCount
        && options?.committedAnchor !== undefined
        && session.recentCommittedOffset !== undefined
        && (callerCommittedCount - 1) >= session.recentCommittedOffset
        && session.recentCommittedEvents !== undefined
        && session.recentCommittedEvents[(callerCommittedCount - 1) - session.recentCommittedOffset]?.event === options.committedAnchor
      const canTryIncrementalDiskSlice = !session.forkedEvents?.length
        && !session.forkedEventsExternal
        && !session.forkedEventsTruncated
        && !(session.auxiliaryFaults && Object.keys(session.auxiliaryFaults).length > 0)
        && (callerMatchesCurrentAnchor || callerMatchesRecentCommittedAnchor)
        && (options?.committedRevision === undefined || options.committedRevision === currentCommittedRev)
        && typeof this.client.call === 'function'

      const operationBindings = this.durableStore.getOperationBindings(this.backend, session.acpSessionId)
      let sliceHandled = false

      if (canTryIncrementalDiskSlice && typeof this.client.call === 'function') {
        const priorRawSettled = this.rawDiskSettledOffsets.get(session) ?? priorCommittedCount
        const sliceParams: Record<string, unknown> = {
          sessionId: id,
          backend: this.backend,
          knownSettledCount: priorRawSettled,
          ...(Object.keys(operationBindings).length > 0 ? { operationBindings } : {}),
        }
        const histRes = record(
          await this.client.call('dsh/sessionHistory', sliceParams).catch(() => ({})),
        )
        const returnedBaseOffset = typeof histRes.baseOffset === 'number' ? histRes.baseOffset : (priorRawSettled === 0 ? 0 : -1)
        if (
          Array.isArray(histRes.events)
          && returnedBaseOffset === priorRawSettled
          && this.sessions.get(id) === session
          && !session.running
          && !this.transcriptMutations.has(session)
          && session.events === baseline
          && baseline.length === count
        ) {
          sliceHandled = true
          const tailDiskRows = histRes.events as AcpSessionState['events']
          const latestBindings = this.bindNativeUserAnchors(session, tailDiskRows)
          const reconciledTail = reconcileDiskTurnMetadata(session, tailDiskRows, latestBindings, priorCommittedCount)
          const sliceRawHasUnclosed = hasUnclosedTurnEvent(reconciledTail)
          rawDiskHasUnclosedTail = sliceRawHasUnclosed
          const projectedTail = this.projectDiskEntries(session, reconciledTail, offlineCause)
          // Cutover ONLY against `session.events` (which starts right at `priorCommittedCount`!)
          const tailCutover = this.cutoverTailOnly(session, baseline, projectedTail, priorCommittedCount)
          diskAuthoritative = tailCutover.diskAuthoritative
          const destructiveTailReplace = tailCutover.replaced && !tailCutover.committedOnlyTailReplaced
          if (destructiveTailReplace) {
            session.committedRevision = (session.committedRevision ?? 0) + 1
            this.clearRecentCommittedWindow(session)
          }
          const combinedTail = tailCutover.mergedTail
          delete session.liveWireTimeBySlot
          delete session.liveWireTimeByIndex
          delete session.liveWireUpdatedAt
          session.compactedInCurrentTurn = false
          session.hydrated = true
          session.staleHistory = false
          if (priorCommittedCount + combinedTail.length > 0) session.blank = false
          this.runAuxiliaryProjection(session, 'cacheImageAttachments', () => {
            for (let i = 0; i < combinedTail.length; i++) {
              const event = combinedTail[i]!.event
              const data = record(event.data)
              this.cacheImageAttachments(id, array(data.content ?? record(data.message).content))
            }
          })
          // Pre-project canonical turn evidence over `combinedTail` before trimming settled turns!
          const evidencePre = this.backgroundSettlementEvidence(session, offlineCause, combinedTail)
          const tempSess: AcpSessionState = { ...session, events: combinedTail }
          const canonTail = projectCanonicalTurnEvents(tempSess, evidencePre).events
          const sliceDiskSettledBound = this.computeSliceDiskSettledBound(session, reconciledTail, canonTail, tailDiskRows.length)
          const callerK = callerCommittedCount!
          const callerAnchor = options!.committedAnchor as NativeEvent
          this.advanceCommittedMetadataAndTrimTail(session, canonTail, priorCommittedCount, diskAuthoritative && !session.running, sliceDiskSettledBound)
          this.updateRawDiskSettledOffset(session, tailDiskRows, priorRawSettled)
          if (diskAuthoritative && !sliceRawHasUnclosed) {
            this.syncCommittedTurnCounterAndOutcomes(session)
          }
          if (this.backend === 'antigravity') {
            this.runAuxiliaryProjection(session, 'reconcileAntigravityNativeGoal', () => {
              this.reconcileAntigravityNativeGoal(session)
            })
          }
          if (callerMatchesCurrentAnchor) {
            incrementalBaseOffset = priorCommittedCount - 1
            incrementalAnchorSlice = [{ type: 'event', event: callerAnchor }, ...canonTail]
          } else if (
            !destructiveTailReplace
            && session.recentCommittedOffset !== undefined
            && session.recentCommittedEvents !== undefined
            && (callerK - 1) >= session.recentCommittedOffset
            && session.recentCommittedEvents[(callerK - 1) - session.recentCommittedOffset]?.event === callerAnchor
          ) {
            const relStart = (callerK - 1) - session.recentCommittedOffset
            incrementalBaseOffset = callerK - 1
            incrementalAnchorSlice = [...session.recentCommittedEvents.slice(relStart), ...session.events]
          } else {
            sliceHandled = false
          }
          if (sliceHandled) shouldConsiderQueueDrain = true
        }
      }

      if (!sliceHandled) {
        const rows = await this.fetchFullDiskHistoryRows(id, operationBindings)
        if (!Array.isArray(rows)) throw new Error('The backend returned invalid session history.')
        // The terminal can confirm Enter before its first user event is written.
        // With no resident or committed events, the native snapshot is the only history to publish.
        const needsInitialSnapshot = count === 0 && baseline.length === 0 && priorCommittedCount === 0
          && session.events.length === 0 && !session.committedDiskCount
        const unchangedIdle = !session.running && session.events === baseline && baseline.length === count
        if (this.sessions.get(id) === session && !this.transcriptMutations.has(session) && (needsInitialSnapshot || unchangedIdle)) {
          fullSnapshotRawDiskRows = rows
          const wasForkTruncated = session.forkedEventsTruncated === true
          const forkRehydrated = session.forkedFromNativeId || session.forkedEventsExternal
            ? await this.ensureForkedEventsRehydrated(session) : true
          const forkIncomplete = !forkRehydrated || session.forkedEventsTruncated === true
          const forkRecoveredFullPrefix = wasForkTruncated && !forkIncomplete
          const latestBindings = this.bindNativeUserAnchors(session, rows as AcpSessionState['events'])
          const restored = reconcileDiskTurnMetadata(session, rows as AcpSessionState['events'], latestBindings)
          const rawEntries = session.forkedEvents?.length
            ? this.mergeForkedWithNativeEvents(session.forkedEvents, restored)
            : restored
          const entries = this.projectDiskEntries(session, rawEntries, offlineCause)
          const fullRawHasUnclosed = hasUnclosedTurnEvent(rawEntries)
          rawDiskHasUnclosedTail = fullRawHasUnclosed
          if (!fullRawHasUnclosed) {
            fullSnapshotDiskSettledBound = session.failedTail ? Math.min(rows.length, entries.length) : entries.length
          } else {
            let openTurnIdx = 0
            for (let i = entries.length - 1; i >= 0; i--) {
              if (entries[i]!.event.type === 'turn/start') { openTurnIdx = i; break }
            }
            fullSnapshotDiskSettledBound = openTurnIdx
          }
          const priorK = session.committedDiskCount ?? 0
          const validPriorK = priorK > 0
            && priorK <= entries.length
            && (baseline.length === 0 || baseline[0]!.event.seq > (session.committedSeqMax ?? 0))
          const priorFull = validPriorK
            ? [...entries.slice(0, priorK), ...baseline]
            : baseline
          const effectivePriorCommitted = validPriorK ? priorK + (session.unsettledDiskCount ?? 0) : (session.unsettledDiskCount ?? 0)
          const cutover = forkRecoveredFullPrefix
            ? (() => {
                session.committedRevision = (session.committedRevision ?? 0) + 1
                return {
                  mergedEvents: entries,
                  changedOrAdded: [] as AcpSessionState['events'],
                  replaced: true,
                  committedOnlyTailReplaced: false,
                  diskAuthoritative: true,
                }
              })()
            : this.cutoverToNativeHistory(session, priorFull, entries, effectivePriorCommitted)
          diskAuthoritative = cutover.diskAuthoritative && !forkIncomplete
          if (cutover.replaced && !cutover.committedOnlyTailReplaced && !forkRecoveredFullPrefix) {
            session.committedRevision = (session.committedRevision ?? 0) + 1
          }
          if (!cutover.diskAuthoritative && !session.failedTail) fullSnapshotDiskSettledBound = validPriorK ? priorK : 0
          fullSnapshotEntries = cutover.mergedEvents
          fullSnapshotPriorLen = priorFull.length
          delete session.liveWireTimeBySlot
          delete session.liveWireTimeByIndex
          delete session.liveWireUpdatedAt
          previousEvents = baseline
          forceHistoryReset = forkRecoveredFullPrefix || cutover.replaced
          session.compactedInCurrentTurn = false
          session.hydrated = !forkIncomplete
          session.staleHistory = forkIncomplete
          if (fullSnapshotEntries.length > 0) session.blank = false
          this.runAuxiliaryProjection(session, 'cacheImageAttachments', () => {
            for (let i = 0; i < fullSnapshotEntries!.length; i++) {
              const event = fullSnapshotEntries![i]!.event
              const data = record(event.data)
              this.cacheImageAttachments(id, array(data.content ?? record(data.message).content))
            }
          })
          if (this.backend === 'antigravity') {
            const prevResident = session.events
            session.events = fullSnapshotEntries
            try {
              this.runAuxiliaryProjection(session, 'reconcileAntigravityNativeGoal', () => {
                this.reconcileAntigravityNativeGoal(session, fullSnapshotEntries)
              })
            } finally {
              session.events = prevResident
            }
          }
          shouldConsiderQueueDrain = true
        }
      }
    } else if (!session.running) {
      fullSnapshotEntries = await this.loadSessionEvents(session)
      previousEvents = session.events
    } else {
      // `session.running === true`: if caller did NOT provide a matching `knownCount` / `committedAnchor`
      // (i.e., cold `baseOffset === 0` read while a turn is running) and `(session.committedDiskCount ?? 0) > 0`,
      // load the disk prefix on demand ONLY when needed below!
      previousEvents = session.events
    }
    let resolvedBusy = false
    if (this.backend === 'antigravity' && typeof this.client.call === 'function') {
      const resolved = record(await this.client.call('dsh/sessionResolve', { sessionId: id, backend: this.backend }))
      this.applyRuntimeSessionMetadata(session, resolved)
      resolvedBusy = session.running
      await this.live.ensureFollow(session)
    }

    const evidence = this.backgroundSettlementEvidence(session, offlineCause, fullSnapshotEntries)
    if (fullSnapshotEntries !== undefined) {
      const tempSess: AcpSessionState = { ...session, events: fullSnapshotEntries }
      const projected = projectCanonicalTurnEvents(tempSess, evidence)
      fullSnapshotEntries = projected.events
      this.trimSettledPrefixFromSession(
        session,
        fullSnapshotEntries,
        diskAuthoritative && !session.running && !session.staleHistory,
        fullSnapshotDiskSettledBound,
      )
      if (fullSnapshotRawDiskRows !== undefined && !session.forkedEvents?.length) {
        this.updateRawDiskSettledOffset(session, fullSnapshotRawDiskRows, 0)
      }
      if (diskAuthoritative && !rawDiskHasUnclosedTail && !session.running) {
        this.syncCommittedTurnCounterAndOutcomes(session, fullSnapshotEntries)
      }
    } else if (incrementalAnchorSlice === undefined) {
      const preProjectionEvents = session.events
      const projected = projectCanonicalTurnEvents(session, evidence)
      session.events = projected.events
      if (previousEvents !== session.events) {
        session.historyRevision = (session.historyRevision ?? 0) + 1
      }
    }

    if (forceHistoryReset) {
      this.publishHistoryReplacement(session, fullSnapshotEntries)
    } else if (fullSnapshotEntries !== undefined && fullSnapshotPriorLen !== undefined && fullSnapshotEntries.length > fullSnapshotPriorLen) {
      this.broadcastChangedOrAdded(session, fullSnapshotEntries.slice(fullSnapshotPriorLen))
    }
    const view = evidence ? {
      ...session,
      backgroundWait: evidence.backgroundWait,
      interruptedBackground: evidence.interruptedBackground ?? session.interruptedBackground,
      running: evidence.backgroundWait ? session.running : session.running && !session.pendingEndTurnOnBackgroundDrain,
    } : session
    let readyToDrain = false
    if (shouldConsiderQueueDrain
      && !session.running
      && !session.autoDrainPaused
      && !session.backgroundWait?.tasks.length
      && session.pendingEndTurnOnBackgroundDrain !== true
      && !session.dbNotFullyIdle
      && !this.brokerManagedSessions.has(session.acpSessionId)
      && !resolvedBusy
      && !hasInFlightTranscriptTurn(session.events)) {
      const latestEnd = this.latestClosedTurnEnd(session.events, session)
      if (latestEnd && latestEnd.isNonCompleted) {
        session.autoDrainPaused = true
        this.publishWorkspaceBaseline()
      } else {
        readyToDrain = true
      }
    }
    const totalLogicalEvents = (session.committedDiskCount ?? 0) + session.events.length
    // A change notification after the disk read invalidates the cache for the
    // next read. The complete snapshot obtained by this read is still valid.
    const readCompleteSnapshot = fullSnapshotRawDiskRows !== undefined && diskAuthoritative
    if (session.staleHistory && totalLogicalEvents === 0 && !fullSnapshotEntries?.length && !readCompleteSnapshot) {
      throw Object.assign(new Error('Conversation history is temporarily unavailable. Showing loaded messages.'), { code: 'HISTORY_UNAVAILABLE' })
    }

    const currentRevision = session.historyRevision ?? 0
    const currentCommittedRevision = session.committedRevision ?? 0
    const K = session.committedDiskCount ?? 0
    const currentCommittedCount = K

    let baseOffset = 0
    let slice: AcpSessionState['events']

    if (incrementalAnchorSlice !== undefined && incrementalBaseOffset !== undefined) {
      baseOffset = incrementalBaseOffset
      slice = incrementalAnchorSlice
    } else {
      // Check O(|liveTail|) tail slice against resident `session.events` (starting at logical offset `K`) or `committedDiskAnchor`!
      const knownIdx = options?.knownCount !== undefined && options.knownCount > 0 ? options.knownCount - 1 : -1
      const canSliceResidentTail = knownIdx >= 0
        && options?.anchorEvent !== undefined
        && (options.knownRevision === undefined || options.knownRevision === currentRevision)
        && (
          (knownIdx >= K && knownIdx < K + session.events.length && session.events[knownIdx - K]?.event === options.anchorEvent)
          || (knownIdx === K - 1 && K > 0 && session.committedDiskAnchor === options.anchorEvent)
        )
      const committedIdx = options?.committedCount !== undefined && options.committedCount > 0 ? options.committedCount - 1 : -1
      const matchesRecentCommittedWindow = committedIdx >= 0
        && committedIdx < K - 1
        && session.recentCommittedOffset !== undefined
        && session.recentCommittedEvents !== undefined
        && committedIdx >= session.recentCommittedOffset
        && session.recentCommittedEvents[committedIdx - session.recentCommittedOffset]?.event === options?.committedAnchor
      const canSliceResidentCommitted = !canSliceResidentTail
        && committedIdx >= 0
        && options?.committedAnchor !== undefined
        && options.committedRevision !== undefined
        && options.committedRevision === currentCommittedRevision
        && (
          (committedIdx === K - 1 && K > 0 && session.committedDiskAnchor === options.committedAnchor)
          || matchesRecentCommittedWindow
          || (fullSnapshotEntries !== undefined && committedIdx < fullSnapshotEntries.length && fullSnapshotEntries[committedIdx]?.event === options.committedAnchor)
        )

      if (canSliceResidentTail) {
        baseOffset = knownIdx
        slice = knownIdx === K - 1
          ? [{ type: 'event', event: session.committedDiskAnchor! }, ...session.events]
          : session.events.slice(knownIdx - K)
      } else if (canSliceResidentCommitted) {
        baseOffset = committedIdx
        slice = committedIdx === K - 1
          ? [{ type: 'event', event: session.committedDiskAnchor! }, ...session.events]
          : matchesRecentCommittedWindow
            ? [...session.recentCommittedEvents!.slice(committedIdx - session.recentCommittedOffset!), ...session.events]
            : fullSnapshotEntries!.slice(committedIdx)
      } else {
        baseOffset = 0
        if (fullSnapshotEntries !== undefined) {
          slice = fullSnapshotEntries
        } else if (K > 0) {
          slice = await this.loadSessionEvents(session)
        } else {
          slice = session.events
        }
      }
    }

    const entries = this.backend === 'antigravity'
      ? slice.slice() : structuredClone(slice)
    const latestTime = session.events.at(-1)?.event.time ?? session.committedLastEventTime
    if (!session.running && latestTime !== undefined && Number.isFinite(latestTime) && latestTime > epochMilliseconds(session.updatedAt)) {
      session.updatedAt = epochMilliseconds(latestTime)
    }
    const hasUncommittedResidentTail = this.backend === 'antigravity'
      && !session.running
      && session.events.length > 0
    return {
      readyToDrain,
      snapshot: {
        ...this.describeSession(view),
        historyRevision: currentRevision,
        committedRevision: currentCommittedRevision,
        committedCount: currentCommittedCount,
        diskAuthoritative: diskAuthoritative && !rawDiskHasUnclosedTail && !hasUncommittedResidentTail,
        ...(baseOffset > 0 ? { baseOffset } : {}),
        entries,
      },
    }
  }

  async sourceCreate(cwd: string, signal: AbortSignal, antigravityAccount?: string) {
    const result = record(await this.createSession({ cwd }, signal, antigravityAccount))
    if (result.ok !== true) throw Object.assign(new Error(String(record(result.error).message ?? 'Native session creation failed.')), { code: record(result.error).code })
    const id = string(record(result.value).sessionId)
    const session = id && this.sessions.get(id)
    if (!session) throw new Error('Native session creation did not return an identity.')
    return { ...this.describeSession(session), entries: [...session.events] }
  }

  /** Explicit native identity: never route controls via preferredSessionId(). */
  async sourceCall(nativeId: string, endpoint: string, args: JsonRecord, signal: AbortSignal) {
    if (this.backend === 'antigravity' && /^(?:thread|hhpi)\/queue\//.test(endpoint)) {
      throw Object.assign(new Error('This conversation uses the client queue.'), { code: 'METHOD_NOT_SUPPORTED' })
    }
    const fallbackRaw = !nativeId ? (string(args.threadId) ?? string(args.sessionId) ?? '') : ''
    const resolvedNativeId = nativeId || (fallbackRaw ? nativeAcpId(fallbackRaw, this.backend, true) : '')
    const id = resolvedNativeId ? formatBackendSessionId(this.backend, resolvedNativeId) : ''
    const globalEndpoints = new Set([
      'thread/list',
      'thread/loaded/list',
      'thread/start',
      'thread/search',
      'model/list',
      'modelProvider/capabilities/read',
      'permissionProfile/list',
      'collaborationMode/list',
      'config/read',
      'config/value/write',
      'account/usage/read',
      'account/list',
      'account/select',
      'skills/list',
      'plugin/installed',
      'hooks/list',
      'memory/status',
      'mcpServerStatus/list',
    ])
    const catalogOnlyEndpoints = new Set([
      'session/attachment',
      'session/models',
      'session/selectModel',
      'session/prompt',
      'session/cancel',
      'thread/queue/add',
      'thread/queue/list',
      'hhpi/queue/list',
      'thread/queue/update',
      'thread/queue/delete',
      'thread/queue/reorder',
      'thread/queue/start',
      'hhpi/queue/steer',
      'hhpi/queue/pause',
      'hhpi/queue/resume',
      'hhpi/queue/resolveUnverified',
      'thread/goal/get',
      'thread/goal/set',
      'thread/goal/clear',
      'thread/read',
      'thread/resume',
      'thread/fork',
      'session/fork',
      'thread/name/set',
      'thread/archive',
      'thread/unarchive',
      'thread/delete',
      'thread/unsubscribe',
      'thread/metadata/update',
      'turn/start',
      'turn/steer',
      'turn/interrupt',
      'turn/settings/update',
      'thread/settings/update',
      'review/start',
      'thread/compact/start',
      'rollout/compress',
      'thread/revert',
      'thread/inject_items',
      'thread/shellCommand',
      'thread/turns/list',
      'thread/items/list',
      'thread/items/read',
      'thread/timeline/list',
      'thread/searchOccurrences',
      'thread/memory/read',
      'thread/memoryMode/set',
      'thread/backgroundTerminals/list',
      'thread/backgroundTerminals/terminate',
      'thread/backgroundTerminals/clean',
      'thread/backgroundTerminals/dismiss',
    ])
    const continuingHistory = (endpoint === 'session/page' || endpoint === 'session/events')
      && Number.isSafeInteger(args.beforeSeq) && this.sessions.get(id)?.hydrated
    if (globalEndpoints.has(endpoint)) {
      if (this.sessions.size === 0) await this.sourceCatalog()
    } else if (catalogOnlyEndpoints.has(endpoint) || continuingHistory) {
      if (!id) {
        if (endpoint === 'thread/backgroundTerminals/list') return { data: [], nextCursor: null }
        throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
      }
      if (this.deletedSessionIds.has(id)) {
        throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
      }
      if (!this.sessions.has(id)) await this.resolveMissingNativeSession(resolvedNativeId)
      if (!this.sessions.has(id) && !(this.sessions.size > 0 && (this.missingNativeCooldownUntil.get(id) ?? 0) > Date.now())) {
        await this.sourceCatalog()
      }
      if (!this.sessions.has(id)) {
        throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
      }
    } else {
      if (!resolvedNativeId) {
        throw Object.assign(new Error('This conversation could not be found on the machine.'), { code: 'SESSION_NOT_FOUND' })
      }
      await this.sourceSnapshot(resolvedNativeId)
    }
    const result = await this.dispatch(endpoint, { args: { ...args, ...(id ? { sessionId: id } : {}) } }, signal)
    if (!result.ok) throw Object.assign(new Error(result.error.message), { code: result.error.code })
    return result.value
  }

  private backendLabel(): string {
    return acpBackendLabel(this.backend)
  }

  async selectWorkspace(workspaceId: string): Promise<AcpVirtualWorkspaceView> {
    const workspace = this.workspaceById.get(workspaceId) ?? recreateWorkspaceFromId(workspaceId, this.backend)
    if (workspace === undefined) throw new Error(`The selected ${this.backendLabel()} workspace is no longer available.`)
    this.workspaceById.set(workspace.workspaceId, workspace)
    this.selectedWorkspaceId = workspace.workspaceId
    await this.discoverAndAttachSessions(workspace)
    if (workspace.sessionIds.length === 0) {
      await this.ensureInitialSession(workspace)
    }
    this.publishWorkspaceBaseline()
    return this.workspaceById.get(workspace.workspaceId) ?? workspace
  }

  async selectOrCreateWorkspace(path: string): Promise<AcpVirtualWorkspaceView> {
    const trimmed = path.trim()
    if (trimmed.length === 0) throw new Error(`A ${this.backendLabel()} working directory is required.`)
    const existing = [...this.workspaceById.values()].find(item => item.path === trimmed)
    const workspace = existing ?? createAcpWorkspaceView(trimmed, this.backend)
    this.workspaceById.set(workspace.workspaceId, workspace)
    this.selectedWorkspaceId = workspace.workspaceId
    await this.discoverAndAttachSessions(workspace)
    if (workspace.sessionIds.length === 0) {
      await this.ensureInitialSession(workspace)
    }
    this.publishWorkspaceBaseline()
    return this.workspaceById.get(workspace.workspaceId) ?? workspace
  }

  async preferredSessionId(
    preferredSessionId = this.openedWorkspaceSessions.get(this.selectedWorkspaceId ?? ''),
  ): Promise<string | undefined> {
    const selected = this.selectedWorkspaceId === undefined
      ? undefined
      : this.workspaceById.get(this.selectedWorkspaceId)
    const sessionIds = selected?.sessionIds ?? []
    if (preferredSessionId !== undefined && sessionIds.includes(preferredSessionId) && !this.archivedSessionIds.has(preferredSessionId)) {
      return preferredSessionId
    }
    let bestSessionId: string | undefined
    let bestUpdatedAt = -1
    for (const sessionId of sessionIds) {
      const session = this.sessions.get(sessionId)
      if (session !== undefined && !session.running && !session.blank && session.updatedAt > bestUpdatedAt) {
        bestUpdatedAt = session.updatedAt
        bestSessionId = sessionId
      }
    }
    if (bestSessionId !== undefined) return bestSessionId
    for (const sessionId of sessionIds) {
      const session = this.sessions.get(sessionId)
      if (session !== undefined && !session.running) return sessionId
    }
    return sessionIds[0] ?? sessionIds.at(-1)
  }

  async invoke(request: TypertGatewayRequest): Promise<unknown> {
    const result = await this.dispatch(
      `${request.namespace}/${request.method}`,
      { args: request.args },
      request.signal ?? new AbortController().signal,
    )
    if (result.ok) return result.value
    throw Object.assign(new Error(result.error.message), {
      isDSHRemoteError: true as const,
      code: result.error.code,
      details: result.error.details,
    })
  }

  async dispatch(endpoint: string, payload: unknown, signal: AbortSignal): Promise<TypertRpcResult> {
    if (this.backend === 'antigravity' && /^(?:(?:thread|hhpi)\/queue\/|session\/(?:updateQueue|queue))/.test(endpoint)) {
      return { ok: false, error: { code: 'METHOD_NOT_SUPPORTED', message: 'This conversation uses the client queue.', details: {} } }
    }
    try {
      const args = carrierArgs(payload)
      if (ACP_TOOL_CALL_ENDPOINTS.some(item => item === endpoint)) {
        if (!this.client.workspaceToolCall) return business(failure('method-not-found', 'The Host does not support ACP workspace tools.'))
        const sessionId = requiredString(args.workspaceFileScopeId ?? args.agentId ?? args.sessionId, 'sessionId')
        return business(await this.client.workspaceToolCall(nativeAcpId(sessionId, this.backend), this.backend, endpoint as typeof ACP_TOOL_CALL_ENDPOINTS[number], args, signal))
      }
      switch (endpoint) {
        case '$events/result': return business(await this.events.answerRemoteEvent(args, signal))
        case 'workspace/list': return business(success({
          items: this.visibleWorkspaces().map(nativeWorkspace),
          archivedSessionIds: [...this.archivedSessionIds],
          pinnedSessionIds: [],
        }))
        case 'workspace/create': return business(await this.createWorkspace(requestArg(args)))
        case 'workspace/rename': return business(await this.renameWorkspace(requestArg(args)))
        case 'workspace/delete': return business(failure('workspace-read-only', `${this.backendLabel()} virtual Workspaces cannot be deleted from Desktop yet.`))
        case 'workspace/insertBefore': return business({
          workspaceIds: this.visibleWorkspaces().map(item => item.workspaceId),
        })
        case 'workspace/insertSessionBefore': return business(await this.workspaceForSession(requestArg(args)))
        case 'workspace/archiveSession': return business(await this.archiveSession(requestArg(args)))
        case 'session/list': return business(success({ items: await this.handleSessionList() }))
        case 'session/projections': return business(await this.sessionProjections(requestArg(args)))
        case 'session/search': {
          const req = requestArg(args)
          const rawQuery = (string(req.searchTerm) ?? string(req.query) ?? '').trim()
          if (!rawQuery) return business(success({ items: [], data: [], nextCursor: null, hasMore: false }))
          const res = record(await dispatchAcpPrimitive(this.primitivesContext(), 'thread/search', req, signal))
          if (res.ok === false) return business(res)
          const val = record(res.value)
          const rows = array(val.data)
          const items = rows.map(row => {
            const r = record(row)
            const tid = string(r.threadId) ?? string(record(r.thread).id)
            const sid = string(r.sessionId) ?? string(record(r.thread).sessionId) ?? (tid ? formatBackendSessionId(this.backend, tid) : undefined)
            return { ...r, ...(sid ? { sessionId: sid } : {}) }
          })
          const nextCursor = typeof val.nextCursor === 'string' ? val.nextCursor : null
          return business(success({ items, data: rows, nextCursor, hasMore: nextCursor !== null }))
        }
        case 'session/create': return business(await this.createSession(requestArg(args), signal))
        case 'session/history': return business(await this.sessionHistory(requestArg(args)))
        case 'session/events':
        case 'session/page': return business(await this.sessionPage(requestArg(args)))
        case 'session/prompt': return business(await this.prompt(requestArg(args), signal))
        case 'session/cancel': return business(await this.cancel(requestArg(args), signal))
        case 'thread/queue/list':
        case 'hhpi/queue/list': return business(await this.listQueue(requestArg(args), signal))
        case 'thread/queue/update': return business(await this.updateQueueItem(requestArg(args), signal))
        case 'thread/queue/delete': return business(await this.deleteQueueItem(requestArg(args), signal))
        case 'thread/queue/start': return business(await this.startQueueItem(requestArg(args), signal))
        case 'hhpi/queue/steer': return business(await this.steerQueueItem(requestArg(args), signal))
        case 'hhpi/queue/pause': return business(await this.pauseQueue(requestArg(args), signal))
        case 'hhpi/queue/resume': return business(await this.resumeQueue(requestArg(args), signal))
        case 'hhpi/queue/resolveUnverified': return business(await this.resolveUnverifiedQueueItem(requestArg(args), signal))
        case 'session/rename': return business(await this.renameSession(requestArg(args)))
        case 'session/updateQueue': return business(failure('queue-item-not-found', `${this.backendLabel()} does not expose a DSH inbox queue.`))
        case 'session/attachment': return business(await this.attachment(requestArg(args)))
        case 'session/modelCatalog': {
          const sessionId = await this.preferredSessionId()
          const catalog = modelCatalog(this.backend)
          if (!sessionId) return business(success(catalog))
          const models = await this.hostSessionModels(sessionId)
          return business(success({ default: models.current, routableProviders: models.routable ? [models.current.provider] : [], groups: models.groups, failures: models.failures }))
        }
        case 'session/models': {
          const sessionId = this.resolveSessionId(extractSessionId(requestArg(args)))
          try {
            return business(success(await this.hostSessionModels(sessionId)))
          } catch {
            return business(failure('model-unavailable', 'The Host model catalog is unavailable.'))
          }
        }
        case 'session/selectModel': return business(await this.selectModel(requestArg(args)))
        case 'session/selectPermission': {
          const rawId = extractSessionId(requestArg(args))
          const sessionId = this.resolveSessionId(rawId)
          const preset = requiredString(requestArg(args).preset, 'preset')
          if (!isAcpPermissionPreset(preset)) return business(failure('invalid-preset', `unknown preset "${preset}"`))
          await this.setPermissionSelection(sessionId, preset, signal)
          return business(success({ preset }))
        }
        case 'session/initializeDefaultModel': return business(success(undefined))
        case 'session/canOpenWorkspacePath': return business(this.selectedWorkspaceId !== undefined)
        case 'session/openWorkspacePath': return business(failure('bad-request', `Opening Host paths is unavailable in ${this.backendLabel()} mode.`))
        case 'host/describe': return business(success(this.describeHost()))
        case 'host/listDirectory':
        case 'directoryPicker/list': return business(await this.listDirectory(requestArg(args), signal))
        case 'job/kill': return this.hostCarrier === undefined ? business(success({ outcome: 'already-finished' })) : await this.hostCarrier.dispatch(endpoint, payload, signal)
        case 'commands/list': return business(this.commandList(requestArg(args)))
        case 'commands/execute': return business(await this.executeCommand(requestArg(args)))
        default: {
          const primitiveResult = await this.dispatchPrimitive(endpoint, requestArg(args), signal)
          if (primitiveResult !== undefined) return business(primitiveResult)
          return this.hostCarrier === undefined
            ? fail('method-not-found', `${this.backendLabel()} virtual Harness does not implement ${endpoint}.`)
            : await this.hostCarrier.dispatch(endpoint, payload, signal)
        }
      }
    } catch (error) {
      return failFrom(error)
    }
  }

  private async dispatchPrimitive(endpoint: string, request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    if (endpoint === 'thread/list' || endpoint === 'thread/read' || endpoint === 'thread/loaded/list') {
      this.syncDurableOverridesFromDisk()
    }
    const mutation = TRANSCRIPT_MUTATIONS.has(endpoint)
    const fork = endpoint === 'thread/fork' || endpoint === 'session/fork'
    const queueAdd = endpoint === 'thread/queue/add'
    const session = mutation || fork || queueAdd ? this.resolveQueueSession(request) : undefined
    if (!session) return dispatchAcpPrimitive(this.primitivesContext(), endpoint, request, signal)
    if (!queueAdd && this.transcriptMutations.has(session)) return failure('acp-session-busy', 'Another history operation is in progress.')
    if (!mutation) {
      const res = await dispatchAcpPrimitive(this.primitivesContext(), endpoint, request, signal)
      if (queueAdd && !session.running && !this.transcriptMutations.has(session) && hasInFlightTranscriptTurn(session.events)) {
        this.ensureExternalDrainWatcher(session)
      }
      return res
    }
    this.transcriptMutations.add(session)
    try {
      return await dispatchAcpPrimitive(this.primitivesContext(), endpoint, request, signal)
    } finally {
      this.transcriptMutations.delete(session)
      if (this.sessions.get(session.sessionId) === session && !this.closed
        && !session.running && !session.autoDrainPaused && this.hasEmbeddedQueuedItems(session)) {
        void this.live.ensureFollow(session).then(follow => {
          if (!this.closed && !session.running && !session.autoDrainPaused) this.drainQueuedPrompt(session, follow)
        }).catch(() => undefined)
      }
    }
  }

  async open(endpoint: string, payload: unknown, signal: AbortSignal): Promise<AsyncIterable<unknown>> {
    const args = carrierArgs(payload)
    if (ACP_TOOL_STREAM_ENDPOINTS.some(item => item === endpoint)) {
      const sessionId = requiredString(args.workspaceFileScopeId ?? args.agentId ?? args.sessionId, 'sessionId')
      const queue = new AsyncValueQueue(signal)
      const stream = await this.client.openStream(nativeAcpId(sessionId, this.backend), frame => {
        if (frame.frame.method === 'dsh/workspaceTool') queue.push(record(frame.frame.params).value)
      }, () => queue.close(), signal, { backend: this.backend, endpoint: endpoint as typeof ACP_TOOL_STREAM_ENDPOINTS[number], args })
      return queue.iterate(() => { void stream.close().catch(() => undefined) })
    }
    if (endpoint === 'workspace/follow') return this.events.workspaceFollow(signal)
    if (endpoint === 'session/control') return this.events.sessionControl(signal)
    if (endpoint === 'session/follow') return this.live.sessionFollow(requestArg(args), signal)
    if (endpoint === '$events') return this.events.remoteEvents(signal)
    if (endpoint === 'job/list' || endpoint === 'job/follow') return this.events.emptyJobStream(endpoint, signal)
    if (this.hostCarrier !== undefined) return this.hostCarrier.open(endpoint, payload, signal)
    throw Object.assign(new Error(`${this.backendLabel()} virtual Harness does not implement stream ${endpoint}.`), {
      isDSHRemoteError: true as const,
      code: 'method-not-found',
      details: {},
    })
  }

  async close(): Promise<void> {
    if (this.closed) return
    if (this.pendingLegacyQueueMigrations.length > 0) {
      await this.flushPendingLegacyQueueMigrations().catch(() => undefined)
    }
    this.closed = true
    // INV-DURABILITY & Spec 1.3: flush durable state before shutdown; persistent SessionExecutor SQLite queue remains intact!
    this.persistDurableState()
    this.titles.close()
    for (const stream of this.workspaceStreams) stream.close()
    for (const stream of this.controlStreams) stream.close()
    for (const stream of this.eventStreams.values()) stream.close()
    this.workspaceStreams.clear()
    this.controlStreams.clear()
    this.eventStreams.clear()
    const follows = [...this.follows]
    this.follows.clear()
    for (const follow of follows) {
      for (const subscriber of follow.subscribers) subscriber.close()
      await follow.close?.().catch(() => undefined)
    }
    for (const timer of this.externalDrainTimers.values()) clearInterval(timer)
    this.externalDrainTimers.clear()
    for (const timer of this.pendingRunRecoveryTimers.values()) clearTimeout(timer)
    this.pendingRunRecoveryTimers.clear()
    this.pendingRunRecoveryInFlight.clear()
    this.pendingApprovals.clear()
    this.imageAttachments.clear()
    this.knownImageAttachmentRefs.clear()
    this.embeddedActiveReservations.clear()
    try { this.embeddedExecutor?.close() } catch { /* ignore */ }
    this.embeddedExecutor = undefined
    this.durableStore.close()
  }

  private visibleWorkspaces(): AcpVirtualWorkspaceView[] {
    for (const workspace of this.workspaceById.values()) this.sortWorkspaceSessions(workspace)
    if (this.selectedWorkspaceId === undefined) return [...this.workspaceById.values()]
    const selected = this.workspaceById.get(this.selectedWorkspaceId)
    if (selected === undefined) return [...this.workspaceById.values()]
    return [
      selected,
      ...[...this.workspaceById.values()].filter(item => item.workspaceId !== selected.workspaceId),
    ]
  }

  private async createWorkspace(request: JsonRecord): Promise<unknown> {
    const path = string(request.path)?.trim()
    if (path === undefined || path.length === 0) return failure('bad-request', 'A working directory is required.')
    const workspace = await this.selectOrCreateWorkspace(path)
    this.publishWorkspaceBaseline()
    return success({ workspace: nativeWorkspace(workspace), created: true })
  }

  private async renameWorkspace(request: JsonRecord): Promise<unknown> {
    const workspaceId = requiredString(request.workspaceId, 'workspaceId')
    const title = string(request.title)?.trim()
    const workspace = this.workspaceById.get(workspaceId)
    if (workspace === undefined) return failure('workspace-not-found', 'The ACP virtual Workspace was not found.')
    if (title === undefined || title.length === 0) return failure('bad-request', 'A Workspace name is required.')
    const next = { ...workspace, title, updatedAt: new Date().toISOString() }
    this.workspaceById.set(workspaceId, next)
    this.publishWorkspaceBaseline()
    return success({ workspace: nativeWorkspace(next) })
  }

  private async workspaceForSession(request: JsonRecord): Promise<unknown> {
    const sessionId = string(request.sessionId)
    const workspace = [...this.workspaceById.values()].find(item => sessionId !== undefined && item.sessionIds.includes(sessionId))
    return workspace === undefined
      ? failure('workspace-not-found', 'The ACP virtual Workspace was not found.')
      : success({ workspace: nativeWorkspace(workspace) })
  }

  private async archiveSession(request: JsonRecord): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    const resolvedId = session?.sessionId ?? formatBackendSessionId(this.backend, nativeAcpId(sessionId, this.backend, true))
    if (this.backend === 'antigravity') {
      if (session && this.isSessionBusyForSurgery(session)) {
        return failure('acp-session-busy', 'Cannot archive a session while a turn is running or waiting.')
      }
      this.applyArchived(resolvedId)
      this.persistDurableState()
      return success({ archivedSessionIds: [...this.archivedSessionIds], persistedNatively: false })
    }
    return failure('archive-unavailable', `Native session archiving is unavailable for ${this.backendLabel()}.`)
  }

  private applyArchived(sessionId: string): void {
    this.archivedSessionIds.add(sessionId)
    for (const [workspaceId, workspace] of this.workspaceById) {
      if (!workspace.sessionIds.includes(sessionId)) continue
      const sessionIds = workspace.sessionIds.filter(id => id !== sessionId)
      this.workspaceById.set(workspaceId, {
        ...workspace,
        sessionIds,
        sessionCount: sessionIds.length,
        updatedAt: new Date().toISOString(),
      })
    }
    this.events.emitRemoteEvent('api-session/removed', [sessionId])
    this.publishWorkspaceBaseline()
  }

  private async deleteSession(session: AcpSessionState): Promise<void> {
    const { sessionId } = session
    this.deletedSessionIds.add(sessionId)
    this.sessions.delete(sessionId)
    this.persistedSessions.delete(sessionId)
    this.applyArchived(sessionId)
    this.persistDurableState()
  }

  private async createSession(request: JsonRecord, signal: AbortSignal, antigravityAccount?: string): Promise<unknown> {
    const workspaceId = string(request.workspaceId) ?? this.selectedWorkspaceId
    const workspace = workspaceId === undefined ? undefined : this.workspaceById.get(workspaceId)
    const cwd = string(request.cwd) ?? workspace?.path
    if (cwd === undefined) return failure('workspace-not-found', 'The ACP virtual Workspace was not found.')
    const requestedSessionId = string(request.sessionId)
    const reusable = requestedSessionId === undefined ? undefined : this.sessions.get(requestedSessionId)
    if (reusable !== undefined && reusable.cwd === cwd && reusable.blank && !reusable.running) {
      return success({ sessionId: reusable.sessionId })
    }
    const create = () => this.client.createSession(cwd, 'agent', this.backend, signal)
    const accounts = this.backend === 'antigravity' && antigravityAccount !== undefined ? sharedAgyAccounts() : undefined
    if (antigravityAccount !== undefined && (!accounts?.supported() || !accounts.accounts().includes(antigravityAccount))) {
      return failure('invalid-params', 'The selected Antigravity account is unavailable.')
    }
    // The bootstrap CLI reads the credential store when it starts. Serialize
    // it with quota reads and launches, then bind the native ID before publish.
    const created = accounts ? await accounts.withAccount(antigravityAccount, async effective => {
      if (effective !== antigravityAccount || accounts.capture() !== antigravityAccount) {
        throw Object.assign(new Error('The selected Antigravity account is unavailable.'), { code: 'INVALID_PARAMS' })
      }
      return create()
    }, signal) : await create()
    if (this.backend === 'antigravity' && this.sessions.has(formatBackendSessionId(this.backend, created.sessionId))) {
      return failure('session-already-exists', 'The backend returned an existing conversation for a new Session.')
    }
    if (antigravityAccount !== undefined) accounts!.select(antigravityAccount, created.sessionId)
    const session = this.registerSession(created.sessionId, cwd, workspace?.title)
    this.attachSessionToWorkspace(cwd, session.sessionId)
    this.persistDurableState()
    this.publishWorkspaceBaseline()
    const seq = this.nextProjectionSeq()
    this.events.emitRemoteEvent('api-session/added', [this.sessionSummary(session, seq)])
    this.events.publishProjection(session.sessionId, 'title', session.title ?? this.backendLabel(), seq)
    this.events.publishProjection(session.sessionId, 'modelSelection', this.modelSelectionProjection(session.sessionId), seq)
    return success({ sessionId: session.sessionId })
  }

  private ensureSessionRegistered(sessionId: string): AcpSessionState | undefined {
    let session = this.sessions.get(sessionId)
    if (session !== undefined) return session
    const parsed = parseAcpSessionId(sessionId)
    const owner = parsed.backend === 'antigravity-desktop' ? 'antigravity' : parsed.backend
    if (owner && owner !== this.backend) return undefined
    const key = formatBackendSessionId(this.backend, parsed.nativeId)
    if (this.deletedSessionIds.has(key)) return undefined
    if (this.backend === 'antigravity') {
      session = this.sessions.get(key)
      if (session) return session
      if (owner && parsed.nativeId) {
        const workspace = this.selectedWorkspaceId !== undefined ? this.workspaceById.get(this.selectedWorkspaceId) : undefined
        session = this.registerSession(parsed.nativeId, workspace?.path ?? '/', this.backendLabel(), Date.now(), Date.now(), false)
        if (workspace && !workspace.sessionIds.includes(key)) {
          workspace.sessionIds.unshift(key)
          workspace.sessionCount = workspace.sessionIds.length
          this.publishWorkspaceBaseline()
        }
        return session
      }
    }
    return undefined
  }

  private async prompt(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    if (session === undefined) return failure('session-not-found', 'The Session was not found.')
    const previous = this.promptAdmissions.get(session)
    let release!: () => void
    const admission = new Promise<void>(resolve => { release = resolve })
    this.promptAdmissions.set(session, admission)
    try {
      if (previous) await previous
      signal.throwIfAborted()
      if (this.closed || this.sessions.get(session.sessionId) !== session) return failure('session-closed', 'The virtual session was closed.')
      return await this.admitPrompt(session, request, signal)
    } finally {
      release()
      if (this.promptAdmissions.get(session) === admission) this.promptAdmissions.delete(session)
    }
  }

  private async admitPrompt(session: AcpSessionState, request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const { sessionId } = session
    if (this.backend === 'antigravity') return this.admitTerminalPrompt(session, request, signal)
    await this.hydrateSession(session)
    const text = extractPromptText(array(request.content))
    if (array(request.content).some(part => record(part).type !== 'text')) return failure('attachment-error', 'Unsupported ACP content.')
    if (!text) return failure('invalid-message', 'A prompt is required.')
    const images: AcpImage[] = []
    const imageBlocks: JsonRecord[] = []
    const requestId = typeof request.requestId === 'string' && request.requestId.length > 0
      ? request.requestId
      : undefined
    const expectedTurnId = string(request.expectedTurnId)?.trim() || undefined
    if (request.steer === true && expectedTurnId !== undefined) {
      const initialBrokerRunning = this.isBrokerOwnedActive(session)
      const mayHydrateBrokerTurn = false
      if (!mayHydrateBrokerTurn) {
        if (!session.running && !initialBrokerRunning && !this.isSessionWaiting(session)) {
          return failure('turn-not-active', 'No active turn is running to steer.')
        }
        const activeTurnId = this.resolveActiveTurnId(session)
        if (!activeTurnId || (expectedTurnId !== activeTurnId && expectedTurnId !== session.acpSessionId)) {
          return failure('turn-mismatch', `Expected active turn ${expectedTurnId}, but current turn is ${activeTurnId ?? 'unknown'}.`)
        }
      }
    }
    const prompt: AcpPromptSubmission = { id: `queue:${crypto.randomUUID()}`, text, images, imageBlocks, requestId }
    const staleResumeReason = this.validateResumeBackgroundRequest(session, requestId)
    if (staleResumeReason !== undefined) {
      return failure('interruption-stale', staleResumeReason)
    }
    const transcriptInFlight = false
    const brokerRunning = this.isBrokerOwnedActive(session)
    const externalRunning = transcriptInFlight && !brokerRunning
    const steer = request.steer === true
    if ((!session.running && !brokerRunning && !transcriptInFlight) || (steer && !externalRunning && !this.isSessionWaiting(session))) {
      await this.live.ensureFollow(session)
    }
    if (this.closed || this.sessions.get(session.sessionId) !== session) return failure('session-closed', 'The virtual session was closed.')
    if (this.transcriptMutations.has(session)) return failure('acp-session-busy', 'A history operation is in progress.')
    signal.throwIfAborted()
    // P0 #2: Capture pinned target run identity SYNCHRONOUSLY right alongside `expectedTurnId` validation
    // (BEFORE any async `await`!) so a concurrent A -> B transition can NEVER silently retarget steer onto B!
    let pinnedSteerExpectedRunId: string | undefined
    let pinnedSteerExpectedOperationId: string | undefined
    if (steer && expectedTurnId !== undefined) {
      if (!session.running && !brokerRunning && !this.isSessionWaiting(session)) {
        return failure('turn-not-active', 'No active turn is running to steer.')
      }
      const activeTurnId = this.resolveActiveTurnId(session)
      if (!activeTurnId || (expectedTurnId !== activeTurnId && expectedTurnId !== session.acpSessionId)) {
        return failure('turn-mismatch', `Expected active turn ${expectedTurnId}, but current turn is ${activeTurnId ?? 'unknown'}.`)
      }
      pinnedSteerExpectedRunId = session.activeExecutorRunId
      pinnedSteerExpectedOperationId = session.activeOperationId
    }
    // Unified Single-Entry Persistent `SessionExecutor` Queue Across ALL ACP Backends:
    // ALL prompts (idle, running, queued, or steer) enter `SessionExecutor` (`dsh/executorEnqueue` or
    // `dsh/executorOperate(enqueue_and_steer)`), backed by external `EngineBroker`, `gateway.ts`'s in-process
    // `SessionExecutor`, or `AcpVirtualHarness`'s embedded `SessionExecutor` — ZERO second queue classes!
    const baseOpId = prompt.requestId ?? crypto.randomUUID()
    const deterministicItemId = `queue:${baseOpId}`
    const waitingApproval = this.isSessionWaiting(session)
    const holdBehindExternalOrApproval = !steer && ((externalRunning && !session.running) || waitingApproval)
    const hostIdleBeforeEnqueue = !session.running && !brokerRunning && !transcriptInFlight && !waitingApproval
    if (hostIdleBeforeEnqueue) {
      this.settleOrphanedEmbeddedReservation(session, 'completed')
    }
    const confirmedResumeScope = requestId?.startsWith('resume-bg:') && session.interruptedBackground
      ? {
          interruptionId: session.interruptedBackground.interruptionId
            ?? `${session.interruptedBackground.turn}:${session.interruptedBackground.updatedAt ?? session.interruptedBackground.interruptedAt}`,
          interruptedAt: session.interruptedBackground.interruptedAt,
          taskKeys: session.interruptedBackground.tasks.map(t => `${t.processId}@${t.startedAt ?? 0}`),
          taskIds: session.interruptedBackground.tasks.map(t => t.processId),
        }
      : undefined
    const legacyResumeCutoff = requestId?.startsWith('resume-bg-legacy:')
      ? (() => {
          const suffix = requestId.split(':').pop() ?? ''
          const parsed = Number(suffix)
          return Number.isFinite(parsed) && parsed > 0 ? parsed : Date.now()
        })()
      : undefined

    if (steer) {
      if (externalRunning && !session.running) {
        this.ensureExternalDrainWatcher(session)
        return failure('acp-external-turn', '当前回合由外部终端进程运行，无法跨进程中断；队列顺序已保持不变，将在本轮结束后继续排队执行。')
      }
      if (expectedTurnId !== undefined && !pinnedSteerExpectedRunId && !pinnedSteerExpectedOperationId) {
        const probe = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
        if (probe !== null) {
          const snap = isRecord(probe.snapshot) ? probe.snapshot : null
          const snapSess = snap && isRecord(snap.session) ? snap.session : null
          if (snapSess && (snapSess.phase === 'running' || snapSess.phase === 'waiting_background')) {
            pinnedSteerExpectedRunId = string(snapSess.activeRunId)
            pinnedSteerExpectedOperationId = string(snapSess.activeOperationId)
            if (pinnedSteerExpectedRunId) session.activeExecutorRunId = pinnedSteerExpectedRunId
            if (pinnedSteerExpectedOperationId) session.activeOperationId = pinnedSteerExpectedOperationId
          }
          if (!pinnedSteerExpectedRunId && !pinnedSteerExpectedOperationId && !waitingApproval) {
            return failure('turn-not-active', 'No active turn run identity is available to steer.')
          }
        }
      }
      const usedPrelude = hostIdleBeforeEnqueue ? session.forkContextPrelude : undefined
      const wireText = usedPrelude ? (prompt.text ? `${usedPrelude}\n\n[Current user message]\n${prompt.text}` : usedPrelude) : (prompt.text ?? '')
      const acpPromptBlocks = [
        ...(wireText.length > 0 ? [{ type: 'text', text: wireText }] : []),
        ...prompt.images.map(image => ({ type: 'image', mimeType: image.mimeType, data: image.data })),
      ]
      if (hostIdleBeforeEnqueue) {
        await this.flushPendingModelUpstream(sessionId, session.acpSessionId)
      }
      if (![...this.follows].some(f => f.sessionId === sessionId)) {
        await this.live.ensureFollow(session).catch(() => undefined)
      }
      const nextTurn = this.computeNextTurnNumber(session)
      this.pendingForegroundDispatches.add(baseOpId)
      try {
        const steerRes = await this.brokerExecutorCall('dsh/executorOperate', {
          sessionId: session.acpSessionId,
          operationId: baseOpId,
          action: 'enqueue_and_steer',
          itemId: deterministicItemId,
          payload: {
            prompt: acpPromptBlocks,
            ...(session.cwd ? { cwd: session.cwd } : {}),
            ...(prompt.text !== undefined ? { text: prompt.text } : {}),
            ...(prompt.structuredInput ? { structuredInput: prompt.structuredInput } : {}),
            ...(hostIdleBeforeEnqueue ? { turn: nextTurn } : {}),
          },
          ...(pinnedSteerExpectedRunId ? { expectedRunId: pinnedSteerExpectedRunId } : {}),
          ...(pinnedSteerExpectedOperationId ? { expectedOperationId: pinnedSteerExpectedOperationId } : {}),
        }, signal)
        if (!steerRes || steerRes.ok !== true) {
          return this.mapBrokerOperateFailure(steerRes ?? {}, 'Failed to steer queued prompt on source executor.')
        }
        const dispatchedNow = steerRes.alreadyEnded === true && Boolean(steerRes.dispatchedItemId) && steerRes.embeddedHandled !== true
        if (dispatchedNow) {
          await this.bindBrokerDispatchedTurn(session, prompt, baseOpId, nextTurn, steerRes, {
            confirmedResumeScope,
            legacyResumeCutoff,
            usedPrelude,
          })
        }
        return success({ accepted: true })
      } finally {
        this.pendingForegroundDispatches.delete(baseOpId)
      }
    }

    const usedPrelude = hostIdleBeforeEnqueue ? session.forkContextPrelude : undefined
    const wireText = usedPrelude ? (prompt.text ? `${usedPrelude}\n\n[Current user message]\n${prompt.text}` : usedPrelude) : (prompt.text ?? '')
    const acpPromptBlocks = [
      ...(wireText.length > 0 ? [{ type: 'text', text: wireText }] : []),
      ...prompt.images.map(image => ({ type: 'image', mimeType: image.mimeType, data: image.data })),
    ]
    if (hostIdleBeforeEnqueue) {
      await this.flushPendingModelUpstream(sessionId, session.acpSessionId)
    }
    if (!holdBehindExternalOrApproval && ![...this.follows].some(f => f.sessionId === sessionId)) {
      await this.live.ensureFollow(session).catch(() => undefined)
    }
    const nextTurn = this.computeNextTurnNumber(session)
    this.pendingForegroundDispatches.add(baseOpId)
    try {
      const brokerRes = await this.brokerExecutorCall('dsh/executorEnqueue', {
        sessionId: session.acpSessionId,
        operationId: baseOpId,
        itemId: deterministicItemId,
        ...(holdBehindExternalOrApproval ? { holdInQueue: true } : {}),
        payload: {
          prompt: acpPromptBlocks,
          ...(session.cwd ? { cwd: session.cwd } : {}),
          ...(prompt.text !== undefined ? { text: prompt.text } : {}),
          ...(prompt.structuredInput ? { structuredInput: prompt.structuredInput } : {}),
          ...(hostIdleBeforeEnqueue ? { turn: nextTurn } : {}),
        },
      }, signal)
      if (!brokerRes || brokerRes.ok !== true) {
        const code = string(brokerRes?.code) ?? 'executor-error'
        const msg = string(brokerRes?.error) ?? 'Failed to enqueue prompt on source executor.'
        if (brokerRes?.embeddedThrew === true) {
          throw Object.assign(new Error(msg), { code })
        }
        return failure(code === 'QUEUE_FULL' ? 'rate-limited' : code.toLowerCase(), msg)
      }
      let effectiveBrokerRes = brokerRes
      let dispatchRec = record(effectiveBrokerRes.dispatch)
      let dispatchedNow = Boolean(effectiveBrokerRes.reservedForDispatch)
        || dispatchRec.dispatched === true
        || dispatchRec.deferred === true
      if (!dispatchedNow && !holdBehindExternalOrApproval) {
        const snapRec = record(effectiveBrokerRes.snapshot)
        const bSess = record(snapRec.session ?? effectiveBrokerRes.session)
        const bPhase = string(bSess.phase)
        const bPauseReason = string(bSess.pauseReason) ?? ''
        const bQueue = Array.isArray(snapRec.queue) ? snapRec.queue : []
        const hasBlockingUnverified = bQueue.some(rawItem => {
          const st = string(record(rawItem).state)
          return st === 'unverified_after_crash' || st === 'unverified' || st === 'confirmed_received'
        })
        const queuedOnly = bQueue.filter(rawItem => string(record(rawItem).state) === 'queued')
        const autoClearablePause = !bPauseReason
          || bPauseReason === 'user_cancel'
          || bPauseReason === 'turn_error'
          || bPauseReason === 'broker_engine_exit'
          || bPauseReason === 'paused'
        if (
          (bPhase === 'idle' || bPhase === 'terminal')
          && (bSess.autoDrainPaused === true || queuedOnly.length > 1)
          && bSess.userPaused !== true
          && autoClearablePause
          && !hasBlockingUnverified
          && queuedOnly.length >= 1
        ) {
          const rev = typeof bSess.revision === 'number' ? bSess.revision : undefined
          const resumeRes = await this.brokerExecutorCall('dsh/executorOperate', {
            sessionId: session.acpSessionId,
            operationId: `resume:${baseOpId}`,
            action: 'resume',
            ...(rev !== undefined ? { expectedRevision: rev } : {}),
          }, signal)
          if (resumeRes && resumeRes.ok === true) {
            effectiveBrokerRes = resumeRes
            dispatchRec = record(effectiveBrokerRes.dispatch)
            dispatchedNow = Boolean(effectiveBrokerRes.reservedForDispatch)
              || dispatchRec.dispatched === true
              || dispatchRec.deferred === true
          }
        }
      }
      if (dispatchedNow) {
        if (effectiveBrokerRes.embeddedHandled !== true) {
          const reservedRec = record(effectiveBrokerRes.reservedForDispatch)
          const actualOpId = string(reservedRec.operationId) ?? string(dispatchRec.operationId) ?? baseOpId
          const actualPrompt = actualOpId === baseOpId || !isRecord(reservedRec.payload)
            ? prompt
            : this.submissionFromExecutorReservation(session, reservedRec)
          await this.bindBrokerDispatchedTurn(session, actualPrompt, actualOpId, nextTurn, effectiveBrokerRes, {
            confirmedResumeScope: actualOpId === baseOpId ? confirmedResumeScope : undefined,
            legacyResumeCutoff: actualOpId === baseOpId ? legacyResumeCutoff : undefined,
            usedPrelude,
          })
        }
        return success({ accepted: true })
      }
      if (transcriptInFlight) this.ensureExternalDrainWatcher(session)
      return success({ accepted: true, queued: true })
    } finally {
      this.pendingForegroundDispatches.delete(baseOpId)
    }
  }

  private collectKnownWaitingRuns(): Array<{ sourceSessionId?: string; runId?: string; operationId?: string }> {
    const list: Array<{ sourceSessionId?: string; runId?: string; operationId?: string }> = []
    for (const sess of this.sessions.values()) {
      if (sess.brokerWaitingBackground || sess.activeOperationId || sess.activeExecutorRunId) {
        list.push({
          sourceSessionId: sess.acpSessionId,
          ...(sess.activeOperationId ? { operationId: sess.activeOperationId } : {}),
          ...(sess.activeExecutorRunId ? { runId: sess.activeExecutorRunId } : {}),
        })
      }
    }
    return list
  }

  private resolveQueueSession(request: JsonRecord): AcpSessionState | undefined {
    let rawId = string(request.sessionId) ?? string(request.threadId)
    if (!rawId) {
      try { rawId = extractSessionId(request) } catch { return undefined }
    }
    return this.ensureSessionRegistered(rawId) ?? this.sessions.get(rawId) ?? this.sessions.get(formatBackendSessionId(this.backend, rawId))
  }

  private readonly pendingForegroundDispatches = new Set<string>()
  private readonly brokerManagedSessions = new Set<string>()
  private readonly brokerReconciledSessions = new Set<string>()
  private readonly knownBrokerActiveSessions = new Map<string, {
    inFlight: boolean
    waitingBackground?: boolean
    runId?: string
    operationId?: string
    revision?: number
    engineKey?: string
    engineGeneration?: string
  }>()

  private isBrokerOwnedActive(session: AcpSessionState): boolean {
    return this.backend !== 'antigravity' && (session.brokerInFlight === true || session.brokerWaitingBackground === true)
  }

  private computeNextTurnNumber(session: AcpSessionState, follow?: FollowState): number {
    let maxEventTurn = session.committedTurnMax ?? 0
    for (let i = session.events.length - 1; i >= 0; i--) {
      const ev = session.events[i]!.event
      if (ev.type === 'turn/start' || ev.type === 'turn/end') {
        const t = record(ev.data).turn
        if (typeof t === 'number' && t > maxEventTurn) maxEventTurn = t
      }
    }
    if (this.backend === 'antigravity' && session.hydrated && maxEventTurn > 0 && !session.running) {
      return maxEventTurn + 1
    }
    // A settled turn can precede (or outlive) its transcript on disk.
    for (const key of Object.keys(session.turnOutcomes ?? {})) {
      const turn = Number(key)
      if (Number.isSafeInteger(turn) && turn > maxEventTurn) maxEventTurn = turn
    }
    return Math.max(session.turnCounter ?? 0, follow?.turn ?? 0, maxEventTurn) + 1
  }

  private async bindBrokerDispatchedTurn(
    session: AcpSessionState,
    prompt: AcpPromptSubmission,
    operationId: string,
    suggestedTurn: number,
    brokerRes: JsonRecord,
    options: {
      confirmedResumeScope?: { interruptionId: string; interruptedAt: number; taskKeys: string[]; taskIds: string[] }
      legacyResumeCutoff?: number
      usedPrelude?: string
    } = {},
  ): Promise<void> {
    if (this.closed || this.sessions.get(session.sessionId) !== session) return
    const { sessionId } = session
    const { text, imageBlocks, requestId } = prompt
    const follow = [...this.follows].find(f => f.sessionId === sessionId) ?? await this.live.ensureFollow(session).catch(() => undefined)
    if (!follow || this.closed || this.sessions.get(sessionId) !== session) return
    const continuing = session.running
    const reservedRec = record(brokerRes.reservedForDispatch)
    const execRunId = string(reservedRec.runId) ?? string(record(record(brokerRes.snapshot).session).activeRunId)
    if (execRunId && session.settledExecutorRunIds?.includes(execRunId)) return
    const reservedTurn = optionalPositiveInteger(record(reservedRec.payload).turn)
    const nextTurn = reservedTurn ?? Math.max(suggestedTurn, this.computeNextTurnNumber(session, follow))
    const runId = `run:${nextTurn}:${++this.promptRunSeq}`

    if (!continuing && session.committedDiskCount === undefined && session.hydrated && !session.staleHistory && session.events.length > 0) {
      this.recordCommittedDiskAnchor(session, session.events)
    }
    session.promptBaseLength = session.events.length
    delete session.failedTail
    delete session.autoDrainPaused
    delete session.pendingEndTurnOnBackgroundDrain
    delete session.brokerWaitingBackground
    session.dbNotFullyIdle = false
    session.running = true
    session.brokerInFlight = true
    session.lastPromptStartedAt = Date.now()
    session.updatedAt = Date.now()
    follow.turn = nextTurn
    follow.activeRunId = runId
    session.turnCounter = nextTurn
    session.activeTurnId = `turn:${nextTurn}`
    session.activeRunId = runId
    session.activeRequestId = requestId
    session.activeOperationId = operationId
    if (execRunId) session.activeExecutorRunId = execRunId
    if (session.canceledTurnTargets?.length) {
      session.canceledTurnTargets = session.canceledTurnTargets.filter(t => t.turn < nextTurn).slice(-8)
      if (session.canceledTurnTargets.length === 0) delete session.canceledTurnTargets
    }
    follow.stepOpen = true
    follow.turnHasLiveContent = false
    this.live.pushEvent(follow, 'turn/start', { turn: follow.turn, turnId: session.activeTurnId })
    this.live.pushEvent(follow, 'step/start', { turn: follow.turn, step: 1 })
    this.live.pushEvent(follow, 'user/message', {
      id: `user:${Date.now()}`,
      role: 'user',
      content: [...(text ? [{ type: 'text', text }] : []), ...imageBlocks],
      source: requestId ? { kind: 'user', rpcId: requestId } : { kind: 'user' },
    })
    this.titles.applyPrompt(session, text)
    session.blank = false
    session.hydrated = true

    const { confirmedResumeScope, legacyResumeCutoff, usedPrelude } = options
    if (confirmedResumeScope && session.interruptedBackground) {
      const confirmedKeySet = new Set(confirmedResumeScope.taskKeys)
      const remainingTasks = session.interruptedBackground.tasks.filter(t => {
        const key = `${t.processId}@${t.startedAt ?? 0}`
        return !(confirmedKeySet.has(key) && (t.startedAt ?? 0) <= confirmedResumeScope.interruptedAt)
      })
      const mergedDismissedIds = [...new Set([
        ...(session.interruptedBackground.dismissedIds ?? []),
        ...confirmedResumeScope.taskKeys,
      ])]
      const nextDismissedUpTo = remainingTasks.length === 0
        ? Math.max(session.interruptedBackground.dismissedUpTo ?? 0, confirmedResumeScope.interruptedAt)
        : session.interruptedBackground.dismissedUpTo
      const prevVersion = session.interruptedBackground.updatedAt ?? session.interruptedBackground.interruptedAt
      session.interruptedBackground = {
        ...session.interruptedBackground,
        updatedAt: Math.max(prevVersion + 1, Date.now()),
        tasks: remainingTasks,
        dismissed: remainingTasks.length === 0,
        dismissedIds: mergedDismissedIds,
        ...(nextDismissedUpTo ? { dismissedUpTo: nextDismissedUpTo } : {}),
      }
      this.persistDurableState(sessionId)
    } else if (legacyResumeCutoff !== undefined) {
      const prev = session.interruptedBackground
      const nextDismissedUpTo = Math.max(prev?.dismissedUpTo ?? 0, legacyResumeCutoff)
      const prevVersion = Math.max(prev?.updatedAt ?? prev?.interruptedAt ?? 0, session.backgroundWait?.updatedAt ?? 0)
      const nextVersion = Math.max(prevVersion + 1, nextDismissedUpTo, Date.now())
      session.interruptedBackground = prev
        ? {
            ...prev,
            updatedAt: nextVersion,
            tasks: prev.tasks.filter(t => (t.endedAt ?? t.startedAt ?? 0) > nextDismissedUpTo),
            dismissed: prev.tasks.every(t => (t.endedAt ?? t.startedAt ?? 0) <= nextDismissedUpTo),
            dismissedUpTo: nextDismissedUpTo,
          }
        : {
            turn: session.turnCounter ?? 0,
            interruptedAt: nextDismissedUpTo,
            updatedAt: nextVersion,
            cause: 'engine_restarted',
            dismissed: true,
            dismissedUpTo: nextDismissedUpTo,
            tasks: [],
          }
      if (session.backgroundWait) session.backgroundWait.updatedAt = Math.max(session.backgroundWait.updatedAt, nextVersion)
      this.persistDurableState(sessionId)
    }
    if (usedPrelude && session.forkContextPrelude === usedPrelude) {
      delete session.forkContextPrelude
      this.persistDurableState(sessionId)
    }
    if (!continuing) this.events.emitRemoteEvent('api-session/status', [sessionId, true])
    this.publishWorkspaceBaseline()
    if (execRunId && session.hadUnmatchedBrokerSettlement) {
      this.triggerPendingRunRecovery(session, execRunId)
    }
  }

  private getEmbeddedExecutor(): SessionExecutor {
    if (this.backend === 'antigravity') throw new Error('Antigravity uses client-owned queueing.')
    if (this.embeddedExecutor) return this.embeddedExecutor
    const storePath = this.durableStore.path
    const attachmentDir = storePath && storePath !== ':memory:'
      ? join(dirname(storePath), 'executor-attachments')
      : (process.env.TMPDIR
        ? join(process.env.TMPDIR, `hapi-vh-executor-attachments-${process.pid}`)
        : `/mnt/cache/data-cache/hapi-vh-executor-attachments-${process.pid}`)
    this.embeddedExecutor = createSessionExecutor(this.durableStore.database, {
      brokerId: `vh-embedded:${this.backend}:${process.pid}`,
      attachmentDir,
      maxQueueDepth: 32,
      allowReclaimUnconfirmed: true,
      returnErrorsAsValues: true,
    })
    return this.embeddedExecutor
  }

  private settleOrphanedEmbeddedReservation(
    session: AcpSessionState,
    outcome: 'completed' | 'cancelled' | 'failed',
    errorCode?: string,
  ): Record<string, unknown> | null {
    const active = this.embeddedActiveReservations.get(session.acpSessionId)
    if (!active || !this.embeddedExecutor) return null
    this.embeddedActiveReservations.delete(session.acpSessionId)
    const effectiveOutcome = outcome === 'completed' && session.autoDrainPaused === true
      ? 'cancelled'
      : outcome
    const settled = this.embeddedExecutor.onPromptSettled({
      sessionId: active.execKey,
      runId: active.runId,
      itemId: active.itemId,
      operationId: active.operationId,
      outcome: effectiveOutcome,
      ...(errorCode ? { errorCode } : {}),
    })
    return settled.ok && settled.nextReservedForDispatch
      ? (settled.nextReservedForDispatch as Record<string, unknown>)
      : null
  }

  private hasEmbeddedQueuedItems(session: AcpSessionState): boolean {
    if (this.backend === 'antigravity') return false
    if (!this.embeddedExecutor) return false
    const execKey = resolveExecutorSessionKeyString(session.acpSessionId, this.backend)
    const snap = this.embeddedExecutor.getSnapshot(execKey, { nativeSessionId: session.acpSessionId, engineKey: this.backend })
    return Array.isArray(snap.queue) && snap.queue.some((r: unknown) => isRecord(r) && r.state === 'queued')
  }

  private hasQueuedGoalPrompt(session: AcpSessionState): boolean {
    if (!this.embeddedExecutor) return false
    const execKey = resolveExecutorSessionKeyString(session.acpSessionId, this.backend)
    const snap = this.embeddedExecutor.getSnapshot(execKey, { nativeSessionId: session.acpSessionId, engineKey: this.backend })
    if (!Array.isArray(snap.queue)) return false
    return snap.queue.some((rawItem: unknown) => {
      const r = record(rawItem)
      if (r.state !== 'queued') return false
      const txt = string(record(r.payload).text) ?? ''
      return txt.trim().startsWith('/goal ')
    })
  }

  private enqueueGoalContinuation(session: AcpSessionState, text: string, itemId: string): boolean {
    const exec = this.getEmbeddedExecutor()
    const execKey = resolveExecutorSessionKeyString(session.acpSessionId, this.backend)
    const engineKey = this.backend
    const res = exec.enqueue({
      operationId: itemId,
      itemId,
      sessionId: execKey,
      nativeSessionId: session.acpSessionId,
      engineKey,
      holdInQueue: true,
      payload: {
        prompt: [{ type: 'text', text }],
        text,
        ...(session.cwd ? { cwd: session.cwd } : {}),
      },
    })
    return res.ok === true
  }

  private handleEmbeddedLiveTurnProgress(session: AcpSessionState): void {
    const active = this.embeddedActiveReservations.get(session.acpSessionId)
    if (!active || !this.embeddedExecutor) return
    this.embeddedExecutor.markSentConfirmed({
      operationId: active.operationId,
      sessionId: active.execKey,
      runId: active.runId,
      itemId: active.itemId,
    })
  }

  private handleEmbeddedLiveTurnSettled(
    session: AcpSessionState,
    follow: FollowState,
    info: {
      completed: boolean
      cancelledByUser: boolean
      isCancelledStop: boolean
      preAdmissionFailure: boolean
      shouldDrainPendingSteer: boolean
      hadTurnInterruptedBg: boolean
      diskTurnNotCompleted: boolean
      errorCode?: string
      errorMessage?: string
    },
  ): boolean {
    const active = this.embeddedActiveReservations.get(session.acpSessionId)
    if (!active || !this.embeddedExecutor) {
      return (
        info.shouldDrainPendingSteer
        || (info.completed && !info.cancelledByUser && !info.hadTurnInterruptedBg && !info.diskTurnNotCompleted)
      ) && this.drainQueuedPrompt(session, follow)
    }
    this.embeddedActiveReservations.delete(session.acpSessionId)
    const exec = this.embeddedExecutor
    if (info.preAdmissionFailure && !active.isDirectIdleEnqueue) {
      exec.releaseReservationBeforeWrite({
        sessionId: active.execKey,
        runId: active.runId,
        itemId: active.itemId,
        reason: 'session_load_failed',
        errorMessage: info.errorMessage ?? 'Pre-admission failure',
      })
      session.autoDrainPaused = true
      return false
    }
    const outcome = info.completed && !info.cancelledByUser && !info.hadTurnInterruptedBg && !info.diskTurnNotCompleted
      ? 'completed'
      : info.isCancelledStop || info.cancelledByUser
        ? 'cancelled'
        : 'failed'
    const settled = exec.onPromptSettled({
      sessionId: active.execKey,
      runId: active.runId,
      itemId: active.itemId,
      operationId: active.operationId,
      outcome,
      ...(info.errorCode ? { errorCode: info.errorCode } : {}),
      ...(info.errorMessage ? { errorMessage: info.errorMessage } : {}),
    })
    if (outcome !== 'completed' && !info.shouldDrainPendingSteer && this.hasEmbeddedQueuedItems(session)) {
      session.autoDrainPaused = true
    }
    if (settled.ok && settled.nextReservedForDispatch && !this.isSessionWaiting(session)) {
      const nextRes = settled.nextReservedForDispatch as Record<string, unknown>
      void this.dispatchEmbeddedReservation(session, nextRes, new AbortController().signal, false, follow).catch(() => undefined)
      return true
    }
    if (info.shouldDrainPendingSteer) {
      return this.drainQueuedPrompt(session, follow)
    }
    return false
  }

  private submissionFromExecutorReservation(
    session: AcpSessionState,
    reservation: Record<string, unknown>,
  ): AcpPromptSubmission {
    const payload = isRecord(reservation.payload) ? reservation.payload : {}
    const rawBlocks = Array.isArray(payload.prompt)
      ? payload.prompt
      : (typeof payload.text === 'string' && payload.text.length > 0 ? [{ type: 'text', text: payload.text }] : [])
    const materialized = materializePromptBlocksForDispatch(rawBlocks)
    const text = string(payload.text) ?? extractPromptText(materialized.map(b => record(b)))
    const images = materialized
      .map(b => record(b))
      .filter(b => b.type === 'image' && typeof b.data === 'string')
      .map(b => parseAcpImage(b))
    const imageBlocks = images.map(image =>
      acpImageContent(image, `agy-image:${crypto.randomUUID()}.${image.mimeType === 'image/jpeg' ? 'jpg' : image.mimeType.slice(6)}`),
    )
    if (imageBlocks.length > 0) this.cacheImageAttachments(session.sessionId, imageBlocks)
    const structuredInput = Array.isArray(payload.structuredInput)
      ? payload.structuredInput.map(p => structuredClone(record(p)))
      : undefined
    return {
      id: string(reservation.itemId),
      text,
      images,
      imageBlocks,
      requestId: string(reservation.operationId),
      ...(structuredInput ? { structuredInput } : {}),
    }
  }

  private async dispatchEmbeddedReservation(
    session: AcpSessionState,
    reservation: Record<string, unknown>,
    signal: AbortSignal,
    isDirectIdleEnqueue: boolean,
    explicitFollow?: FollowState,
  ): Promise<{ ok: true; dispatch: Record<string, unknown> } | { ok: false; code: string; error: string; dispatch: Record<string, unknown>; embeddedThrew?: true }> {
    const exec = this.getEmbeddedExecutor()
    const execKey = resolveExecutorSessionKeyString(session.acpSessionId, this.backend)
    const runId = String(reservation.runId ?? '')
    const itemId = String(reservation.itemId ?? '')
    const operationId = String(reservation.operationId ?? '')
    const engineKey = this.backend
    if (this.closed || this.sessions.get(session.sessionId) !== session) {
      exec.releaseReservationBeforeWrite({ sessionId: execKey, runId, itemId, reason: 'engine_not_ready', errorMessage: 'Session closed' })
      return { ok: false, code: 'SESSION_CLOSED', error: 'The virtual session was closed.', dispatch: { dispatched: false, reason: 'engine_not_ready' } }
    }
    const follow = explicitFollow ?? [...this.follows].find(f => f.sessionId === session.sessionId) ?? await this.live.ensureFollow(session)
    let submission: AcpPromptSubmission
    try {
      submission = this.submissionFromExecutorReservation(session, reservation)
    } catch (err) {
      const msg = err instanceof Error ? err.message : 'Failed to materialize queued prompt.'
      if (isDirectIdleEnqueue) {
        exec.onPromptSettled({ sessionId: execKey, runId, itemId, operationId, outcome: 'failed', errorCode: 'ATTACHMENT_ERROR', errorMessage: msg })
      } else {
        exec.releaseReservationBeforeWrite({ sessionId: execKey, runId, itemId, reason: 'session_load_failed', errorMessage: msg })
      }
      return { ok: false, code: 'ATTACHMENT_ERROR', error: msg, dispatch: { dispatched: false, reason: 'session_load_failed' } }
    }
    const staleReason = this.validateResumeBackgroundRequest(session, submission.requestId)
    if (staleReason !== undefined) {
      exec.onPromptSettled({ sessionId: execKey, runId, itemId, operationId, outcome: 'failed', errorCode: 'INTERRUPTION_STALE', errorMessage: staleReason })
      if (!isDirectIdleEnqueue) {
        if (!this.closed && this.sessions.get(session.sessionId) === session && !this.isSessionWaiting(session) && this.hasEmbeddedQueuedItems(session)) {
          const nextResume = exec.operate({
            operationId: `skip-stale:${operationId}`,
            sessionId: execKey,
            nativeSessionId: session.acpSessionId,
            action: 'resume',
            engineKey,
          })
          if (nextResume.ok && nextResume.reservedForDispatch) {
            return this.dispatchEmbeddedReservation(
              session,
              nextResume.reservedForDispatch as Record<string, unknown>,
              signal,
              false,
              follow,
            )
          }
        }
        session.running = false
        session.brokerInFlight = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeExecutorRunId
        delete session.activeRequestId
        delete session.activeOperationId
        this.events.emitRemoteEvent('api-session/status', [session.sessionId, false])
        this.publishWorkspaceBaseline()
      }
      return { ok: false, code: 'INTERRUPTION_STALE', error: staleReason, dispatch: { dispatched: false, reason: 'session_load_failed' } }
    }
    const claim = exec.claimAndBindDispatch({
      sessionId: execKey,
      runId,
      itemId,
      operationId,
      engineKey,
      engineGeneration: `embedded:${this.backend}`,
      enginePid: process.pid,
      wireId: ++this.nextEmbeddedWireId,
      payload: isRecord(reservation.payload) ? reservation.payload : {},
    })
    if (!claim.ok) {
      return {
        ok: false,
        code: 'CLAIM_REJECTED',
        error: claim.reason ?? 'Dispatch claim rejected.',
        dispatch: {
          dispatched: false,
          ...(claim.alreadySettled ? { alreadySettled: true } : {}),
          ...(claim.alreadyClaimed ? { alreadyClaimed: true, existingReceiptState: claim.existingReceiptState } : {}),
          reason: claim.reason ?? 'claim_rejected',
        },
      }
    }
    const activeEntry = { execKey, runId, itemId, operationId, isDirectIdleEnqueue }
    this.embeddedActiveReservations.set(session.acpSessionId, activeEntry)
    session.activeExecutorRunId = runId
    try {
      await this.startPrompt(session, submission, signal, follow)
      return { ok: true, dispatch: { dispatched: true, runId, itemId, operationId } }
    } catch (err) {
      if (this.embeddedActiveReservations.get(session.acpSessionId) === activeEntry) {
        this.embeddedActiveReservations.delete(session.acpSessionId)
      }
      const code = string(record(err).code) ?? 'ACP_PROMPT_FAILED'
      const msg = err instanceof Error ? err.message : 'The ACP prompt could not be submitted.'
      if (!isDirectIdleEnqueue && !follow.turnHasLiveContent && !follow.streamActive) {
        exec.releaseReservationBeforeWrite({
          sessionId: execKey,
          runId,
          itemId,
          reason: 'session_load_failed',
          errorMessage: msg,
        })
      } else {
        exec.onPromptSettled({
          sessionId: execKey,
          runId,
          itemId,
          operationId,
          outcome: 'failed',
          errorCode: code,
          errorMessage: msg,
        })
      }
      return {
        ok: false,
        code,
        error: msg,
        dispatch: { dispatched: false, reason: 'session_load_failed', errorCode: code, errorMessage: msg },
        embeddedThrew: true,
      }
    }
  }

  private resolveEmbeddedOperationState(nativeSid: string, opId: string): { verdict: 'settled' | 'unverified' } {
    const bindings = this.durableStore.getOperationBindings(this.backend, nativeSid)
    for (const boundOp of Object.values(bindings)) {
      if (boundOp === opId) return { verdict: 'settled' }
    }
    return { verdict: 'unverified' }
  }

  private getReconciledEmbeddedSnapshot(
    execKey: string,
    nativeSid: string,
    engineKey: string,
    lookupRunId?: string,
  ): ReturnType<SessionExecutor['getSnapshot']> {
    const exec = this.getEmbeddedExecutor()
    const includeUnconfirmed = !this.embeddedActiveReservations.has(nativeSid)
    const initial = exec.getSnapshot(execKey, {
      nativeSessionId: nativeSid,
      engineKey,
      includeUnconfirmedInFlightAsQueued: includeUnconfirmed,
      ...(lookupRunId ? { lookupRunId } : {}),
    })
    const rawQueue = Array.isArray(initial.queue) ? initial.queue : []
    const unverifiedRows = rawQueue.filter((r): r is Record<string, unknown> => isRecord(r) && r.state === 'unverified')
    if (unverifiedRows.length === 0) return initial
    const verifiedAbsent = new Map<string, number>()
    for (const row of unverifiedRows) {
      const itemId = typeof row.itemId === 'string' ? row.itemId : ''
      if (!itemId) continue
      const rec = exec.reconcileUnverifiedItem({
        sourceSessionId: execKey,
        itemId,
        resolveOperationState: (opId: string) => this.resolveEmbeddedOperationState(nativeSid, opId),
      })
      if (rec && rec.verifiedAbsent === true && typeof rec.checkedVersion === 'number') {
        verifiedAbsent.set(itemId, rec.checkedVersion)
      }
    }
    return exec.getSnapshot(execKey, {
      nativeSessionId: nativeSid,
      engineKey,
      includeUnconfirmedInFlightAsQueued: includeUnconfirmed,
      verifiedAbsentUnverified: verifiedAbsent,
      ...(lookupRunId ? { lookupRunId } : {}),
    })
  }

  private async invokeEmbeddedExecutor(
    method: 'dsh/executorSnapshot' | 'dsh/executorEnqueue' | 'dsh/executorOperate',
    params: JsonRecord,
    signal?: AbortSignal,
  ): Promise<JsonRecord> {
    const rawSid = string(params.sessionId) ?? ''
    const nativeSid = toNativeSessionId(rawSid)
    if (!nativeSid) return { ok: false, brokerManaged: false, executorManaged: true, code: 'INVALID_SESSION_ID', error: 'sessionId is required' }
    const exec = this.getEmbeddedExecutor()
    const execKey = resolveExecutorSessionKeyString(nativeSid, this.backend)
    const engineKey = this.backend
    const session = this.sessions.get(formatBackendSessionId(this.backend, nativeSid))
      ?? [...this.sessions.values()].find(s => s.acpSessionId === nativeSid)

    if (method === 'dsh/executorSnapshot') {
      const lookupOpId = string(params.lookupOperationId)
      const lookupRunId = string(params.lookupRunId)
      if (lookupOpId) {
        const operationLookup = exec.lookupOperationOutcome(execKey, lookupOpId, engineKey) ?? { found: false }
        return {
          ok: true,
          operationLookup,
          brokerManaged: false,
          executorManaged: true,
        }
      }
      const snapshot = this.getReconciledEmbeddedSnapshot(execKey, nativeSid, engineKey, lookupRunId)
      return {
        ok: true,
        snapshot,
        ...(snapshot.runOutcome ? { runOutcome: snapshot.runOutcome, runLookup: { found: true, ...snapshot.runOutcome } } : {}),
        brokerManaged: false,
        executorManaged: true,
      }
    }

    const effSignal = signal ?? new AbortController().signal

    if (method === 'dsh/executorEnqueue') {
      if (params.seedUnverified === true) {
        const opId = String(params.operationId)
        const itemId = typeof params.itemId === 'string' && params.itemId.length > 0 ? params.itemId : `queue:${opId}`
        exec.seedLegacyUnverifiedItem({
          sessionId: execKey,
          nativeSessionId: nativeSid,
          engineKey,
          itemId,
          operationId: opId,
          payload: isRecord(params.payload) ? params.payload : {},
        })
        return {
          ok: true,
          seeded: true,
          embeddedHandled: true,
          snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
          brokerManaged: false,
          executorManaged: true,
        }
      }
      const externalBusy = Boolean(
        session
        && (session.running || this.isBrokerOwnedActive(session) || this.isSessionWaiting(session) || this.transcriptMutations.has(session))
        && !this.embeddedActiveReservations.has(nativeSid),
      )
      const holdInQueue = params.holdInQueue === true || externalBusy
      const enqRes = exec.enqueue({
        operationId: String(params.operationId),
        ...(typeof params.itemId === 'string' ? { itemId: params.itemId } : {}),
        sessionId: execKey,
        nativeSessionId: nativeSid,
        engineKey,
        holdInQueue,
        payload: isRecord(params.payload) ? params.payload : {},
      })
      if (!enqRes.ok) return { ...enqRes, brokerManaged: false, executorManaged: true }
      if (enqRes.reservedForDispatch && session) {
        const disp = await this.dispatchEmbeddedReservation(
          session,
          enqRes.reservedForDispatch as Record<string, unknown>,
          effSignal,
          true,
        )
        if (!disp.ok) {
          return {
            ok: false,
            code: disp.code,
            error: disp.error,
            dispatch: disp.dispatch,
            ...(disp.embeddedThrew ? { embeddedThrew: true } : {}),
            snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
            brokerManaged: false,
            executorManaged: true,
          }
        }
        return {
          ...enqRes,
          dispatch: disp.dispatch,
          embeddedHandled: true,
          snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
          brokerManaged: false,
          executorManaged: true,
        }
      }
      return {
        ...enqRes,
        snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
        brokerManaged: false,
        executorManaged: true,
      }
    }

    const action = String(params.action ?? '')
    const externalActiveWithoutEmbedded = Boolean(
      session
      && (session.running || this.isBrokerOwnedActive(session) || this.isSessionWaiting(session))
      && !this.embeddedActiveReservations.has(nativeSid),
    )
    if ((action === 'steer_item' || action === 'enqueue_and_steer') && session && externalActiveWithoutEmbedded) {
      let promotedItemId = String(params.itemId ?? '')
      if (action === 'enqueue_and_steer') {
        const enq = exec.enqueue({
          operationId: String(params.operationId),
          ...(typeof params.itemId === 'string' ? { itemId: params.itemId } : {}),
          sessionId: execKey,
          nativeSessionId: nativeSid,
          engineKey,
          holdInQueue: true,
          payload: isRecord(params.payload) ? params.payload : {},
        })
        if (!enq.ok) return { ...enq, brokerManaged: false, executorManaged: true }
        promotedItemId = String(enq.item?.itemId ?? params.itemId ?? '')
      }
      const snapNow = exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey })
      const qIds = ((snapNow.queue ?? []) as unknown[]).filter((r: unknown) => isRecord(r) && r.state === 'queued').map((r: unknown) => String(record(r).itemId))
      if (action === 'steer_item' && !qIds.includes(promotedItemId)) {
        return { ok: false, code: 'ITEM_NOT_FOUND', error: 'Queue item not found.', brokerManaged: false, executorManaged: true }
      }
      if (promotedItemId && qIds.includes(promotedItemId) && qIds[0] !== promotedItemId) {
        exec.operate({
          operationId: `promote:${String(params.operationId)}`,
          sessionId: execKey,
          nativeSessionId: nativeSid,
          action: 'reorder',
          expectedRevision: snapNow.revision,
          orderedItemIds: [promotedItemId, ...qIds.filter(id => id !== promotedItemId)],
        })
      }
      delete session.autoDrainPaused
      if (this.isSessionWaiting(session)) {
        return { ok: true, steered: true, embeddedHandled: true, snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }), brokerManaged: false, executorManaged: true }
      }
      const follow = await this.live.ensureFollow(session)
      this.submittingPrompts.delete(session)
      const cancelTarget = this.captureAndRecordCancelTarget(session, undefined, follow)
      const steerIntent = {
        ...(promotedItemId ? { itemId: promotedItemId } : {}),
        ...(session.activeOperationId ? { expectedOperationId: session.activeOperationId } : {}),
        expectedTurn: cancelTarget.turn,
      }
      session.pendingSteerAfterCancel = steerIntent
      let cancelResult: unknown
      try {
        const cancelTargetOpts = (session.activeOperationId || session.activeExecutorRunId)
          ? {
              ...(session.activeOperationId ? { expectedOperationId: session.activeOperationId } : {}),
              ...(session.activeExecutorRunId ? { expectedRunId: session.activeExecutorRunId } : {}),
            }
          : undefined
        cancelResult = await this.client.cancel(session.acpSessionId, effSignal, cancelTargetOpts)
      } catch (err) {
        if (session.pendingSteerAfterCancel === steerIntent) delete session.pendingSteerAfterCancel
        this.removeCancelTarget(session, cancelTarget)
        throw err
      }
      const cancelRec = record(cancelResult)
      const pendingConfirmation = cancelRec.pendingEngineConfirmation === true
      const alreadyEnded = cancelRec.alreadyEnded === true || cancelRec.cancelled === false
      if (!pendingConfirmation && session.pendingSteerAfterCancel === steerIntent) {
        delete session.pendingSteerAfterCancel
        session.brokerInFlight = false
        if (alreadyEnded) {
          this.removeCancelTarget(session, cancelTarget)
        } else if (session.running && this.isSessionStillOnCancelTarget(session, cancelTarget)) {
          this.live.closeFollowAfterRemoteStreamClosed(follow, { kind: 'aborted', reason: { kind: 'user' } })
        }
        const resumeAfter = exec.operate({
          operationId: `steer-drain:${String(params.operationId)}`,
          sessionId: execKey,
          nativeSessionId: nativeSid,
          action: 'resume',
          engineKey,
        })
        if (resumeAfter.ok && resumeAfter.reservedForDispatch && !this.isSessionWaiting(session)) {
          await this.dispatchEmbeddedReservation(session, resumeAfter.reservedForDispatch as Record<string, unknown>, effSignal, false, follow)
        }
      }
      return { ok: true, steered: true, embeddedHandled: true, snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }), brokerManaged: false, executorManaged: true }
    }

    const opRes = exec.operate({
      operationId: String(params.operationId),
      sessionId: execKey,
      nativeSessionId: nativeSid,
      action,
      engineKey,
      resolveOperationState: (opId: string) => this.resolveEmbeddedOperationState(nativeSid, opId),
      ...(typeof params.itemId === 'string' ? { itemId: params.itemId } : {}),
      ...(typeof params.expectedVersion === 'number' ? { expectedVersion: params.expectedVersion } : {}),
      ...(typeof params.expectedRevision === 'number' ? { expectedRevision: params.expectedRevision } : {}),
      ...(typeof params.expectedRunId === 'string' ? { expectedRunId: params.expectedRunId } : {}),
      ...(typeof params.expectedOperationId === 'string' ? { expectedOperationId: params.expectedOperationId } : {}),
      ...(isRecord(params.patch) ? { patch: params.patch } : {}),
      ...(isRecord(params.payload) ? { payload: params.payload } : {}),
      ...(Array.isArray(params.orderedItemIds) ? { orderedItemIds: params.orderedItemIds as string[] } : {}),
      ...(typeof params.choice === 'string' ? { choice: params.choice } : {}),
      ...(typeof params.resendOperationId === 'string' ? { resendOperationId: params.resendOperationId } : {}),
      ...(typeof params.resendItemId === 'string' ? { resendItemId: params.resendItemId } : {}),
      ...(params.steerResume === true ? { steerResume: true } : {}),
    })
    if (!opRes.ok) return { ...opRes, brokerManaged: false, executorManaged: true }

    if (action === 'pause' && session) {
      session.autoDrainPaused = true
    } else if (action === 'resume' && session) {
      delete session.autoDrainPaused
    }

    if (opRes.sendEngineCancel && opRes.cancelTarget && session) {
      const target = opRes.cancelTarget as { runId?: string; itemId?: string; operationId?: string }
      const targetRunId = String(target.runId ?? '')
      exec.markCancelDispatched({
        sessionId: execKey,
        runId: targetRunId,
        wireId: ++this.nextEmbeddedWireId,
      })
      const follow = await this.live.ensureFollow(session)
      this.submittingPrompts.delete(session)
      delete session.autoDrainPaused
      const cancelTarget = this.captureAndRecordCancelTarget(session, undefined, follow)
      const steerIntent = {
        ...(typeof opRes.steeredItemId === 'string' ? { itemId: opRes.steeredItemId } : {}),
        ...(session.activeOperationId ? { expectedOperationId: session.activeOperationId } : {}),
        expectedTurn: cancelTarget.turn,
      }
      session.pendingSteerAfterCancel = steerIntent
      let cancelResult: unknown
      try {
        const cancelTargetOpts = (session.activeOperationId || session.activeExecutorRunId)
          ? {
              ...(session.activeOperationId ? { expectedOperationId: session.activeOperationId } : {}),
              ...(session.activeExecutorRunId ? { expectedRunId: session.activeExecutorRunId } : {}),
            }
          : undefined
        cancelResult = await this.client.cancel(session.acpSessionId, effSignal, cancelTargetOpts)
      } catch (err) {
        if (session.pendingSteerAfterCancel === steerIntent) delete session.pendingSteerAfterCancel
        this.removeCancelTarget(session, cancelTarget)
        throw err
      }
      const cancelRec = record(cancelResult)
      const pendingConfirmation = cancelRec.pendingEngineConfirmation === true
      const alreadyEnded = cancelRec.alreadyEnded === true || cancelRec.cancelled === false
      if (!pendingConfirmation && session.pendingSteerAfterCancel === steerIntent) {
        delete session.pendingSteerAfterCancel
        if (alreadyEnded) {
          this.removeCancelTarget(session, cancelTarget)
        } else if (session.running && this.isSessionStillOnCancelTarget(session, cancelTarget)) {
          this.live.closeFollowAfterRemoteStreamClosed(follow, { kind: 'aborted', reason: { kind: 'user' } })
        }
        if (this.embeddedActiveReservations.get(nativeSid)?.runId === targetRunId) {
          this.embeddedActiveReservations.delete(nativeSid)
        }
        const settled = exec.onPromptSettled({
          sessionId: execKey,
          runId: targetRunId,
          ...(target.itemId ? { itemId: target.itemId } : {}),
          ...(target.operationId ? { operationId: target.operationId } : {}),
          outcome: alreadyEnded ? 'completed' : 'cancelled',
        })
        let nextResToDispatch = settled.ok && settled.nextReservedForDispatch ? (settled.nextReservedForDispatch as Record<string, unknown>) : null
        if (!nextResToDispatch && !this.isSessionWaiting(session) && !this.embeddedActiveReservations.has(nativeSid)) {
          const resumeSteered = exec.operate({
            operationId: `steer-resume:${String(params.operationId)}`,
            sessionId: execKey,
            nativeSessionId: nativeSid,
            action: 'resume',
            engineKey,
          })
          if (resumeSteered.ok && resumeSteered.reservedForDispatch) {
            nextResToDispatch = resumeSteered.reservedForDispatch as Record<string, unknown>
          }
        }
        if (nextResToDispatch && !this.isSessionWaiting(session)) {
          await this.dispatchEmbeddedReservation(
            session,
            nextResToDispatch,
            effSignal,
            false,
            follow,
          )
        }
      }
      return {
        ...opRes,
        embeddedHandled: true,
        snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
        brokerManaged: false,
        executorManaged: true,
      }
    }

    if (opRes.reservedForDispatch && session) {
      if (this.isSessionWaiting(session)) {
        const r = opRes.reservedForDispatch as { runId?: string; itemId?: string }
        exec.releaseReservationBeforeWrite({
          sessionId: execKey,
          runId: String(r.runId ?? ''),
          itemId: String(r.itemId ?? ''),
          reason: 'engine_not_ready',
          errorMessage: 'Session waiting on permission confirmation',
        })
        return {
          ...opRes,
          dispatch: { dispatched: false, deferred: true, reason: 'waiting_on_approval' },
          snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
          brokerManaged: false,
          executorManaged: true,
        }
      }
      const disp = await this.dispatchEmbeddedReservation(
        session,
        opRes.reservedForDispatch as Record<string, unknown>,
        effSignal,
        false,
      )
      exec.recordOpDispatchOutcome({
        operationId: String(params.operationId),
        dispatchOutcome: disp.dispatch,
      })
      if (!disp.ok) {
        return {
          ok: false,
          code: disp.code,
          error: disp.error,
          dispatch: disp.dispatch,
          ...(disp.embeddedThrew ? { embeddedThrew: true } : {}),
          snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
          brokerManaged: false,
          executorManaged: true,
        }
      }
      return {
        ...opRes,
        dispatch: disp.dispatch,
        embeddedHandled: true,
        snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
        brokerManaged: false,
        executorManaged: true,
      }
    }

    // Special case: `steer_item` / `enqueue_and_steer` when Host had an active turn started outside embedded reservation
    if ((action === 'steer_item' || action === 'enqueue_and_steer') && session && (session.running || this.isBrokerOwnedActive(session)) && !opRes.sendEngineCancel) {
      const follow = await this.live.ensureFollow(session)
      this.submittingPrompts.delete(session)
      delete session.autoDrainPaused
      const cancelTarget = this.captureAndRecordCancelTarget(session, undefined, follow)
      let cancelResult: unknown
      try {
        cancelResult = await this.client.cancel(session.acpSessionId, effSignal)
      } catch (err) {
        this.removeCancelTarget(session, cancelTarget)
        throw err
      }
      const cancelRec = record(cancelResult)
      if (cancelRec.pendingEngineConfirmation !== true) {
        const alreadyEnded = cancelRec.alreadyEnded === true || cancelRec.cancelled === false
        if (!alreadyEnded && session.running) {
          this.live.closeFollowAfterRemoteStreamClosed(follow, { kind: 'aborted', reason: { kind: 'user' } })
        }
        const resumeAfter = exec.operate({
          operationId: `steer-drain:${String(params.operationId)}`,
          sessionId: execKey,
          nativeSessionId: nativeSid,
          action: 'resume',
          engineKey,
        })
        if (resumeAfter.ok && resumeAfter.reservedForDispatch) {
          await this.dispatchEmbeddedReservation(session, resumeAfter.reservedForDispatch as Record<string, unknown>, effSignal, false, follow)
        }
      }
    }

    return {
      ...opRes,
      embeddedHandled: true,
      snapshot: exec.getSnapshot(execKey, { nativeSessionId: nativeSid, engineKey }),
      brokerManaged: false,
      executorManaged: true,
    }
  }

  private async flushPendingLegacyQueueMigrations(): Promise<void> {
    if (this.flushingLegacyQueueMigrations || this.pendingLegacyQueueMigrations.length === 0) return
    this.flushingLegacyQueueMigrations = true
    try {
      const remaining: typeof this.pendingLegacyQueueMigrations = []
      const migratedSids = new Set<string>()
      for (const item of this.pendingLegacyQueueMigrations) {
        const res = await this.brokerExecutorCall('dsh/executorEnqueue', {
          sessionId: item.rawId,
          engineKey: item.engineKey,
          operationId: item.operationId,
          itemId: item.itemId,
          holdInQueue: true,
          ...(item.seedUnverified ? { seedUnverified: true } : {}),
          payload: item.payload,
        }).catch((): JsonRecord => ({ ok: false }))
        if (res.ok === true) {
          migratedSids.add(item.sid)
        } else {
          remaining.push(item)
        }
      }
      this.pendingLegacyQueueMigrations.length = 0
      this.pendingLegacyQueueMigrations.push(...remaining)
      if (migratedSids.size > 0) {
        for (const sid of migratedSids) {
          if (!remaining.some(r => r.sid === sid)) {
            const snap = this.persistedSessions.get(sid)
            if (snap) {
              delete snap.inFlightQueuedItem
              delete snap.queuedPrompts
            }
          }
        }
        this.durableStore.save({
          version: 1,
          archivedSessionIds: [...this.archivedSessionIds],
          deletedSessionIds: [...this.deletedSessionIds],
          sessions: Object.fromEntries(this.persistedSessions),
        })
      }
    } finally {
      this.flushingLegacyQueueMigrations = false
    }
  }

  private async brokerExecutorCall(
    method: 'dsh/executorSnapshot' | 'dsh/executorEnqueue' | 'dsh/executorOperate',
    params: JsonRecord,
    signal?: AbortSignal,
  ): Promise<JsonRecord> {
    if (this.backend === 'antigravity') return { ok: false, code: 'METHOD_NOT_SUPPORTED', error: 'This conversation uses the client queue.' }
    if (!this.flushingLegacyQueueMigrations && this.pendingLegacyQueueMigrations.length > 0) {
      await this.flushPendingLegacyQueueMigrations()
    }
    const usesHostClient = this.client.isDirectHostClient === true
    if (typeof this.client.call !== 'function' || !usesHostClient) {
      const embeddedRes = await this.invokeEmbeddedExecutor(method, params, signal)
      this.updateQueuedPromptTexts(params, embeddedRes)
      return embeddedRes
    }
    const sid = string(params.sessionId)
    const knownManaged = Boolean((sid && this.brokerManagedSessions.has(sid)) || this.brokerManagedSessions.size > 0)
    try {
      const callParams = { backend: this.backend, ...params }
      const raw = await this.client.call(method, callParams, signal)
      if (isRecord(raw) && (raw.brokerManaged === true || raw.executorManaged === true) && typeof raw.ok === 'boolean') {
        if (sid && raw.ok === true) {
          if (raw.brokerManaged === true) {
            this.brokerManagedSessions.add(sid)
          }
          this.updateQueuedPromptTexts(params, raw)
          const snap = isRecord(raw.snapshot) ? raw.snapshot : null
          const rev = typeof snap?.revision === 'number' && Number.isInteger(snap.revision)
            ? snap.revision
            : (typeof raw.revision === 'number' && Number.isInteger(raw.revision) ? raw.revision : undefined)
          if (rev !== undefined && (method === 'dsh/executorEnqueue' || method === 'dsh/executorOperate')) {
            const sess = this.sessions.get(sid) ?? [...this.sessions.values()].find(s => s.acpSessionId === sid)
            if (sess && (sess.lastExecutorRevision === undefined || rev > sess.lastExecutorRevision)) {
              sess.lastExecutorRevision = rev
              this.publishWorkspaceBaseline()
            }
          }
        }
        return raw
      }
      // Only standalone mock `AcpClientLike` harnesses in unit tests (`!usesHostClient`) without
      // `AntigravityEngineHost` delegate to the embedded `SessionExecutor`; production Host client never falls back.
      if (!usesHostClient && !knownManaged && isRecord(raw) && (raw.brokerAvailable === false || Object.keys(raw).length === 0)) {
        const embeddedRes = await this.invokeEmbeddedExecutor(method, params, signal)
        this.updateQueuedPromptTexts(params, embeddedRes)
        return embeddedRes
      }
      return {
        ok: false,
        brokerManaged: true,
        code: isRecord(raw) && typeof raw.code === 'string' ? raw.code : 'BROKER_UNREACHABLE',
        error: isRecord(raw) && typeof raw.error === 'string'
          ? raw.error
          : '与源机托管服务连接中断或超时，原有托管队列保持不变，请稍后重试。',
      }
    } catch (err) {
      if (isRecord(err) && err.embeddedThrew === true) throw err
      const errCode = isRecord(err) ? string(err.code) : undefined
      const errMsg = err instanceof Error ? err.message : '与源机托管服务连接中断或超时，原有托管队列保持不变，请稍后重试。'
      return {
        ok: false,
        brokerManaged: true,
        code: errCode ?? 'BROKER_TIMEOUT',
        error: errMsg,
      }
    }
  }

  private deriveDirectAcpHonestStatus(session: AcpSessionState, queuePausedOverride?: boolean): string {
    const label = acpBackendLabel(this.backend)
    const cap = `${label} 会话 · 不支持跨重启状态感知`
    if (this.isSessionWaiting(session)) return `${cap}（当前：等待权限确认）`
    if (session.running) return `${cap}（当前：执行中）`
    if (session.backgroundWait?.tasks.length) return `${cap}（当前：等待后台任务）`
    if (queuePausedOverride ?? session.autoDrainPaused) return `${cap}（当前：队列已暂停）`
    return `${cap}（当前：空闲）`
  }

  private mapBrokerOperateFailure(res: JsonRecord, fallbackMessage: string): unknown {
    const code = string(res.code) ?? 'EXECUTOR_ERROR'
    const msg = string(res.error) ?? fallbackMessage
    if (code === 'QUEUE_FULL') return failure('rate-limited', msg)
    if (code === 'VERSION_CONFLICT') return failure('hhpi/queue-changed', msg)
    if (code === 'SESSION_BUSY') return failure('session-busy', msg)
    if (code === 'RUN_ID_MISMATCH' || code === 'CANCEL_TARGET_MISMATCH') return failure('turn-mismatch', msg)
    if (code === 'ITEM_NOT_FOUND' || code === 'ITEM_NOT_EDITABLE' || code === 'ITEM_NOT_REMOVABLE' || code === 'ITEM_NOT_QUEUED') {
      return failure('queue-item-not-found', msg)
    }
    if (code === 'UNVERIFIED_HEAD_BLOCKING') return failure('unverified-head-blocking', msg)
    if (code === 'CONFIRMED_RECEIVED_STILL_RUNNING') return failure('confirmed-received-still-running', msg)
    if (code === 'ITEM_NOT_UNVERIFIED') return failure('item-not-unverified', msg)
    if (code === 'CONTROL_UNSUPPORTED') return failure('acp-external-turn', msg)
    return failure(code.toLowerCase(), msg)
  }

  private formatBrokerQueueRow(sessionId: string, row: JsonRecord): JsonRecord {
    const payload = record(row.payload)
    const rawStructured = Array.isArray(payload.structuredInput) && payload.structuredInput.length > 0
      ? payload.structuredInput
      : null
    const structuredInput = rawStructured
      ? rawStructured.flatMap(part => {
          const clone = structuredClone(part)
          if (isRecord(clone) && clone.type === 'text' && typeof clone.text === 'string') {
            const cleaned = stripAgyImageReferences(clone.text).trim()
            if (!cleaned && rawStructured.length > 1) return []
            clone.text = cleaned
          }
          return [clone]
        })
      : null
    const promptBlocks = Array.isArray(payload.prompt) ? payload.prompt : []
    const id = string(row.itemId) ?? ''
    const imageBlocks: Array<{ type: 'image'; path?: string; attachment?: JsonRecord }> = []
    let imageIdx = 0
    const imagePrefix = 'agy-image'
    for (const raw of promptBlocks) {
      const part = record(raw)
      if (part.type === 'image' && typeof part.data === 'string' && part.data.length > 0) {
        const mimeType = (string(part.mimeType) ?? 'image/png') as AcpImage['mimeType']
        const ext = mimeType === 'image/jpeg' ? 'jpg' : (mimeType.includes('/') ? mimeType.slice(mimeType.indexOf('/') + 1) : 'png')
        const stableId = `${id.replace(/[^a-zA-Z0-9._-]+/g, '_')}-${imageIdx++}`
        imageBlocks.push(acpImageContent({ type: 'image', mimeType, data: part.data }, `${imagePrefix}:queue-${stableId}.${ext}`) as { type: 'image'; attachment?: JsonRecord })
      } else if (part.type === 'image_ref' && typeof part.path === 'string' && part.path.length > 0) {
        const mimeType = (string(part.mimeType) ?? 'image/png') as AcpImage['mimeType']
        const ext = mimeType === 'image/jpeg' ? 'jpg' : (mimeType.includes('/') ? mimeType.slice(mimeType.indexOf('/') + 1) : 'png')
        const stableId = string(part.attachmentId) ?? `${imagePrefix}:queue-${id.replace(/[^a-zA-Z0-9._-]+/g, '_')}-${imageIdx++}.${ext}`
        imageBlocks.push({
          type: 'image',
          path: part.path,
          attachment: {
            attachmentId: stableId,
            mimeType,
            mediaType: mimeType,
            ...(typeof part.bytes === 'number' ? { bytes: part.bytes } : {}),
            ...(typeof part.width === 'number' && part.width > 0 ? { width: part.width } : {}),
            ...(typeof part.height === 'number' && part.height > 0 ? { height: part.height } : {}),
          },
        })
      }
    }
    if (imageBlocks.length > 0) this.cacheImageAttachments(sessionId, imageBlocks)
    const presentationImages = imageBlocks.flatMap(block => block.attachment ? [{ type: 'image', attachment: block.attachment }] : [])
    const rawInput = structuredInput ?? promptBlocks.flatMap(raw => {
      const part = record(raw)
      if (part.type === 'text') {
        const cleaned = stripAgyImageReferences(string(part.text) ?? '').trim()
        return cleaned ? [{ type: 'text', text: cleaned, text_elements: [] }] : []
      }
      if (part.type === 'image' && typeof part.data === 'string') {
        const mime = string(part.mimeType) ?? 'image/png'
        return [{ type: 'image', url: `data:${mime};base64,${part.data}` }]
      }
      if (part.type === 'image_ref' && typeof part.path === 'string') {
        return [{
          type: 'image_ref',
          path: part.path,
          mimeType: string(part.mimeType) ?? 'image/png',
          ...(typeof part.attachmentId === 'string' ? { attachmentId: part.attachmentId } : {}),
          ...(typeof part.bytes === 'number' ? { bytes: part.bytes } : {}),
        }]
      }
      return [structuredClone(part)]
    })
    const state = string(row.state) ?? 'queued'
    const clientUserMessageId = string(row.operationId) ?? id
    const textPreview = stripAgyImageReferences(string(payload.text) ?? string(payload.normalizedText) ?? '').trim()
    const input = rawInput.length > 0
      ? rawInput
      : [{ type: 'text', text: textPreview || (payload.hasAttachments === true ? '[图片]' : ''), text_elements: [] }]
    return {
      id,
      clientUserMessageId,
      input,
      ...(presentationImages.length > 0 ? {
        presentationContent: [
          ...(textPreview ? [{ type: 'text', text: textPreview }] : []),
          ...presentationImages,
        ],
      } : {}),
      ...(typeof row.version === 'number' ? { version: row.version } : {}),
      state,
      ...(state === 'unverified' ? {
        hhpiDelivery: 'unverified',
        unverifiedReason: string(row.errorMessage) ?? string(row.errorCode) ?? '未检测到引擎确认或执行产物',
      } : {}),
    }
  }

  private async listQueue(request: JsonRecord, signal?: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    // Unified Single-Writer SQLite `SessionExecutor` projection across all ACP backends!
    const brokerRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
    if (brokerRes.ok !== true || !isRecord(brokerRes.snapshot)) {
      return this.mapBrokerOperateFailure(brokerRes, '与源机托管服务连接中断或超时，原有托管队列保持不变。')
    }
    const isExternalBroker = brokerRes.brokerManaged === true
    const snap = record(brokerRes.snapshot)
    const sess = isRecord(snap.session) ? snap.session : null
    const rawQueue = Array.isArray(snap.queue) ? snap.queue.map(r => record(r)) : []
    const visibleRows = rawQueue.filter(r => r.state === 'queued' || r.state === 'unverified')
    const data = visibleRows.map(r => this.formatBrokerQueueRow(session.sessionId, r))
    const evidenceUnreadable = snap.evidenceUnreadable === true
    const unverifiedRow = evidenceUnreadable
      ? undefined
      : visibleRows.find(r => r.state === 'unverified' && r.canChooseResendOrSkip === true)
    const unverifiedPayload = unverifiedRow ? record(unverifiedRow.payload) : null
    const unverifiedCleanPreview = unverifiedPayload
      ? stripAgyImageReferences(string(unverifiedPayload.text) ?? string(unverifiedPayload.normalizedText) ?? '').trim()
      : ''
    const unverifiedItem = unverifiedRow ? {
      itemId: string(unverifiedRow.itemId) ?? '',
      operationId: string(unverifiedRow.operationId) ?? '',
      version: typeof unverifiedRow.version === 'number' ? unverifiedRow.version : 0,
      previewText: unverifiedCleanPreview || (unverifiedPayload?.hasAttachments === true ? '[图片]' : ''),
      reason: string(unverifiedRow.errorMessage) ?? '上次发出的消息未检测到引擎确认或任何执行产物，请选择继续方式。',
    } : null
    const hasConfirmedReceived = rawQueue.some(r => r.state === 'confirmed_received')
    const failedRow = string(sess?.pauseReason) === 'pre_admission_retry_exhausted'
      ? [...rawQueue].reverse().find(r => r.state === 'failed')
      : undefined
    const failedPayload = failedRow ? record(failedRow.payload) : null
    const failedCleanPreview = failedPayload
      ? stripAgyImageReferences(string(failedPayload.text) ?? string(failedPayload.normalizedText) ?? '').trim()
      : ''
    const lastFailedItem = failedRow ? {
      itemId: string(failedRow.itemId) ?? '',
      previewText: failedCleanPreview || (failedPayload?.hasAttachments === true ? '[图片]' : ''),
      errorCode: string(failedRow.errorCode) ?? 'PRE_ADMISSION_RETRY_EXHAUSTED',
      errorMessage: string(failedRow.errorMessage) ?? '上一条排队消息重试耗尽未能送达引擎。',
    } : null
    const queuePaused = Boolean(sess?.autoDrainPaused) || (!isExternalBroker && session.autoDrainPaused === true)
    const pauseReason = string(sess?.pauseReason) ?? (queuePaused ? 'paused' : null)
    return success({
      data,
      nextCursor: null,
      brokerManaged: isExternalBroker,
      executorRevision: typeof snap.revision === 'number' ? snap.revision : 0,
      queuePaused,
      pauseReason,
      honestStatus: isExternalBroker
        ? (string(snap.honestStatus) ?? '空闲')
        : this.deriveDirectAcpHonestStatus(session, queuePaused),
      evidenceUnreadable,
      hasConfirmedReceived,
      ...(lastFailedItem ? { lastFailedItem } : {}),
      availableActions: isRecord(snap.availableActions) ? snap.availableActions : null,
      unverifiedItem,
    })
  }

  private async updateQueueItem(request: JsonRecord, signal?: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    const itemId = requiredString(request.queuedSubmissionId, 'queuedSubmissionId')
    const input = array(request.input)
    const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
    if (snapRes.ok !== true) return this.mapBrokerOperateFailure(snapRes, 'Failed to read source queue.')
    const isExternalBroker = snapRes.brokerManaged === true
    const snap = record(snapRes.snapshot)
    const rawQueue = Array.isArray(snap.queue) ? snap.queue.map(r => record(r)) : []
    const item = rawQueue.find(r => r.itemId === itemId)
    if (!item) return failure('queue-item-not-found', 'This message has already left the source queue.')
    const existingPayload = record(item.payload)
    const existingStructured = Array.isArray(existingPayload.structuredInput) ? existingPayload.structuredInput.map(p => record(p)) : []
    let editedText = ''
    let structuredInput: JsonRecord[] | undefined
    let editedPromptBlocks: JsonRecord[] | undefined
    if (input.length > 0) {
      const incomingHasAttachments = input.some(raw => {
        const t = string(record(raw).type)
        return t === 'file' || t === 'localImage' || t === 'image' || t === 'image_ref'
      })
      const preservedAttachments = !incomingHasAttachments && existingStructured.length
        ? existingStructured.filter(part => part.type === 'file' || part.type === 'localImage' || part.type === 'image' || part.type === 'image_ref').map(part => structuredClone(part))
        : []
      const mergedInput = preservedAttachments.length > 0
        ? [...input.map(raw => structuredClone(record(raw))), ...preservedAttachments]
        : input.map(raw => structuredClone(record(raw)))
      const parsed = await parseInputToContent(mergedInput, this.backend)
      if (!parsed.ok) return failure(parsed.code, parsed.message)
      editedText = extractPromptText(parsed.content) ?? ''
      const rawImages = parsed.content.filter(part => part.type === 'image')
      const rawImageRefs = parsed.content.filter(part => part.type === 'image_ref')
      let parsedImages: ReturnType<typeof parseAcpImage>[] = []
      if (rawImages.length > 0) {
        try {
          parsedImages = rawImages.map(parseAcpImage)
        } catch {
          return failure('attachment-error', 'Invalid or unsupported image attachment.')
        }
      }
      // Preserve both inline `image` AND spooled `image_ref` blocks from existing `payload.prompt` during text-only edits!
      const existingPromptBlocks = Array.isArray(existingPayload.prompt) ? existingPayload.prompt.map(p => record(p)) : []
      const preservedPromptImages = !incomingHasAttachments && parsedImages.length === 0 && rawImageRefs.length === 0
        ? existingPromptBlocks.filter(part =>
            (part.type === 'image' && typeof part.data === 'string')
            || (part.type === 'image_ref' && typeof part.path === 'string'),
          ).map(part => structuredClone(part))
        : []
      editedPromptBlocks = [
        ...(editedText ? [{ type: 'text', text: editedText }] : []),
        ...parsedImages.map(image => ({ type: 'image', mimeType: image.mimeType, data: image.data })),
        ...rawImageRefs,
        ...preservedPromptImages,
      ]
      const hasStructuredRefs = mergedInput.some(raw => {
        const t = string(record(raw).type)
        return t === 'skill' || t === 'mention' || t === 'localImage' || t === 'file' || t === 'image' || t === 'image_ref'
      })
      const textBlockCount = mergedInput.filter(raw => string(record(raw).type) === 'text').length
      if (hasStructuredRefs || textBlockCount > 1) {
        const projectedPreservedImages = preservedPromptImages.map(part =>
          part.type === 'image_ref'
            ? structuredClone(part)
            : ({
                type: 'image',
                url: `data:${string(part.mimeType) ?? 'image/png'};base64,${string(part.data) ?? ''}`,
              }),
        )
        structuredInput = [...mergedInput, ...projectedPreservedImages]
      } else {
        structuredInput = []
      }
    }
    const hasRetainedAttachments =
      (Array.isArray(editedPromptBlocks) && editedPromptBlocks.some(block => {
        const bt = string(record(block).type)
        return bt === 'image' || bt === 'image_ref'
      }))
      || (Array.isArray(structuredInput) && structuredInput.some(raw => {
        const t = string(record(raw).type)
        return t === 'image' || t === 'image_ref' || t === 'localImage' || t === 'file'
      }))
    if (!editedText.trim() && !hasRetainedAttachments) return failure('bad-request', 'Enter text for this queued message.')
    if (isExternalBroker && (typeof request.expectedVersion !== 'number' || !Number.isInteger(request.expectedVersion))) {
      return failure('expected-version-required', 'Editing a Broker-managed queued message requires expectedVersion from the viewed queue snapshot.')
    }
    const effectiveExpectedVersion = typeof request.expectedVersion === 'number' && Number.isInteger(request.expectedVersion)
      ? request.expectedVersion
      : (typeof item.version === 'number' ? item.version : 1)
    const opId = string(request.operationId) ?? crypto.randomUUID()
    const opRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: opId,
      action: 'edit',
      itemId,
      expectedVersion: effectiveExpectedVersion,
      patch: {
        text: editedText,
        ...(editedPromptBlocks && editedPromptBlocks.length > 0 ? { prompt: editedPromptBlocks } : {}),
        ...(structuredInput !== undefined ? { structuredInput } : {}),
      },
    }, signal)
    if (!opRes || opRes.ok !== true) return this.mapBrokerOperateFailure(opRes ?? {}, 'Failed to update queued message.')
    return success({ updated: true })
  }

  private async deleteQueueItem(request: JsonRecord, signal?: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    const itemId = requiredString(request.queuedSubmissionId, 'queuedSubmissionId')
    const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
    if (snapRes.ok !== true) return this.mapBrokerOperateFailure(snapRes, 'Failed to read source queue.')
    const isExternalBroker = snapRes.brokerManaged === true
    const snap = record(snapRes.snapshot)
    const rawQueue = Array.isArray(snap.queue) ? snap.queue.map(r => record(r)) : []
    const item = rawQueue.find(r => r.itemId === itemId && r.state === 'queued')
    if (!item) return success({ deleted: false })
    if (isExternalBroker && (typeof request.expectedVersion !== 'number' || !Number.isInteger(request.expectedVersion))) {
      return failure('expected-version-required', 'Removing a Broker-managed queued message requires expectedVersion from the viewed queue snapshot.')
    }
    const effectiveExpectedVersion = typeof request.expectedVersion === 'number' && Number.isInteger(request.expectedVersion)
      ? request.expectedVersion
      : (typeof item.version === 'number' ? item.version : 1)
    const opId = string(request.operationId) ?? crypto.randomUUID()
    const opRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: opId,
      action: 'remove',
      itemId,
      expectedVersion: effectiveExpectedVersion,
    }, signal)
    if (!opRes || opRes.ok !== true) return this.mapBrokerOperateFailure(opRes ?? {}, 'Failed to remove queued message.')
    return success({ deleted: true })
  }

  private async pauseQueue(request: JsonRecord, signal?: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    const opId = string(request.operationId) ?? crypto.randomUUID()
    const brokerRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: opId,
      action: 'pause',
      ...(typeof request.expectedRevision === 'number' ? { expectedRevision: request.expectedRevision } : {}),
    }, signal)
    if (brokerRes.ok !== true) return this.mapBrokerOperateFailure(brokerRes, 'Failed to pause queue.')
    if (brokerRes.brokerManaged !== true) {
      session.autoDrainPaused = true
      this.persistDurableState(session.sessionId)
    }
    return success({ paused: true, brokerManaged: brokerRes.brokerManaged === true })
  }

  private async resumeQueue(request: JsonRecord, signal?: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    if (![...this.follows].some(f => f.sessionId === session.sessionId)) {
      await this.live.ensureFollow(session).catch(() => undefined)
    }
    const opId = string(request.operationId) ?? crypto.randomUUID()
    const brokerRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: opId,
      action: 'resume',
      ...(typeof request.expectedRevision === 'number' ? { expectedRevision: request.expectedRevision } : {}),
    }, signal)
    if (brokerRes.ok !== true) return this.mapBrokerOperateFailure(brokerRes, 'Failed to resume queue.')
    if (brokerRes.brokerManaged !== true) {
      delete session.autoDrainPaused
      this.persistDurableState(session.sessionId)
    }
    return success({
      resumed: true,
      dispatchedItemId: string(brokerRes.dispatchedItemId) ?? null,
      brokerManaged: brokerRes.brokerManaged === true,
    })
  }

  private async resolveUnverifiedQueueItem(request: JsonRecord, signal?: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    const itemId = requiredString(request.itemId ?? request.queuedSubmissionId, 'itemId')
    const rawChoice = string(request.choice) ?? string(request.resolution)
    const choice = rawChoice === 'resend' || rawChoice === 'resend_copy'
      ? 'resend_copy'
      : rawChoice === 'skip' || rawChoice === 'skip_and_continue'
        ? 'skip_and_continue'
        : undefined
    if (!choice) return failure('bad-request', 'choice must be resend_copy or skip_and_continue.')
    const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
    if (snapRes.ok !== true) return this.mapBrokerOperateFailure(snapRes, 'Failed to read source queue.')
    const isExternalBroker = snapRes.brokerManaged === true
    const snap = record(snapRes.snapshot)
    const rawQueue = Array.isArray(snap.queue) ? snap.queue.map(r => record(r)) : []
    const item = rawQueue.find(r => r.itemId === itemId)
    if (!item || item.state !== 'unverified') {
      return failure('item-not-unverified', 'This queued item is no longer awaiting unverified resolution.')
    }
    // P0 #3: Display and write share the exact same verified-absent precondition!
    if (item.canChooseResendOrSkip !== true) {
      return failure('evidence-incomplete', '源机证据尚未核实完成或暂不可读，暂不允许重发或跳过。')
    }
    if (isExternalBroker && (typeof request.expectedVersion !== 'number' || !Number.isInteger(request.expectedVersion))) {
      return failure('expected-version-required', 'Resolving an unverified queue item requires expectedVersion from the viewed queue snapshot.')
    }
    const effectiveExpectedVersion = typeof request.expectedVersion === 'number' && Number.isInteger(request.expectedVersion)
      ? request.expectedVersion
      : (typeof item.version === 'number' ? item.version : 1)
    const opId = string(request.operationId) ?? crypto.randomUUID()
    if (choice === 'resend_copy' && ![...this.follows].some(f => f.sessionId === session.sessionId)) {
      await this.live.ensureFollow(session).catch(() => undefined)
    }
    const opRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: opId,
      action: 'resolve_unverified',
      itemId,
      expectedVersion: effectiveExpectedVersion,
      choice,
      ...(typeof request.resendOperationId === 'string' ? { resendOperationId: request.resendOperationId } : {}),
      ...(typeof request.resendItemId === 'string' ? { resendItemId: request.resendItemId } : {}),
    }, signal)
    if (!opRes || opRes.ok !== true) return this.mapBrokerOperateFailure(opRes ?? {}, 'Failed to resolve unverified item.')
    return success({ resolved: true, choice, brokerManaged: isExternalBroker })
  }

  private async startQueueItem(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    const rawOpId = typeof request.operationId === 'string' && request.operationId.length > 0
      ? request.operationId
      : undefined
    const buildStartOpKey = (opId: string): string => `${opId}:start`
    const isIrreversibleOutcome = (o: JsonRecord | null): boolean => Boolean(
      o && (o.irreversible === true || o.reason === 'post_claim_write_error'),
    )
    const isAlreadySettledOutcome = (o: JsonRecord | null): boolean => Boolean(
      o && (o.alreadySettled === true || o.reason === 'already_settled_reconciled'),
    )
    const isAlreadyClaimedOutcome = (o: JsonRecord | null): boolean => Boolean(
      o && (o.alreadyClaimed === true || o.reason === 'already_claimed'),
    )
    const PRE_WRITE_REJECTED_REASONS = new Set([
      'engine_not_ready',
      'engine_not_started',
      'not_reserved',
      'item_not_found',
      'queue_item_not_found',
      'operation_id_conflict',
      'session_load_failed',
      'waiting_on_approval',
    ])
    const classifyStartOutcome = (o: JsonRecord | null): (
      | { kind: 'started'; deferred?: true; alreadySettled?: true }
      | { kind: 'already_claimed'; existingReceiptState?: string }
      | { kind: 'pre_write_rejected'; reason: string }
      | { kind: 'indeterminate'; reason?: string }
    ) => {
      if (!o || isIrreversibleOutcome(o)) {
        return { kind: 'indeterminate', ...(typeof o?.reason === 'string' ? { reason: o.reason } : {}) }
      }
      if (isAlreadySettledOutcome(o)) return { kind: 'started', alreadySettled: true }
      if (isAlreadyClaimedOutcome(o)) {
        return {
          kind: 'already_claimed',
          ...(typeof o.existingReceiptState === 'string' ? { existingReceiptState: o.existingReceiptState } : {}),
        }
      }
      if (o.deferred === true) return { kind: 'started', deferred: true }
      if (o.dispatched === true) return { kind: 'started' }
      if (typeof o.reason === 'string' && PRE_WRITE_REJECTED_REASONS.has(o.reason)) {
        return { kind: 'pre_write_rejected', reason: o.reason }
      }
      return { kind: 'indeterminate', ...(typeof o.reason === 'string' ? { reason: o.reason } : {}) }
    }
    if (request.lookupOnly === true) {
      if (!rawOpId) return success({ found: false })
      const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', {
        sessionId: session.acpSessionId,
        lookupOperationId: buildStartOpKey(rawOpId),
      }, signal)
      if (!snapRes || snapRes.ok !== true) return success({ found: false })
      const lookup = isRecord(snapRes.operationLookup) ? snapRes.operationLookup : null
      if (!lookup || lookup.found !== true) return success({ found: false })
      const cls = classifyStartOutcome(isRecord(lookup.dispatchOutcome) ? lookup.dispatchOutcome : null)
      if (cls.kind === 'started') {
        return success({
          found: true,
          started: true,
          ...(cls.deferred ? { deferred: true } : {}),
          ...(cls.alreadySettled ? { alreadySettled: true } : {}),
          replayed: true,
        })
      }
      if (cls.kind === 'already_claimed') {
        return success({
          found: true,
          started: false,
          alreadyClaimed: true,
          ...(cls.existingReceiptState ? { existingReceiptState: cls.existingReceiptState } : {}),
          reason: 'already_claimed',
        })
      }
      if (cls.kind === 'pre_write_rejected') {
        return success({ found: true, started: false, preWriteRejected: true, reason: cls.reason })
      }
      return success({ found: true, indeterminate: true, ...(cls.reason ? { reason: cls.reason } : {}) })
    }

    const itemId = requiredString(request.queuedSubmissionId, 'queuedSubmissionId')
    let effectiveExpectedVersion = typeof request.expectedVersion === 'number' && Number.isInteger(request.expectedVersion)
      ? request.expectedVersion
      : undefined
    if (effectiveExpectedVersion === undefined) {
      const probe = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
      if (probe.ok !== true) return this.mapBrokerOperateFailure(probe, 'Failed to read source queue.')
      if (probe.brokerManaged === true) {
        return failure('expected-version-required', 'Starting a Broker-managed queued message requires expectedVersion from the viewed queue snapshot.')
      }
      if (this.transcriptMutations.has(session) || this.isSessionBusyForSurgery(session)) {
        return failure('session-busy', 'The source is no longer idle. Its queued messages were kept.')
      }
      const rawQueue = Array.isArray(record(probe.snapshot).queue) ? (record(probe.snapshot).queue as unknown[]) : []
      const matched = rawQueue.map(r => record(r)).find(r => r.itemId === itemId && r.state === 'queued')
      if (!matched) return failure('queue-item-not-found', 'This message has already left the source queue.')
      effectiveExpectedVersion = typeof matched.version === 'number' ? matched.version : 1
    } else if (!this.brokerManagedSessions.has(session.acpSessionId) && (this.transcriptMutations.has(session) || this.isSessionBusyForSurgery(session))) {
      return failure('session-busy', 'The source is no longer idle. Its queued messages were kept.')
    }

    const baseOpId = rawOpId ?? crypto.randomUUID()
    if (![...this.follows].some(f => f.sessionId === session.sessionId)) {
      await this.live.ensureFollow(session).catch(() => undefined)
    }
    const startRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: buildStartOpKey(baseOpId),
      action: 'start_item',
      itemId,
      expectedVersion: effectiveExpectedVersion,
    }, signal)
    if (startRes.ok !== true) {
      if (startRes.embeddedThrew === true) {
        throw Object.assign(new Error(string(startRes.error) ?? 'Failed to start queued message.'), {
          code: string(startRes.code) ?? 'ACP_PROMPT_FAILED',
        })
      }
      return this.mapBrokerOperateFailure(startRes, 'Failed to start queued message.')
    }
    if (startRes.replayed === true) {
      const cls = classifyStartOutcome(isRecord(startRes.dispatchOutcome) ? startRes.dispatchOutcome : null)
      if (cls.kind === 'started') {
        return success({
          started: true,
          ...(cls.deferred ? { deferred: true } : {}),
          ...(cls.alreadySettled ? { alreadySettled: true } : {}),
          replayed: true,
        })
      }
      if (cls.kind === 'already_claimed') {
        return failure('operation-already-dispatched', '原消息已有源机收据记录，本次重复启动已拒绝，当前队列项不再处于排队状态，请刷新查看最新状态。')
      }
      if (cls.kind === 'pre_write_rejected') {
        return failure('engine-not-ready', '源机引擎尚未就绪或首次派发未成功，排队消息已保留，请刷新后重试。')
      }
      return failure('outcome-unknown', '无法确认该排队消息是否已写出到源机引擎，请刷新状态后核查。')
    }
    const dispatchInfo = isRecord(startRes.dispatch) ? startRes.dispatch : null
    if (!dispatchInfo) {
      return failure('start-not-claimed', '未能领取该排队消息，消息已保留，请刷新后重试。')
    }
    const cls = classifyStartOutcome(dispatchInfo)
    if (cls.kind === 'started') {
      return success({
        started: true,
        ...(cls.deferred ? { deferred: true } : {}),
        ...(cls.alreadySettled ? { alreadySettled: true } : {}),
      })
    }
    if (cls.kind === 'already_claimed') {
      return failure('operation-already-dispatched', '原消息已有源机收据记录，本次重复启动已拒绝，当前队列项不再处于排队状态，请刷新查看最新状态。')
    }
    if (cls.kind === 'pre_write_rejected') {
      return failure('engine-not-ready', '源机引擎尚未就绪，排队消息已保留，请稍后重试。')
    }
    return failure('outcome-unknown', '写入源机引擎时发生异常或状态未明，无法确认是否已收到，请刷新状态后核查。')
  }

  private resolveActiveTurnId(session: AcpSessionState): string | undefined {
    if (this.backend === 'antigravity') return session.activeTurnId
    const phase = this.syncTurnPhase(session)
    return phase.kind === 'idle' ? undefined : phase.turnId
  }

  private async steerQueueItem(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const session = this.resolveQueueSession(request)
    if (!session) return failure('session-not-found', 'The Session was not found.')
    const itemId = requiredString(request.queuedSubmissionId, 'queuedSubmissionId')
    if (!session.running && !this.isSessionWaiting(session) && !this.isBrokerOwnedActive(session)) {
      if (this.backend === 'antigravity'
        && (!session.hydrated || hasInFlightTranscriptTurn(session.events))) {
        await this.sourceSnapshot(session.acpSessionId).catch(() => undefined)
      }
      const transcriptInFlight = !session.running
        && this.backend === 'antigravity'
        && hasInFlightTranscriptTurn(session.events)
      if (transcriptInFlight && !this.isBrokerOwnedActive(session)) {
        this.ensureExternalDrainWatcher(session)
        return failure('acp-external-turn', '当前回合由外部终端进程运行，无法跨进程中断；队列顺序已保持不变，将在本轮结束后继续排队执行。')
      }
    }
    const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
    if (snapRes.ok !== true) return this.mapBrokerOperateFailure(snapRes, 'Failed to read source queue.')
    const isExternalBroker = snapRes.brokerManaged === true
    const snap = record(snapRes.snapshot)
    const rawQueue = Array.isArray(snap.queue) ? snap.queue.map(r => record(r)) : []
    if (rawQueue.some(r => r.state === 'unverified' || r.state === 'confirmed_received')) {
      return failure('unverified-head-blocked', 'An unverified or in-flight queue item must be resolved before steering another message.')
    }
    if (!isExternalBroker && (session.running || this.isBrokerOwnedActive(session)) && !this.isSessionWaiting(session)) {
      await this.live.ensureFollow(session)
    }
    const requestedTurnId = string(request.expectedTurnId)?.trim() || undefined
    let pinnedExpectedRunId: string | undefined
    let pinnedExpectedOperationId: string | undefined
    if (requestedTurnId !== undefined) {
      const activeTurnId = this.resolveActiveTurnId(session)
      if (!activeTurnId && !this.isSessionWaiting(session)) return failure('turn-not-active', 'No active turn is running to steer.')
      if (!activeTurnId || (requestedTurnId !== activeTurnId && requestedTurnId !== session.acpSessionId)) {
        return failure('turn-mismatch', `Expected active turn ${requestedTurnId}, but current turn is ${activeTurnId ?? 'unknown'}.`)
      }
      pinnedExpectedRunId = session.activeExecutorRunId
      pinnedExpectedOperationId = session.activeOperationId
      if (!pinnedExpectedRunId && !pinnedExpectedOperationId) {
        const snapSess = isRecord(snap.session) ? snap.session : null
        if (snapSess && (snapSess.phase === 'running' || snapSess.phase === 'waiting_background')) {
          pinnedExpectedRunId = string(snapSess.activeRunId)
          pinnedExpectedOperationId = string(snapSess.activeOperationId)
          if (pinnedExpectedRunId) session.activeExecutorRunId = pinnedExpectedRunId
          if (pinnedExpectedOperationId) session.activeOperationId = pinnedExpectedOperationId
        }
      }
      if (!pinnedExpectedRunId && !pinnedExpectedOperationId && isExternalBroker && !this.isSessionWaiting(session)) {
        return failure('turn-not-active', 'No active turn run identity is available to steer.')
      }
    }
    const item = rawQueue.find(r => r.itemId === itemId && r.state === 'queued')
    if (!item) return failure('queue-item-not-found', 'This message has already left the source queue.')
    if (isExternalBroker && (typeof request.expectedVersion !== 'number' || !Number.isInteger(request.expectedVersion))) {
      return failure('expected-version-required', 'Steering a Broker-managed queued message requires expectedVersion from the viewed queue snapshot.')
    }
    const effectiveExpectedVersion = typeof request.expectedVersion === 'number' && Number.isInteger(request.expectedVersion)
      ? request.expectedVersion
      : (typeof item.version === 'number' ? item.version : 1)
    const baseOpId = string(request.operationId) ?? crypto.randomUUID()
    const steerRes = await this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: `${baseOpId}:steer`,
      action: 'steer_item',
      itemId,
      expectedVersion: effectiveExpectedVersion,
      ...(pinnedExpectedRunId ? { expectedRunId: pinnedExpectedRunId } : {}),
      ...(pinnedExpectedOperationId ? { expectedOperationId: pinnedExpectedOperationId } : {}),
    }, signal)
    if (!steerRes || steerRes.ok !== true) {
      return this.mapBrokerOperateFailure(steerRes ?? {}, 'Failed to steer queued message.')
    }
    return success({ steered: true })
  }

  private ensureExternalDrainWatcher(session: AcpSessionState): void {
    if (this.backend === 'antigravity') return
    if (this.closed || this.brokerManagedSessions.has(session.acpSessionId) || this.externalDrainTimers.has(session.sessionId)) return
    let inFlight = false
    const timer = setInterval(() => {
      if (this.closed || this.brokerManagedSessions.has(session.acpSessionId) || this.sessions.get(session.sessionId) !== session
        || (session.running && !session.pendingEndTurnOnBackgroundDrain) || session.autoDrainPaused) {
        clearInterval(timer)
        this.externalDrainTimers.delete(session.sessionId)
        return
      }
      if (inFlight) return
      inFlight = true
      void this.sourceSnapshot(session.acpSessionId).then(async () => {
        if (this.closed || this.sessions.get(session.sessionId) !== session) return
        if (this.pruneSettledBackgroundWaitFromEvents(session)) return
        const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }).catch(() => null)
        const rawQueue = snapRes && isRecord(snapRes.snapshot) && Array.isArray(snapRes.snapshot.queue) ? snapRes.snapshot.queue : []
        const hasQueued = rawQueue.some((r: unknown) => isRecord(r) && r.state === 'queued')
        if (!hasQueued) {
          clearInterval(timer)
          this.externalDrainTimers.delete(session.sessionId)
          return
        }
        const readyToDrain = !session.running
          && !session.autoDrainPaused
          && !session.backgroundWait?.tasks.length
          && session.pendingEndTurnOnBackgroundDrain !== true
          && !session.dbNotFullyIdle
          && !this.brokerManagedSessions.has(session.acpSessionId)
          && !this.isBrokerOwnedActive(session)
          && !hasInFlightTranscriptTurn(session.events)
        if (!readyToDrain) return
        const follow = await this.live.ensureFollow(session)
        if (!session.running && !session.autoDrainPaused) this.drainQueuedPrompt(session, follow)
      }).catch(() => undefined).finally(() => { inFlight = false })
    }, 1_000)
    timer.unref?.()
    this.externalDrainTimers.set(session.sessionId, timer)
  }

  private drainQueuedPrompt(session: AcpSessionState, _follow: FollowState): boolean {
    if (this.backend === 'antigravity') return false
    if (this.closed || this.sessions.get(session.sessionId) !== session
      || this.transcriptMutations.has(session) || this.isSessionWaiting(session)) return false
    if (this.brokerManagedSessions.has(session.acpSessionId)) return false
    if (!session.running) {
      const nextRes = this.settleOrphanedEmbeddedReservation(session, 'completed')
      if (nextRes) {
        void this.dispatchEmbeddedReservation(session, nextRes, new AbortController().signal, false, _follow).catch(() => undefined)
        return true
      }
    }
    if (!this.hasEmbeddedQueuedItems(session)) return false
    void this.brokerExecutorCall('dsh/executorOperate', {
      sessionId: session.acpSessionId,
      operationId: `autodrain:${crypto.randomUUID()}`,
      action: 'resume',
    }).catch(() => undefined)
    return true
  }

  private validateResumeBackgroundRequest(session: AcpSessionState, requestId?: string): string | undefined {
    if (!requestId?.startsWith('resume-bg:')) return undefined
    const targetPrefix = `resume-bg:${session.acpSessionId}:`
    const requestedId = requestId.startsWith(targetPrefix) ? requestId.slice(targetPrefix.length) : ''
    const currentIb = session.interruptedBackground && !session.interruptedBackground.dismissed && session.interruptedBackground.tasks.length > 0
      ? session.interruptedBackground
      : undefined
    if (!requestedId || requestedId === 'latest' || !currentIb) {
      return 'This interrupted background task was already resolved or superseded.'
    }
    const expectedInterruptionId = currentIb.interruptionId ?? `${currentIb.turn}:${currentIb.updatedAt ?? currentIb.interruptedAt}`
    if (requestedId !== expectedInterruptionId) {
      return 'A newer interruption occurred; please review before resuming.'
    }
    return undefined
  }

  private async startPrompt(session: AcpSessionState, prompt: AcpPromptSubmission, signal: AbortSignal, follow: FollowState): Promise<void> {
    const { sessionId } = session
    const { text, images, imageBlocks, requestId } = prompt
    const staleResumeReason = this.validateResumeBackgroundRequest(session, requestId)
    if (staleResumeReason !== undefined) {
      throw Object.assign(new Error(staleResumeReason), { code: 'INTERRUPTION_STALE' })
    }
    // Capture exact instance-scoped interruption identity (processId@startedAt + interruptedAt) BEFORE awaiting client.prompt()
    // so a newer interruption B (even with the same swarm name like swarm:review!) is NEVER wiped when resume A resolves!
    const confirmedResumeScope = requestId?.startsWith('resume-bg:') && session.interruptedBackground
      ? {
          interruptionId: session.interruptedBackground.interruptionId
            ?? `${session.interruptedBackground.turn}:${session.interruptedBackground.updatedAt ?? session.interruptedBackground.interruptedAt}`,
          interruptedAt: session.interruptedBackground.interruptedAt,
          taskKeys: session.interruptedBackground.tasks.map(t => `${t.processId}@${t.startedAt ?? 0}`),
          taskIds: session.interruptedBackground.tasks.map(t => t.processId),
        }
      : undefined
    const legacyResumeCutoff = requestId?.startsWith('resume-bg-legacy:')
      ? (() => {
          const suffix = requestId.split(':').pop() ?? ''
          const parsed = Number(suffix)
          return Number.isFinite(parsed) && parsed > 0 ? parsed : Date.now()
        })()
      : undefined
    const continuing = session.running
    if (!continuing && session.committedDiskCount === undefined && session.hydrated && !session.staleHistory && session.events.length > 0) {
      this.recordCommittedDiskAnchor(session, session.events)
    }
    session.promptBaseLength = session.events.length
    delete session.failedTail
    delete session.autoDrainPaused
    delete session.pendingEndTurnOnBackgroundDrain
    session.dbNotFullyIdle = false
    session.running = true
    session.lastPromptStartedAt = Date.now()
    this.submittingPrompts.set(session, prompt)
    let runId = ''
    try {
      session.updatedAt = Date.now()
      const nextTurn = this.computeNextTurnNumber(session, follow)
      runId = `run:${nextTurn}:${++this.promptRunSeq}`
      follow.turn = nextTurn
      follow.activeRunId = runId
      session.turnCounter = nextTurn
      session.activeTurnId = `turn:${session.turnCounter}`
      session.activeRunId = runId
      session.activeRequestId = requestId
      const brokerOperationId = requestId || runId
      session.activeOperationId = brokerOperationId
      // Keep older canceled targets (< nextTurn) so late/duplicate cancel receipts for turn N
      // are strictly attributed to turn N and NEVER bleed onto newly started turn N+1.
      if (session.canceledTurnTargets?.length) {
        session.canceledTurnTargets = session.canceledTurnTargets.filter(t => t.turn < nextTurn).slice(-8)
        if (session.canceledTurnTargets.length === 0) delete session.canceledTurnTargets
      }
      follow.stepOpen = true
      follow.turnHasLiveContent = false
      this.live.pushEvent(follow, 'turn/start', { turn: follow.turn, turnId: session.activeTurnId })
      this.live.pushEvent(follow, 'step/start', { turn: follow.turn, step: 1 })
      this.live.pushEvent(follow, 'user/message', {
        id: `user:${Date.now()}`,
        role: 'user',
        content: [...(text ? [{ type: 'text', text }] : []), ...imageBlocks],
        source: requestId ? { kind: 'user', rpcId: requestId } : { kind: 'user' },
      })
      this.titles.applyPrompt(session, text)
      session.blank = false
      session.hydrated = true
      if (!continuing) this.events.emitRemoteEvent('api-session/status', [sessionId, true])
      this.publishWorkspaceBaseline()
      await this.flushPendingModelUpstream(sessionId, session.acpSessionId)
      const prelude = session.forkContextPrelude
      const wireText = prelude ? (text ? `${prelude}\n\n[Current user message]\n${text}` : prelude) : (text ?? '')
      if (this.client.isDirectHostClient === true && typeof this.client.call === 'function') {
        const wireParams = {
          sessionId: session.acpSessionId,
          backend: this.backend,
          _brokerTurn: follow.turn,
          ...(brokerOperationId ? { _brokerOperationId: brokerOperationId } : {}),
          prompt: [...(wireText.length > 0 ? [{ type: 'text', text: wireText }] : []), ...images],
        }
        await this.client.call('session/prompt', wireParams, signal)
      } else {
        await this.client.prompt(session.acpSessionId, wireText, signal, images, this.backend)
      }
      if (confirmedResumeScope && session.interruptedBackground) {
        const confirmedKeySet = new Set(confirmedResumeScope.taskKeys)
        const remainingTasks = session.interruptedBackground.tasks.filter(t => {
          const key = `${t.processId}@${t.startedAt ?? 0}`
          const matchesConfirmed = confirmedKeySet.has(key) && (t.startedAt ?? 0) <= confirmedResumeScope.interruptedAt
          return !matchesConfirmed
        })
        const mergedDismissedIds = [...new Set([
          ...(session.interruptedBackground.dismissedIds ?? []),
          ...confirmedResumeScope.taskKeys,
        ])]
        const nextDismissedUpTo = remainingTasks.length === 0
          ? Math.max(session.interruptedBackground.dismissedUpTo ?? 0, confirmedResumeScope.interruptedAt)
          : session.interruptedBackground.dismissedUpTo
        const prevVersion = session.interruptedBackground.updatedAt ?? session.interruptedBackground.interruptedAt
        session.interruptedBackground = {
          ...session.interruptedBackground,
          updatedAt: Math.max(prevVersion + 1, Date.now()),
          tasks: remainingTasks,
          dismissed: remainingTasks.length === 0,
          dismissedIds: mergedDismissedIds,
          ...(nextDismissedUpTo ? { dismissedUpTo: nextDismissedUpTo } : {}),
        }
        this.persistDurableState(sessionId)
        this.publishWorkspaceBaseline()
      } else if (legacyResumeCutoff !== undefined) {
        const prev = session.interruptedBackground
        const nextDismissedUpTo = Math.max(prev?.dismissedUpTo ?? 0, legacyResumeCutoff)
        const prevVersion = Math.max(
          prev?.updatedAt ?? prev?.interruptedAt ?? 0,
          session.backgroundWait?.updatedAt ?? 0,
        )
        const nextVersion = Math.max(prevVersion + 1, nextDismissedUpTo, Date.now())
        session.interruptedBackground = prev
          ? {
              ...prev,
              updatedAt: nextVersion,
              tasks: prev.tasks.filter(t => (t.endedAt ?? t.startedAt ?? 0) > nextDismissedUpTo),
              dismissed: prev.tasks.every(t => (t.endedAt ?? t.startedAt ?? 0) <= nextDismissedUpTo),
              dismissedUpTo: nextDismissedUpTo,
            }
          : {
              turn: session.turnCounter ?? 0,
              interruptedAt: nextDismissedUpTo,
              updatedAt: nextVersion,
              cause: 'engine_restarted',
              dismissed: true,
              dismissedUpTo: nextDismissedUpTo,
              tasks: [],
            }
        if (session.backgroundWait) session.backgroundWait.updatedAt = Math.max(session.backgroundWait.updatedAt, nextVersion)
        this.persistDurableState(sessionId)
        this.publishWorkspaceBaseline()
      }
      if (prelude && session.forkContextPrelude === prelude) {
        delete session.forkContextPrelude
        this.persistDurableState(sessionId)
      }
    } catch (error) {
      if (!this.closed && session.running && this.submittingPrompts.get(session) === prompt && (!runId || session.activeRunId === runId)) {
        session.running = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeRequestId
        delete session.activeOperationId

        session.staleHistory = true
        session.updatedAt = Date.now()
        const rejectedBase = !follow.turnHasLiveContent && !follow.streamActive ? session.promptBaseLength : undefined
        this.live.closeFollowAfterRemoteStreamClosed(follow, { kind: 'error', error: {
          code: string(record(error).code) ?? 'ACP_PROMPT_FAILED', message: error instanceof Error ? error.message : 'The ACP prompt could not be submitted.',
        } }, follow.turnHasLiveContent)
        if (rejectedBase !== undefined) {
          session.events = session.events.slice(0, rejectedBase)
          delete session.failedTail
          this.publishHistoryReplacement(session)
        }
        this.events.emitRemoteEvent('api-session/status', [sessionId, false])
        this.publishWorkspaceBaseline()
      }
      throw error
    } finally {
      if (this.submittingPrompts.get(session) === prompt) this.submittingPrompts.delete(session)
    }
  }

  private captureAndRecordCancelTarget(
    session: AcpSessionState,
    explicitTurnId?: string,
    explicitFollow?: FollowState,
  ): CanceledTurnTarget {
    const resolvedTurnId = explicitTurnId ?? this.resolveActiveTurnId(session)
    let targetTurn = parseTurnNumberFromId(resolvedTurnId)
    if (targetTurn === undefined && explicitFollow && explicitFollow.turn >= 1) {
      targetTurn = explicitFollow.turn
    }
    if (targetTurn === undefined) {
      for (let i = session.events.length - 1; i >= 0; i--) {
        const ev = session.events[i]!.event
        if (ev.type === 'turn/start') {
          const t = record(ev.data).turn
          if (typeof t === 'number' && Number.isInteger(t) && t >= 1) {
            targetTurn = t
            break
          }
        }
      }
    }
    if (targetTurn === undefined) {
      targetTurn = Math.max(1, session.turnCounter ?? session.committedTurnMax ?? 1)
    }
    const anchor = findTurnUserAnchor(session.events, targetTurn)
    const runId = explicitFollow?.activeRunId ?? session.activeRunId
    const requestId = session.activeRequestId ?? anchor.requestId
    const canceledAt = Math.max(Date.now(), session.events.at(-1)?.event.time ?? session.committedLastEventTime ?? 0)
    const target: CanceledTurnTarget = {
      turn: targetTurn,
      ...(resolvedTurnId ? { turnId: resolvedTurnId } : { turnId: `turn:${targetTurn}` }),
      ...(runId ? { runId } : {}),
      ...(requestId ? { requestId } : {}),
      ...(anchor.userMessageId ? { userMessageId: anchor.userMessageId } : {}),
      canceledAt,
      receiptPending: true,
    }
    const existing = (session.canceledTurnTargets ?? []).filter(t => t.turn !== targetTurn)
    existing.push(target)
    session.canceledTurnTargets = existing.slice(-8)
    return target
  }

  private removeCancelTarget(session: AcpSessionState, target: CanceledTurnTarget): void {
    if (!session.canceledTurnTargets?.length) return
    const next = session.canceledTurnTargets.filter(t => t !== target)
    if (next.length > 0) session.canceledTurnTargets = next
    else delete session.canceledTurnTargets
  }

  private isSessionStillOnCancelTarget(session: AcpSessionState, target: CanceledTurnTarget): boolean {
    if (target.runId) {
      if (session.activeRunId !== target.runId) return false
      if (session.turnCounter !== undefined && session.turnCounter !== target.turn) return false
      return true
    }
    if (session.activeRunId !== undefined) return false
    if (session.turnCounter !== undefined && session.turnCounter > target.turn) return false
    for (let i = session.events.length - 1; i >= 0; i--) {
      const ev = session.events[i]!.event
      if (ev.type === 'turn/start') {
        const t = record(ev.data).turn
        if (typeof t === 'number' && t !== target.turn) return false
        break
      }
    }
    return true
  }

  private async cancel(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    if (session === undefined) return failure('session-not-found', 'The Session was not found.')
    if (this.backend === 'antigravity') {
      if (this.isDesktopSession(session)) return failure('read-only', '桌面版会话仅支持阅读。')
      signal.throwIfAborted()
      if (!this.client.call) return failure('method-not-supported', 'The source does not expose terminal control.')
      const expectedTurnId = string(request.turnId)?.trim() || string(request.expectedTurnId)?.trim()
      const result = await this.client.call('session/cancel', {
        sessionId: session.acpSessionId,
        ...(expectedTurnId ? { expectedTurnId } : {}),
      }, signal)
      return success({ accepted: true, ...record(result) })
    }
    const targetTurnId = string(request.turnId)?.trim() || string(request.expectedTurnId)?.trim() || undefined
    if (targetTurnId !== undefined) {
      const brokerRunning = this.isBrokerOwnedActive(session)
      if (!session.running && !brokerRunning) {
        return failure('turn-not-active', 'No active turn is running to interrupt.')
      }
      const activeTurnId = this.resolveActiveTurnId(session)
      if (!activeTurnId || (targetTurnId !== activeTurnId && targetTurnId !== session.acpSessionId)) {
        return failure('turn-mismatch', `Expected active turn ${targetTurnId}, but current turn is ${activeTurnId ?? 'unknown'}.`)
      }
    }
    const cancelTarget = this.captureAndRecordCancelTarget(session, targetTurnId)
    const capturedPrompt = this.submittingPrompts.get(session)
    if (capturedPrompt !== undefined) this.submittingPrompts.delete(session)
    let cancelResult: unknown
    let cancelThrew = false
    let cancelErrWasBrokerProtected = false
    try {
      // P0-3: NEVER send Host's internal `session.activeRunId` (`run:<turn>:<seq>`) as Broker's `expectedRunId`!
      // Only send shared `expectedOperationId` and (when observed from Broker) `activeExecutorRunId`!
      const cancelTargetOpts = (session.activeOperationId || session.activeExecutorRunId)
        ? {
          ...(session.activeOperationId ? { expectedOperationId: session.activeOperationId } : {}),
          ...(session.activeExecutorRunId ? { expectedRunId: session.activeExecutorRunId } : {}),
        }
        : undefined
      cancelResult = await this.client.cancel(session.acpSessionId, signal, cancelTargetOpts)
    } catch (error) {
      cancelThrew = true
      const errCode = string(record(error).code) ?? ''
      const errMsg = error instanceof Error ? error.message : String(error)
      cancelErrWasBrokerProtected = this.brokerManagedSessions.has(session.acpSessionId)
        || /^(?:BROKER_|CANCEL_TARGET_MISMATCH|RUN_ID_MISMATCH|SESSION_OWNED_BY_LIVE_BROKER)/.test(errCode)
        || /(?:BROKER_|CANCEL_TARGET_MISMATCH|RUN_ID_MISMATCH|SESSION_OWNED_BY_LIVE_BROKER)/.test(errMsg)
      if (cancelErrWasBrokerProtected) {
        if (capturedPrompt !== undefined && !this.submittingPrompts.has(session)) {
          this.submittingPrompts.set(session, capturedPrompt)
        }
        this.removeCancelTarget(session, cancelTarget)
      } else {
        session.autoDrainPaused = true
        this.settleOrphanedEmbeddedReservation(session, 'cancelled')
        for (const follow of this.follows) {
          if (follow.sessionId === sessionId && follow.turn === cancelTarget.turn) {
            this.live.closeFollowAfterRemoteStreamClosed(follow, { kind: 'aborted', reason: { kind: 'user' } })
          }
        }
        session.running = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeRequestId
        delete session.activeOperationId
        this.persistDurableState(sessionId)
        this.events.emitRemoteEvent('api-session/status', [sessionId, false])
      }
      throw error
    } finally {
      const cancelRec = record(cancelResult)
      const pendingConfirmation = cancelRec.pendingEngineConfirmation === true
      const alreadyEnded = cancelRec.alreadyEnded === true || cancelRec.cancelled === false
      // P0-3: Only mutate `autoDrainPaused` and `pendingSteerAfterCancel`
      // AFTER Broker/upstream accepted the cancel AND ONLY if the session is STILL on `cancelTarget`
      // (a delayed cancel for Turn N MUST NEVER pause or clear newer Turn N+1's queue)!
      if (!cancelThrew && !alreadyEnded && this.isSessionStillOnCancelTarget(session, cancelTarget)) {
        delete session.pendingSteerAfterCancel
        session.autoDrainPaused = true
        const activeEmb = this.embeddedActiveReservations.get(session.acpSessionId)
        if (!pendingConfirmation && activeEmb && this.embeddedExecutor) {
          this.embeddedActiveReservations.delete(session.acpSessionId)
          this.embeddedExecutor.onPromptSettled({
            sessionId: activeEmb.execKey,
            runId: activeEmb.runId,
            itemId: activeEmb.itemId,
            operationId: activeEmb.operationId,
            outcome: 'cancelled',
          })
        }
        this.persistDurableState(sessionId)
      }
      // P0-3: NEVER synthesize `aborted/user` or clear running state when cancel RPC threw,
      // when Broker/engine has not yet confirmed cancellation (`pendingEngineConfirmation: true`),
      // OR when Broker reports the turn ALREADY ended (`alreadyEnded: true` / `cancelled: false`)!
      if (!cancelThrew && !pendingConfirmation && !alreadyEnded) {
        const userAbortedReason: JsonRecord = { kind: 'aborted', reason: { kind: 'user' } }
        let closedViaFollow = false
        for (const follow of this.follows) {
          if (follow.sessionId !== sessionId) continue
          const followMatchesTarget = follow.turn === cancelTarget.turn
            && (!cancelTarget.runId || follow.activeRunId === cancelTarget.runId)
          if (!followMatchesTarget) continue
          this.live.closeFollowAfterRemoteStreamClosed(follow, { kind: 'aborted', reason: { kind: 'user' } })
          closedViaFollow = true
        }
        if (!closedViaFollow) {
          // Turn N+1 may have already started while client.cancel() was awaiting; only close captured turn N if still unclosed!
          this.recordTurnOutcome(session, cancelTarget.turn, userAbortedReason)
          this.closeOpenTurnWithReason(session, 'interrupted', cancelTarget.canceledAt, cancelTarget.turn, userAbortedReason)
        }
        if (this.isSessionStillOnCancelTarget(session, cancelTarget)) {
          session.running = false
          delete session.activeTurnId
          delete session.activeRunId
          delete session.activeExecutorRunId
          delete session.activeRequestId
          delete session.activeOperationId
          session.brokerInFlight = false
          this.syncSessionCache(session)
          this.events.emitRemoteEvent('api-session/status', [sessionId, false])
        } else {
          this.syncSessionCache(session)
        }
      } else if (!cancelThrew && alreadyEnded) {
        // Turn already settled before cancel landed -> drop unused cancel target so real completion is preserved!
        this.removeCancelTarget(session, cancelTarget)
        this.syncSessionCache(session)
        this.publishWorkspaceBaseline()
      } else if (!cancelThrew && pendingConfirmation) {
        this.syncSessionCache(session)
        this.publishWorkspaceBaseline()
      }
    }
    const finalCancelRec = record(cancelResult)
    const wasAlreadyEnded = finalCancelRec.alreadyEnded === true || finalCancelRec.cancelled === false
    return success({
      accepted: !wasAlreadyEnded,
      ...(wasAlreadyEnded ? { alreadyEnded: true } : {}),
      ...(finalCancelRec.pendingEngineConfirmation === true ? { pendingEngineConfirmation: true } : {}),
    })
  }

  private async renameSession(request: JsonRecord): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const title = string(request.title)?.trim()
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    if (session === undefined) return failure('session-not-found', 'The Session was not found.')
    if (!title) return failure('bad-request', 'A Session title is required.')
    session.title = title
    session.titleOverridden = true
    session.updatedAt = Date.now()
    this.syncSessionCache(session)
    this.persistDurableState()
    this.events.publishProjection(sessionId, 'title', title)
    return success({ sessionId, persistedNatively: false })
  }

  private cacheImageAttachments(sessionId: string, content: unknown[]): void {
    for (const value of content) {
      const block = record(value)
      const attachment = record(block.attachment)
      if (block.type === 'image' && typeof attachment.attachmentId === 'string') {
        const refKey = `${sessionId}\0${attachment.attachmentId}`
        const prevRef = this.knownImageAttachmentRefs.get(refKey)
        const refPath = typeof block.path === 'string' && block.path.length > 0 ? block.path : prevRef?.path
        this.knownImageAttachmentRefs.delete(refKey)
        this.knownImageAttachmentRefs.set(refKey, refPath ? { attachment, path: refPath } : { attachment })
        if (this.knownImageAttachmentRefs.size > 4096) {
          this.knownImageAttachmentRefs.delete(this.knownImageAttachmentRefs.keys().next().value!)
        }
        if (typeof block.data === 'string') {
          this.imageAttachments.delete(attachment.attachmentId)
          this.imageAttachments.set(attachment.attachmentId, { sessionId, attachment, data: block.data })
          if (this.imageAttachments.size > 64) this.imageAttachments.delete(this.imageAttachments.keys().next().value!)
        }
      } else if (block.type === 'tool-result' && Array.isArray(block.content)) {
        this.cacheImageAttachments(sessionId, block.content)
      }
    }
  }

  private async tryReadEvictedAntigravityAttachmentFromDisk(
    session: AcpSessionState,
    attachmentId: string,
    knownMeta?: unknown,
  ): Promise<{ attachment: unknown; data: string } | undefined> {
    if (this.backend !== 'antigravity') return undefined
    const conversationId = toNativeSessionId(session.acpSessionId)
    if (attachmentId.startsWith('agy-image:')) {
      const fileName = attachmentId.slice('agy-image:'.length)
      if (!fileName || fileName.includes('/') || fileName.includes('\\')) return undefined
      const folder = createHash('sha256').update(conversationId).digest('hex')
      const uid = process.getuid?.() ?? 'user'
      const roots = [...new Set([AGY_IMAGE_ROOT, `/mnt/cache/data-cache/dsh-remote-agy-images-${uid}`])]
      for (const rootDir of roots) {
        const loaded = await readAgyImage(conversationId, join(rootDir, folder, fileName), rootDir)
        if (loaded && typeof loaded.data === 'string') {
          return { attachment: isRecord(loaded.attachment) ? loaded.attachment : knownMeta, data: loaded.data }
        }
      }
      return undefined
    }
    if (attachmentId.startsWith('agy-media:')) {
      const fileName = attachmentId.slice('agy-media:'.length)
      if (!fileName || fileName === '.' || fileName === '..' || fileName.includes('/') || fileName.includes('\\')) {
        return undefined
      }
      try {
        const root = resolveAntigravityConversationRootSync(conversationId, undefined, this.homeDirOverride)
        const convDir = join(root.brainDir, conversationId)
        const candidates = [
          join(convDir, '.user_uploaded', fileName),
          join(convDir, '.system_generated', 'logs', 'media', fileName),
          join(convDir, 'scratch', fileName),
          join(convDir, fileName),
        ]
        for (const candidatePath of candidates) {
          const info = await lstat(candidatePath).catch(() => null)
          if (!info || !info.isFile() || info.isSymbolicLink() || info.size > 8 * 1024 * 1024) continue
          const bytes = await readFile(candidatePath).catch(() => null)
          if (!bytes) continue
          const lower = fileName.toLowerCase()
          const mimeType = (bytes.length >= 8 && bytes[0] === 0x89 && bytes[1] === 0x50 && bytes[2] === 0x4e && bytes[3] === 0x47) || lower.endsWith('.png')
            ? 'image/png'
            : (bytes.length >= 3 && bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) || lower.endsWith('.jpg') || lower.endsWith('.jpeg')
              ? 'image/jpeg'
              : (bytes.length >= 12 && bytes.toString('ascii', 0, 4) === 'RIFF' && bytes.toString('ascii', 8, 12) === 'WEBP') || lower.endsWith('.webp')
                ? 'image/webp'
                : (bytes.length >= 6 && (bytes.toString('ascii', 0, 6) === 'GIF87a' || bytes.toString('ascii', 0, 6) === 'GIF89a')) || lower.endsWith('.gif')
                  ? 'image/gif'
                  : undefined
          if (!mimeType) continue
          const base64 = bytes.toString('base64')
          if (isRecord(knownMeta) && typeof knownMeta.mediaType === 'string') {
            return { attachment: knownMeta, data: base64 }
          }
          const parsed = parseAcpImage({ type: 'image', mimeType, data: base64 })
          const contentBlock = acpImageContent(parsed, attachmentId)
          return { attachment: contentBlock.attachment, data: base64 }
        }
      } catch {
        return undefined
      }
    }
    return undefined
  }

  private findImageAttachmentInContent(
    content: unknown[],
    attachmentId: string,
  ): { attachment: unknown; data: string } | undefined {
    for (const value of content) {
      const block = record(value)
      const attachment = record(block.attachment)
      if (block.type === 'image' && attachment.attachmentId === attachmentId && typeof block.data === 'string') {
        return { attachment, data: block.data }
      }
      if (block.type === 'tool-result' && Array.isArray(block.content)) {
        const nested = this.findImageAttachmentInContent(block.content, attachmentId)
        if (nested) return nested
      }
    }
    return undefined
  }

  private findImageAttachmentInEvents(
    events: ReadonlyArray<{ type: 'event'; event: NativeEvent }>,
    attachmentId: string,
  ): { attachment: unknown; data: string } | undefined {
    for (const entry of events) {
      const data = record(entry.event.data)
      const content = array(data.content ?? record(data.message).content)
      const found = this.findImageAttachmentInContent(content, attachmentId)
      if (found) return found
    }
    return undefined
  }

  private async attachment(request: JsonRecord): Promise<unknown> {
    const sessionId = extractSessionId(request)
    // 0.2.2 sends the full ImageAttachmentRef; older clients send only its id.
    const attachmentId = string(request.attachmentId)
      ?? string(record(request.attachment).attachmentId)
    const session = this.ensureSessionRegistered(sessionId)
    const validPrefix = Boolean(
      attachmentId && (
        attachmentId.startsWith('agy-image:')
        || attachmentId.startsWith('agy-media:')
        || attachmentId.startsWith('att:')
        || attachmentId.startsWith('sha256:')
      ),
    )
    if (this.backend !== 'antigravity' || session === undefined || !validPrefix) return failure('attachment-error', 'The image is not referenced by this Session.')
    let cached = this.imageAttachments.get(attachmentId!)
    if (cached?.sessionId !== sessionId) {
      // Check resident tail events, cached spooled image_refs, queued prompts, and direct per-conversation disk files BEFORE hydrating full history!
      let recovered = this.findImageAttachmentInEvents(session.events, attachmentId!)
      const knownRefPre = this.knownImageAttachmentRefs.get(`${sessionId}\0${attachmentId!}`)
      if (!recovered && knownRefPre?.path) {
        try {
          const data = (await readFile(knownRefPre.path)).toString('base64')
          recovered = { attachment: knownRefPre.attachment, data }
        } catch { /* ignore */ }
      }
      if (!recovered) {
        const snapRes = await this.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }).catch(() => null)
        const rawQueue = snapRes && isRecord(snapRes.snapshot) && Array.isArray(snapRes.snapshot.queue) ? snapRes.snapshot.queue : []
        let matchedImageRef: { path: string; attachment: JsonRecord } | undefined
        for (const rawRow of rawQueue) {
          const row = record(rawRow)
          const formatted = this.formatBrokerQueueRow(session.sessionId, row)
          const pres = Array.isArray(formatted.presentationContent) ? formatted.presentationContent : []
          recovered = this.findImageAttachmentInContent(pres, attachmentId!)
          if (recovered) break
          const blocks = Array.isArray(record(row.payload).prompt) ? (record(row.payload).prompt as unknown[]) : []
          const presImages = pres.map(p => record(p)).filter(p => p.type === 'image')
          const wantedImageOrdinal = presImages.findIndex(p => record(p.attachment).attachmentId === attachmentId)
          let currentImageOrdinal = -1
          for (const rawPart of blocks) {
            const part = record(rawPart)
            if (part.type === 'image' || part.type === 'image_ref') {
              currentImageOrdinal++
            }
            if (part.type === 'image_ref' && typeof part.path === 'string') {
              const directMatch = part.attachmentId === attachmentId
              const ordinalMatch = !part.attachmentId && wantedImageOrdinal >= 0 && currentImageOrdinal === wantedImageOrdinal
              if (directMatch || ordinalMatch) {
                const matchedPres = wantedImageOrdinal >= 0 ? presImages[wantedImageOrdinal] : undefined
                const mimeType = string(part.mimeType) ?? 'image/png'
                matchedImageRef = {
                  path: part.path,
                  attachment: (isRecord(matchedPres?.attachment) ? matchedPres.attachment : undefined) ?? {
                    attachmentId,
                    mimeType,
                    mediaType: mimeType,
                    ...(typeof part.bytes === 'number' ? { bytes: part.bytes } : {}),
                  },
                }
                break
              }
            }
          }
          if (recovered || matchedImageRef) break
        }
        if (!recovered && matchedImageRef) {
          try {
            const data = (await readFile(matchedImageRef.path)).toString('base64')
            const refKey = `${sessionId}\0${attachmentId!}`
            this.knownImageAttachmentRefs.delete(refKey)
            this.knownImageAttachmentRefs.set(refKey, { attachment: matchedImageRef.attachment, path: matchedImageRef.path })
            recovered = { attachment: matchedImageRef.attachment, data }
          } catch { /* ignore */ }
        }
      }
      if (!recovered && this.backend === 'antigravity') {
        const knownRef = this.knownImageAttachmentRefs.get(`${sessionId}\0${attachmentId!}`)
        recovered = await this.tryReadEvictedAntigravityAttachmentFromDisk(session, attachmentId!, knownRef?.attachment)
      }
      if (!recovered && !(this.backend === 'antigravity' && this.client.isDirectHostClient === true)) {
        await this.hydrateSession(session)
        cached = this.imageAttachments.get(attachmentId!)
        if (cached?.sessionId === sessionId) {
          return success({ attachment: cached.attachment, data: cached.data })
        }
        recovered = this.findImageAttachmentInEvents(session.events, attachmentId!)
      }
      if (recovered) {
        this.imageAttachments.delete(attachmentId!)
        this.imageAttachments.set(attachmentId!, { sessionId, attachment: recovered.attachment, data: recovered.data })
        if (this.imageAttachments.size > 64) this.imageAttachments.delete(this.imageAttachments.keys().next().value!)
        cached = this.imageAttachments.get(attachmentId!)
      }
    }
    return cached?.sessionId === sessionId ? success({ attachment: cached.attachment, data: cached.data }) : failure('attachment-error', 'The image attachment is unavailable or expired.')
  }

  private sliceEventsThroughTurn(events: AcpSessionState['events'], maxTurn: number): AcpSessionState['events'] {
    if (maxTurn === 0) return []
    let turn = 1
    return events.filter(({ event }) => {
      const eventTurn = record(event.data).turn
      if (typeof eventTurn === 'number' && eventTurn > 0) turn = eventTurn
      return turn <= maxTurn
    })
  }

  private mergeForkedWithNativeEvents(
    forkedEvents: AcpSessionState['events'],
    nativeEvents: AcpSessionState['events'],
  ): AcpSessionState['events'] {
    if (forkedEvents.length === 0) return nativeEvents
    if (nativeEvents.length === 0) return structuredClone(forkedEvents)
    const firstFork = forkedEvents[0]!.event
    const firstNative = nativeEvents[0]!.event
    if (firstNative.type === firstFork.type && JSON.stringify(firstNative.data) === JSON.stringify(firstFork.data)) {
      return nativeEvents
    }
    let maxForkTurn = 0
    for (const { event } of forkedEvents) {
      const t = record(event.data).turn
      if (typeof t === 'number' && t > maxForkTurn) maxForkTurn = t
    }
    const prefix = structuredClone(forkedEvents)
    const offset = maxForkTurn
    const suffix = nativeEvents.map((entry, i) => {
      const data = record(entry.event.data)
      const shiftedData = typeof data.turn === 'number' && data.turn > 0 && offset > 0
        ? { ...data, turn: data.turn + offset, ...(typeof data.turnId === 'string' && /^turn:\d+$/.test(data.turnId) ? { turnId: `turn:${data.turn + offset}` } : {}) }
        : entry.event.data
      return {
        ...entry,
        event: freezeAcpEvent({ ...entry.event, seq: prefix.length + i, data: shiftedData }) as NativeEvent,
      }
    })
    return [...prefix, ...suffix]
  }

  private updateQueuedPromptTexts(params: JsonRecord, result: JsonRecord): void {
    const queue = record(result.snapshot).queue
    const sid = string(params.sessionId)
    if (result.ok !== true || !sid || !Array.isArray(queue)) return
    const session = this.sessions.get(sid) ?? this.sessions.get(formatBackendSessionId(this.backend, toNativeSessionId(sid)))
    if (!session) return
    const texts = new Map<string, string>()
    for (const row of queue) {
      if (!isRecord(row) || typeof row.operationId !== 'string') continue
      const payload = record(row.payload)
      const text = string(payload.text) ?? extractPromptText(array(payload.prompt)) ?? string(row.text)
        ?? session.queuedPromptTexts?.get(row.operationId)
      if (text !== undefined) texts.set(row.operationId, text)
    }
    session.queuedPromptTexts = texts
  }

  private bindNativeUserAnchors(session: AcpSessionState, rows: AcpSessionState['events']): Record<string, string> {
    const existingBindings = this.durableStore.getOperationBindings(this.backend, session.acpSessionId)
    for (const { event } of rows) {
      if (event.type !== 'user/message') continue
      const data = record(event.data)
      const source = record(data.source)
      const id = string(data.id)
      const operationId = string(source.rpcId)
      if (!id || !operationId || source.kind !== 'user' || /^user:\d{13,}$/.test(id)) continue
      if (!existingBindings[id]) {
        this.durableStore.bindOperationAnchor(this.backend, session.acpSessionId, id, operationId)
        existingBindings[id] = operationId
      }
    }
    return existingBindings
  }

  private async fetchFullDiskHistoryRows(
    sessionId: string,
    operationBindings?: Readonly<Record<string, string>>,
  ): Promise<unknown[]> {
    if (this.client.isDirectHostClient === true && typeof this.client.call === 'function') {
      const params: Record<string, unknown> = {
        sessionId,
        backend: this.backend,
        ...(operationBindings && Object.keys(operationBindings).length > 0 ? { operationBindings } : {}),
      }
      const res = record(await this.client.call('dsh/sessionHistory', params))
      if (!Array.isArray(res.events)) throw Object.assign(new Error('The backend returned invalid session history.'), { code: 'HISTORY_UNAVAILABLE' })
      return res.events
    }
    if (this.client.loadSessionHistory) {
      return await this.client.loadSessionHistory(sessionId, this.backend)
    }
    return []
  }

  async loadSessionEvents(session: AcpSessionState): Promise<AcpSessionState['events']> {
    if (!session.hydrated || session.staleHistory) {
      const full = await this.hydrateAndReturnFullEvents(session)
      return full
    }
    const K = session.committedDiskCount ?? 0
    if (K === 0) return session.events
    // Load omitted committed disk prefix `[0 .. K-1]` on demand WITHOUT retaining it in `session.events`!
    const bindings = this.durableStore.getOperationBindings(this.backend, session.acpSessionId)
    const rows = await this.fetchFullDiskHistoryRows(session.sessionId, bindings).catch(() => {
      session.staleHistory = true
      return []
    })
    if ((!Array.isArray(rows) || rows.length === 0) && !session.forkedEvents?.length) return session.events
    const reconciled = reconcileDiskTurnMetadata(session, (Array.isArray(rows) ? rows : []) as AcpSessionState['events'], bindings)
    const merged = session.forkedEvents?.length
      ? this.mergeForkedWithNativeEvents(session.forkedEvents, reconciled)
      : reconciled
    const projected = this.projectDiskEntries(session, merged)
    if (projected.length >= K) {
      return [...projected.slice(0, K), ...session.events]
    }
    return [...projected, ...session.events]
  }

  private async hydrateSessionWithEvents(session: AcpSessionState, forceReload = false, allowWhileRunning = false, fromOutOfTurn = false): Promise<AcpSessionState['events'] | undefined> {
    const needsParentForkRehydrate = Boolean(
      (session.forkedEventsExternal && !session.forkedEvents?.length)
      || (session.forkedFromNativeId
        && session.forkBoundaryTurn !== undefined
        && session.forkBoundaryTurn > 0
        && (!session.forkedEvents?.length || session.forkedEventsTruncated === true)),
    )
    if (this.backend === 'antigravity' && this.hasActiveOwnedLiveTurn(session)) return undefined
    const hasLoadedState = (session.hydrated && !session.staleHistory)
      || ((session.events.length > 0 || (session.committedDiskCount ?? 0) > 0) && !session.staleHistory)
    if ((session.running && !allowWhileRunning && this.backend !== 'antigravity') || (!forceReload && !needsParentForkRehydrate && (session.blank || hasLoadedState))) return undefined
    const pending = this.pendingHistory.get(session.sessionId)
    if (pending) return pending
    const read = this.hydrateSessionOnce(session, allowWhileRunning, fromOutOfTurn)
    this.pendingHistory.set(session.sessionId, read)
    try { return await read } finally { if (this.pendingHistory.get(session.sessionId) === read) this.pendingHistory.delete(session.sessionId) }
  }

  private async hydrateSession(session: AcpSessionState, forceReload = false, allowWhileRunning = false, fromOutOfTurn = false): Promise<void> {
    await this.hydrateSessionWithEvents(session, forceReload, allowWhileRunning, fromOutOfTurn)
  }

  private async hydrateAndReturnFullEvents(session: AcpSessionState): Promise<AcpSessionState['events']> {
    if (this.backend === 'antigravity' && this.hasActiveOwnedLiveTurn(session)) {
      const K = session.committedDiskCount ?? 0
      if (K === 0) return session.events
      const bindings = this.durableStore.getOperationBindings(this.backend, session.acpSessionId)
      const rows = await this.fetchFullDiskHistoryRows(session.sessionId, bindings).catch(() => [])
      const projected = this.projectDiskEntries(session, reconcileDiskTurnMetadata(session, rows as AcpSessionState['events'], bindings))
      return projected.length >= K ? [...projected.slice(0, K), ...session.events] : session.events
    }
    const full = await this.hydrateSessionOnce(session, false, false)
    if (full !== undefined) return full
    return session.events
  }

  private eventsReachTurn(events: AcpSessionState['events'], targetTurn: number): boolean {
    if (targetTurn <= 0) return true
    let maxTurn = 0
    for (const { event } of events) {
      const eventTurn = record(event.data).turn
      if (typeof eventTurn === 'number' && eventTurn > maxTurn) maxTurn = eventTurn
    }
    return maxTurn >= targetTurn
  }

  private async ensureForkedEventsRehydrated(session: AcpSessionState): Promise<boolean> {
    if (!session.forkedEvents?.length && session.forkedEventsExternal) {
      const loaded = this.durableStore.loadForkedEvents(session.sessionId)
      if (loaded?.length) {
        session.forkedEvents = loaded
      }
    }
    if (
      !session.forkedFromNativeId
      || session.forkBoundaryTurn === undefined
      || session.forkBoundaryTurn <= 0
      || (session.forkedEvents?.length && session.forkedEventsTruncated !== true)
    ) {
      return true
    }
    const parentSessionId = formatBackendSessionId(this.backend, session.forkedFromNativeId)
    const parentInMemory = this.sessions.get(parentSessionId)
    let parentEvents: AcpSessionState['events'] | undefined = parentInMemory && (parentInMemory.committedDiskCount ?? 0) === 0 && parentInMemory.events.length
      && !parentInMemory.forkedEventsTruncated
      && !parentInMemory.staleHistory
      ? parentInMemory.events
      : undefined
    if (parentEvents === undefined && this.client.loadSessionHistory !== undefined) {
      try {
        let rawParent: unknown
        if (this.client.isDirectHostClient === true && typeof this.client.call === 'function') {
          const params = { sessionId: parentSessionId, backend: this.backend }
          const histRes = record(await this.client.call('dsh/sessionHistory', params))
          rawParent = histRes.truncated === true || histRes.hasMore === true ? undefined : histRes.events
        } else {
          rawParent = await this.client.loadSessionHistory(parentSessionId, this.backend)
        }
        if (Array.isArray(rawParent)) {
          parentEvents = rawParent as AcpSessionState['events']
        }
      } catch {
        // Parent read failed: keep parentEvents undefined so a truncated fork never treats
        // failure as an empty valid parent or caches its saved tail as hydrated.
        parentEvents = undefined
      }
    }
    if (parentEvents && parentEvents.length > 0 && this.eventsReachTurn(parentEvents, session.forkBoundaryTurn)) {
      const fullForkEvents = structuredClone(this.sliceEventsThroughTurn(parentEvents, session.forkBoundaryTurn))
      const savedTailLength = session.forkedEvents?.length ?? 0
      const boundaryTurnEndedInSaved = Boolean(session.forkedEvents?.some(
        ({ event }) => event.type === 'turn/end' && record(event.data).turn === session.forkBoundaryTurn,
      ))
      const boundaryTurnEndedInParent = !boundaryTurnEndedInSaved || fullForkEvents.some(
        ({ event }) => event.type === 'turn/end' && record(event.data).turn === session.forkBoundaryTurn,
      )
      const meetsTotalCount = session.forkedEventsTotalCount != null && session.forkedEventsTotalCount > savedTailLength
        ? fullForkEvents.length >= session.forkedEventsTotalCount
        : (savedTailLength === 0
          ? fullForkEvents.length > 0
          : fullForkEvents.length > savedTailLength)
      const firstEvent = fullForkEvents[0]?.event
      const firstSeq = firstEvent?.seq
      const startsAtTurnOne = firstEvent?.type === 'turn/start' && record(firstEvent.data).turn === 1
      let meetsFirstSeq: boolean
      if (session.forkedFirstEventSeq != null) {
        const countOrTurnStartOk = (session.forkedEventsTotalCount != null && fullForkEvents.length >= session.forkedEventsTotalCount)
          || (session.forkedEventsTotalCount == null && startsAtTurnOne)
        if (firstSeq === session.forkedFirstEventSeq) {
          meetsFirstSeq = true
        } else if (
          this.backend === 'antigravity'
          && session.forkedFirstEventSeq === 0
          && firstSeq === 1
          && startsAtTurnOne
          && countOrTurnStartOk
        ) {
          meetsFirstSeq = true
        } else {
          meetsFirstSeq = false
        }
      } else {
        meetsFirstSeq = this.backend === 'antigravity'
          ? firstSeq === 1
          : (firstSeq === 0 || (firstSeq === 1 && startsAtTurnOne))
      }
      if (
        fullForkEvents.length > 0
        && this.eventsReachTurn(fullForkEvents, session.forkBoundaryTurn)
        && boundaryTurnEndedInParent
        && meetsTotalCount
        && meetsFirstSeq
      ) {
        session.forkedEvents = fullForkEvents
        delete session.forkedEventsTruncated
        delete session.forkedEventsTotalCount
        delete session.forkedFirstEventSeq
        return true
      }
    }
    return false
  }

  private async hydrateSessionOnce(session: AcpSessionState, _allowWhileRunning = false, fromOutOfTurn = false): Promise<AcpSessionState['events'] | undefined> {
    if (this.backend === 'antigravity' && this.hasActiveOwnedLiveTurn(session)) return undefined
    const wasForkTruncated = session.forkedEventsTruncated === true
    const needsForkAwait = Boolean(
      (session.forkedEventsExternal && !session.forkedEvents?.length)
      || (session.forkedFromNativeId
        && session.forkBoundaryTurn !== undefined
        && session.forkBoundaryTurn > 0
        && (!session.forkedEvents?.length || session.forkedEventsTruncated === true)),
    )
    const forkRehydrated = needsForkAwait ? await this.ensureForkedEventsRehydrated(session) : true
    const forkIncomplete = !forkRehydrated || session.forkedEventsTruncated === true
    const forkRecoveredFullPrefix = wasForkTruncated && !forkIncomplete
    const bindings = this.durableStore.getOperationBindings(this.backend, session.acpSessionId)
    const priorCommittedK = session.committedDiskCount ?? 0
    if (
      fromOutOfTurn
      && this.backend === 'antigravity'
      && priorCommittedK > 0
      && !wasForkTruncated
      && !needsForkAwait
      && !session.forkedEvents?.length
      && !session.forkedEventsExternal
      && !session.forkedEventsTruncated
      && !(session.auxiliaryFaults && Object.keys(session.auxiliaryFaults).length > 0)
      && typeof this.client.call === 'function'
    ) {
      const priorRawSettled = this.rawDiskSettledOffsets.get(session) ?? priorCommittedK
      const sliceParams: Record<string, unknown> = {
        sessionId: session.sessionId,
        backend: this.backend,
        knownSettledCount: priorRawSettled,
        ...(Object.keys(bindings).length > 0 ? { operationBindings: bindings } : {}),
      }
      const sliceRes = record(
        await this.client.call('dsh/sessionHistory', sliceParams).catch(() => ({})),
      )
      const returnedSliceBase = typeof sliceRes.baseOffset === 'number' ? sliceRes.baseOffset : (priorRawSettled === 0 ? 0 : -1)
      if (Array.isArray(sliceRes.events) && returnedSliceBase === priorRawSettled) {
        if (this.hasActiveOwnedLiveTurn(session)) return undefined
        const tailRows = sliceRes.events as AcpSessionState['events']
        const latestBindings = this.bindNativeUserAnchors(session, tailRows)
        const rawTail = reconcileDiskTurnMetadata(session, tailRows, latestBindings, priorCommittedK)
        const rawTailHasUnclosed = hasUnclosedTurnEvent(rawTail)
        const diskTailProj = projectCanonicalTurnEvents(
          { ...session, events: rawTail },
          this.backgroundSettlementEvidence(session, undefined, rawTail),
        )
        const restoredTail = diskTailProj.events
        const prevTail = session.events
        if (!session.running) {
          delete session.liveWireTimeBySlot
          delete session.liveWireTimeByIndex
          delete session.liveWireUpdatedAt
        }
        const tailCutover = this.cutoverTailOnly(session, prevTail, restoredTail, priorCommittedK)
        const canon = projectCanonicalTurnEvents({ ...session, events: tailCutover.mergedTail }, undefined)
        const projectionChanged = canon.events !== tailCutover.mergedTail
        const canonTail = canon.events
        const sliceDiskSettledBound = this.computeSliceDiskSettledBound(session, rawTail, canonTail, tailRows.length)
        if (canon.suppressed && this.backend !== 'antigravity') {
          session.running = true
          session.pendingEndTurnOnBackgroundDrain = true
        }
        const materialized = tailCutover.diskAuthoritative
          ? [...diskTailProj.materialized, ...canon.materialized]
          : canon.materialized
        if (materialized.length) {
          let latest = 0
          for (const turn of materialized) latest = Math.max(latest, turn)
          session.turnCounter = Math.max(session.turnCounter ?? 0, latest)
          if (this.backend !== 'antigravity' && latest === session.turnCounter && !session.brokerInFlight && !session.brokerWaitingBackground
            && !session.backgroundWait?.tasks.length && !hasUnclosedTurnEvent(canonTail)) {
            session.running = false
            delete session.activeTurnId
            if (session.turnOutcomes?.[latest]?.completed && !this.brokerManagedSessions.has(session.acpSessionId)
              && this.hasEmbeddedQueuedItems(session) && !session.autoDrainPaused) {
              void this.live.ensureFollow(session).then(follow => {
                if (!session.running && !session.autoDrainPaused) this.drainQueuedPrompt(session, follow)
              }).catch(() => undefined)
            }
          }
        }
        if (!tailCutover.replaced && tailCutover.changedOrAdded.length === 0 && canonTail.length === prevTail.length && !projectionChanged) {
          session.hydrated = true
          session.staleHistory = false
          this.pruneSettledBackgroundWaitFromEvents(session)
          this.advanceCommittedMetadataAndTrimTail(
            session,
            canonTail,
            priorCommittedK,
            tailCutover.diskAuthoritative && !session.running,
            sliceDiskSettledBound,
          )
          this.updateRawDiskSettledOffset(session, tailRows, priorRawSettled)
          return session.events
        }
        if (tailCutover.replaced && !tailCutover.committedOnlyTailReplaced) {
          session.committedRevision = (session.committedRevision ?? 0) + 1
          this.clearRecentCommittedWindow(session)
        }
        this.runAuxiliaryProjection(session, 'cacheImageAttachments', () => {
          for (let i = 0; i < canonTail.length; i++) {
            const ev = canonTail[i]!.event
            const data = record(ev.data)
            this.cacheImageAttachments(session.sessionId, array(data.content ?? record(data.message).content))
          }
        })
        this.advanceCommittedMetadataAndTrimTail(
          session,
          canonTail,
          priorCommittedK,
          tailCutover.diskAuthoritative && !session.running,
          sliceDiskSettledBound,
        )
        this.updateRawDiskSettledOffset(session, tailRows, priorRawSettled)
        if (tailCutover.diskAuthoritative && !rawTailHasUnclosed && !session.running) {
          this.syncCommittedTurnCounterAndOutcomes(session)
        }
        if (this.backend === 'antigravity') {
          this.runAuxiliaryProjection(session, 'reconcileAntigravityNativeGoal', () => {
            this.reconcileAntigravityNativeGoal(session)
          })
        }
        this.pruneSettledBackgroundWaitFromEvents(session)
        if (projectionChanged || tailCutover.replaced) {
          this.publishHistoryReplacement(session)
        } else if (tailCutover.changedOrAdded.length > 0) {
          this.broadcastChangedOrAdded(session, tailCutover.changedOrAdded)
        }
        session.hydrated = true
        session.staleHistory = false
        session.blank = false
        return session.events
      }
    }
    let events: unknown[] = []
    if (this.client.loadSessionHistory !== undefined || typeof this.client.call === 'function') {
      try {
        events = await this.fetchFullDiskHistoryRows(session.sessionId, bindings)
      } catch (err) {
        if ((session.committedDiskCount ?? 0) > 0 || session.events.length > 0) {
          session.staleHistory = true
          return session.events
        }
        throw err
      }
    }
    if (this.backend === 'antigravity' && this.hasActiveOwnedLiveTurn(session)) return undefined
    const latestBindings = this.bindNativeUserAnchors(session, events as AcpSessionState['events'])
    const mergedEvents = session.forkedEvents?.length
      ? this.mergeForkedWithNativeEvents(session.forkedEvents, events as AcpSessionState['events'])
      : (events as AcpSessionState['events'])
    if (mergedEvents.length > 0) {
      const rawRestored = reconcileDiskTurnMetadata(session, mergedEvents, latestBindings)
      const diskProjection = projectCanonicalTurnEvents(
        { ...session, events: rawRestored },
        this.backgroundSettlementEvidence(session, undefined, rawRestored),
      )
      const restored = diskProjection.events
      let hydrateDiskSettledBound = 0
      const rawRestoredHasUnclosed = hasUnclosedTurnEvent(rawRestored)
      if (!rawRestoredHasUnclosed) {
        hydrateDiskSettledBound = session.failedTail ? Math.min(mergedEvents.length, restored.length) : restored.length
      } else {
        for (let i = restored.length - 1; i >= 0; i--) {
          if (restored[i]!.event.type === 'turn/start') { hydrateDiskSettledBound = i; break }
        }
      }
      const priorK = session.committedDiskCount ?? 0
      const prevTail = session.events
      const validPriorK = priorK > 0
        && priorK <= restored.length
        && (prevTail.length === 0 || prevTail[0]!.event.seq > (session.committedSeqMax ?? 0))
      const prevFull = validPriorK
        ? [...restored.slice(0, priorK), ...prevTail]
        : prevTail
      const effectivePriorCommitted = validPriorK ? priorK + (session.unsettledDiskCount ?? 0) : (session.unsettledDiskCount ?? 0)
      const prevLen = prevFull.length
      if (!session.running) {
        delete session.liveWireTimeBySlot
        delete session.liveWireTimeByIndex
        delete session.liveWireUpdatedAt
      }
      const cutover = forkRecoveredFullPrefix
        ? (() => {
            session.committedRevision = (session.committedRevision ?? 0) + 1
            return {
              mergedEvents: restored,
              changedOrAdded: [] as AcpSessionState['events'],
              replaced: true,
              committedOnlyTailReplaced: false,
              diskAuthoritative: true,
            }
          })()
        : this.cutoverToNativeHistory(session, prevFull, restored, effectivePriorCommitted)
      if (!cutover.diskAuthoritative && !session.failedTail) hydrateDiskSettledBound = validPriorK ? priorK : 0
      let fullProjected = cutover.mergedEvents
      const evidence = fromOutOfTurn ? undefined : this.backgroundSettlementEvidence(session, undefined, fullProjected)
      const tempSess: AcpSessionState = { ...session, events: fullProjected }
      const canon = projectCanonicalTurnEvents(tempSess, evidence)
      const projectionChanged = canon.events !== fullProjected
      fullProjected = canon.events
      if (canon.suppressed) {
        session.running = true
        session.pendingEndTurnOnBackgroundDrain = true
      }
      const materialized = cutover.diskAuthoritative
        ? [...diskProjection.materialized, ...canon.materialized]
        : canon.materialized
      if (materialized.length) {
        let latest = 0
        for (const turn of materialized) latest = Math.max(latest, turn)
        session.turnCounter = Math.max(session.turnCounter ?? 0, latest)
        if (latest === session.turnCounter && !session.brokerInFlight && !session.brokerWaitingBackground
          && !session.backgroundWait?.tasks.length && !hasUnclosedTurnEvent(fullProjected)) {
          session.running = false
          delete session.activeTurnId
          if (fromOutOfTurn && session.turnOutcomes?.[latest]?.completed && !this.brokerManagedSessions.has(session.acpSessionId)
            && this.hasEmbeddedQueuedItems(session) && !session.autoDrainPaused) {
            void this.live.ensureFollow(session).then(follow => {
              if (!session.running && !session.autoDrainPaused) this.drainQueuedPrompt(session, follow)
            }).catch(() => undefined)
          }
        }
      }
      if (!forkRecoveredFullPrefix && !cutover.replaced && cutover.changedOrAdded.length === 0 && fullProjected.length === prevLen && !projectionChanged) {
        session.hydrated = !forkIncomplete
        session.staleHistory = forkIncomplete
        if (fromOutOfTurn) this.pruneSettledBackgroundWaitFromEvents(session)
        this.trimSettledPrefixFromSession(session, fullProjected, cutover.diskAuthoritative && !session.running && !forkIncomplete, hydrateDiskSettledBound)
        if (!session.forkedEvents?.length) this.updateRawDiskSettledOffset(session, events, 0)
        return fullProjected
      }
      if (cutover.replaced && !cutover.committedOnlyTailReplaced && !forkRecoveredFullPrefix) {
        session.committedRevision = (session.committedRevision ?? 0) + 1
      }
      if (cutover.diskAuthoritative && !rawRestoredHasUnclosed && !session.running && !forkIncomplete) {
        this.syncCommittedTurnCounterAndOutcomes(session, fullProjected)
      }
      this.runAuxiliaryProjection(session, 'applyPromptTitle', () => {
        const firstUser = fullProjected.find(entry => entry.event.type === 'user/message')
        this.titles.applyPrompt(session, extractPromptText(array(record(firstUser?.event.data).content)))
      })
      this.runAuxiliaryProjection(session, 'cacheImageAttachments', () => {
        for (let i = 0; i < fullProjected.length; i++) {
          const ev = fullProjected[i]!.event
          const data = record(ev.data)
          this.cacheImageAttachments(session.sessionId, array(data.content ?? record(data.message).content))
        }
      })
      if (this.backend === 'antigravity') {
        const prevResident = session.events
        session.events = fullProjected
        try {
          this.runAuxiliaryProjection(session, 'reconcileAntigravityNativeGoal', () => {
            this.reconcileAntigravityNativeGoal(session, fullProjected)
          })
        } finally {
          session.events = prevResident
        }
      }
      this.trimSettledPrefixFromSession(session, fullProjected, cutover.diskAuthoritative && !session.running && !forkIncomplete, hydrateDiskSettledBound)
      if (!session.forkedEvents?.length) this.updateRawDiskSettledOffset(session, events, 0)
      if (fromOutOfTurn) this.pruneSettledBackgroundWaitFromEvents(session)
      if (projectionChanged || forkRecoveredFullPrefix || cutover.replaced) {
        this.publishHistoryReplacement(session, fullProjected)
      } else if (cutover.changedOrAdded.length > 0) {
        this.broadcastChangedOrAdded(session, cutover.changedOrAdded)
      }
      session.hydrated = !forkIncomplete
      session.staleHistory = forkIncomplete
      session.blank = false
      return fullProjected
    } else if (forkIncomplete) {
      session.hydrated = false
      session.staleHistory = true
    } else {
      session.staleHistory = false
      if (session.events.length > 0 || (session.committedDiskCount ?? 0) > 0) {
        session.hydrated = true
      }
      if (session.events.length > 0) return session.events
    }
    return mergedEvents
  }

  private projectDiskEntries(
    session: AcpSessionState,
    entries: AcpSessionState['events'],
    offlineCause?: 'engine_restarted' | 'task_canceled',
  ): AcpSessionState['events'] {
    if (!entries.length) return entries
    const evidence = this.backgroundSettlementEvidence(session, offlineCause, entries)
    const tempSession: AcpSessionState = { ...session, events: entries }
    return projectCanonicalTurnEvents(tempSession, evidence).events
  }

  private hasActiveOwnedLiveTurn(session: AcpSessionState): boolean {
    if (this.backend === 'antigravity') return false
    if (!session.running) return false
    if (this.submittingPrompts.has(session) || session.brokerInFlight === true) return true
    for (const f of this.follows) {
      if (f.sessionId === session.sessionId && (f.streamActive || f.assistantAttempt !== undefined)) {
        return true
      }
    }
    return false
  }

  private recordCommittedDiskAnchor(session: AcpSessionState, events: AcpSessionState['events'], count = events.length): void {
    session.committedDiskCount = count
    session.committedDiskAnchor = count > 0 ? events[count - 1]?.event : undefined
  }

  private resolveCommittedDiskCount(session: AcpSessionState, events: AcpSessionState['events']): number {
    const k = session.committedDiskCount
    if (typeof k === 'number' && k >= 0 && k <= events.length && (k === 0 || events[k - 1]?.event === session.committedDiskAnchor)) {
      return k
    }
    return 0
  }

  private updateCommittedMetadataOverSlice(session: AcpSessionState, slice: AcpSessionState['events']): void {
    let maxTurn = session.committedTurnMax ?? 0
    let maxSeq = session.committedSeqMax ?? -1
    let lastTime = session.committedLastEventTime
    let hasUser = session.committedHasUserPrompt === true
    let latestEnd = session.committedLatestTurnEnd
    let latestTurnId = session.committedLatestTurnId
    for (let i = 0; i < slice.length; i++) {
      const ev = slice[i]!.event
      if (typeof ev.seq === 'number' && ev.seq > maxSeq) maxSeq = ev.seq
      if (typeof ev.time === 'number' && Number.isFinite(ev.time)) lastTime = ev.time
      const d = record(ev.data)
      if (typeof d.turn === 'number' && d.turn > maxTurn) maxTurn = d.turn
      if (ev.type === 'turn/start') {
        const tid = string(d.turnId)
        const tnum = typeof d.turn === 'number' && d.turn > 0 ? d.turn : undefined
        const resolvedTid = tid ?? (tnum !== undefined ? `turn:${tnum}` : undefined)
        if (resolvedTid) latestTurnId = resolvedTid
      }
      if (ev.type === 'user/message') {
        if (!hasUser && extractPromptText(array(d.content))?.trim()) {
          hasUser = true
        }
      }
      if (ev.type === 'turn/end') {
        const turnVal = typeof d.turn === 'number' ? d.turn : maxTurn
        const classified = classifyTurnEndEvent(d)
        const r = record(d.reason)
        latestEnd = {
          turn: turnVal,
          kind: classified.kind,
          isNonCompleted: classified.isNonCompleted,
          reason: Object.keys(r).length > 0 ? structuredClone(r) : { kind: classified.kind },
        }
      }
    }
    session.committedTurnMax = maxTurn
    if (maxSeq >= 0) session.committedSeqMax = maxSeq
    if (lastTime !== undefined) session.committedLastEventTime = lastTime
    if (hasUser) session.committedHasUserPrompt = true
    if (latestEnd) session.committedLatestTurnEnd = latestEnd
    if (latestTurnId) session.committedLatestTurnId = latestTurnId
  }

  /**
   * Drop committed prefix events from `session.events` once settled!
   * - When settled (`authoritativeSettled && !hasInFlightTranscriptTurn(fullEvents)`), `session.events` drops to `[]` (0 resident events!).
   * - When an external/open turn is active at the tail, drops all closed prefix turns `[0 .. lastTurnStart - 1]` and keeps ONLY the open tail turn!
   */
  private updateRawDiskSettledOffset(
    session: AcpSessionState,
    rawDiskRows: ReadonlyArray<unknown>,
    rawBaseOffset: number,
  ): void {
    if ((session.committedDiskCount ?? 0) <= 0) {
      this.rawDiskSettledOffsets.delete(session)
      return
    }
    if (session.events.length === 0) {
      this.rawDiskSettledOffsets.set(session, rawBaseOffset + rawDiskRows.length)
      return
    }
    let firstTailTurn: number | undefined
    for (const item of session.events) {
      const turn = record(item.event.data).turn
      if (typeof turn === 'number' && turn > 0) {
        firstTailTurn = turn
        break
      }
    }
    if (firstTailTurn === undefined) {
      this.rawDiskSettledOffsets.set(session, rawBaseOffset + rawDiskRows.length)
      return
    }
    for (let i = 0; i < rawDiskRows.length; i++) {
      const rowEvent = record(record(rawDiskRows[i]).event)
      const rowTurn = record(rowEvent.data).turn
      if (typeof rowTurn === 'number' && rowTurn >= firstTailTurn) {
        this.rawDiskSettledOffsets.set(session, rawBaseOffset + i)
        return
      }
    }
    this.rawDiskSettledOffsets.set(session, rawBaseOffset + rawDiskRows.length)
  }

  private trimSettledPrefixFromSession(
    session: AcpSessionState,
    fullEvents: AcpSessionState['events'],
    authoritativeSettled: boolean,
    diskSettledBound?: number,
  ): void {
    // Replay-backed snapshots compose the previously verified prefix with live events.
    // Only hydration can establish a new disk boundary for those backends.
    if (this.backend !== 'antigravity' && diskSettledBound === undefined) {
      if (!session.staleHistory) session.events = fullEvents.slice(session.committedDiskCount ?? 0)
      return
    }
    const prevCommittedCount = session.committedDiskCount ?? 0
    const prevCommittedAnchor = session.committedDiskAnchor
    session.committedTurnMax = 0
    delete session.committedSeqMax
    delete session.committedLastEventTime
    delete session.committedHasUserPrompt
    delete session.committedLatestTurnEnd
    delete session.committedLatestTurnId

    if (fullEvents.length === 0) {
      session.committedDiskCount = 0
      session.committedDiskAnchor = undefined
      this.clearRecentCommittedWindow(session)
      session.unsettledDiskCount = 0
      session.events = []
      return
    }

    const maxTrimBound = typeof diskSettledBound === 'number' && diskSettledBound >= 0
      ? Math.min(diskSettledBound, fullEvents.length)
      : fullEvents.length
    let settledSplit = 0
    if (authoritativeSettled && !hasUnclosedTurnEvent(fullEvents)) {
      settledSplit = maxTrimBound
    } else {
      let latestTurnStart = 0
      for (let i = fullEvents.length - 1; i >= 0; i--) {
        if (fullEvents[i]!.event.type === 'turn/start') {
          latestTurnStart = i
          break
        }
      }
      const candidateSplit = Math.min(latestTurnStart, maxTrimBound)
      if (!hasUnclosedTurnEvent(fullEvents.slice(0, candidateSplit))) {
        settledSplit = candidateSplit
      } else {
        for (let i = candidateSplit - 1; i >= 0; i--) {
          if (fullEvents[i]!.event.type === 'turn/start') {
            settledSplit = i
            break
          }
        }
      }
    }

    this.updateCommittedMetadataOverSlice(session, fullEvents.slice(0, settledSplit))
    session.committedDiskCount = settledSplit
    const candidateAnchor = settledSplit > 0 ? fullEvents[settledSplit - 1]?.event : undefined
    session.committedDiskAnchor = (
      settledSplit > 0
      && settledSplit === prevCommittedCount
      && prevCommittedAnchor !== undefined
      && candidateAnchor !== undefined
      && isDeepStrictEqual(candidateAnchor, prevCommittedAnchor)
    )
      ? prevCommittedAnchor
      : candidateAnchor
    this.seedRecentCommittedWindow(session, fullEvents.slice(0, settledSplit))
    session.events = settledSplit > 0 ? fullEvents.slice(settledSplit) : fullEvents
    session.unsettledDiskCount = authoritativeSettled ? Math.max(0, maxTrimBound - settledSplit) : 0
    if (session.forkedEventsExternal === true && !session.staleHistory && !session.running) {
      delete session.forkedEvents
    }
  }

  private evictSpilledForkEvents(forked: AcpSessionState): void {
    if (!this.durableStore.path || this.durableStore.path === ':memory:') return
    if (!forked.forkedEvents?.length) return
    if (!this.durableStore.hasForkedEventsSidecar(forked.sessionId)) return
    if (forked.forkedEvents.length > 50_000) {
      forked.forkedEventsTruncated = true
    }
    delete forked.forkedEvents
    forked.forkedEventsExternal = true
    const persistedSnap = this.persistedSessions.get(forked.sessionId)
    if (persistedSnap?.forkedEvents) {
      delete persistedSnap.forkedEvents
      persistedSnap.forkedEventsExternal = true
    }
    forked.events = []
    forked.hydrated = false
    forked.staleHistory = true
  }

  private clearRecentCommittedWindow(session: AcpSessionState): void {
    delete session.recentCommittedOffset
    delete session.recentCommittedEvents
  }

  private seedRecentCommittedWindow(session: AcpSessionState, committedSlice: AcpSessionState['events']): void {
    const total = committedSlice.length
    if (total === 0) {
      this.clearRecentCommittedWindow(session)
      return
    }
    const maxKeep = 2048
    const start = Math.max(0, total - maxKeep)
    const kept = committedSlice.slice(start)
    if (kept.length > 0 && session.committedDiskAnchor !== undefined && kept[kept.length - 1]!.event !== session.committedDiskAnchor) {
      kept[kept.length - 1] = { type: 'event', event: session.committedDiskAnchor }
    }
    session.recentCommittedOffset = start
    session.recentCommittedEvents = kept
  }

  private computeSliceDiskSettledBound(
    session: AcpSessionState,
    rawDiskTail: AcpSessionState['events'],
    canonTail: AcpSessionState['events'],
    rawRowCount: number,
  ): number | undefined {
    if (!hasUnclosedTurnEvent(rawDiskTail)) {
      if (rawDiskTail.length === 0 && canonTail.length > 0) return 0
      return session.failedTail ? Math.min(rawRowCount, canonTail.length) : undefined
    }
    let openTurnNum: number | undefined
    for (let i = rawDiskTail.length - 1; i >= 0; i--) {
      if (rawDiskTail[i]!.event.type === 'turn/start') {
        const t = record(rawDiskTail[i]!.event.data).turn
        if (typeof t === 'number' && t > 0) openTurnNum = t
        break
      }
    }
    let openTurnIdx = 0
    for (let i = canonTail.length - 1; i >= 0; i--) {
      if (canonTail[i]!.event.type === 'turn/start') {
        const t = record(canonTail[i]!.event.data).turn
        if (openTurnNum === undefined || t === openTurnNum) {
          openTurnIdx = i
          break
        }
      }
    }
    return session.failedTail ? Math.min(openTurnIdx, rawRowCount, canonTail.length) : openTurnIdx
  }

  private advanceCommittedMetadataAndTrimTail(
    session: AcpSessionState,
    tailFromPriorCommitted: AcpSessionState['events'],
    priorCommittedCount: number,
    authoritativeSettled: boolean,
    diskSettledBound?: number,
  ): void {
    if (tailFromPriorCommitted.length === 0) {
      session.events = []
      session.unsettledDiskCount = 0
      return
    }
    const maxTailBound = diskSettledBound !== undefined
      ? Math.max(0, Math.min(diskSettledBound, tailFromPriorCommitted.length))
      : tailFromPriorCommitted.length
    let tailSettledSplit = 0
    if (authoritativeSettled && !hasUnclosedTurnEvent(tailFromPriorCommitted)) {
      tailSettledSplit = maxTailBound
    } else if (authoritativeSettled) {
      for (let i = tailFromPriorCommitted.length - 1; i >= 0; i--) {
        if (tailFromPriorCommitted[i]!.event.type === 'turn/start') {
          tailSettledSplit = Math.min(i, maxTailBound)
          break
        }
      }
    }
    if (tailSettledSplit > 0 && hasUnclosedTurnEvent(tailFromPriorCommitted.slice(0, tailSettledSplit))) {
      let safeSplit = 0
      for (let i = tailSettledSplit - 1; i >= 0; i--) {
        if (tailFromPriorCommitted[i]!.event.type === 'turn/start') {
          safeSplit = i
          break
        }
      }
      tailSettledSplit = safeSplit
    }
    if (tailSettledSplit > 0) {
      const prevAnchor = session.committedDiskAnchor
      const newlyCommitted = tailFromPriorCommitted.slice(0, tailSettledSplit)
      this.updateCommittedMetadataOverSlice(session, newlyCommitted)
      session.committedDiskCount = priorCommittedCount + tailSettledSplit
      session.committedDiskAnchor = newlyCommitted[tailSettledSplit - 1]?.event
      const maxKeep = 2048
      if (
        session.recentCommittedOffset === undefined
        || session.recentCommittedEvents === undefined
        || session.recentCommittedOffset + session.recentCommittedEvents.length !== priorCommittedCount
      ) {
        if (priorCommittedCount > 0 && prevAnchor !== undefined) {
          session.recentCommittedOffset = priorCommittedCount - 1
          session.recentCommittedEvents = [{ type: 'event', event: prevAnchor }, ...newlyCommitted]
        } else {
          session.recentCommittedOffset = priorCommittedCount
          session.recentCommittedEvents = [...newlyCommitted]
        }
      } else {
        for (let i = 0; i < newlyCommitted.length; i++) {
          session.recentCommittedEvents.push(newlyCommitted[i]!)
        }
      }
      if (session.recentCommittedEvents.length > maxKeep) {
        const drop = session.recentCommittedEvents.length - maxKeep
        session.recentCommittedEvents = session.recentCommittedEvents.slice(drop)
        session.recentCommittedOffset += drop
      }
    }
    session.events = tailSettledSplit > 0 ? tailFromPriorCommitted.slice(tailSettledSplit) : tailFromPriorCommitted
    session.unsettledDiskCount = authoritativeSettled ? Math.max(0, maxTailBound - tailSettledSplit) : 0
  }

  private cutoverTailOnly(
    session: AcpSessionState,
    prevTail: AcpSessionState['events'],
    diskTail: AcpSessionState['events'],
    priorCommittedCount: number,
  ): {
    mergedTail: AcpSessionState['events']
    changedOrAdded: AcpSessionState['events']
    replaced: boolean
    committedOnlyTailReplaced: boolean
    diskAuthoritative: boolean
  } {
    const res = this.cutoverToNativeHistory(session, prevTail, diskTail, session.unsettledDiskCount ?? 0)
    // Ensure seqs in `mergedTail` continue monotonically after `session.committedSeqMax`!
    const minSeq = (session.committedSeqMax ?? priorCommittedCount - 1) + 1
    let adjusted = res.mergedEvents
    let adjustedChanged = res.changedOrAdded
    if (adjusted.length > 0 && adjusted[0]!.event.seq < minSeq) {
      let nextSeq = minSeq
      adjusted = adjusted.map(entry => ({
        type: 'event' as const,
        event: freezeAcpEvent({
          ...entry.event,
          seq: nextSeq++,
          ...(entry.event[LIVE_WIRE_EVENT_TIME] !== undefined ? { [LIVE_WIRE_EVENT_TIME]: entry.event[LIVE_WIRE_EVENT_TIME] } : {}),
        }),
      }))
      adjustedChanged = res.changedOrAdded.map(item => {
        const idx = res.mergedEvents.indexOf(item)
        return idx >= 0 ? adjusted[idx]! : item
      })
    }
    return {
      mergedTail: adjusted,
      changedOrAdded: adjustedChanged,
      replaced: res.replaced,
      committedOnlyTailReplaced: res.committedOnlyTailReplaced,
      diskAuthoritative: res.diskAuthoritative,
    }
  }

  private syncCommittedAnchorAfterProjection(
    session: AcpSessionState,
    preProjection: AcpSessionState['events'],
    authoritativeFullCommit: boolean,
  ): void {
    const k = session.committedDiskCount
    if (typeof k === 'number' && k > 0 && preProjection.length >= k && session.events.length >= k) {
      const bound = Math.min(k, preProjection.length, session.events.length)
      for (let i = 0; i < bound; i++) {
        if (preProjection[i]!.event !== session.events[i]!.event) {
          session.committedRevision = (session.committedRevision ?? 0) + 1
          break
        }
      }
    }
    if (authoritativeFullCommit && (session.committedDiskCount ?? 0) === 0) {
      this.recordCommittedDiskAnchor(session, session.events)
    }
  }

  private syncCommittedTurnCounterAndOutcomes(session: AcpSessionState, explicitEvents?: AcpSessionState['events']): void {
    const targetEvents = explicitEvents ?? session.events
    let maxCommittedTurn = session.committedTurnMax ?? 0
    for (let i = targetEvents.length - 1; i >= 0; i--) {
      const ev = targetEvents[i]!.event
      if (ev.type === 'turn/start' || ev.type === 'turn/end') {
        const t = record(ev.data).turn
        if (typeof t === 'number' && t > maxCommittedTurn) {
          maxCommittedTurn = t
          break
        }
      }
    }
    if (maxCommittedTurn > 0) {
      session.turnCounter = maxCommittedTurn
      if (session.turnOutcomes) {
        for (const k of Object.keys(session.turnOutcomes)) {
          const tn = Number(k)
          if (Number.isSafeInteger(tn) && tn > maxCommittedTurn) delete session.turnOutcomes[tn]
        }
      }
    }
  }

  private static extractEventCallId(ev: NativeEvent): string {
    if (ev.type !== 'tool/call' && ev.type !== 'tool/result') return ''
    const d = record(ev.data)
    const msg = record(d.message)
    const firstPart = Array.isArray(msg.content) ? record(msg.content[0]) : {}
    return string(d.callId) || string(d.toolCallId) || string(record(msg.source).callId) || string(firstPart.toolCallId) || ''
  }

  private static extractToolResultIsError(ev: NativeEvent): boolean {
    if (ev.type !== 'tool/result') return false
    const d = record(ev.data)
    if (d.isError === true) return true
    const msg = record(d.message)
    if (Array.isArray(msg.content)) {
      for (const part of msg.content) {
        if (record(part).isError === true) return true
      }
    }
    return false
  }

  private static extractToolCallStatus(ev: NativeEvent): string {
    if (ev.type !== 'tool/call') return ''
    return string(record(ev.data).status) ?? ''
  }

  private static toolCallStatusRank(status: string): number {
    if (status === 'failed' || status === 'error') return 2
    if (status === 'finished' || status === 'completed') return 1
    return 0
  }

  private static extractVisibleAssistantTexts(events: AcpSessionState['events']): string[] {
    const texts: string[] = []
    for (let i = 0; i < events.length; i++) {
      const ev = events[i]!.event
      if (ev.type !== 'assistant/message') continue
      const content = array(record(record(ev.data).message).content)
      for (let j = 0; j < content.length; j++) {
        const block = record(content[j])
        if (block.type === 'text' && typeof block.text === 'string') {
          const trimmed = block.text.trim()
          if (trimmed.length > 0) texts.push(trimmed)
        }
      }
    }
    return texts
  }

  private static hasToolFailureDowngrade(prevSlice: AcpSessionState['events'], diskSlice: AcpSessionState['events']): boolean {
    const prevErrResults = new Set<string>()
    const prevCallRank = new Map<string, number>()
    for (let i = 0; i < prevSlice.length; i++) {
      const ev = prevSlice[i]!.event
      if (ev.type === 'tool/result' && AcpVirtualHarness.extractToolResultIsError(ev)) {
        const cid = AcpVirtualHarness.extractEventCallId(ev)
        if (cid) prevErrResults.add(cid)
      } else if (ev.type === 'tool/call') {
        const cid = AcpVirtualHarness.extractEventCallId(ev)
        const rank = AcpVirtualHarness.toolCallStatusRank(AcpVirtualHarness.extractToolCallStatus(ev))
        if (cid && rank > 0) prevCallRank.set(cid, Math.max(prevCallRank.get(cid) ?? 0, rank))
      }
    }
    if (prevErrResults.size === 0 && prevCallRank.size === 0) return false
    for (let i = 0; i < diskSlice.length; i++) {
      const ev = diskSlice[i]!.event
      if (ev.type === 'tool/result') {
        const cid = AcpVirtualHarness.extractEventCallId(ev)
        if (cid && prevErrResults.has(cid) && !AcpVirtualHarness.extractToolResultIsError(ev)) return true
      } else if (ev.type === 'tool/call') {
        const cid = AcpVirtualHarness.extractEventCallId(ev)
        const prevRank = cid ? prevCallRank.get(cid) : undefined
        if (prevRank !== undefined && AcpVirtualHarness.toolCallStatusRank(AcpVirtualHarness.extractToolCallStatus(ev)) < prevRank) return true
      }
    }
    return false
  }

  private static diskCoversDeliveredTexts(liveSlice: AcpSessionState['events'], diskSlice: AcpSessionState['events']): boolean {
    const liveTexts = AcpVirtualHarness.extractVisibleAssistantTexts(liveSlice)
    if (liveTexts.length === 0) return true
    const diskTexts = AcpVirtualHarness.extractVisibleAssistantTexts(diskSlice)
    if (diskTexts.length === 0) return false
    const diskExact = new Set(diskTexts)
    for (let i = 0; i < liveTexts.length; i++) {
      const text = liveTexts[i]!
      if (diskExact.has(text)) continue
      if (!diskTexts.some(d => d.includes(text))) return false
    }
    return true
  }

  private static summarizeSlice(events: AcpSessionState['events']): {
    hasTurnStart: boolean
    humanPromptCount: number
    turnEndCount: number
    contentCount: number
    hasOpenTailTurn: boolean
    lastTurnEndIndex: number
    hasNonCompletedTurnEnd: boolean
    turnNumbers: number[]
  } {
    let hasTurnStart = false
    let humanPromptCount = 0
    let turnEndCount = 0
    let contentCount = 0
    let hasOpenTailTurn = false
    let lastTurnEndIndex = -1
    let hasNonCompletedTurnEnd = false
    const turnNumbers: number[] = []
    for (let i = 0; i < events.length; i++) {
      const ev = events[i]!.event
      if (ev.type === 'turn/start') {
        hasTurnStart = true
        hasOpenTailTurn = true
        const t = record(ev.data).turn
        if (typeof t === 'number' && Number.isFinite(t) && turnNumbers.at(-1) !== t) turnNumbers.push(t)
      } else if (ev.type === 'turn/end') {
        turnEndCount++
        hasOpenTailTurn = false
        lastTurnEndIndex = i
        if (classifyTurnEndEvent(record(ev.data)).isNonCompleted) hasNonCompletedTurnEnd = true
      } else {
        if (ev.type !== 'step/end') contentCount++
        if (ev.type === 'user/message' && humanPromptText(ev) !== undefined) humanPromptCount++
      }
    }
    return {
      hasTurnStart,
      humanPromptCount,
      turnEndCount,
      contentCount,
      hasOpenTailTurn,
      lastTurnEndIndex,
      hasNonCompletedTurnEnd,
      turnNumbers,
    }
  }

  private broadcastChangedOrAdded(session: AcpSessionState, changedOrAdded: AcpSessionState['events']): void {
    if (changedOrAdded.length === 0) return
    const nativeTime = changedOrAdded.at(-1)?.event.time
    if (typeof nativeTime === 'number' && Number.isFinite(nativeTime)) session.updatedAt = Math.max(session.updatedAt, nativeTime)
    let hasFollow = false
    for (const f of this.follows) {
      if (f.sessionId === session.sessionId) {
        hasFollow = true
        break
      }
    }
    if (!hasFollow) return
    // Re-read any projected entries so subscribers see the upgraded reason.kind
    const seqToEvent: Record<number, AcpSessionState['events'][number]> = {}
    for (let i = 0; i < session.events.length; i++) {
      seqToEvent[session.events[i]!.event.seq] = session.events[i]!
    }
    const resolved = changedOrAdded.map(entry => seqToEvent[entry.event.seq] ?? entry)
    const lastSeq = session.events.at(-1)?.event.seq
    const nextLiveSeq = Math.max(session.events.length, typeof lastSeq === 'number' ? lastSeq + 1 : 0)
    for (const f of this.follows) {
      if (f.sessionId !== session.sessionId) continue
      for (const entry of resolved) {
        for (const sub of f.subscribers) sub.push(entry)
      }
      f.nextSeq = Math.max(f.nextSeq, nextLiveSeq)
    }
  }

  private publishHistoryReplacement(session: AcpSessionState, preloadedEvents?: AcpSessionState['events']): void {
    session.historyRevision = (session.historyRevision ?? 0) + 1
    // A projection replacement may only be a cold read or history correction.
    const nativeTime = (preloadedEvents ?? session.events).at(-1)?.event.time
    if (typeof nativeTime === 'number' && Number.isFinite(nativeTime)) session.updatedAt = Math.max(session.updatedAt, nativeTime)
    this.live.publishSnapshot(session, preloadedEvents)
  }

  private publishProjectedHistory(session: AcpSessionState, previous: AcpSessionState['events']): void {
    // Compare the final projected prefix with the one subscribers already hold.
    for (let i = 0; i < previous.length; i++) {
      const prior = previous[i]!
      const current = session.events[i]
      if (current === prior) continue
      if (!current || prior.event.seq !== current.event.seq || canonicalEventBody(prior.event) !== canonicalEventBody(current.event)) {
        if (typeof session.committedDiskCount === 'number' && i < session.committedDiskCount) {
          session.committedRevision = (session.committedRevision ?? 0) + 1
        }
        this.publishHistoryReplacement(session)
        return
      }
      session.events[i] = prior
    }
    this.broadcastChangedOrAdded(session, session.events.slice(previous.length))
  }

  private refreshTurnProjection(
    session: AcpSessionState,
    drainOnSettlement = false,
    evidence?: BackgroundSettlementEvidence,
    authoritativeFullCommit = false,
  ) {
    const preProjection = session.events
    const projected = projectCanonicalTurnEvents(session, evidence)
    const changed = projected.events !== session.events
    if (changed) {
      session.events = projected.events
      this.syncCommittedAnchorAfterProjection(session, preProjection, authoritativeFullCommit)
    }
    if (projected.suppressed) {
      session.running = true
      session.pendingEndTurnOnBackgroundDrain = true
    }
    if (projected.materialized.length) {
      let latest = 0
      for (const turn of projected.materialized) {
        latest = Math.max(latest, turn)
      }
      session.turnCounter = Math.max(session.turnCounter ?? 0, latest)
      if (latest === session.turnCounter && !session.brokerInFlight && !session.brokerWaitingBackground
        && !session.backgroundWait?.tasks.length && !hasUnclosedTurnEvent(session.events)) {
        session.running = false
        delete session.activeTurnId
        if (drainOnSettlement && session.turnOutcomes?.[latest]?.completed && !this.brokerManagedSessions.has(session.acpSessionId)
          && this.hasEmbeddedQueuedItems(session) && !session.autoDrainPaused) {
          void this.live.ensureFollow(session).then(follow => {
            if (!session.running && !session.autoDrainPaused) this.drainQueuedPrompt(session, follow)
          }).catch(() => undefined)
        }
      }
    }
    return changed
  }

  /**
   * Phase-isolated live-tail to native-history cutover:
   * - While an owned live turn is active, `prevEvents` (`[committedDiskPrefix(0..K-1), ...liveTail]`) holds exclusive visibility.
   * - Once the live turn settles and native `diskEvents` covers `liveTail`, the entire `liveTail` is dropped and replaced
   *   atomically by `diskEvents` — never pairing or unioning turns by integer `turn` number across memory and disk.
   */
  private cutoverToNativeHistory(
    session: AcpSessionState,
    prevEvents: AcpSessionState['events'],
    diskEvents: AcpSessionState['events'],
    explicitBaseCommitted?: number,
  ): {
    mergedEvents: AcpSessionState['events']
    changedOrAdded: AcpSessionState['events']
    replaced: boolean
    committedOnlyTailReplaced: boolean
    diskAuthoritative: boolean
  } {
    if (prevEvents.length === 0) {
      return {
        mergedEvents: diskEvents,
        changedOrAdded: [...diskEvents],
        replaced: false,
        committedOnlyTailReplaced: false,
        diskAuthoritative: true,
      }
    }

    const baseCommitted = explicitBaseCommitted !== undefined
      ? Math.max(0, Math.min(explicitBaseCommitted, prevEvents.length))
      : this.resolveCommittedDiskCount(session, prevEvents)
    const liveTail = prevEvents.slice(baseCommitted)

    if (liveTail.length > 0 && this.hasActiveOwnedLiveTurn(session)) {
      return {
        mergedEvents: prevEvents,
        changedOrAdded: [],
        replaced: false,
        committedOnlyTailReplaced: false,
        diskAuthoritative: false,
      }
    }

    let rawSelected = diskEvents
    let diskAuthoritative = !session.failedTail

    if (liveTail.length > 0 && !session.failedTail) {
      const liveSummary = AcpVirtualHarness.summarizeSlice(liveTail)
      const liveHasVisibleText = AcpVirtualHarness.extractVisibleAssistantTexts(liveTail).length > 0
      const openTailSlice = liveSummary.hasOpenTailTurn
        ? liveTail.slice(liveSummary.lastTurnEndIndex + 1)
        : []
      const openTailHasVisibleText = openTailSlice.length > 0
        && AcpVirtualHarness.extractVisibleAssistantTexts(openTailSlice).length > 0
      // Helper: when idle and disk has no open tail turn, drop any trailing unended live-only orphan
      // (that never delivered visible assistant text) so `!session.running` never deadlocks `hasInFlightTranscriptTurn`.
      const keepSettledLivePrefix = (): {
        mergedEvents: AcpSessionState['events']
        changedOrAdded: AcpSessionState['events']
        replaced: boolean
        committedOnlyTailReplaced: boolean
        diskAuthoritative: boolean
      } => {
        if (session.running || !liveSummary.hasOpenTailTurn || openTailHasVisibleText) {
          return {
            mergedEvents: prevEvents,
            changedOrAdded: [],
            replaced: false,
            committedOnlyTailReplaced: false,
            diskAuthoritative: false,
          }
        }
        const keepLiveLen = liveSummary.lastTurnEndIndex >= 0 ? liveSummary.lastTurnEndIndex + 1 : 0
        const trimmed = prevEvents.slice(0, baseCommitted + keepLiveLen)
        return {
          mergedEvents: trimmed,
          changedOrAdded: [],
          replaced: trimmed.length !== prevEvents.length,
          committedOnlyTailReplaced: true,
          diskAuthoritative: keepLiveLen === 0 && baseCommitted === diskEvents.length,
        }
      }

      if (diskEvents.length === 0) {
        if (session.running || liveSummary.turnEndCount > 0 || liveHasVisibleText) {
          return keepSettledLivePrefix()
        }
        rawSelected = prevEvents.slice(0, baseCommitted)
        diskAuthoritative = baseCommitted === 0
      } else {
        const diskFullSummary = AcpVirtualHarness.summarizeSlice(diskEvents)
        if (diskFullSummary.hasTurnStart) {
          const diskSuffix = baseCommitted <= diskEvents.length ? diskEvents.slice(baseCommitted) : diskEvents
          const diskSuffixSummary = AcpVirtualHarness.summarizeSlice(diskSuffix)
          const effectiveLiveHumanPrompts = !session.running && !diskFullSummary.hasOpenTailTurn && liveSummary.hasOpenTailTurn && !openTailHasVisibleText && liveSummary.lastTurnEndIndex >= 0
            ? AcpVirtualHarness.summarizeSlice(liveTail.slice(0, liveSummary.lastTurnEndIndex + 1)).humanPromptCount
            : liveSummary.humanPromptCount
          const hasExplicitLiveOutcome = liveSummary.turnNumbers.some(t => session.turnOutcomes?.[t] !== undefined)
          const diskProgressedOpenTurn = diskSuffixSummary.contentCount > liveSummary.contentCount && !hasExplicitLiveOutcome
          const unendedIdleOrphan = !session.running && liveSummary.turnEndCount === 0 && !liveHasVisibleText && !diskFullSummary.hasOpenTailTurn
          const contentCovered = liveSummary.hasNonCompletedTurnEnd
            || (AcpVirtualHarness.diskCoversDeliveredTexts(liveTail, diskSuffix) && !AcpVirtualHarness.hasToolFailureDowngrade(liveTail, diskSuffix))
          const diskAdvancedBeyondLive = contentCovered && diskSuffixSummary.humanPromptCount > effectiveLiveHumanPrompts && diskSuffixSummary.humanPromptCount > 0
          const settledTurnsCovered = diskSuffixSummary.turnEndCount >= liveSummary.turnEndCount
            || diskProgressedOpenTurn
            || (liveSummary.hasNonCompletedTurnEnd && !session.running && diskSuffixSummary.humanPromptCount >= effectiveLiveHumanPrompts && effectiveLiveHumanPrompts > 0)
          const nonCompletedDowngradedWhileRunning = session.running
            && liveSummary.hasNonCompletedTurnEnd
            && !diskSuffixSummary.hasNonCompletedTurnEnd
            && diskSuffixSummary.contentCount <= liveSummary.contentCount
            && !diskAdvancedBeyondLive
          const diskReady = !nonCompletedDowngradedWhileRunning && (
            unendedIdleOrphan
            || diskAdvancedBeyondLive
            || (diskSuffix.length > 0 && diskSuffixSummary.humanPromptCount >= effectiveLiveHumanPrompts && settledTurnsCovered && contentCovered)
          )

          if (!diskReady) {
            const diskTexts = AcpVirtualHarness.extractVisibleAssistantTexts(diskSuffix)
            const diskExact = new Set(diskTexts)
            let maxUnflushedTurn: number | undefined
            let curLiveTurn: number | undefined
            let afterUnflushedTurnIdx = liveTail.length
            for (let i = 0; i < liveTail.length; i++) {
              const ev = liveTail[i]!.event
              if (ev.type === 'turn/start') {
                const t = record(ev.data).turn
                if (typeof t === 'number' && Number.isFinite(t)) curLiveTurn = t
              } else if (ev.type === 'assistant/message' && curLiveTurn !== undefined) {
                const texts = AcpVirtualHarness.extractVisibleAssistantTexts([liveTail[i]!])
                if (texts.some(txt => !diskExact.has(txt) && !diskTexts.some(d => d.includes(txt)))) {
                  maxUnflushedTurn = curLiveTurn
                }
              }
            }
            if (maxUnflushedTurn !== undefined) {
              for (let i = 0; i < liveTail.length; i++) {
                const ev = liveTail[i]!.event
                if (ev.type === 'turn/start') {
                  const t = record(ev.data).turn
                  if (typeof t === 'number' && t > maxUnflushedTurn) {
                    afterUnflushedTurnIdx = i
                    break
                  }
                }
              }
              const newerDiskIdx = diskSuffix.findIndex(entry => {
                if (entry.event.type !== 'turn/start') return false
                const t = record(entry.event.data).turn
                return typeof t === 'number' && t > maxUnflushedTurn!
              })
              if (newerDiskIdx >= 0) {
                rawSelected = [
                  ...prevEvents.slice(0, baseCommitted + afterUnflushedTurnIdx),
                  ...diskSuffix.slice(newerDiskIdx),
                ]
                diskAuthoritative = false
              } else {
                if (!diskFullSummary.hasOpenTailTurn) return keepSettledLivePrefix()
                return {
                  mergedEvents: prevEvents,
                  changedOrAdded: [],
                  replaced: false,
                  committedOnlyTailReplaced: false,
                  diskAuthoritative: false,
                }
              }
            } else {
              if (!diskFullSummary.hasOpenTailTurn) return keepSettledLivePrefix()
              return {
                mergedEvents: prevEvents,
                changedOrAdded: [],
                replaced: false,
                committedOnlyTailReplaced: false,
                diskAuthoritative: false,
              }
            }
          } else {
            // Remap any skewed live turn outcome onto the actual disk turn number before dropping `liveTail`.
            const liveTurns = liveSummary.turnNumbers
            const diskTurns = diskSuffixSummary.turnNumbers
            if (liveTurns.length > 0 && diskTurns.length > 0 && session.turnOutcomes) {
              const pairCount = Math.min(liveTurns.length, diskTurns.length)
              for (let j = 0; j < pairCount; j++) {
                const lTurn = liveTurns[liveTurns.length - 1 - j]!
                const dTurn = diskTurns[diskTurns.length - 1 - j]!
                if (lTurn === dTurn) continue
                const skewed = session.turnOutcomes[lTurn]
                if (!skewed) continue
                delete session.turnOutcomes[lTurn]
                const existing = session.turnOutcomes[dTurn]
                if (!existing || (!skewed.completed && existing.completed)) {
                  session.turnOutcomes[dTurn] = skewed
                }
              }
            }
          }
        }
      }
    }

    let prefixLen = 0
    const minLen = Math.min(prevEvents.length, rawSelected.length)
    while (prefixLen < minLen) {
      const ea = prevEvents[prefixLen]!.event
      const eb = rawSelected[prefixLen]!.event
      if (ea !== eb && canonicalEventBody(ea) !== canonicalEventBody(eb)) break
      prefixLen++
    }

    if (prefixLen === prevEvents.length && rawSelected.length === prevEvents.length) {
      return {
        mergedEvents: prevEvents,
        changedOrAdded: [],
        replaced: false,
        committedOnlyTailReplaced: false,
        diskAuthoritative,
      }
    }

    if (prefixLen === prevEvents.length) {
      const lastSeq = prevEvents.at(-1)?.event.seq
      let nextSeq = Math.max(prevEvents.length + 1, typeof lastSeq === 'number' ? lastSeq + 1 : 1)
      const appended: AcpSessionState['events'] = rawSelected.slice(prefixLen).map(entry => {
        const assignedSeq = nextSeq++
        if (entry.event.seq === assignedSeq) return entry
        return {
          type: 'event' as const,
          event: freezeAcpEvent({
            ...entry.event,
            seq: assignedSeq,
            ...(entry.event[LIVE_WIRE_EVENT_TIME] !== undefined ? { [LIVE_WIRE_EVENT_TIME]: entry.event[LIVE_WIRE_EVENT_TIME] } : {}),
          }),
        }
      })
      const merged = [...prevEvents, ...appended]
      return {
        mergedEvents: merged,
        changedOrAdded: appended,
        replaced: false,
        committedOnlyTailReplaced: false,
        diskAuthoritative,
      }
    }

    const baseSeq = prefixLen > 0 ? prevEvents[prefixLen - 1]!.event.seq : 0
    let nextSeq = Math.max(prefixLen + 1, typeof baseSeq === 'number' ? baseSeq + 1 : 1)
    const rewritten: AcpSessionState['events'] = rawSelected.slice(prefixLen).map(entry => {
      const assignedSeq = nextSeq++
      if (entry.event.seq === assignedSeq) return entry
      return {
        type: 'event' as const,
        event: freezeAcpEvent({
          ...entry.event,
          seq: assignedSeq,
          ...(entry.event[LIVE_WIRE_EVENT_TIME] !== undefined ? { [LIVE_WIRE_EVENT_TIME]: entry.event[LIVE_WIRE_EVENT_TIME] } : {}),
        }),
      }
    })
    const merged = [...prevEvents.slice(0, prefixLen), ...rewritten]
    const committedOnlyTailReplaced = prefixLen >= baseCommitted
    return {
      mergedEvents: merged,
      changedOrAdded: [],
      replaced: true,
      committedOnlyTailReplaced,
      diskAuthoritative,
    }
  }

  private syncSessionCache(_session: AcpSessionState, _metadataOnly = false): void {
    // No-op: Resident `AcpSessionHistoryCache` removed in Shard 4B (Item 1 Plugin Layer).
  }

  private async sessionHistory(request: JsonRecord): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    if (session === undefined) return failure('session-not-found', 'The Session was not found.')
    const hydratedEvents = await this.hydrateSessionWithEvents(session)
    const beforeSeq = optionalInteger(request.beforeSeq)
    if (beforeSeq === undefined) {
      this.rememberOpenedSession(session.sessionId)
    }
    const page = await this.historyPage(session, {
      beforeSeq,
      limit: optionalPositiveInteger(request.maxMessages) ?? 50,
    }, hydratedEvents)
    return success({
      ...page,
      events: page.records.map(entry => ({ event: entry.event })),
      projections: {
        asOfSeq: page.cursor,
        values: {
          title: session.title ?? acpBackendLabel(this.backend),
          sessionListMetadata: { blank: session.blank && session.events.length === 0 && (session.committedDiskCount ?? 0) === 0, lastPromptAt: null },
          modelSelection: this.modelSelectionProjection(sessionId),
          permissions: this.permissionsProjection(sessionId),
          imageLimits: acpImageLimits(this.backend),
        },
      },
    })
  }

  private async sessionProjections(request: JsonRecord): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    if (session === undefined) return success(null)
    await this.hydrateSession(session)
    const asOfSeq = session.events.at(-1)?.event.seq ?? session.committedSeqMax ?? -1
    return success(this.sessionSummary(session, asOfSeq).projections)
  }

  private async sessionPage(request: JsonRecord): Promise<unknown> {
    const sessionId = extractSessionId(request)
    const session = this.ensureSessionRegistered(sessionId) ?? this.sessions.get(sessionId)
    if (session === undefined) return failure('session-not-found', 'The Session was not found.')
    const hydratedEvents = await this.hydrateSessionWithEvents(session)
    const page = await this.historyPage(session, {
      beforeSeq: optionalInteger(request.beforeSeq),
      throughSeq: optionalInteger(request.throughSeq),
      limit: optionalPositiveInteger(request.limit) ?? optionalPositiveInteger(request.maxMessages) ?? 50,
    }, hydratedEvents)
    return success({ records: page.records, hasMore: page.hasMore, cursor: page.cursor })
  }

  private computeHistoryPageFromArray(
    session: AcpSessionState,
    events: AcpSessionState['events'],
    options: { beforeSeq?: number; throughSeq?: number; limit?: number },
    hasOmittedDiskPrefix: boolean,
  ) {
    const limit = options.limit ?? 50
    const K = session.committedDiskCount ?? 0
    const lastSessionSeq = events.at(-1)?.event.seq ?? session.committedSeqMax ?? -1
    const throughSeq = Math.min(options.throughSeq ?? lastSessionSeq, lastSessionSeq)
    const endSeq = Math.min(throughSeq, options.beforeSeq === undefined ? throughSeq : options.beforeSeq - 1)
    let end = events.length
    if (endSeq < lastSessionSeq) {
      let low = 0
      while (low < end) {
        const mid = low + Math.floor((end - low) / 2)
        if (events[mid]!.event.seq <= endSeq) low = mid + 1
        else end = mid
      }
    }
    const records = events.slice(Math.max(0, end - limit), end)
    let maxTurn = session.committedTurnMax ?? 0
    for (let i = 0; i < events.length; i++) {
      const data = events[i]!.event.data
      if (isRecord(data) && typeof data.turn === 'number' && data.turn > maxTurn) maxTurn = data.turn
    }
    const cursor = records.at(-1)?.event.seq ?? -1
    return {
      header: {
        version: 3,
        id: session.sessionId,
        createdAt: session.createdAt,
        cwd: session.cwd,
        isSeeded: false,
      },
      cursor,
      nextTurn: maxTurn + 1,
      records,
      hasMore: hasOmittedDiskPrefix ? (K + end) > records.length : end > records.length,
      ...(session.running ? { activeTurnId: this.resolveActiveTurnId(session) ?? session.acpSessionId } : {}),
      assistantStream: { revision: 0 },
    }
  }

  private historyPage(
    session: AcpSessionState,
    options: { beforeSeq?: number; throughSeq?: number; limit?: number } = {},
    preloadedEvents?: AcpSessionState['events'],
  ) {
    const limit = options.limit ?? 50
    const K = session.committedDiskCount ?? 0
    const needsDiskPrefix = preloadedEvents === undefined && K > 0 && (
      options.beforeSeq !== undefined
      || options.throughSeq !== undefined
      || session.events.length < limit
    )
    if (!needsDiskPrefix) {
      return this.computeHistoryPageFromArray(
        session,
        preloadedEvents ?? session.events,
        options,
        preloadedEvents === undefined && K > 0,
      )
    }
    return this.historyPageFromDisk(session, options)
  }

  private async historyPageFromDisk(
    session: AcpSessionState,
    options: { beforeSeq?: number; throughSeq?: number; limit?: number },
  ) {
    const limit = options.limit ?? 50
    const canPageDirectlyViaRpc = !session.forkedEvents?.length
      && session.events.length === 0
      && this.backend === 'antigravity'
      && typeof (this.client as { call?: unknown }).call === 'function'
    if (canPageDirectlyViaRpc) {
      const bindings = this.durableStore.getOperationBindings(this.backend, session.acpSessionId)
      const params: Record<string, unknown> = {
        sessionId: session.sessionId,
        backend: this.backend,
        ...(options.beforeSeq !== undefined ? { beforeSeq: options.beforeSeq } : {}),
        ...(options.throughSeq !== undefined ? { throughSeq: options.throughSeq } : {}),
        limit,
        ...(Object.keys(bindings).length > 0 ? { operationBindings: bindings } : {}),
      }
      const res = record(
        await (this.client as { call: (m: string, p: Record<string, unknown>) => Promise<unknown> }).call('dsh/sessionHistory', params).catch(() => ({})),
      )
      if (res.paged === true && Array.isArray(res.events)) {
        const reconciledWindow = reconcileDiskTurnMetadata(session, res.events as AcpSessionState['events'], bindings)
        const records = this.projectDiskEntries(session, reconciledWindow)
        let maxTurn = Math.max(session.committedTurnMax ?? 0, typeof res.maxTurn === 'number' ? res.maxTurn : 0)
        for (let i = 0; i < records.length; i++) {
          const data = records[i]!.event.data
          if (isRecord(data) && typeof data.turn === 'number' && data.turn > maxTurn) maxTurn = data.turn
        }
        const cursor = records.at(-1)?.event.seq ?? -1
        return {
          header: {
            version: 3,
            id: session.sessionId,
            createdAt: session.createdAt,
            cwd: session.cwd,
            isSeeded: false,
          },
          cursor,
          nextTurn: maxTurn + 1,
          records,
          hasMore: res.hasMore === true,
          ...(session.running ? { activeTurnId: this.resolveActiveTurnId(session) ?? session.acpSessionId } : {}),
          assistantStream: { revision: 0 },
        }
      }
    }
    const events = await this.loadSessionEvents(session).catch(() => session.events)
    return this.computeHistoryPageFromArray(session, events, options, false)
  }

  private describeHost(): JsonRecord {
    const workspace = this.selectedWorkspaceId === undefined
      ? undefined
      : this.workspaceById.get(this.selectedWorkspaceId)
    const name = this.backendLabel()
    return {
      version: `${name} Remote`,
      cwd: workspace?.path ?? '',
      home: workspace?.path ?? '',
      provider: name,
      model: modelCatalog(this.backend).default.model,
      attachedSessions: this.sessions.size,
      canOpenPath: workspace !== undefined,
    }
  }

  private async listDirectory(request: JsonRecord, signal: AbortSignal): Promise<unknown> {
    const workspace = this.selectedWorkspaceId === undefined
      ? undefined
      : this.workspaceById.get(this.selectedWorkspaceId)
    if (workspace === undefined) return failure('workspace-not-found', `The ${this.backendLabel()} virtual Workspace was not found.`)
    const path = string(request.path) ?? workspace.path
    return success(await this.client.listDirectory(path, signal))
  }

  private registerSession(
    acpSessionId: string,
    cwd: string,
    title?: string,
    createdAt: number = Date.now(),
    updatedAt: number = Date.now(),
    blank: boolean = true,
    lineage?: Pick<AcpDiscoveredSession, 'parentNativeId' | 'agentRole'>,
  ): AcpSessionState {
    const sessionId = formatBackendSessionId(this.backend, acpSessionId)
    this.missingNativeCooldownUntil.delete(sessionId)
    const persisted = this.persistedSessions.get(sessionId)
    const nativeTitle = persisted?.customTitle ?? this.titles.nativeTitle(title)
    const restoredForkEvents = persisted?.forkedEvents?.length ? persisted.forkedEvents : undefined
    const restoredForkEventsExternal = persisted?.forkedEventsExternal === true
    const restoredForkEventsTruncated = persisted?.forkedEventsTruncated === true
    const restoredForkEventsTotalCount = typeof persisted?.forkedEventsTotalCount === 'number' && Number.isFinite(persisted.forkedEventsTotalCount)
      ? persisted.forkedEventsTotalCount
      : undefined
    const restoredForkFirstEventSeq = typeof persisted?.forkedFirstEventSeq === 'number' && Number.isFinite(persisted.forkedFirstEventSeq)
      ? persisted.forkedFirstEventSeq
      : undefined
    const validBgProcessId = (pid: unknown): boolean => typeof pid === 'string' && /^[a-zA-Z0-9._:/-]+$/.test(pid)
    const sanitizedBgWait = persisted?.backgroundWait
      ? { ...structuredClone(persisted.backgroundWait), tasks: persisted.backgroundWait.tasks.filter(t => validBgProcessId(t.processId)) }
      : undefined
    const sanitizedInterruptedBg = persisted?.interruptedBackground
      ? { ...structuredClone(persisted.interruptedBackground), tasks: persisted.interruptedBackground.tasks.filter(t => validBgProcessId(t.processId)) }
      : undefined
    const session: AcpSessionState = {
      sessionId,
      acpSessionId,
      cwd,
      title: nativeTitle,
      ...(persisted?.customTitle !== undefined ? { titleOverridden: true } : {}),
      ...(persisted?.pendingModel ? { pendingModel: structuredClone(persisted.pendingModel) } : {}),
      ...(persisted?.collaborationMode !== undefined ? { collaborationMode: structuredClone(persisted.collaborationMode) } : {}),
      ...(persisted?.goal ? { goal: structuredClone(persisted.goal) } : {}),
      ...(persisted?.goalRevisionCounter !== undefined ? { goalRevisionCounter: persisted.goalRevisionCounter } : {}),
      ...(persisted?.goalClearedAtSeq !== undefined ? { goalClearedAtSeq: persisted.goalClearedAtSeq } : {}),
      ...(persisted?.goalClearedAt !== undefined ? { goalClearedAt: persisted.goalClearedAt } : {}),
      ...(persisted?.forkedFromNativeId ? { forkedFromNativeId: persisted.forkedFromNativeId } : {}),
      ...(persisted?.forkBoundaryTurn !== undefined ? { forkBoundaryTurn: persisted.forkBoundaryTurn } : {}),
      ...(persisted?.forkContextPrelude ? { forkContextPrelude: persisted.forkContextPrelude } : {}),
      ...(restoredForkEvents ? {
        forkedEvents: restoredForkEvents,
        ...(restoredForkEventsTruncated ? { forkedEventsTruncated: true, staleHistory: true } : {}),
        ...(restoredForkEventsTotalCount !== undefined ? { forkedEventsTotalCount: restoredForkEventsTotalCount } : {}),
        ...(restoredForkFirstEventSeq !== undefined ? { forkedFirstEventSeq: restoredForkFirstEventSeq } : {}),
        hydrated: !restoredForkEventsTruncated,
      } : {
        ...(restoredForkEventsExternal ? { forkedEventsExternal: true, hydrated: false, staleHistory: true } : {}),
        ...(restoredForkEventsTruncated ? { forkedEventsTruncated: true, hydrated: false, staleHistory: true } : {}),
        ...(restoredForkEventsTotalCount !== undefined ? { forkedEventsTotalCount: restoredForkEventsTotalCount } : {}),
        ...(restoredForkFirstEventSeq !== undefined ? { forkedFirstEventSeq: restoredForkFirstEventSeq } : {}),
      }),
      ...(persisted?.lastTurnError ? { lastTurnError: structuredClone(persisted.lastTurnError) } : {}),
      ...(sanitizedBgWait?.tasks?.length ? { backgroundWait: sanitizedBgWait } : {}),
      ...(persisted?.brokerWaitingBackground === true ? { brokerWaitingBackground: true } : {}),
      ...(typeof persisted?.activeOperationId === 'string' && persisted.activeOperationId.length > 0 ? { activeOperationId: persisted.activeOperationId } : {}),
      ...(typeof persisted?.activeExecutorRunId === 'string' && persisted.activeExecutorRunId.length > 0 ? { activeExecutorRunId: persisted.activeExecutorRunId } : {}),
      ...(typeof persisted?.lastExecutorRevision === 'number' && Number.isFinite(persisted.lastExecutorRevision) ? { lastExecutorRevision: persisted.lastExecutorRevision } : {}),
      ...(Array.isArray(persisted?.settledExecutorRunIds) && persisted.settledExecutorRunIds.length > 0 ? { settledExecutorRunIds: persisted.settledExecutorRunIds.filter((v): v is string => typeof v === 'string' && v.length > 0).slice(-32) } : {}),
      ...(persisted?.pendingEndTurnOnBackgroundDrain === true ? { pendingEndTurnOnBackgroundDrain: true } : {}),
      ...(persisted?.autoDrainPaused === true ? { autoDrainPaused: true } : {}),
      ...(sanitizedInterruptedBg && (sanitizedInterruptedBg.tasks.length > 0 || sanitizedInterruptedBg.dismissed || (sanitizedInterruptedBg.dismissedIds?.length ?? 0) > 0 || (sanitizedInterruptedBg.dismissedUpTo ?? 0) > 0) ? { interruptedBackground: sanitizedInterruptedBg } : {}),
      ...(persisted?.turnOutcomes && Object.keys(persisted.turnOutcomes).length > 0 ? { turnOutcomes: structuredClone(persisted.turnOutcomes) } : {}),
      ...(persisted?.metadata !== undefined ? { metadata: structuredClone(persisted.metadata) } : {}),
      parentNativeId: lineage?.parentNativeId,
      agentRole: lineage?.agentRole,
      blank: restoredForkEvents ? false : blank,
      running: persisted?.brokerWaitingBackground === true,
      createdAt: epochMilliseconds(createdAt),
      updatedAt: epochMilliseconds(updatedAt),
      events: restoredForkEvents ? structuredClone(restoredForkEvents) : [],
    }
    this.sessions.set(session.sessionId, session)
    if (this.hasEmbeddedQueuedItems(session)) this.ensureExternalDrainWatcher(session)
    const knownBroker = this.knownBrokerActiveSessions.get(acpSessionId)
    if (knownBroker) {
      const staleKnown = (knownBroker.revision !== undefined && session.lastExecutorRevision !== undefined && knownBroker.revision < session.lastExecutorRevision)
        || Boolean(knownBroker.runId && session.settledExecutorRunIds?.includes(knownBroker.runId))
      if (!staleKnown) {
        if (knownBroker.revision !== undefined) {
          session.lastExecutorRevision = Math.max(session.lastExecutorRevision ?? 0, knownBroker.revision)
        }
        if (knownBroker.inFlight) {
          session.brokerInFlight = true
          if (knownBroker.runId !== undefined || knownBroker.revision !== undefined) {
            this.brokerManagedSessions.add(acpSessionId)
          }
        }
        if (knownBroker.waitingBackground) {
          session.brokerWaitingBackground = true
          session.running = true
          if (knownBroker.runId !== undefined || knownBroker.revision !== undefined) {
            this.brokerManagedSessions.add(acpSessionId)
          }
        }
        if (knownBroker.runId) session.activeExecutorRunId = knownBroker.runId
        if (knownBroker.operationId) session.activeOperationId = knownBroker.operationId
      }
    }
    return session
  }

  private applyDiscoveredSessionToWorkspace(
    workspace: AcpVirtualWorkspaceView,
    attached: Set<string>,
    item: AcpDiscoveredSession,
    previousTitles: ReadonlyMap<string, string | undefined>,
  ): void {
    const sessionId = formatBackendSessionId(this.backend, item.conversationId)
    if (this.deletedSessionIds.has(sessionId)) return
    if (!this.sessions.has(sessionId)) {
      this.registerSession(item.conversationId, workspace.path, item.title, item.createdAt, item.updatedAt, false, item)
    }
    const existing = this.sessions.get(sessionId)
    if (existing !== undefined) {
      if (this.backend === 'antigravity' && !this.inFlightModelSelections.has(sessionId)) {
        const currentSelected = this.selectedModels.get(sessionId)
        if (currentSelected === undefined || currentSelected.model === 'host-settings') {
          const selection = record(record(item).selection)
          if (selection.provider === this.backend && typeof selection.model === 'string' && selection.model !== 'host-settings') {
            this.selectedModels.set(sessionId, {
              provider: this.backend,
              model: selection.model,
              ...(typeof selection.reasoningEffort === 'string' && { reasoningEffort: selection.reasoningEffort }),
            })
          }
        }
      }
      const previousRole = existing.agentRole
      existing.parentNativeId = item.parentNativeId
      existing.agentRole = item.agentRole
      // Refresh activity from the Host without moving a live turn backwards.
      if (Number.isFinite(item.updatedAt)) {
        const updatedAt = Math.trunc(item.updatedAt)
        if (updatedAt > (existing.catalogUpdatedAt ?? existing.updatedAt) && !existing.running) existing.staleHistory = true
        // Old persisted projections recorded hydration time as activity. Reconcile
        // idle restored rows against native metadata on first discovery; live
        // turns retain their newer activity and later polls remain monotonic.
        const restoredIdle = this.restoredActivityPending.get(sessionId) === existing.updatedAt && !existing.running
        this.restoredActivityPending.delete(sessionId)
        existing.catalogUpdatedAt = updatedAt
        existing.updatedAt = restoredIdle ? updatedAt : Math.max(existing.updatedAt, updatedAt)
      }
      if (!previousTitles.has(sessionId) || existing.title === previousTitles.get(sessionId)) {
        const title = this.titles.nativeTitle(item.title)
        const fallback = !title || title === this.backendLabel()
        if (!title && !item.agentRole && previousRole && existing.title === previousRole && !existing.titleOverridden) {
          existing.title = undefined
        }
        this.titles.applyNative(existing, fallback && item.agentRole ? item.agentRole : item.title)
      }
    }
    if (!this.archivedSessionIds.has(sessionId) && !attached.has(sessionId)) {
      workspace.sessionIds.push(sessionId)
      attached.add(sessionId)
    }
  }

  private async discoverAndAttachSessions(workspace: AcpVirtualWorkspaceView, limit = 30): Promise<void> {
    const previousTitles = new Map([...this.sessions].map(([id, session]) => [id, session.title]))
    const discovered = (await this.client.listSessions?.(workspace.path, this.backend, limit) ?? []).slice(0, limit)
    const attached = new Set(workspace.sessionIds)
    for (const item of discovered) {
      this.applyDiscoveredSessionToWorkspace(workspace, attached, item, previousTitles)
    }
    workspace.sessionCount = workspace.sessionIds.length
    this.sortWorkspaceSessions(workspace)
    workspace.updatedAt = new Date().toISOString()
  }

  private attachSessionToWorkspace(cwd: string, sessionId: string): void {
    const workspace = [...this.workspaceById.values()].find(item => item.path === cwd)
      ?? createAcpWorkspaceView(cwd, this.backend)
    const sessionIds = [sessionId, ...workspace.sessionIds.filter(id => id !== sessionId)]
    const next = {
      ...workspace,
      sessionIds,
      sessionCount: sessionIds.length,
      updatedAt: new Date().toISOString(),
    }
    this.workspaceById.set(next.workspaceId, next)
    if (this.selectedWorkspaceId === undefined) this.selectedWorkspaceId = next.workspaceId
  }

  private async ensureInitialSession(workspace: AcpVirtualWorkspaceView): Promise<AcpSessionState> {
    const cwd = workspace.path
    const created = await this.client.createSession(cwd, 'agent', this.backend)
    const sessionId = created.sessionId
    const title = this.backend === 'antigravity' ? 'Antigravity' : workspace.title
    const session = this.registerSession(sessionId, cwd, title)
    this.attachSessionToWorkspace(cwd, session.sessionId)
    const seq = this.nextProjectionSeq()
    this.events.emitRemoteEvent('api-session/added', [this.sessionSummary(session, seq)])
    this.events.publishProjection(session.sessionId, 'title', session.title ?? this.backendLabel(), seq)
    this.events.publishProjection(session.sessionId, 'modelSelection', this.modelSelectionProjection(session.sessionId), seq)
    this.publishWorkspaceBaseline()
    return session
  }

  private async handleSessionList(): Promise<unknown[]> {
    for (const workspace of this.workspaceById.values()) {
      await this.discoverAndAttachSessions(workspace)
      if (workspace.sessionIds.length === 0) {
        await this.ensureInitialSession(workspace)
      }
    }
    return this.sessionSummaries()
  }

  private sessionSummaries(): unknown[] {
    const selected = this.selectedWorkspaceId === undefined
      ? undefined
      : this.workspaceById.get(this.selectedWorkspaceId)
    const allowed = new Set(selected?.sessionIds ?? [...this.sessions.keys()])
    return [...this.sessions.values()]
      .filter(session => allowed.has(session.sessionId) && !this.archivedSessionIds.has(session.sessionId))
      .sort((a, b) => b.updatedAt - a.updatedAt || a.sessionId.localeCompare(b.sessionId))
      .map(session => this.sessionSummary(session, 0))
  }

  private sortWorkspaceSessions(workspace: AcpVirtualWorkspaceView): void {
    workspace.sessionIds.sort((a, b) =>
      (this.sessions.get(b)?.updatedAt ?? 0) - (this.sessions.get(a)?.updatedAt ?? 0) || a.localeCompare(b))
  }

  private sessionSummary(session: AcpSessionState, asOfSeq: number): JsonRecord {
    return {
      sessionId: session.sessionId,
      agentAvailable: true,
      running: session.running,
      blank: session.blank,
      cwd: session.cwd,
      updatedAt: session.updatedAt,
      projections: {
        kind: 'sequenced',
        asOfSeq,
        values: {
          title: session.title ?? acpBackendLabel(this.backend),
          sessionListMetadata: { blank: session.blank, lastPromptAt: null },
          modelSelection: this.modelSelectionProjection(session.sessionId),
          permissions: this.permissionsProjection(session.sessionId),
          imageLimits: acpImageLimits(this.backend),
        },
      },
    }
  }

  private resolveSessionId(rawId: string): string {
    if (this.sessions.has(rawId)) {
      return rawId
    }
    const prefixed = formatBackendSessionId(this.backend, rawId)
    if (this.sessions.has(prefixed)) {
      return prefixed
    }
    throw Object.assign(new Error('The Session was not found.'), { code: 'session-not-found' })
  }

  private modelSelection(sessionId: string): AcpModelSelection {
    const resolved = this.resolveSessionId(sessionId)
    return this.selectedModels.get(resolved) ?? this.selectedModels.get(sessionId) ?? modelCatalog(this.backend).default
  }

  private modelSelectionProjection(sessionId: string): { lastUsed: AcpModelSelection; next: AcpModelSelection; pendingModel?: AcpModelSelection } {
    const resolved = this.resolveSessionId(sessionId)
    const selection = this.modelSelection(sessionId)
    const pending = this.pendingModels.get(resolved) ?? this.pendingModels.get(sessionId)
    return {
      lastUsed: selection,
      next: pending ?? selection,
      ...(pending ? { pendingModel: pending } : {}),
    }
  }

  private permissionSelection(sessionId: string): AcpPermissionPreset | undefined {
    const resolved = this.resolveSessionId(sessionId)
    return this.selectedPermissions.get(resolved) ?? this.selectedPermissions.get(sessionId)
  }

  private permissionsProjection(sessionId: string): unknown {
    return acpPermissionsProjection(this.permissionSelection(sessionId))
  }

  private async setPermissionSelection(sessionId: string, preset: AcpPermissionPreset | undefined, signal?: AbortSignal, skipUpstream = false): Promise<void> {
    const resolved = this.resolveSessionId(sessionId)
    if (!skipUpstream && this.client.selectPermission) {
      await this.client.selectPermission(nativeAcpId(resolved, this.backend), this.backend, preset ?? 'workspace-write', signal)
    }
    if (preset === undefined) {
      this.selectedPermissions.delete(resolved)
      this.selectedPermissions.delete(sessionId)
    } else {
      this.selectedPermissions.set(resolved, preset)
      this.selectedPermissions.set(sessionId, preset)
    }
    const seq = this.nextProjectionSeq()
    this.events.publishProjection(resolved, 'permissions', this.permissionsProjection(resolved), seq)
    if (resolved !== sessionId) {
      this.events.publishProjection(sessionId, 'permissions', this.permissionsProjection(resolved), seq)
    }
    const session = this.sessions.get(resolved)
    if (session !== undefined) this.syncSessionCache(session)
    if (this.backend === 'antigravity') {
      const mode = preset === 'danger-full-access' ? 'auto' : (this.approvalModes.get(resolved) ?? 'auto')
      this.approvalModes.set(resolved, mode)
    }
    this.persistDurableState()
  }

  private setApprovalMode(sessionId: string, mode: 'auto' | 'read-only' | 'on-request'): void {
    const resolved = this.resolveSessionId(sessionId)
    this.approvalModes.set(resolved, mode)
    if (resolved !== sessionId) this.approvalModes.set(sessionId, mode)
    this.persistDurableState()
  }

  private getApprovalMode(sessionId: string): 'auto' | 'read-only' | 'on-request' {
    const resolved = this.resolveSessionId(sessionId)
    return this.approvalModes.get(resolved) ?? this.approvalModes.get(sessionId) ?? 'auto'
  }

  private commandList(args: JsonRecord): unknown[] {
    const rawId = extractSessionId(args)
    const resolvedId = rawId ? this.resolveSessionId(rawId) : undefined
    const session = resolvedId ? this.sessions.get(resolvedId) : undefined
    const commands: Array<{ name: string; description: string; input?: { hint: string } }> = [{
      name: 'permission',
      description: `Switch the ${this.backendLabel()} Remote sandbox mode and approval policy`,
      input: { hint: '<preset>' },
    }]
    const seen = new Set(commands.map(c => c.name))
    for (const cmd of session?.availableCommands ?? []) {
      if (!cmd.name || seen.has(cmd.name)) continue
      seen.add(cmd.name)
      commands.push({
        name: cmd.name,
        description: cmd.description ?? `${this.backendLabel()} · ${cmd.name}`,
      })
    }
    return commands
  }

  private async executeCommand(args: JsonRecord): Promise<unknown> {
    const rawId = requiredString(args.agentId ?? args.sessionId, 'agentId')
    const sessionId = this.resolveSessionId(rawId)
    const line = requiredString(args.line, 'command line').trim()
    const match = /^\/permission(?:\s+([\s\S]*))?$/u.exec(line)
    if (match === null) return undefined

    const commandId = `acp-permission:${++this.commandSeq}`
    const requested = (match[1] ?? '').trim()
    if (requested === '') {
      return {
        commandId,
        result: { kind: 'success', text: `current preset ${this.permissionSelection(sessionId) ?? 'Host settings (not reported)'}` },
      }
    }
    if (!isAcpPermissionPreset(requested)) {
      return {
        commandId,
        result: { kind: 'error', text: `unknown preset "${requested}" (available: workspace-write, danger-full-access)` },
      }
    }
    try {
      await this.setPermissionSelection(sessionId, requested)
    } catch (error) {
      return { commandId, result: { kind: 'error', text: error instanceof Error ? error.message : 'Failed to update permission preset.' } }
    }
    return { commandId, result: { kind: 'success', text: `preset ${requested}` } }
  }

  private async flushPendingModelUpstream(rawSessionId: string, acpSessionId: string): Promise<void> {
    if (!this.client.selectModel) return
    const formatted = formatBackendSessionId(this.backend, toNativeSessionId(rawSessionId))
    const sessionId = this.sessions.has(rawSessionId)
      ? rawSessionId
      : (this.sessions.has(formatted) ? formatted : rawSessionId)
    if (
      this.inFlightModelSelections.has(sessionId)
      || this.inFlightModelSelections.has(formatted)
      || this.inFlightModelSelections.has(rawSessionId)
    ) {
      return
    }
    const pending = this.pendingModels.get(sessionId) ?? this.pendingModels.get(rawSessionId)
    if (!pending || pending.model === 'host-settings') return
    const startRev = this.configRevisions.get(sessionId) ?? 0
    try {
      const confirmed = await this.client.selectModel(acpSessionId, this.backend, pending)
      if (
        this.inFlightModelSelections.has(sessionId)
        || (this.configRevisions.get(sessionId) ?? 0) !== startRev
      ) {
        return
      }
      if (confirmed?.deferred !== true) {
        const applied: AcpModelSelection = {
          provider: confirmed?.provider ?? pending.provider,
          model: confirmed?.model ?? pending.model,
          ...((confirmed?.reasoningEffort ?? pending.reasoningEffort) !== undefined
            ? { reasoningEffort: confirmed?.reasoningEffort ?? pending.reasoningEffort }
            : {}),
        }
        const nextRev = startRev + 1
        this.configRevisions.set(sessionId, nextRev)
        this.pendingModels.delete(sessionId)
        this.pendingModels.delete(rawSessionId)
        this.selectedModels.set(sessionId, applied)
        if (rawSessionId && rawSessionId !== sessionId) this.selectedModels.set(rawSessionId, applied)
        this.modelDefaults.delete(sessionId)
        const session = this.sessions.get(sessionId)
        if (session) {
          delete session.pendingModel
          session.updatedAt = Math.max(session.updatedAt, Date.now())
          this.syncSessionCache(session)
        }
        this.persistDurableState(sessionId)
        const seq = this.nextProjectionSeq()
        const projection = this.modelSelectionProjection(sessionId)
        this.events.publishProjection(sessionId, 'modelSelection', projection, seq)
        if (rawSessionId && rawSessionId !== sessionId) {
          this.events.publishProjection(rawSessionId, 'modelSelection', projection, seq)
        }
      }
    } catch {
      if (
        !this.inFlightModelSelections.has(sessionId)
        && (this.configRevisions.get(sessionId) ?? 0) === startRev
      ) {
        this.clearPendingModel(sessionId)
      }
    }
  }

  private clearPendingModel(rawSessionId: string): void {
    const formatted = formatBackendSessionId(this.backend, toNativeSessionId(rawSessionId))
    const sessionId = this.sessions.has(rawSessionId)
      ? rawSessionId
      : (this.sessions.has(formatted) ? formatted : rawSessionId)
    const hadPending = this.pendingModels.has(sessionId) || this.pendingModels.has(rawSessionId)
    this.pendingModels.delete(sessionId)
    this.pendingModels.delete(rawSessionId)
    const session = this.sessions.get(sessionId)
    const hadSessionPending = Boolean(session?.pendingModel)
    if (session) {
      delete session.pendingModel
      session.updatedAt = Date.now()
      this.syncSessionCache(session)
    }
    if (hadPending || hadSessionPending) {
      this.configRevisions.set(sessionId, (this.configRevisions.get(sessionId) ?? 0) + 1)
      this.persistDurableState(sessionId)
      const seq = this.nextProjectionSeq()
      const projection = this.modelSelectionProjection(sessionId)
      this.events.publishProjection(sessionId, 'modelSelection', projection, seq)
      if (rawSessionId && rawSessionId !== sessionId) {
        this.events.publishProjection(rawSessionId, 'modelSelection', projection, seq)
      }
    }
  }

  /**
   * Single-authority one-way upstream `session/update` handler:
   * - Ignored while an explicit `selectModel` RPC is in flight.
   * - If `pendingModels.get(sessionId)` matches, promotes `pendingModel -> selectedModel`,
   *   deletes `pendingModel`, increments `configRevision`, and persists.
   * - Otherwise only populates `selectedModels` if unset / `'host-settings'`;
   *   NEVER emits drift anomalies and NEVER fires reverse heal RPCs.
   */
  private acceptUpstreamModelUpdate(
    rawSessionId: string,
    candidate: AcpModelSelection,
  ): boolean {
    const formatted = formatBackendSessionId(this.backend, toNativeSessionId(rawSessionId))
    const sessionId = this.sessions.has(rawSessionId)
      ? rawSessionId
      : (this.sessions.has(formatted) ? formatted : rawSessionId)
    if (
      this.inFlightModelSelections.has(sessionId)
      || this.inFlightModelSelections.has(formatted)
      || this.inFlightModelSelections.has(rawSessionId)
    ) {
      return false
    }
    const pending = this.pendingModels.get(sessionId) ?? this.pendingModels.get(rawSessionId)
    if (pending) {
      const matchesPending = candidate.provider === pending.provider
        && candidate.model === pending.model
        && (pending.reasoningEffort === undefined || candidate.reasoningEffort === undefined || candidate.reasoningEffort === pending.reasoningEffort)
      if (matchesPending) {
        const committed: AcpModelSelection = {
          provider: candidate.provider,
          model: candidate.model,
          ...(candidate.reasoningEffort !== undefined ? { reasoningEffort: candidate.reasoningEffort } : pending.reasoningEffort !== undefined ? { reasoningEffort: pending.reasoningEffort } : {}),
        }
        this.configRevisions.set(sessionId, (this.configRevisions.get(sessionId) ?? 0) + 1)
        this.pendingModels.delete(sessionId)
        this.pendingModels.delete(rawSessionId)
        this.modelDefaults.delete(sessionId)
        const session = this.sessions.get(sessionId)
        if (session) {
          delete session.pendingModel
          session.updatedAt = Math.max(session.updatedAt, Date.now())
        }
        this.selectedModels.set(sessionId, committed)
        if (rawSessionId && rawSessionId !== sessionId) this.selectedModels.set(rawSessionId, committed)
        this.persistDurableState(sessionId)
        return true
      }
    }
    const existing = this.selectedModels.get(sessionId)
    if ((existing === undefined || existing.model === 'host-settings') && candidate.model !== 'host-settings') {
      this.selectedModels.set(sessionId, candidate)
      return true
    }
    return false
  }

  private async hostSessionModels(sessionId: string, populateIfUnset = true): Promise<AcpSessionModels & { defaultModel?: string; defaultEffort?: string; pendingModel?: AcpModelSelection }> {
    const resolvedId = this.resolveSessionId(sessionId)
    const pendingModel = this.pendingModels.get(resolvedId) ?? this.pendingModels.get(sessionId)
    const models = await this.client.sessionModels?.(nativeAcpId(resolvedId, this.backend), this.backend).catch(() => undefined)
    if (!models) {
      const catalog = modelCatalog(this.backend, true)
      return {
        current: this.modelSelection(resolvedId),
        routable: false,
        groups: catalog.groups,
        failures: [],
        ...(pendingModel ? { pendingModel } : {}),
      }
    }
    const existing = this.selectedModels.get(resolvedId)
    if (
      populateIfUnset
      && !this.inFlightModelSelections.has(resolvedId)
      && (existing === undefined || existing.model === 'host-settings')
      && models.current.model !== 'host-settings'
    ) {
      this.selectedModels.set(resolvedId, models.current)
    }
    const effectiveCurrent = (existing && existing.model !== 'host-settings')
      ? existing
      : (this.selectedModels.get(resolvedId) ?? models.current)
    // Host settings are intentionally unknown. Surface a catalog default without
    // projecting it as a confirmed selection or sending an upstream mutation.
    const providerGroup = models.groups.find(group => group.id.toLowerCase() === effectiveCurrent.provider.toLowerCase())
    const firstModel = effectiveCurrent.model === 'host-settings' ? providerGroup?.models[0] : undefined
    if (firstModel) {
      const defaultEffort = effectiveCurrent.reasoningEffort ?? firstModel.reasoning?.defaultEffort
      const defaults = { defaultModel: firstModel.id, ...(defaultEffort === undefined ? {} : { defaultEffort }) }
      this.modelDefaults.set(resolvedId, defaults)
      return { ...models, current: effectiveCurrent, ...defaults, ...(pendingModel ? { pendingModel } : {}) }
    }
    this.modelDefaults.delete(resolvedId)
    return { ...models, current: effectiveCurrent, ...(pendingModel ? { pendingModel } : {}) }
  }

  private async selectModel(request: JsonRecord): Promise<unknown> {
    const rawSessionId = extractSessionId(request)
    const sessionId = this.resolveSessionId(rawSessionId)
    const provider = requiredString(request.provider, 'provider')
    const model = requiredString(request.model, 'model')
    const reasoningEffort = string(request.reasoningEffort)
    const catalog = await this.hostSessionModels(sessionId, false)
    if (!catalog.routable) return failure('model-unavailable', 'The Host model catalog is read-only.')
    const group = catalog.groups.find(g => g.id === provider || g.id.toLowerCase() === provider.toLowerCase())
    let targetModel = group?.models.find(item => item.id === model)
    if (targetModel === undefined) {
      const aliases = group?.models.filter(item => item.id.endsWith(`/${model}`) || model.endsWith(`/${item.id}`))
      if (aliases?.length === 1) targetModel = aliases[0]
    }
    if (group === undefined || targetModel === undefined) {
      return failure('model-unavailable', `The selected ${this.backend} model is unavailable on this Host.`)
    }
    const supportedEfforts = targetModel.reasoning?.efforts.map(effort => effort.id) ?? []
    if (reasoningEffort !== undefined && !supportedEfforts.includes(reasoningEffort)) {
      return failure('model-unavailable', `The selected reasoning effort is unavailable for this ${this.backend} model.`)
    }
    const selected: AcpModelSelection = {
      provider: group.id,
      model: targetModel.id,
      ...(reasoningEffort === undefined ? {} : { reasoningEffort }),
    }
    if (!this.client.selectModel) return failure('model-unavailable', 'The Host does not support ACP model selection.')
    const revision = (this.configRevisions.get(sessionId) ?? 0) + 1
    this.configRevisions.set(sessionId, revision)
    this.inFlightModelSelections.set(sessionId, { revision, target: selected })
    try {
      const confirmed = await this.client.selectModel(nativeAcpId(sessionId, this.backend), this.backend, selected)
      if ((this.configRevisions.get(sessionId) ?? 0) !== revision) {
        const currentPending = this.pendingModels.get(sessionId)
        return success({
          selected: this.modelSelection(sessionId),
          configRevision: this.configRevisions.get(sessionId) ?? revision,
          ...(currentPending ? { deferred: true, pendingModel: currentPending } : {}),
        })
      }
      const deferred = confirmed.deferred === true
      const requestedSelection: AcpModelSelection = {
        provider: confirmed.provider,
        model: confirmed.model,
        ...(confirmed.reasoningEffort === undefined ? {} : { reasoningEffort: confirmed.reasoningEffort }),
      }
      const session = this.sessions.get(sessionId)
      if (deferred) {
        const previousApplied = confirmed.applied
          ?? this.selectedModels.get(sessionId)
          ?? (catalog.current.model !== 'host-settings' ? catalog.current : undefined)
        if (previousApplied) {
          this.selectedModels.set(sessionId, previousApplied)
          if (rawSessionId && rawSessionId !== sessionId) this.selectedModels.set(rawSessionId, previousApplied)
        }
        this.pendingModels.set(sessionId, requestedSelection)
        if (rawSessionId && rawSessionId !== sessionId) this.pendingModels.set(rawSessionId, requestedSelection)
        if (session) session.pendingModel = requestedSelection
      } else {
        this.pendingModels.delete(sessionId)
        if (rawSessionId && rawSessionId !== sessionId) this.pendingModels.delete(rawSessionId)
        if (session) delete session.pendingModel
        this.selectedModels.set(sessionId, requestedSelection)
        this.modelDefaults.delete(sessionId)
        if (rawSessionId && rawSessionId !== sessionId) this.selectedModels.set(rawSessionId, requestedSelection)
      }
      if (session !== undefined) {
        session.updatedAt = Math.max(session.updatedAt, Date.now())
        if (this.backend === 'antigravity' && this.client.isDirectHostClient === true && typeof this.client.call === 'function') {
          const resolved = record(await this.client.call('dsh/sessionResolve', { sessionId, backend: this.backend }).catch(() => ({})))
          if ((this.configRevisions.get(sessionId) ?? 0) === revision) {
            this.applyRuntimeSessionMetadata(session, resolved)
          }
        }
        if ((this.configRevisions.get(sessionId) ?? 0) === revision) {
          this.syncSessionCache(session, true)
        }
      }
      if ((this.configRevisions.get(sessionId) ?? 0) !== revision) {
        const currentPending = this.pendingModels.get(sessionId)
        return success({
          selected: this.modelSelection(sessionId),
          configRevision: this.configRevisions.get(sessionId) ?? revision,
          ...(currentPending ? { deferred: true, pendingModel: currentPending } : {}),
        })
      }
      this.persistDurableState(sessionId)
      const seq = this.nextProjectionSeq()
      this.events.publishProjection(sessionId, 'modelSelection', this.modelSelectionProjection(sessionId), seq)
      if (rawSessionId && rawSessionId !== sessionId) {
        this.events.publishProjection(rawSessionId, 'modelSelection', this.modelSelectionProjection(sessionId), seq)
      }
      return success({
        selected: this.modelSelection(sessionId),
        configRevision: revision,
        ...(deferred ? { deferred: true, pendingModel: requestedSelection } : {}),
      })
    } finally {
      if (this.inFlightModelSelections.get(sessionId)?.revision === revision) {
        this.inFlightModelSelections.delete(sessionId)
      }
    }
  }

  private publishWorkspaceBaseline(): void {
    for (const queue of this.workspaceStreams) {
      for (const workspace of this.visibleWorkspaces()) {
        queue.push({ type: 'upsert', workspace: nativeWorkspace(workspace) })
      }
      queue.push({ type: 'archived', archivedSessionIds: [...this.archivedSessionIds] })
    }
  }

  private nextProjectionSeq(): number {
    this.lastProjectionSeq += 1
    return this.lastProjectionSeq
  }

  private primitivesContext(): AcpPrimitivesContext {
    const owner = this
    return {
      backend: this.backend,
      sessions: this.sessions,
      archivedSessionIds: this.archivedSessionIds,
      terminatedBackgroundTerminals: this.terminatedBackgroundTerminals,
      transcriptOverrides: this.transcriptOverrides,
      homeDirOverride: this.homeDirOverride,
      isSessionBusyForSurgery: session => owner.isSessionBusyForSurgery(session),
      isSessionWaiting: session => owner.isSessionWaiting(session),
      resolveTurnPhase: session => owner.syncTurnPhase(session),
      resolveActiveTurnId: session => owner.resolveActiveTurnId(session),
      refreshBrokerSessionState: async nativeId => {
        if (owner.backend === 'antigravity') {
          await owner.sourceSnapshot(nativeId).catch(() => undefined)
        }
      },
      persistDurableState: () => owner.persistDurableState(),
      setApprovalMode: (id, mode) => owner.setApprovalMode(id, mode),
      getApprovalMode: id => owner.getApprovalMode(id),
      resolveQueueSession: req => owner.resolveQueueSession(req),
      ensureSessionRegistered: id => owner.ensureSessionRegistered(id),
      registerSession: (...args) => owner.registerSession(...args),
      attachSessionToWorkspace: (cwd, id) => owner.attachSessionToWorkspace(cwd, id),
      hydrateSession: (session, forceReload) => owner.hydrateSession(session, forceReload),
      loadSessionEvents: session => owner.loadSessionEvents(session),
      syncSessionCache: session => owner.syncSessionCache(session),
      publishWorkspaceBaseline: () => owner.publishWorkspaceBaseline(),
      publishProjection: (id, key, val, seq) => owner.events.publishProjection(id, key, val, seq),
      emitRemoteEvent: (ev, args) => owner.events.emitRemoteEvent(ev, args),
      nextProjectionSeq: () => owner.nextProjectionSeq(),
      hostSessionModels: id => owner.hostSessionModels(id),
      selectModel: req => owner.selectModel(req),
      permissionSelection: id => owner.permissionSelection(id),
      setPermissionSelection: (id, preset, sig, skipUpstream) => owner.setPermissionSelection(id, preset, sig, skipUpstream),
      closeNativeSession: async session => {
        if (owner.backend === 'antigravity' && owner.client.call) {
          await owner.client.call('session/close', { sessionId: session.acpSessionId, backend: 'antigravity' })
        }
      },
      createSession: (req, sig) => owner.createSession(req, sig),
      prompt: (req, sig) => owner.prompt(req, sig),
      cancel: (req, sig) => owner.cancel(req, sig),
      renameSession: req => owner.renameSession(req),
      applyArchived: id => owner.applyArchived(id),
      setSessionMode: async (session, modeId, sig) => {
        if (!owner.client.call) return undefined
        return owner.client.call('session/set_mode', { backend: owner.backend, sessionId: session.acpSessionId, modeId }, sig)
      },
      getPendingRequests: sessionId => owner.sessionPendingRequests(sessionId),
      deleteSession: session => owner.deleteSession(session),
      cacheImageAttachments: (id, content) => owner.cacheImageAttachments(id, content),
      evictSpilledForkEvents: session => owner.evictSpilledForkEvents(session),
      brokerExecutorCall: (method, params, sig) => owner.brokerExecutorCall(method, params, sig),
    }
  }
}

export { acpCwdWorkspaceId, createAcpWorkspaceView, discoverAcpVirtualWorkspaces, modelCatalog } from './virtual-catalog.js'
export { acpPermissionsProjection, deriveSessionTurnPhase, isAcpPermissionPreset, syncSessionTurnPhase } from './virtual-contract.js'
export {
  AcpDurableStateStore,
  assertAhpTransitionInvariants,
  assertSessionCapabilityInvariants,
  resolveAcpCapabilityTraits,
  type AhpCapabilityTraits,
  type AhpSyncTier,
  type AhpThreadSnapshot,
  type AhpTransitionAction,
  type PersistedAcpHarnessData,
  type PersistedAcpSessionState,
} from './virtual-state-machine.js'
export type { AcpModelSelection, AcpModelView, AcpVirtualWorkspaceView } from './virtual-catalog.js'
export type { AcpClientLike, AcpPermissionPreset, AcpTurnPhase } from './virtual-contract.js'
