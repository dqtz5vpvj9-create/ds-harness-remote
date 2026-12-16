import { AcpLedgerDb } from './acp-ledger-db.js'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs'
import { dirname, join } from 'node:path'
import type { AcpCatalogBackend, AcpModelSelection } from './virtual-catalog.js'
import type { AcpPermissionPreset, AcpPromptSubmission, AcpSessionState, JsonRecord } from './virtual-contract.js'

export type AhpSyncTier = 'baseline' | 'lifecycle-bridged'

export interface AhpCapabilityTraits {
  steer: 'turn-boundary' | 'in-step-inject'
  approval: 'preauthorized-only' | 'interactive-bridge'
  externalSync: 'eventual-mtime' | 'lease-coordinated'
  configApply: 'turn-boundary' | 'hot-apply'
  continuation: 'turn-respawn' | 'in-loop-continue'
}

export function resolveAcpCapabilityTraits(
  backend: AcpCatalogBackend,
  hasInteractiveApprove = false,
): { syncTier: AhpSyncTier; traits: AhpCapabilityTraits } {
  return {
    syncTier: 'baseline',
    traits: {
      steer: 'turn-boundary',
      approval: hasInteractiveApprove || backend === 'antigravity' ? 'interactive-bridge' : 'preauthorized-only',
      externalSync: 'eventual-mtime',
      configApply: backend === 'antigravity' ? 'hot-apply' : 'turn-boundary',
      continuation: 'turn-respawn',
    },
  }
}

export function resolveAcpUnavailableMethods(backend: AcpCatalogBackend): Record<string, string> {
  const unavailable: Record<string, string> = {
    'thread/revert': 'This ACP backend manages conversation history internally and does not expose turn-level transcript truncation.',
    'thread/inject_items': 'This ACP backend does not support out-of-band transcript item injection.',
    'review/start': 'This ACP backend does not expose a native review primitive.',
    'thread/shellCommand': 'This ACP backend does not expose a native shellCommand primitive.',
    'thread/memoryMode/set': 'This ACP backend does not expose runtime memory mode toggling.',
    'config/read': 'This ACP backend does not expose a native key-value config store.',
    'config/value/write': 'This ACP backend does not expose a native key-value config store.',
  }
  if (backend === 'antigravity') {
    for (const method of ['thread/queue/add', 'thread/queue/list', 'thread/queue/update', 'thread/queue/delete',
      'thread/queue/reorder', 'thread/queue/start', 'hhpi/queue/list', 'hhpi/queue/steer',
      'hhpi/queue/pause', 'hhpi/queue/resume', 'hhpi/queue/resolveUnverified']) {
      unavailable[method] = 'Queueing is managed by the connected client.'
    }
    for (const method of ['thread/backgroundTerminals/terminate', 'thread/backgroundTerminals/clean', 'thread/backgroundTerminals/dismiss']) {
      unavailable[method] = 'Background tasks are available as read-only history.'
    }
  }
  if (backend !== 'antigravity') {
    const compact = 'This ACP backend does not expose a native compaction command.'
    unavailable['thread/compact/start'] = compact
    unavailable['rollout/compress'] = compact
    unavailable['account/usage/read'] = 'This ACP backend does not expose account quota usage.'
    unavailable['account/list'] = 'This ACP backend does not switch accounts.'
    unavailable['account/select'] = 'This ACP backend does not switch accounts.'
    const background = 'This ACP backend does not expose per-thread background terminal task logs.'
    unavailable['thread/backgroundTerminals/list'] = background
    unavailable['thread/backgroundTerminals/terminate'] = background
    unavailable['thread/backgroundTerminals/clean'] = background
    unavailable['thread/backgroundTerminals/dismiss'] = background
  }
  return unavailable
}

export interface PersistedAcpSessionState {
  cwd?: string
  createdAt?: number
  updatedAt?: number
  blank?: boolean
  queuedPrompts?: AcpPromptSubmission[]
  inFlightQueuedItem?: { item: AcpPromptSubmission; originalIndex: number }
  customTitle?: string
  selectedModel?: AcpModelSelection
  pendingModel?: AcpModelSelection
  configRevision?: number
  permissionPreset?: AcpPermissionPreset
  approvalMode?: 'auto' | 'read-only' | 'on-request'
  collaborationMode?: AcpSessionState['collaborationMode']
  acpMode?: string
  contextPressure?: { pressureTokens?: number; contextWindow?: number }
  availableCommands?: Array<{ name: string; description?: string }>
  goal?: AcpSessionState['goal']
  goalRevisionCounter?: number
  goalClearedAtSeq?: number
  goalClearedAt?: number
  forkedFromNativeId?: string
  forkBoundaryTurn?: number
  forkContextPrelude?: string
  forkedEvents?: AcpSessionState['events']
  forkedEventsExternal?: boolean
  forkedEventsTruncated?: boolean
  forkedEventsTotalCount?: number
  forkedFirstEventSeq?: number
  lastTurnError?: AcpSessionState['lastTurnError']
  backgroundWait?: AcpSessionState['backgroundWait']
  brokerWaitingBackground?: boolean
  activeOperationId?: string
  activeExecutorRunId?: string
  lastExecutorRevision?: number
  settledExecutorRunIds?: string[]
  pendingEndTurnOnBackgroundDrain?: boolean
  autoDrainPaused?: boolean
  interruptedBackground?: AcpSessionState['interruptedBackground']
  turnOutcomes?: AcpSessionState['turnOutcomes']
  metadata?: JsonRecord
}

export interface PersistedAcpHarnessData {
  version: 1
  configStore?: unknown
  archivedSessionIds: string[]
  deletedSessionIds?: string[]
  sessions: Record<string, PersistedAcpSessionState>
}

/**
 * Atomic JSON store satisfying Spec 1.3 Mandatory Host-Restart Durable Set
 * (`queue`, `desiredConfig`, `customTitle`, `archived`).
 */
export class AcpDurableStateStore {
  private forkDirEnsured = false
  private readonly savedForkRefs = new Map<string, { ref: WeakRef<object>; length: number }>()
  private readonly ledger: AcpLedgerDb
  constructor(private readonly filePath?: string) { this.ledger = new AcpLedgerDb(filePath) }
  get database() { return this.ledger.database }
  get path() { return this.filePath }
  close() { this.ledger.close() }
  bindOperationAnchor(backend: string, sessionId: string, nativeUserAnchor: string, operationId: string): void {
    this.ledger.bindOperationAnchor(backend, sessionId, nativeUserAnchor, operationId)
  }
  getOperationBindings(backend: string, sessionId: string): Record<string, string> {
    return this.ledger.getOperationBindings(backend, sessionId)
  }

  private forkedEventsDir(): string | undefined {
    return this.filePath ? join(dirname(this.filePath), 'forked-events') : undefined
  }

  private forkedEventsPath(sid: string): string | undefined {
    const dir = this.forkedEventsDir()
    if (!dir) return undefined
    const hash = createHash('sha256').update(sid).digest('hex').slice(0, 24)
    return join(dir, `${hash}.json`)
  }

  hasForkedEventsSidecar(sid: string): boolean {
    const fp = this.forkedEventsPath(sid)
    return Boolean(fp && existsSync(fp))
  }

  loadForkedEvents(sid: string): PersistedAcpSessionState['forkedEvents'] | undefined {
    const fp = this.forkedEventsPath(sid)
    if (!fp) return undefined
    try {
      const raw = readFileSync(fp, 'utf8')
      const parsed = JSON.parse(raw)
      return Array.isArray(parsed) ? parsed as PersistedAcpSessionState['forkedEvents'] : undefined
    } catch {
      return undefined
    }
  }

  private persistForkedEventsSidecar(sid: string, events: NonNullable<PersistedAcpSessionState['forkedEvents']>): boolean {
    const dir = this.forkedEventsDir()
    const fp = this.forkedEventsPath(sid)
    if (!dir || !fp) return false
    const cached = this.savedForkRefs.get(sid)
    if (cached && cached.ref.deref() === events && cached.length === events.length && existsSync(fp)) {
      return true
    }
    const tmpPath = `${fp}.${process.pid}.tmp`
    try {
      if (!this.forkDirEnsured || !existsSync(dir)) {
        mkdirSync(dir, { recursive: true })
        this.forkDirEnsured = true
      }
      writeFileSync(tmpPath, JSON.stringify(events), 'utf8')
      renameSync(tmpPath, fp)
      this.savedForkRefs.set(sid, { ref: new WeakRef(events), length: events.length })
      return true
    } catch {
      this.forkDirEnsured = false
      try { rmSync(tmpPath, { force: true }) } catch { /* read-only filesystem */ }
      return false
    }
  }

  private spillInlineForkedEvents(sessions: Record<string, PersistedAcpSessionState>): { sessions: Record<string, PersistedAcpSessionState>; migrated: boolean } {
    if (!this.filePath) return { sessions, migrated: false }
    let migrated = false
    const out: Record<string, PersistedAcpSessionState> = {}
    for (const [sid, entry] of Object.entries(sessions)) {
      if (entry && Array.isArray(entry.forkedEvents) && entry.forkedEvents.length > 0) {
        if (this.persistForkedEventsSidecar(sid, entry.forkedEvents)) {
          const { forkedEvents: _omitted, ...rest } = entry
          out[sid] = { ...rest, forkedEventsExternal: true }
          migrated = true
          continue
        }
      }
      out[sid] = entry
    }
    return { sessions: out, migrated }
  }

  load() {
    const data = this.ledger.load()
    if (!data) return undefined
    const spilled = this.spillInlineForkedEvents(data.sessions)
    if (spilled.migrated) this.save({ ...data, sessions: spilled.sessions })
    return { ...data, sessions: spilled.sessions }
  }
  loadIfChanged() { return this.ledger.loadIfChanged() }
  save(data: PersistedAcpHarnessData, singleSessionId?: string) {
    this.ledger.savePersistedStateSync(
      { ...data, sessions: this.spillInlineForkedEvents(data.sessions).sessions },
      singleSessionId,
    )
  }
}

export interface AhpThreadSnapshot {
  status: 'idle' | 'running' | 'waiting'
  queueIds: string[]
  title?: string
  steerSupported?: boolean
  externalOnly?: boolean
  activeTurnId?: string | null
  capabilities?: { steer: boolean; cancel: boolean; send: boolean }
  queueSteerAllowed?: boolean
  selection?: AcpModelSelection
  pendingModel?: AcpModelSelection
  permission?: AcpPermissionPreset
  updatedAt: number
  maxSeq: number
  archived: boolean
  deleted: boolean
}

export type AhpTransitionAction =
  | { kind: 'prompt'; empty?: boolean; imageCount?: number }
  | { kind: 'rename'; title: string }
  | { kind: 'queue/add'; id: string }
  | { kind: 'queue/update'; id: string; empty?: boolean }
  | { kind: 'queue/delete'; id: string }
  | { kind: 'queue/reorder'; ids: string[] }
  | { kind: 'queue/steer'; id: string }
  | { kind: 'queue/start'; id: string }
  | { kind: 'selectModel'; selection: AcpModelSelection }
  | { kind: 'settings/update'; selection?: AcpModelSelection; permission?: AcpPermissionPreset }
  | { kind: 'turn/interrupt' }
  | { kind: 'turn/end'; fatal?: boolean; userCancelled?: boolean }
  | { kind: 'surgery'; method: 'thread/revert' | 'thread/delete' | 'thread/archive' | 'thread/inject_items' | 'thread/compact/start' | 'rollout/compress' }

export interface SessionCapabilityCheckInput {
  running: boolean
  waiting?: boolean
  externalOnly?: boolean
  allowPendingTurnId?: boolean
  steerSupported?: boolean
  status?: 'idle' | 'running' | 'waiting' | 'offline'
  activeTurnId?: string | null
  capabilities?: { steer: boolean; cancel: boolean; send: boolean }
  queueSteerAllowed?: boolean
}

/**
 * Executable capability & UI-consistency invariant checker (UTG Layer 1).
 * Prevents contradictory states such as showing Stop while disabling QueueDock steer.
 */
export function assertSessionCapabilityInvariants(input: SessionCapabilityCheckInput): void {
  const active = input.running || input.waiting === true
  if (active && !input.externalOnly) {
    if (input.steerSupported === false) {
      throw new Error('INV-CAPABILITY-CONSISTENCY violated: active non-external turn reported steerSupported=false')
    }
    if (input.status !== undefined && input.status !== 'running' && input.status !== 'waiting') {
      throw new Error(`INV-CAPABILITY-CONSISTENCY violated: active turn reported status=${input.status}`)
    }
    if (!input.allowPendingTurnId && input.activeTurnId !== undefined && input.activeTurnId === null) {
      throw new Error('INV-CAPABILITY-CONSISTENCY violated: active non-external turn reported activeTurnId=null')
    }
    if (input.capabilities && (!input.capabilities.steer || !input.capabilities.cancel)) {
      throw new Error(`INV-CAPABILITY-CONSISTENCY violated: active non-external turn disabled steer/cancel (${JSON.stringify(input.capabilities)})`)
    }
    if (input.queueSteerAllowed === false) {
      throw new Error('INV-CAPABILITY-CONSISTENCY violated: active non-external turn disabled queue steer button')
    }
  }
  if (input.externalOnly && input.running) {
    if (input.steerSupported === true) {
      throw new Error('INV-EXTERNAL-ISOLATION violated: externalOnly turn reported steerSupported=true')
    }
  }
  if (!active && input.status === 'idle' && input.activeTurnId !== undefined && input.activeTurnId !== null) {
    throw new Error(`INV-IDLE-CLEAN violated: idle session retained activeTurnId=${input.activeTurnId}`)
  }
}

export interface RawTranscriptRecordLike {
  type?: string
  status?: string
  content?: string
  tool_calls?: readonly unknown[]
  message?: {
    role?: string
    content?: string | readonly { type?: string; text?: string }[]
  }
}

export interface NormalizedTranscriptEventLike {
  event: {
    type: string
    data?: unknown
  }
}

/**
 * Biconditional reconciliation check between raw Antigravity transcript records
 * and normalized session events (D vs S multiset verification):
 * - No active background task may be prematurely closed as `turn/end(completed)`.
 * - No unrecovered terminal `ERROR_MESSAGE` may be washed into `turn/end(completed)`.
 * - Raw human user inputs (`USER_INPUT`) and normalized `user/message` events must match 1-to-1.
 */
export function assertTranscriptBiconditional(
  rawRecords: readonly RawTranscriptRecordLike[],
  events: readonly NormalizedTranscriptEventLike[],
): void {
  let rawUserCount = 0
  let lastUserIdx = -1
  for (let i = 0; i < rawRecords.length; i++) {
    const rec = rawRecords[i]!
    if (rec.type === 'USER_INPUT') {
      rawUserCount += 1
      lastUserIdx = i
    }
  }
  const normalizedUserCount = events.filter(row => {
    if (row.event.type !== 'user/message') return false
    const data = row.event.data as { role?: string; source?: { kind?: string } } | undefined
    return data?.role === 'user' && data?.source?.kind === 'user'
  }).length
  if (normalizedUserCount !== rawUserCount) {
    throw new Error(`INV-BICONDITIONAL-USER violated: raw user inputs=${rawUserCount}, normalized user/message=${normalizedUserCount}`)
  }

  const activeBg = new Set<string>()
  let tailError = false
  for (let i = Math.max(0, lastUserIdx + 1); i < rawRecords.length; i++) {
    const rec = rawRecords[i]!
    const content = typeof rec.content === 'string' ? rec.content : ''
    const contentBody = content.replace(/^(?:(?:Created|Completed) At:\s*[^\r\n]*\r?\n)+/i, '').trimStart()
    const started = /^Tool is running as a background task with task id:\s*([a-zA-Z0-9._:/-]+)(?=\r?\n|$)/.exec(contentBody)
    if (started?.[1]) activeBg.add(started[1])
    if (content.includes('No background tasks are currently running.')) activeBg.clear()
    const done = /Task(?:\s+id)?\s+"([^"]+)"\s+(?:finished|was cancel(?:ed|led)|cancel(?:ed|led)|exited|failed)/i.exec(content)
    if (done?.[1]) activeBg.delete(done[1])
    if (rec.type === 'ERROR_MESSAGE') tailError = true
    else if (rec.type === 'PLANNER_RESPONSE' && (content.trim().length > 0 || (rec.tool_calls?.length ?? 0) > 0)) tailError = false
  }

  const lastEvent = events.at(-1)?.event
  const lastTurnEndReason = lastEvent?.type === 'turn/end'
    ? (lastEvent.data as { reason?: { kind?: string } } | undefined)?.reason?.kind
    : undefined

  if (activeBg.size > 0 && lastTurnEndReason === 'completed') {
    throw new Error(`INV-BICONDITIONAL-BGTASK violated: turn closed as completed while background task(s) [${[...activeBg].join(',')}] still active`)
  }
  if (tailError && lastTurnEndReason === 'completed') {
    throw new Error('INV-BICONDITIONAL-ERROR violated: unrecovered ERROR_MESSAGE was normalized into turn/end(completed)')
  }
}

/**
 * Executable formal invariant checker for Layer 1 Universal Core Invariants.
 * Used by UTG operation-spec contract tests to verify every state transition.
 */
export function assertAhpTransitionInvariants(
  before: AhpThreadSnapshot,
  action: AhpTransitionAction,
  outcome: { ok: boolean; errorCode?: string },
  after: AhpThreadSnapshot,
): void {
  // INV-MONOTONIC: updatedAt must never move backward on non-revert/delete operations
  if (action.kind !== 'surgery' && !after.deleted) {
    if (after.updatedAt < before.updatedAt) {
      throw new Error(`INV-MONOTONIC violated: updatedAt regressed from ${before.updatedAt} to ${after.updatedAt} on ${action.kind}`)
    }
  }

  // INV-CAPABILITY-CONSISTENCY: non-external active turns must keep steerSupported/capabilities/activeTurnId consistent
  assertSessionCapabilityInvariants({
    running: after.status === 'running',
    waiting: after.status === 'waiting',
    externalOnly: after.externalOnly,
    steerSupported: after.steerSupported,
    status: after.status,
    activeTurnId: after.activeTurnId,
    capabilities: after.capabilities,
    queueSteerAllowed: after.queueSteerAllowed,
  })

  // INV-RENAME-SAFE: blank titles must be rejected without mutating state; valid titles apply immediately
  if (action.kind === 'rename') {
    const trimmed = action.title.trim()
    if (!trimmed) {
      if (outcome.ok) throw new Error('INV-RENAME-SAFE violated: blank title rename succeeded')
      if (after.title !== before.title || after.deleted !== before.deleted || after.archived !== before.archived) {
        throw new Error('INV-RENAME-SAFE violated: rejected blank rename mutated session state')
      }
    } else if (outcome.ok && after.title !== trimmed) {
      throw new Error(`INV-READ-YOUR-WRITES violated: expected title "${trimmed}", got "${after.title}"`)
    }
  }

  // INV-PROMPT-VALIDATION: empty or >10 image prompts must be rejected without mutating running/queue
  if (action.kind === 'prompt' && (action.empty || (action.imageCount ?? 0) > 10)) {
    if (outcome.ok) throw new Error('INV-PROMPT-VALIDATION violated: invalid prompt succeeded')
    if (after.status !== before.status || after.queueIds.join(',') !== before.queueIds.join(',')) {
      throw new Error('INV-PROMPT-VALIDATION violated: rejected prompt mutated status or queue')
    }
  }

  // INV-QUEUE-CONTRACTS: queue mutations must preserve exact identity sets and ordering invariants
  if (action.kind === 'queue/add' && outcome.ok) {
    for (const id of before.queueIds) {
      if (!after.queueIds.includes(id)) {
        throw new Error(`INV-QUEUE-ADD violated: prior queue item ${id} disappeared after queue/add`)
      }
    }
    if (after.queueIds.length !== before.queueIds.length + 1) {
      throw new Error(`INV-QUEUE-ADD violated: expected queue length ${before.queueIds.length + 1}, got ${after.queueIds.length}`)
    }
    if (action.id && !after.queueIds.includes(action.id)) {
      throw new Error(`INV-QUEUE-ADD violated: newly added item ${action.id} missing from after.queueIds`)
    }
  }
  if (action.kind === 'queue/delete' && outcome.ok) {
    const expected = before.queueIds.filter(id => id !== action.id)
    if (after.queueIds.join(',') !== expected.join(',')) {
      throw new Error(`INV-QUEUE-DELETE violated: expected [${expected.join(',')}], got [${after.queueIds.join(',')}]`)
    }
  }
  if (action.kind === 'queue/start' && (before.status === 'running' || before.status === 'waiting')) {
    if (outcome.ok) throw new Error(`INV-QUEUE-START-BUSY violated: queue/start succeeded while status=${before.status}`)
    for (const id of before.queueIds) {
      if (!after.queueIds.includes(id)) {
        throw new Error(`INV-DURABILITY violated: failed queue/start dropped queued item ${id}`)
      }
    }
  }
  if (action.kind === 'queue/reorder' && outcome.ok) {
    const beforeSorted = [...before.queueIds].sort().join(',')
    const afterSorted = [...after.queueIds].sort().join(',')
    if (beforeSorted !== afterSorted) {
      throw new Error(`INV-QUEUE-REORDER violated: multiset changed from [${beforeSorted}] to [${afterSorted}]`)
    }
  }
  if (action.kind === 'queue/update' && action.empty) {
    if (outcome.ok) throw new Error('INV-QUEUE-UPDATE violated: empty queue update succeeded')
  }

  // INV-CONFIG-ANYTIME: selectModel / settings/update must always succeed regardless of running/waiting status
  if (action.kind === 'selectModel' || action.kind === 'settings/update') {
    if (!outcome.ok) {
      throw new Error(`INV-CONFIG-ANYTIME violated: ${action.kind} failed in status=${before.status} with ${outcome.errorCode}`)
    }
    const effectiveSelection = after.pendingModel ?? after.selection
    if (action.selection && effectiveSelection?.model !== action.selection.model) {
      throw new Error(`INV-READ-YOUR-WRITES violated: expected model ${action.selection.model}, got ${effectiveSelection?.model}`)
    }
    if (action.selection?.reasoningEffort && effectiveSelection?.reasoningEffort !== action.selection.reasoningEffort) {
      throw new Error(`INV-READ-YOUR-WRITES violated: expected effort ${action.selection.reasoningEffort}, got ${effectiveSelection?.reasoningEffort}`)
    }
    if (action.kind === 'settings/update' && action.permission && after.permission !== action.permission) {
      throw new Error(`INV-READ-YOUR-WRITES violated: expected permission ${action.permission}, got ${after.permission}`)
    }
  }

  // INV-SURGERY-MUTEX: destructive history surgery must be rejected while status === 'running' or 'waiting'
  if (action.kind === 'surgery' && (before.status === 'running' || before.status === 'waiting')) {
    if (outcome.ok) {
      throw new Error(`INV-SURGERY-MUTEX violated: ${action.method} succeeded while thread was ${before.status}`)
    }
    if (after.maxSeq !== before.maxSeq || after.deleted !== before.deleted || after.archived !== before.archived) {
      throw new Error(`INV-SURGERY-MUTEX violated: ${action.method} mutated state while ${before.status}`)
    }
  }

  // INV-DURABILITY: exact queue item identities must survive cancel, config change, rename, surgery failure, or fatal/cancelled turn end
  if (
    action.kind === 'turn/interrupt' ||
    action.kind === 'selectModel' ||
    action.kind === 'settings/update' ||
    action.kind === 'rename' ||
    (action.kind === 'surgery' && !outcome.ok) ||
    (action.kind === 'turn/end' && (action.fatal || action.userCancelled))
  ) {
    for (const id of before.queueIds) {
      if (!after.queueIds.includes(id)) {
        throw new Error(
          `INV-DURABILITY violated on ${action.kind}: lost queue item ${id} (before=[${before.queueIds.join(',')}], after=[${after.queueIds.join(',')}])`,
        )
      }
    }
  }

  // INV-SCHEDULER-ORDER: non-fatal, non-cancelled turn/end with non-empty queue must drain head item
  if (action.kind === 'turn/end' && !action.fatal && !action.userCancelled && before.status !== 'waiting' && before.queueIds.length > 0) {
    const headId = before.queueIds[0]!
    if (after.queueIds.includes(headId)) {
      throw new Error(`INV-SCHEDULER-ORDER violated: queue head ${headId} was not drained on normal turn completion`)
    }
  }
}
