import { parseAcpSessionId } from './session-id-codec.js'
import { readFile } from 'node:fs/promises'
import { basename, extname, isAbsolute, join } from 'node:path'
import type { AcpCatalogBackend } from './virtual-catalog.js'
import { acpBackendLabel, acpBackendProvider, createAcpWorkspaceView } from './virtual-catalog.js'
import type { AcpGoalState, AcpGoalStatus, AcpPromptSubmission, AcpSessionState, AcpTurnPhase, JsonRecord } from './virtual-contract.js'
import {
  array,
  extractPromptText,
  extractSearchableEventText,
  extractSessionId,
  failure,
  isAcpPermissionPreset,
  isRecord,
  optionalPositiveInteger,
  record,
  requiredString,
  string,
  success,
} from './virtual-contract.js'
import { AGY_MAX_IMAGES, AGY_MAX_IMAGE_BYTES, parseAcpImage, acpImageContent } from './image-content.js'
import { resolveAcpCapabilityTraits, resolveAcpUnavailableMethods } from './virtual-state-machine.js'
import {
  cleanBackgroundTerminals,
  listBackgroundTerminals,
  readThreadMemory,
  scanConfiguredHooks,
  scanInstalledPlugins,
  scanMcpServerStatus,
  scanSkillsForBackend,
  terminateBackgroundTerminal,
} from './adapters/ecosystem-discovery.js'
import {
  deleteTranscriptOnDisk,
  type TranscriptPathOverrides,
} from './adapters/transcript-surgery.js'
import { listedAgyUsage, readAgyUsage, modelQuota } from './adapters/antigravity/usage.js'
import { sharedAgyAccounts } from './adapters/antigravity/accounts.js'

export interface AcpPrimitivesContext {
  readonly backend: AcpCatalogBackend
  readonly sessions: Map<string, AcpSessionState>
  readonly archivedSessionIds: Set<string>
  readonly terminatedBackgroundTerminals: Set<string>
  readonly transcriptOverrides?: TranscriptPathOverrides
  readonly homeDirOverride?: string
  isSessionBusyForSurgery(session: AcpSessionState): boolean
  isSessionWaiting?(session: AcpSessionState): boolean
  resolveTurnPhase?(session: AcpSessionState): AcpTurnPhase
  resolveActiveTurnId?(session: AcpSessionState): string | undefined
  persistDurableState(): void
  setApprovalMode(sessionId: string, mode: 'auto' | 'read-only' | 'on-request'): void
  getApprovalMode(sessionId: string): 'auto' | 'read-only' | 'on-request'
  resolveQueueSession(request: JsonRecord): AcpSessionState | undefined
  ensureSessionRegistered(sessionId: string): AcpSessionState | undefined
  registerSession(
    acpSessionId: string,
    cwd: string,
    title?: string,
    createdAt?: number,
    updatedAt?: number,
    blank?: boolean,
    lineage?: { parentNativeId?: string; agentRole?: string },
  ): AcpSessionState
  attachSessionToWorkspace(cwd: string, sessionId: string): void
  hydrateSession(session: AcpSessionState, forceReload?: boolean): Promise<void>
  loadSessionEvents?(session: AcpSessionState): Promise<AcpSessionState['events']>
  syncSessionCache(session: AcpSessionState): void
  publishWorkspaceBaseline(): void
  publishProjection(sessionId: string, key: string, value: unknown, seq?: number): void
  emitRemoteEvent(event: string, args: unknown[]): void
  nextProjectionSeq(): number
  hostSessionModels(sessionId: string): Promise<{
    current: { provider: string; model: string; reasoningEffort?: string }
    routable: boolean
    groups: Array<{
      id: string
      name: string
      models: Array<{
        id: string
        name: string
        description?: string
        reasoning?: { efforts: Array<{ id: string; name: string; description?: string }>; defaultEffort?: string }
      }>
    }>
    failures: unknown[]
  }>
  selectModel(request: JsonRecord): Promise<unknown>
  permissionSelection(sessionId: string): string | undefined
  setPermissionSelection(sessionId: string, preset: 'workspace-write' | 'danger-full-access' | undefined, signal?: AbortSignal, skipUpstream?: boolean): Promise<void>
  closeNativeSession?(session: AcpSessionState): Promise<void>
  createSession(request: JsonRecord, signal: AbortSignal): Promise<unknown>
  prompt(request: JsonRecord, signal: AbortSignal): Promise<unknown>
  cancel(request: JsonRecord, signal: AbortSignal): Promise<unknown>
  renameSession(request: JsonRecord): Promise<unknown>
  applyArchived(sessionId: string): void
  setSessionMode?(session: AcpSessionState, modeId: string, signal: AbortSignal): Promise<unknown>
  getPendingRequests?(sessionId: string): Array<JsonRecord>
  brokerExecutorCall?(
    method: 'dsh/executorSnapshot' | 'dsh/executorEnqueue' | 'dsh/executorOperate',
    params: JsonRecord,
    signal?: AbortSignal,
  ): Promise<JsonRecord | null>
  refreshBrokerSessionState?(nativeId: string): Promise<void>
  deleteSession(session: AcpSessionState): Promise<void>
  cacheImageAttachments(sessionId: string, content: unknown[]): void
  evictSpilledForkEvents?(session: AcpSessionState): void
}

function nativeThreadShape(
  ctx: AcpPrimitivesContext,
  session: AcpSessionState,
  includeTurns = false,
  explicitEvents?: AcpSessionState['events'],
): JsonRecord {
  const modelSel = ctx.permissionSelection(session.sessionId)
  const approvalMode = ctx.getApprovalMode(session.sessionId)
  const turns = includeTurns ? buildSessionTurns(session, explicitEvents) : []
  const pendingRequests = ctx.getPendingRequests?.(session.sessionId) ?? []
  const phase = ctx.resolveTurnPhase?.(session)
  const activeTurnId = ctx.resolveActiveTurnId
    ? ctx.resolveActiveTurnId(session)
    : (phase && phase.kind !== 'idle' ? phase.turnId : session.activeTurnId)
  const statusType = phase
    ? (phase.kind === 'waiting_approval' ? 'waiting' : phase.kind === 'idle' ? 'idle' : 'active')
    : (pendingRequests.length > 0 ? 'waiting' : (session.running || session.brokerInFlight === true || session.brokerWaitingBackground === true) ? 'active' : 'idle')
  return {
    id: session.acpSessionId,
    sessionId: session.sessionId,
    title: session.title ?? acpBackendLabel(ctx.backend),
    name: session.title ?? acpBackendLabel(ctx.backend),
    cwd: session.cwd,
    createdAt: Math.floor(session.createdAt / 1000),
    updatedAt: Math.floor(session.updatedAt / 1000),
    status: {
      type: statusType,
      activeFlags: pendingRequests.length > 0 ? ['waitingOnApproval'] : [],
    },
    activeTurnId: activeTurnId ?? null,
    pendingRequests,
    archived: ctx.archivedSessionIds.has(session.sessionId),
    ...(session.parentNativeId ? { parentThreadId: session.parentNativeId } : {}),
    ...(session.forkedFromNativeId ? { forkedFrom: session.forkedFromNativeId } : {}),
    ...(session.agentRole ? { agentNickname: session.agentRole } : {}),
    ...(session.metadata ? { metadata: session.metadata } : {}),
    ...(session.pendingModel ? { pendingModel: session.pendingModel } : {}),
    ...(session.pendingAcpMode ? { pendingMode: session.pendingAcpMode } : {}),
    threadSettings: {
      activePermissionProfile: { id: approvalMode === 'read-only' ? 'read-only' : (modelSel ?? 'workspace-write') },
      approvalPolicy: approvalMode === 'on-request' ? 'on-request' : approvalMode === 'read-only' ? 'read-only' : modelSel === 'danger-full-access' ? 'never' : 'on-request',
      collaborationMode: session.collaborationMode ?? { mode: 'default' },
      serviceTier: 'standard',
    },
    ...(includeTurns ? { turns } : {}),
  }
}

type BuiltSessionTurn = {
  id: string
  turnNumber: number
  status: string
  items: Array<JsonRecord>
}

type CachedSessionTurnIndex = {
  eventsRef: AcpSessionState['events']
  eventsLen: number
  firstEventRef: unknown
  lastEventRef: unknown
  lastSeq: number
  turns: BuiltSessionTurn[]
  turnById: Map<string, BuiltSessionTurn>
  itemById: Map<string, JsonRecord>
  allItems?: JsonRecord[]
  timeline?: JsonRecord[]
}

const sessionTurnIndexCache = new WeakMap<AcpSessionState, CachedSessionTurnIndex>()

function getSessionTurnIndex(session: AcpSessionState, explicitEvents?: AcpSessionState['events']): CachedSessionTurnIndex {
  const isResidentSessionTail = explicitEvents === undefined || explicitEvents === session.events
  const targetEvents = explicitEvents ?? session.events
  const eventsLen = targetEvents.length
  const firstEventRef = eventsLen > 0 ? targetEvents[0]!.event : undefined
  const lastRow = eventsLen > 0 ? targetEvents[eventsLen - 1]! : undefined
  const lastEventRef = lastRow?.event
  const lastSeq = lastRow?.event.seq ?? -1
  const cached = isResidentSessionTail ? sessionTurnIndexCache.get(session) : undefined
  if (
    cached &&
    cached.eventsRef === targetEvents &&
    cached.eventsLen === eventsLen &&
    cached.firstEventRef === firstEventRef &&
    cached.lastEventRef === lastEventRef &&
    cached.lastSeq === lastSeq
  ) {
    return cached
  }

  const turnsMap = new Map<number, BuiltSessionTurn>()
  const ensureTurn = (turnNum: number) => {
    let entry = turnsMap.get(turnNum)
    if (!entry) {
      entry = { id: `turn:${turnNum}`, turnNumber: turnNum, status: 'completed', items: [] }
      turnsMap.set(turnNum, entry)
    }
    return entry
  }
  let currentTurn = 1
  for (let eventIdx = 0; eventIdx < targetEvents.length; eventIdx++) {
    const { event } = targetEvents[eventIdx]!
    const indexSeq = eventIdx + 1
    const data = record(event.data)
    const turnNum = typeof data.turn === 'number' && data.turn > 0 ? data.turn : currentTurn
    currentTurn = turnNum
    if (event.type === 'turn/start') {
      const t = ensureTurn(turnNum)
      t.status = 'inProgress'
    } else if (event.type === 'turn/end') {
      const t = ensureTurn(turnNum)
      t.status = turnEndStatus(data)
    } else if (event.type === 'user/message') {
      const t = ensureTurn(turnNum)
      t.items.push({
        id: string(data.id) ?? `item:${indexSeq}`,
        turnId: t.id,
        seq: event.seq,
        type: 'userMessage',
        role: 'user',
        content: array(data.content),
        createdAt: event.time,
      })
    } else if (event.type === 'assistant/message') {
      const t = ensureTurn(turnNum)
      const msg = record(data.message)
      t.items.push({
        id: string(msg.id) ?? `item:${indexSeq}`,
        turnId: t.id,
        seq: event.seq,
        type: 'agentMessage',
        role: 'assistant',
        content: array(msg.content),
        createdAt: event.time,
      })
    } else if (event.type === 'tool/call') {
      const t = ensureTurn(turnNum)
      t.items.push({
        id: string(data.callId) ?? `tool:${indexSeq}`,
        turnId: t.id,
        seq: event.seq,
        type: 'toolCall',
        name: string(data.name) ?? 'tool',
        arguments: string(data.arguments) ?? '{}',
        status: string(data.status) ?? 'completed',
        createdAt: event.time,
      })
    } else if (event.type === 'tool/result') {
      const t = ensureTurn(turnNum)
      const msg = record(data.message)
      t.items.push({
        id: string(msg.id) ?? `result:${indexSeq}`,
        turnId: t.id,
        seq: event.seq,
        type: 'toolResult',
        callId: string(record(msg.source).callId) ?? '',
        content: array(msg.content),
        createdAt: event.time,
      })
    }
  }
  const turns = [...turnsMap.values()].sort((a, b) => a.turnNumber - b.turnNumber)
  const turnById = new Map<string, BuiltSessionTurn>()
  const itemById = new Map<string, JsonRecord>()
  for (const t of turns) {
    turnById.set(t.id, t)
    turnById.set(String(t.turnNumber), t)
    for (const item of t.items) {
      if (typeof item.id === 'string' && !itemById.has(item.id)) itemById.set(item.id, item)
      const seqKey = String(item.seq)
      if (!itemById.has(seqKey)) itemById.set(seqKey, item)
    }
  }
  const next: CachedSessionTurnIndex = {
    eventsRef: targetEvents,
    eventsLen,
    firstEventRef,
    lastEventRef,
    lastSeq,
    turns,
    turnById,
    itemById,
  }
  // Never retain temporary on-demand `fullEvents` arrays in `sessionTurnIndexCache`!
  if (isResidentSessionTail) {
    sessionTurnIndexCache.set(session, next)
  }
  return next
}

export function buildSessionTurns(session: AcpSessionState, explicitEvents?: AcpSessionState['events']): Array<BuiltSessionTurn> {
  return getSessionTurnIndex(session, explicitEvents).turns
}

interface CachedCommittedTimeline {
  committedCount: number
  committedRevision: number
  committedAnchor: object | undefined
  rows: JsonRecord[]
}

const committedTimelineCache = new WeakMap<AcpSessionState, CachedCommittedTimeline>()

function turnToTimelineRow(t: BuiltSessionTurn): JsonRecord {
  const userItem = t.items.find(i => i.type === 'userMessage')
  const parts = array(userItem?.content).map(record)
  const text = parts.find(p => p.type === 'text' && string(p.text)?.trim())?.text
  const attachments = parts.map(p => p.type === 'image' ? '[Image]' : p.type === 'audio' ? '[Audio]'
    : p.type === 'file' ? (p.name ? `[File: ${p.name}]` : '[File]') : '').filter(Boolean)
  const summary = text || attachments.join(' ') || `Turn ${t.turnNumber}`
  return {
    turnId: t.id,
    turnNumber: t.turnNumber,
    status: t.status,
    itemCount: t.items.length,
    summary,
  }
}

async function resolveFullSessionEvents(ctx: AcpPrimitivesContext, session: AcpSessionState): Promise<AcpSessionState['events']> {
  if (ctx.loadSessionEvents) return ctx.loadSessionEvents(session)
  await ctx.hydrateSession(session)
  return session.events
}

function historyPage(rows: JsonRecord[], request: JsonRecord) {
  const limit = optionalPositiveInteger(request.limit) ?? 100
  const cursor = request.cursor
  let end = rows.length
  if (cursor != null) {
    if (typeof cursor !== 'string') return failure('bad-request', 'Invalid history cursor.')
    end = /^\d+$/.test(cursor) ? Number(cursor) : rows.findIndex(row => (row.id ?? row.turnId) === cursor)
    if (!Number.isSafeInteger(end) || end < 0 || end > rows.length) return failure('bad-request', 'Invalid history cursor.')
  }
  const start = Math.max(0, end - limit)
  return success({ data: rows.slice(start, end), nextCursor: start ? String(start) : null })
}

function turnEndStatus(data: JsonRecord): string {
  const explicit = string(data.status)
  if (explicit && ['completed', 'failed', 'interrupted', 'aborted'].includes(explicit)) return explicit
  const reason = record(data.reason)
  const kind = string(reason.kind)
  if (kind === 'error' || kind === 'failed') return 'failed'
  if (kind === 'aborted') {
    const subKind = string(record(reason.reason).kind)
    return subKind === 'user' ? 'interrupted' : 'aborted'
  }
  if (kind === 'interrupted' || kind === 'cancelled' || kind === 'canceled') return 'interrupted'
  const stopReason = string(data.stopReason)
  if (stopReason === 'error') return 'failed'
  if (stopReason === 'cancelled' || stopReason === 'canceled') return 'interrupted'
  return 'completed'
}

function searchSnippetWithRange(text: string, query: string): { snippet: string; start: number; end: number } | undefined {
  const normalized = text.replace(/\s+/g, ' ').trim()
  const index = normalized.toLowerCase().indexOf(query)
  if (index < 0) return undefined
  const sliceStart = Math.max(0, Math.min(normalized.length - 160, index - Math.max(0, Math.floor((160 - query.length) / 2))))
  const prefix = sliceStart > 0 ? '…' : ''
  const suffix = sliceStart + 160 < normalized.length ? '…' : ''
  const snippet = prefix + normalized.slice(sliceStart, sliceStart + 160) + suffix
  const start = prefix.length + (index - sliceStart)
  const end = Math.min(snippet.length - suffix.length, start + query.length)
  return { snippet, start, end }
}

function sniffImageMimeType(bytes: Buffer, path: string): string | undefined {
  if (bytes.length >= 8 && bytes.subarray(0, 8).equals(Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]))) return 'image/png'
  if (bytes.length >= 3 && bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) return 'image/jpeg'
  if (bytes.length >= 12 && bytes.toString('ascii', 0, 4) === 'RIFF' && bytes.toString('ascii', 8, 12) === 'WEBP') return 'image/webp'
  if (bytes.length >= 6 && ['GIF87a', 'GIF89a'].includes(bytes.toString('ascii', 0, 6))) return 'image/gif'
  const ext = extname(path).toLowerCase()
  if (ext === '.png') return 'image/png'
  if (ext === '.jpg' || ext === '.jpeg') return 'image/jpeg'
  if (ext === '.webp') return 'image/webp'
  if (ext === '.gif') return 'image/gif'
  return undefined
}

export async function parseInputToContent(
  input: unknown[],
  backend: AcpCatalogBackend,
): Promise<{ ok: true; content: Array<JsonRecord> } | { ok: false; code: string; message: string }> {
  const content: Array<JsonRecord> = []
  let prevWasReference = false
  const supportsImages = backend === 'antigravity'
  for (const raw of input) {
    const part = record(raw)
    if (part.type === 'text' && typeof part.text === 'string') {
      const text = prevWasReference && part.text.length > 0 && !/^\s/.test(part.text)
        ? ` ${part.text}`
        : part.text
      content.push({ type: 'text', text })
      prevWasReference = false
    } else if ((part.type === 'skill' || part.type === 'mention') && typeof part.name === 'string') {
      const token = part.type === 'skill' ? `/${part.name}` : `@${part.name}`
      const prev = content.at(-1)
      const prevText = prev?.type === 'text' && typeof prev.text === 'string' ? prev.text : undefined
      const needsLeadingSpace = prevText !== undefined && prevText.length > 0 && !/\s$/.test(prevText)
      content.push({ type: 'text', text: needsLeadingSpace ? ` ${token}` : token })
      prevWasReference = true
    } else if (part.type === 'image' && typeof part.url === 'string') {
      const match = /^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/.exec(part.url)
      if (match) {
        content.push({ type: 'image', mimeType: match[1]!, data: match[2]! })
      } else {
        content.push({ type: 'text', text: `Referenced image: ${part.url}` })
      }
      prevWasReference = false
    } else if (part.type === 'image' && typeof part.data === 'string') {
      content.push({ type: 'image', mimeType: string(part.mimeType) ?? string(part.mediaType) ?? 'image/png', data: part.data })
      prevWasReference = false
    } else if (part.type === 'image_ref' && typeof part.path === 'string' && part.path.trim().length > 0) {
      content.push({
        type: 'image_ref',
        path: part.path.trim(),
        mimeType: string(part.mimeType) ?? string(part.mediaType) ?? 'image/png',
        ...(typeof part.attachmentId === 'string' && part.attachmentId ? { attachmentId: part.attachmentId } : {}),
        ...(typeof part.bytes === 'number' && Number.isFinite(part.bytes) ? { bytes: part.bytes } : {}),
      })
      prevWasReference = false
    } else if (part.type === 'localImage' && typeof part.path === 'string') {
      if (supportsImages) {
        let bytes: Buffer
        try {
          bytes = await readFile(part.path)
        } catch {
          return { ok: false, code: 'attachment-error', message: `Uploaded image file is unavailable: ${part.path}` }
        }
        if (bytes.length === 0 || bytes.length > AGY_MAX_IMAGE_BYTES) {
          return { ok: false, code: 'attachment-error', message: 'Uploaded image file is empty or exceeds the size limit.' }
        }
        const mimeType = sniffImageMimeType(bytes, part.path)
        if (!mimeType) {
          return { ok: false, code: 'attachment-error', message: `Unsupported image format for local image: ${basename(part.path)}` }
        }
        content.push({ type: 'image', mimeType, data: bytes.toString('base64') })
      } else {
        content.push({ type: 'text', text: `Attached image file: ${JSON.stringify(part.path)}` })
      }
      prevWasReference = false
    } else if (part.type === 'file') {
      const filePath = string(part.path)
      const fileName = string(part.name) ?? (filePath ? basename(filePath) : undefined)
      const fileText = string(part.text)
      if (filePath) {
        content.push({ type: 'text', text: `Attached file ${JSON.stringify(fileName ?? filePath)}: ${JSON.stringify(filePath)}` })
      } else if (fileText) {
        content.push({ type: 'text', text: fileText })
      } else if (fileName) {
        content.push({ type: 'text', text: `Attached file: ${JSON.stringify(fileName)}` })
      } else {
        return { ok: false, code: 'bad-request', message: 'File input block must specify path, name, or text.' }
      }
      prevWasReference = false
    } else {
      return { ok: false, code: 'bad-request', message: `Unsupported input block type: ${String(part.type ?? 'unknown')}` }
    }
  }
  return { ok: true, content }
}

function buildForkContextPrelude(parentNativeId: string, events: AcpSessionState['events']): string | undefined {
  const lines: string[] = []
  for (const { event } of events) {
    if (event.type === 'user/message') {
      const text = extractSearchableEventText(event).trim()
      if (text) lines.push(`User: ${text}`)
    } else if (event.type === 'assistant/message') {
      const text = extractSearchableEventText(event).trim()
      if (text) lines.push(`Assistant: ${text}`)
    } else if (event.type === 'tool/call') {
      const data = record(event.data)
      const name = string(data.name) ?? 'tool'
      const rawArgs = typeof data.arguments === 'string' ? data.arguments : JSON.stringify(data.arguments ?? {})
      const argsPreview = rawArgs.length > 4_000 ? `${rawArgs.slice(0, 3_997)}...` : rawArgs
      lines.push(`Tool call (${name}): ${argsPreview}`)
    } else if (event.type === 'tool/result') {
      const text = extractSearchableEventText(event).trim()
      if (text) {
        const preview = text.length > 8_000 ? `${text.slice(0, 7_997)}...` : text
        lines.push(`Tool result: ${preview}`)
      }
    }
  }
  if (lines.length === 0) return undefined
  const maxChars = 128 * 1024
  const totalRawChars = lines.reduce((sum, line) => sum + line.length + 2, 0)
  let selected: string[]
  if (totalRawChars <= maxChars) {
    // Full inherited context fits cleanly within budget without any truncation or dropped turns.
    selected = lines
  } else {
    const boundLine = (line: string, limit: number): string =>
      line.length > limit ? `${line.slice(0, Math.max(0, limit - 3))}...` : line
    const normalized = lines.map(line => boundLine(line, 24_000))
    const normalizedTotal = normalized.reduce((sum, line) => sum + line.length + 2, 0)
    if (normalizedTotal <= maxChars) {
      selected = normalized
    } else {
      // Preserve BOTH earliest selected turns AND latest turns when total exceeds 128 KiB.
      const headBudget = Math.floor(maxChars * 0.4)
      const tailBudget = maxChars - headBudget - 128
      const head: string[] = []
      let headUsed = 0
      for (let i = 0; i < normalized.length; i++) {
        const line = normalized[i]!
        const candidate = head.length === 0 ? boundLine(line, headBudget) : line
        if (head.length > 0 && headUsed + candidate.length + 2 > headBudget) break
        head.push(candidate)
        headUsed += candidate.length + 2
      }
      const tail: string[] = []
      let tailUsed = 0
      for (let i = normalized.length - 1; i >= head.length; i--) {
        const line = normalized[i]!
        const candidate = tail.length === 0 ? boundLine(line, tailBudget) : line
        if (tail.length > 0 && tailUsed + candidate.length + 2 > tailBudget) break
        tail.push(candidate)
        tailUsed += candidate.length + 2
      }
      tail.reverse()
      const omitted = normalized.length - head.length - tail.length
      selected = omitted > 0
        ? [...head, `[... ${omitted} middle entries omitted to fit context budget ...]`, ...tail]
        : [...head, ...tail]
    }
  }
  return `[Inherited conversation context from forked thread ${parentNativeId}]\n${selected.join('\n\n')}\n[End of inherited conversation context]`
}

function transcriptPaths(ctx: AcpPrimitivesContext): TranscriptPathOverrides | undefined {
  const { homeDirOverride, transcriptOverrides } = ctx
  if (!homeDirOverride) return transcriptOverrides
  return {
    antigravityBrainDir: transcriptOverrides?.antigravityBrainDir ?? join(homeDirOverride, '.gemini', 'antigravity-cli', 'brain'),
  }
}

function ecosystemCwds(ctx: AcpPrimitivesContext, request: JsonRecord): string[] {
  const cwds = array(request.cwds).filter((cwd): cwd is string => typeof cwd === 'string' && isAbsolute(cwd))
  if (cwds.length > 0) return cwds
  const session = ctx.resolveQueueSession(request)
  return session ? [session.cwd] : [...new Set([...ctx.sessions.values()].map(item => item.cwd))]
}

function truncateEvents(events: AcpSessionState['events'], maxTurn: number): AcpSessionState['events'] {
  if (maxTurn === 0) return []
  let turn = 1
  return events.filter(({ event }) => {
    const eventTurn = record(event.data).turn
    if (typeof eventTurn === 'number' && eventTurn > 0) turn = eventTurn
    return turn <= maxTurn
  })
}

async function applyThreadSettings(
  ctx: AcpPrimitivesContext,
  session: AcpSessionState,
  request: JsonRecord,
  signal: AbortSignal,
): Promise<{ ok: true; deferred?: boolean; pendingMode?: string; pendingModel?: unknown } | { ok: false; result: unknown }> {
  const model = string(request.model)
  const effort = string(request.effort) ?? string(request.reasoningEffort)
  let modelDeferred = false
  let pendingModel: unknown
  if (model || effort) {
    const models = await ctx.hostSessionModels(session.sessionId)
    const targetModel = model ?? (models.current.model !== 'host-settings' ? models.current.model : models.groups[0]?.models[0]?.id)
    if (targetModel) {
      const res = record(await ctx.selectModel({
        sessionId: session.sessionId,
        provider: acpBackendProvider(ctx.backend),
        model: targetModel,
        ...(effort ? { reasoningEffort: effort } : {}),
      }))
      if (res.ok === false) return { ok: false, result: res }
      const val = record(res.value)
      if (val.deferred === true) {
        modelDeferred = true
        pendingModel = val.pendingModel
      }
    }
  }
  const rawPerm = string(request.permissions)
  const rawPolicy = string(request.approvalPolicy)
  const perm = rawPerm ?? rawPolicy
  let desiredAcpMode: string | undefined
  const rawModeId = string(request.modeId)
  if (rawModeId && ['default', 'accept-edits', 'auto', 'plan'].includes(rawModeId)) {
    desiredAcpMode = rawModeId
  }
  const requestedCollab = isRecord(request.collaborationMode) ? request.collaborationMode : undefined
  if ((requestedCollab?.mode === 'plan' || desiredAcpMode === 'plan') && ctx.backend !== 'antigravity') {
    return { ok: false, result: failure('method-unavailable', 'Plan mode is not supported by this ACP backend.') }
  }
  if (perm) {
    const deferToSessionMode = ctx.backend === 'antigravity'
    if (rawPerm === 'read-only' || rawPolicy === 'read-only') {
      await ctx.setPermissionSelection(session.sessionId, 'workspace-write', signal, deferToSessionMode)
      ctx.setApprovalMode(session.sessionId, 'read-only')
      if (ctx.backend === 'antigravity') desiredAcpMode ??= 'plan'
    } else if (rawPolicy === 'on-request' || rawPerm === 'on-request') {
      await ctx.setPermissionSelection(session.sessionId, 'workspace-write', signal, deferToSessionMode)
      ctx.setApprovalMode(session.sessionId, 'on-request')
      if (ctx.backend === 'antigravity') desiredAcpMode ??= 'default'
    } else {
      const preset = perm === 'danger-full-access' || perm === 'never' ? 'danger-full-access' : 'workspace-write'
      if (isAcpPermissionPreset(preset)) await ctx.setPermissionSelection(session.sessionId, preset, signal, deferToSessionMode)
      ctx.setApprovalMode(session.sessionId, preset === 'danger-full-access' ? 'auto' : 'on-request')
      if (ctx.backend === 'antigravity') desiredAcpMode ??= preset === 'danger-full-access' ? 'auto' : 'accept-edits'
    }
  }
  let nextCollaborationMode = session.collaborationMode
  if (requestedCollab) {
    const mode = requestedCollab.mode === 'plan' ? 'plan' : 'default'
    nextCollaborationMode = {
      mode,
      ...(isRecord(requestedCollab.settings) ? { settings: requestedCollab.settings } : {}),
    }
    if (mode === 'plan') {
      desiredAcpMode = 'plan'
    } else if (ctx.backend === 'antigravity' && (!desiredAcpMode || desiredAcpMode === 'plan')) {
      const approvalMode = ctx.getApprovalMode(session.sessionId)
      const curPerm = ctx.permissionSelection(session.sessionId)
      desiredAcpMode = curPerm === 'danger-full-access' ? 'auto' : approvalMode === 'on-request' ? 'default' : 'accept-edits'
    }
  }
  let modeDeferred = false
  let pendingMode: string | undefined
  if (desiredAcpMode && ctx.backend === 'antigravity') {
    // Await upstream mode change BEFORE committing local mode state so rejections fail visibly
    // and deferred updates do not falsely report as immediately applied.
    const modeResult = record(await ctx.setSessionMode?.(session, desiredAcpMode, signal))
    if (modeResult.deferred === true) {
      modeDeferred = true
      pendingMode = desiredAcpMode
      session.pendingAcpMode = desiredAcpMode
      session.pendingCollaborationMode = desiredAcpMode === 'plan'
        ? { ...(nextCollaborationMode ?? {}), mode: 'plan' }
        : nextCollaborationMode
    } else {
      delete session.pendingAcpMode
      delete session.pendingCollaborationMode
      session.acpMode = desiredAcpMode
      if (desiredAcpMode === 'plan') {
        nextCollaborationMode = { ...(nextCollaborationMode ?? {}), mode: 'plan' }
      } else if (nextCollaborationMode?.mode === 'plan' && !requestedCollab) {
        nextCollaborationMode = { ...nextCollaborationMode, mode: 'default' }
      }
      if (nextCollaborationMode !== session.collaborationMode) {
        session.collaborationMode = nextCollaborationMode
      }
    }
  } else if (nextCollaborationMode !== session.collaborationMode) {
    session.collaborationMode = nextCollaborationMode
  }
  session.updatedAt = Date.now()
  ctx.syncSessionCache(session)
  ctx.persistDurableState()
  const deferred = modeDeferred || modelDeferred
  return {
    ok: true,
    ...(deferred ? { deferred: true } : {}),
    ...(pendingMode !== undefined ? { pendingMode } : {}),
    ...(pendingModel !== undefined ? { pendingModel } : {}),
  }
}

/** Native conversation ID for per-conversation account calls, accepting either wire or native form. */
function accountThreadId(ctx: AcpPrimitivesContext, request: JsonRecord): string | undefined {
  const raw = string(request.threadId)
  if (!raw) return undefined
  return parseAcpSessionId(raw, ctx.backend)?.nativeId ?? raw
}

export async function dispatchAcpPrimitive(
  ctx: AcpPrimitivesContext,
  endpoint: string,
  request: JsonRecord,
  signal: AbortSignal,
): Promise<unknown | undefined> {
  const unavailable = resolveAcpUnavailableMethods(ctx.backend)[endpoint]
  if (typeof unavailable === 'string') return failure('method-unavailable', unavailable)
  switch (endpoint) {
    // 1. Thread Lifecycle & Session Management
    case 'thread/list': {
      const archived = request.archived === true
      const parentThreadId = string(request.parentThreadId)
      const parent = parentThreadId ? parseAcpSessionId(parentThreadId, ctx.backend) : undefined
      const parentBackend = parent?.backend === 'antigravity-desktop' ? 'antigravity' : parent?.backend
      const data = [...ctx.sessions.values()]
        .filter(s => archived ? ctx.archivedSessionIds.has(s.sessionId) : !ctx.archivedSessionIds.has(s.sessionId))
        .filter(s => !parent || (parentBackend === ctx.backend && s.parentNativeId === parent.nativeId))
        .sort((a, b) => b.updatedAt - a.updatedAt)
        .map(s => nativeThreadShape(ctx, s, false))
      return success({ data, nextCursor: null })
    }
    case 'thread/loaded/list': {
      const data = [...ctx.sessions.values()]
        .filter(s => !ctx.archivedSessionIds.has(s.sessionId) && (s.hydrated || s.running || s.events.length > 0 || (s.committedDiskCount ?? 0) > 0))
        .map(s => s.acpSessionId)
      return success({ data, nextCursor: null })
    }
    case 'thread/read': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const includeTurns = request.includeTurns === true
      const fullEvents = includeTurns ? await resolveFullSessionEvents(ctx, session) : undefined
      const models = await ctx.hostSessionModels(session.sessionId).catch(() => undefined)
      const current = models?.current
      const thread = {
        ...nativeThreadShape(ctx, session, includeTurns, fullEvents),
        model: current && current.model !== 'host-settings' ? current.model : models?.groups[0]?.models[0]?.id ?? null,
        reasoningEffort: current?.reasoningEffort ?? models?.groups[0]?.models[0]?.reasoning?.defaultEffort ?? null,
      }
      return success({ thread })
    }
    case 'thread/start': {
      const cwd = string(request.cwd) ?? [...ctx.sessions.values()][0]?.cwd ?? process.cwd()
      const created = record(await ctx.createSession({ cwd }, signal))
      if (created.ok === false) return created
      const sessionId = string(record(created.value).sessionId) ?? string(created.sessionId)
      const session = sessionId ? ctx.sessions.get(sessionId) : undefined
      if (!session) return failure('internal', 'Failed to create thread.')
      return success({ thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/resume': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      return success({ thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/fork':
    case 'session/fork': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const fullEvents = await resolveFullSessionEvents(ctx, session)
      const rawMaxTurn = request.maxTurn
      const explicitMaxTurn = typeof rawMaxTurn === 'number' && Number.isSafeInteger(rawMaxTurn) && rawMaxTurn >= 0 ? rawMaxTurn : undefined
      const lastTurnId = string(request.lastTurnId)
      const parsedLastTurn = lastTurnId === undefined ? undefined : Number(lastTurnId.replace(/^turn:/, ''))
      if (rawMaxTurn !== undefined && explicitMaxTurn === undefined) {
        return failure('bad-request', 'maxTurn must be a non-negative integer.')
      }
      if (parsedLastTurn !== undefined && (!Number.isSafeInteger(parsedLastTurn) || parsedLastTurn < 0)) {
        return failure('bad-request', 'lastTurnId must identify a non-negative turn number.')
      }
      const turnNumber = explicitMaxTurn ?? parsedLastTurn
      const clonedEvents = turnNumber === 0
        ? []
        : structuredClone(turnNumber === undefined ? fullEvents : truncateEvents(fullEvents, turnNumber))
      const forkTitle = `${session.title ?? acpBackendLabel(ctx.backend)} (Fork)`
      const created = record(await ctx.createSession({ cwd: session.cwd }, signal))
      if (created.ok === false) return created
      const registered = ctx.sessions.get(String(record(created.value).sessionId))
      if (!registered) return failure('internal', 'Failed to create forked thread.')
      const forked = registered
      forked.title = forkTitle
      forked.forkedFromNativeId = session.acpSessionId
      let maxClonedTurn = 0
      for (const { event } of clonedEvents) {
        const t = record(event.data).turn
        if (typeof t === 'number' && t > maxClonedTurn) maxClonedTurn = t
      }
      forked.forkBoundaryTurn = turnNumber ?? maxClonedTurn
      forked.events = clonedEvents
      forked.forkedEvents = clonedEvents
      if (clonedEvents.length > 0) {
        forked.forkedEventsTotalCount = clonedEvents.length
        forked.forkedFirstEventSeq = clonedEvents[0]!.event.seq
      } else {
        delete forked.forkedEventsTotalCount
        delete forked.forkedFirstEventSeq
      }
      const prelude = buildForkContextPrelude(session.acpSessionId, clonedEvents)
      if (prelude) forked.forkContextPrelude = prelude
      else delete forked.forkContextPrelude
      forked.hydrated = true
      forked.blank = clonedEvents.length === 0
      ctx.syncSessionCache(forked)
      ctx.publishWorkspaceBaseline()
      const threadView = nativeThreadShape(ctx, forked, false)
      ctx.persistDurableState()
      ctx.evictSpilledForkEvents?.(forked)
      return success({
        sessionId: forked.sessionId,
        forkedOnDisk: false,
        forkedFrom: session.acpSessionId,
        thread: threadView,
      })
    }
    case 'thread/name/set': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const name = (string(request.name) ?? string(request.title))?.trim()
      if (!name) return failure('bad-request', 'A thread name is required.')
      await ctx.renameSession({ sessionId: session.sessionId, title: name })
      return success({ persistedNatively: false, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/archive': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      if (ctx.isSessionBusyForSurgery(session)) return failure('acp-session-busy', 'Cannot archive a session while a turn is running or waiting.')
      ctx.applyArchived(session.sessionId)
      ctx.persistDurableState()
      return success({ archived: true, persistedNatively: false, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/unarchive': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      ctx.archivedSessionIds.delete(session.sessionId)
      ctx.attachSessionToWorkspace(session.cwd, session.sessionId)
      ctx.publishWorkspaceBaseline()
      ctx.persistDurableState()
      return success({ archived: false, persistedNatively: false, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/delete': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      if (ctx.isSessionBusyForSurgery(session)) return failure('acp-session-busy', 'Cannot delete a session while a turn is running or waiting.')
      if (ctx.backend === 'antigravity') await ctx.hydrateSession(session)
      if (ctx.isSessionBusyForSurgery(session)) return failure('acp-session-busy', 'Cannot delete a session while a turn is running or waiting.')
      // Close the live native pane BEFORE touching disk so locks/handles are released cleanly
      // and `agy conversations clean --yes <id>` does not skip the conversation as active.
      await ctx.closeNativeSession?.(session)
      const { deletedOnDisk } = await deleteTranscriptOnDisk(ctx.backend, session.acpSessionId, session.cwd, transcriptPaths(ctx))
      await ctx.deleteSession(session)
      return success({ deleted: true, deletedOnDisk })
    }
    case 'thread/unsubscribe': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      return success({ unsubscribed: true })
    }
    case 'thread/metadata/update': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const patch = isRecord(request.metadata) ? request.metadata : {}
      session.metadata = { ...(session.metadata ?? {}), ...patch }
      session.updatedAt = Date.now()
      ctx.syncSessionCache(session)
      ctx.persistDurableState()
      return success({ metadata: session.metadata, thread: nativeThreadShape(ctx, session, false) })
    }

    // 2. Turn Execution & History Surgery
    case 'turn/start': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const hasTurnSettings = request.collaborationMode !== undefined
        || request.model !== undefined
        || request.effort !== undefined
        || request.reasoningEffort !== undefined
        || request.permissions !== undefined
        || request.approvalPolicy !== undefined
        || request.modeId !== undefined
      if (hasTurnSettings) {
        const applied = await applyThreadSettings(ctx, session, request, signal)
        if (!applied.ok) return applied.result
      }
      const input = array(request.input)
      let content: Array<JsonRecord>
      if (input.length > 0) {
        const parsed = await parseInputToContent(input, ctx.backend)
        if (!parsed.ok) return failure(parsed.code, parsed.message)
        content = parsed.content
      } else {
        content = array(request.content).map(record)
      }
      const requestId = string(request.clientUserMessageId) ?? string(request.requestId)
      return ctx.prompt({ sessionId: session.sessionId, content, ...(requestId ? { requestId } : {}) }, signal)
    }
    case 'turn/steer': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const expectedTurnId = string(request.expectedTurnId)?.trim() || undefined
      if (
        expectedTurnId !== undefined
        && ctx.backend === 'antigravity'
        && !session.running
        && !(ctx.resolveActiveTurnId ? ctx.resolveActiveTurnId(session) : session.activeTurnId)
        && ctx.isSessionWaiting?.(session) !== true
        && ctx.refreshBrokerSessionState
      ) {
        await ctx.refreshBrokerSessionState(session.acpSessionId)
      }
      const checkSteerTurn = () => {
        if (expectedTurnId === undefined) return undefined
        const activeTurnId = ctx.resolveActiveTurnId ? ctx.resolveActiveTurnId(session) : session.activeTurnId
        const waiting = ctx.isSessionWaiting?.(session) === true
        if (!session.running && !activeTurnId && !waiting) {
          return failure('turn-not-active', 'No active turn is running to steer.')
        }
        if (!activeTurnId || (expectedTurnId !== activeTurnId && expectedTurnId !== session.acpSessionId)) {
          return failure('turn-mismatch', `Expected active turn ${expectedTurnId}, but current turn is ${activeTurnId ?? 'unknown'}.`)
        }
        return undefined
      }
      const preSteerError = checkSteerTurn()
      if (preSteerError !== undefined) return preSteerError
      const input = array(request.input)
      let content: Array<JsonRecord>
      if (input.length > 0) {
        const parsed = await parseInputToContent(input, ctx.backend)
        if (!parsed.ok) return failure(parsed.code, parsed.message)
        content = parsed.content
      } else {
        content = array(request.content).map(record)
      }
      // Re-validate expectedTurnId AFTER async parseInputToContent completes (closes TOCTOU window).
      const postSteerError = checkSteerTurn()
      if (postSteerError !== undefined) return postSteerError
      const requestId = string(request.clientUserMessageId) ?? string(request.requestId)
      return ctx.prompt({
        sessionId: session.sessionId,
        content,
        steer: true,
        ...(expectedTurnId !== undefined ? { expectedTurnId } : {}),
        ...(requestId ? { requestId } : {}),
      }, signal)
    }
    case 'turn/interrupt': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const targetTurnId = string(request.turnId)?.trim() || string(request.expectedTurnId)?.trim() || undefined
      if (targetTurnId !== undefined) {
        const activeTurnId = ctx.resolveActiveTurnId ? ctx.resolveActiveTurnId(session) : session.activeTurnId
        if (!session.running && !activeTurnId) {
          return failure('turn-not-active', 'No active turn is running to interrupt.')
        }
        if (!activeTurnId || (targetTurnId !== activeTurnId && targetTurnId !== session.acpSessionId)) {
          return failure('turn-mismatch', `Expected active turn ${targetTurnId}, but current turn is ${activeTurnId ?? 'unknown'}.`)
        }
      }
      return ctx.cancel({ sessionId: session.sessionId, ...(targetTurnId !== undefined ? { expectedTurnId: targetTurnId } : {}) }, signal)
    }
    case 'turn/settings/update':
    case 'thread/settings/update': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const applied = await applyThreadSettings(ctx, session, request, signal)
      if (!applied.ok) return applied.result
      return success({
        ...(applied.deferred ? { deferred: true } : {}),
        ...(applied.pendingMode !== undefined ? { pendingMode: applied.pendingMode } : {}),
        ...(applied.pendingModel !== undefined ? { pendingModel: applied.pendingModel } : {}),
        thread: nativeThreadShape(ctx, session, false),
      })
    }
    case 'thread/compact/start':
    case 'rollout/compress': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      if (ctx.isSessionBusyForSurgery(session)) return failure('acp-session-busy', 'Cannot compact history while a turn is running or waiting.')
      const prevCompacted = session.compactedInCurrentTurn
      const prevLastPressure = session.lastTranscriptPressure
      const prevLastPressureSeq = session.lastTranscriptPressureSeq
      const prevContextPressure = session.contextPressure ? { ...session.contextPressure } : undefined
      const restorePressure = () => {
        session.compactedInCurrentTurn = prevCompacted
        session.lastTranscriptPressure = prevLastPressure
        session.lastTranscriptPressureSeq = prevLastPressureSeq
        session.contextPressure = prevContextPressure
      }
      session.compactedInCurrentTurn = true
      session.lastTranscriptPressure = undefined
      session.lastTranscriptPressureSeq = undefined
      if (session.contextPressure?.contextWindow !== undefined) {
        session.contextPressure = { contextWindow: session.contextPressure.contextWindow }
      } else {
        session.contextPressure = undefined
      }
      let promptResult: JsonRecord
      try {
        promptResult = record(await ctx.prompt({
          sessionId: session.sessionId,
          content: [{ type: 'text', text: '/compact' }],
        }, signal))
      } catch (error) {
        restorePressure()
        throw error
      }
      if (promptResult.ok === false) {
        restorePressure()
        return promptResult
      }
      return success({ compacted: true, persistedOnDisk: false, thread: nativeThreadShape(ctx, session, false) })
    }

    // 3. Input Queue Additions (add & reorder)
    case 'thread/queue/add': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const input = array(request.input)
      if (input.length === 0) return failure('bad-request', 'Queue input cannot be empty.')
      const parsed = await parseInputToContent(input, ctx.backend)
      if (!parsed.ok) return failure(parsed.code, parsed.message)
      const content = parsed.content
      const text = extractPromptText(content)
      const rawImages = content.filter(part => part.type === 'image')
      const rawImageRefs = content.filter(part => part.type === 'image_ref')
      if (rawImages.length + rawImageRefs.length > 4) {
        return failure('attachment-error', 'At most 4 image attachments are supported per queued message.')
      }
      if ((rawImages.length + rawImageRefs.length) > 0 && ctx.backend !== 'antigravity') {
        return failure('attachment-error', 'Invalid or unsupported image attachment.')
      }
      let images: ReturnType<typeof parseAcpImage>[]
      try {
        images = rawImages.map(parseAcpImage)
      } catch {
        return failure('attachment-error', 'Invalid or unsupported image attachment.')
      }
      if (text === undefined && images.length === 0 && rawImageRefs.length === 0) return failure('bad-request', 'Queue input cannot be empty.')
      const imageBlocks = images.map(image => acpImageContent(image, `agy-image:${crypto.randomUUID()}.${image.mimeType === 'image/jpeg' ? 'jpg' : image.mimeType.slice(6)}`))
      ctx.cacheImageAttachments(session.sessionId, imageBlocks)
      const requestId = string(request.clientUserMessageId) ?? string(request.requestId) ?? crypto.randomUUID()
      // P1 #4: Derive itemId deterministically from stable operation identity so idempotent replay NEVER conflicts!
      const id = `queue:${requestId}`
      const hasStructuredRefs = input.some(raw => {
        const t = string(record(raw).type)
        return t === 'skill' || t === 'mention' || t === 'localImage' || t === 'file'
      })
      const structuredInput = hasStructuredRefs ? input.map(raw => structuredClone(record(raw))) : undefined
      if (!ctx.brokerExecutorCall) {
        return failure('executor-unavailable', 'SessionExecutor is not initialized on this harness.')
      }
      const acpPromptBlocks = [
        ...(text ? [{ type: 'text', text }] : []),
        ...images.map(image => ({ type: 'image', mimeType: image.mimeType, data: image.data })),
        ...rawImageRefs,
      ]
      const brokerRes = await ctx.brokerExecutorCall('dsh/executorEnqueue', {
        sessionId: session.acpSessionId,
        operationId: requestId,
        itemId: id,
        holdInQueue: true,
        payload: {
          prompt: acpPromptBlocks,
          ...(session.cwd ? { cwd: session.cwd } : {}),
          ...(text !== undefined ? { text } : {}),
          ...(structuredInput ? { structuredInput } : {}),
        },
      }, signal)
      if (!brokerRes || brokerRes.ok !== true) {
        const code = string(brokerRes?.code) ?? 'executor-error'
        const msg = string(brokerRes?.error) ?? 'Failed to enqueue prompt on source executor.'
        return failure(code === 'QUEUE_FULL' ? 'rate-limited' : code.toLowerCase(), msg)
      }
      const createdItem = record(brokerRes.item)
      return success({
        queuedSubmission: {
          id: string(createdItem.itemId) ?? id,
          clientUserMessageId: requestId,
          ...(typeof createdItem.version === 'number' ? { version: createdItem.version } : {}),
        },
      })
    }
    case 'thread/queue/reorder': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const ids = array(request.queuedSubmissionIds).map(id => String(id))
      if (!ctx.brokerExecutorCall) {
        return failure('executor-unavailable', 'SessionExecutor is not initialized on this harness.')
      }
      const snapRes = await ctx.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal)
      if (!snapRes || snapRes.ok !== true) {
        const code = string(snapRes?.code) ?? 'executor-error'
        return failure(code.toLowerCase(), string(snapRes?.error) ?? 'Failed to read source queue snapshot.')
      }
      const isExternalBroker = snapRes.brokerManaged === true
      const snap = record(snapRes.snapshot)
      const snapRev = typeof snap.revision === 'number' ? snap.revision : 0
      if (isExternalBroker && (typeof request.expectedRevision !== 'number' || !Number.isInteger(request.expectedRevision))) {
        return failure('expected-revision-required', 'Reordering a Broker-managed queue requires expectedRevision from the viewed queue snapshot.')
      }
      const effectiveExpectedRevision = typeof request.expectedRevision === 'number' && Number.isInteger(request.expectedRevision)
        ? request.expectedRevision
        : snapRev
      const rawQueue = Array.isArray(snap.queue) ? snap.queue.map(r => record(r)) : []
      const queuedRows = rawQueue.filter(r => r.state === 'queued')
      if (!isExternalBroker) {
        const existingSet = new Set(queuedRows.map(r => String(r.itemId ?? '')))
        if (ids.some(id => !existingSet.has(id))) {
          return failure('queue-item-not-found', 'One or more queued messages are no longer in the queue.')
        }
        if (ids.length !== queuedRows.length) {
          return failure('bad-request', 'The queue changed before reordering. Refresh the queue and try again.')
        }
      }
      const opId = string(request.operationId) ?? crypto.randomUUID()
      const opRes = await ctx.brokerExecutorCall('dsh/executorOperate', {
        sessionId: session.acpSessionId,
        operationId: opId,
        action: 'reorder',
        expectedRevision: effectiveExpectedRevision,
        orderedItemIds: ids,
      }, signal)
      if (!opRes || opRes.ok !== true) {
        const code = string(opRes?.code) ?? 'executor-error'
        const msg = string(opRes?.error) ?? 'The queue changed before reordering. Refresh the queue and try again.'
        if (code === 'VERSION_CONFLICT') return failure('hhpi/queue-changed', msg)
        if (code === 'INVALID_REORDER') return failure('bad-request', msg)
        return failure(code.toLowerCase(), msg)
      }
      return success({ reordered: true })
    }

    // 5. Models, Permissions & Runtime Configuration
    case 'model/list': {
      const session = ctx.resolveQueueSession(request) ?? [...ctx.sessions.values()][0]
      const sessionId = session?.sessionId
      const catalog = sessionId ? await ctx.hostSessionModels(sessionId).catch(() => undefined) : undefined
      const data = (catalog?.groups ?? []).flatMap(group => group.models.map(m => ({
        model: m.id,
        id: m.id,
        displayName: m.name,
        provider: group.id,
        supportedReasoningEfforts: (m.reasoning?.efforts ?? []).map(e => ({
          reasoningEffort: e.id,
          description: e.description ?? e.name,
        })),
        defaultReasoningEffort: m.reasoning?.defaultEffort ?? null,
        serviceTiers: [{ id: 'standard', name: 'Standard' }],
      })))
      return success({ data, nextCursor: null })
    }
    case 'account/usage/read': {
      if (ctx.backend !== 'antigravity') {
        return failure('method-unavailable', 'This ACP backend does not expose account quota usage.')
      }
      try {
        const accounts = sharedAgyAccounts()
        const threadId = accountThreadId(ctx, request)
        const usage = await readAgyUsage(undefined, {
          force: request.force === true,
          // A peer may read the already signed-in account without applying
          // this machine's default or changing any conversation preference.
          account: { accounts, email: request.currentAccountOnly === true ? undefined : accounts.preferred(threadId) },
        })
        return success(usage)
      } catch {
        // execFile errors contain the local executable path and raw CLI stderr.
        return failure('usage-unavailable', 'Antigravity quota unavailable. Check the host connection and sign-in.')
      }
    }
    case 'account/list':
    case 'account/select': {
      if (ctx.backend !== 'antigravity') {
        return failure('method-unavailable', 'This ACP backend does not switch accounts.')
      }
      const accounts = sharedAgyAccounts()
      const threadId = accountThreadId(ctx, request)
      if (endpoint === 'account/list') {
        const state = accounts.state(threadId)
        if (threadId && typeof request.monitorModel === 'string' && state.effectiveEmail) {
          const usage = await readAgyUsage(undefined, { account: { accounts, email: state.effectiveEmail } }).catch(() => undefined)
          const latest = accounts.state(threadId)
          const bucket = usage && usage.account === latest.effectiveEmail && modelQuota(usage, request.monitorModel)
          return success({ ...latest, ...(bucket && bucket.remainingFraction <= 0.15 ?
            { warning: { window: bucket.window, remaining: bucket.remainingFraction } } : {}) })
        }
        return success(request.includeUsage === true ? { ...state, usage: listedAgyUsage(state.accounts) } : state)
      }
      if (Object.hasOwn(request, 'fallbackEmail')) {
        if (!threadId || Object.hasOwn(request, 'email') || !(request.fallbackEmail === null || typeof request.fallbackEmail === 'string')) {
          return failure('invalid-params', 'A conversation and a backup account are required.')
        }
        try { return success(accounts.setFallback(threadId, request.fallbackEmail)) }
        catch { return failure('account-unavailable', 'Choose another signed-in account.') }
      }
      const email = request.email === null ? null : typeof request.email === 'string' ? request.email.trim() : undefined
      if (email === undefined) return failure('invalid-params', 'An account email, or null to clear the choice, is required.')
      try {
        return success(accounts.select(email, threadId))
      } catch (error) {
        return failure('account-unavailable', error instanceof Error ? error.message : 'The account cannot be selected.')
      }
    }
    case 'modelProvider/capabilities/read': {
      const { syncTier, traits } = resolveAcpCapabilityTraits(
        ctx.backend,
        true,
      )
      return success({
        provider: acpBackendProvider(ctx.backend),
        syncTier,
        traits,
        supportsImages: ctx.backend === 'antigravity',
        supportsSteer: true,
        supportsQueue: true,
        supportsGoals: true,
        supportsModelSwitchWhileRunning: true,
      })
    }
    case 'permissionProfile/list': {
      return success({
        data: [
          { id: 'read-only', name: 'Read Only', allowed: true, description: 'Read-only exploration; mutating tools and commands are blocked.' },
          { id: 'workspace-write', name: 'Workspace Write', allowed: true, description: 'Standard workspace sandbox with interactive approval.' },
          { id: 'danger-full-access', name: 'Full Access', allowed: true, description: 'Full host access without interactive prompts.' },
        ],
        nextCursor: null,
      })
    }
    case 'collaborationMode/list': {
      return success({
        data: [
          { mode: 'default', id: 'default', name: 'Execution Mode', description: 'Execute changes and commands directly.' },
          ...(ctx.backend === 'antigravity'
            ? [
                { mode: 'plan', id: 'plan', name: 'Plan Mode', description: 'Align on an implementation plan before making changes.' },
                { mode: 'accept-edits', id: 'accept-edits', name: 'Accept Edits', description: 'Auto-approve file edits while confirming shell commands.' },
                { mode: 'auto', id: 'auto', name: 'Auto Mode', description: 'Run edits and commands without interactive confirmation.' },
              ]
            : []),
        ],
        nextCursor: null,
      })
    }

    // 6. Fine-Grained History, Turns, Items & Search
    case 'thread/turns/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const fullEvents = await resolveFullSessionEvents(ctx, session)
      const turns = buildSessionTurns(session, fullEvents)
      return historyPage(turns, request)
    }
    case 'thread/items/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const fullEvents = await resolveFullSessionEvents(ctx, session)
      const turnId = string(request.turnId)
      const idx = getSessionTurnIndex(session, fullEvents)
      let items: JsonRecord[]
      if (turnId) {
        const target = idx.turnById.get(turnId)
        items = target ? target.items : []
      } else {
        idx.allItems ??= idx.turns.flatMap(t => t.items)
        items = idx.allItems
      }
      return historyPage(items, request)
    }
    case 'thread/items/read': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const fullEvents = await resolveFullSessionEvents(ctx, session)
      const itemId = requiredString(request.itemId ?? request.id, 'itemId')
      const found = getSessionTurnIndex(session, fullEvents).itemById.get(itemId)
      if (!found) return failure('item-not-found', 'The requested history item was not found.')
      return success({ item: found })
    }
    case 'thread/timeline/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const K = session.committedDiskCount ?? 0
      const committedRev = session.committedRevision ?? 0
      const cached = committedTimelineCache.get(session)
      if (
        session.hydrated
        && !session.staleHistory
        && (K === 0 || (cached !== undefined && cached.committedCount === K && cached.committedRevision === committedRev && cached.committedAnchor === session.committedDiskAnchor))
      ) {
        const prefixRows = K === 0 ? [] : cached!.rows
        const tailRows = session.events.length > 0
          ? buildSessionTurns(session, session.events).map(turnToTimelineRow)
          : []
        return historyPage([...prefixRows, ...tailRows], request)
      }
      const fullEvents = await resolveFullSessionEvents(ctx, session)
      const nextK = session.committedDiskCount ?? 0
      const nextRev = session.committedRevision ?? 0
      if (nextK > 0 && fullEvents.length >= nextK && !session.staleHistory) {
        const committedRows = buildSessionTurns(session, fullEvents.slice(0, nextK)).map(turnToTimelineRow)
        committedTimelineCache.set(session, {
          committedCount: nextK,
          committedRevision: nextRev,
          committedAnchor: session.committedDiskAnchor,
          rows: committedRows,
        })
        const tailRows = fullEvents.length > nextK
          ? buildSessionTurns(session, fullEvents.slice(nextK)).map(turnToTimelineRow)
          : []
        return historyPage([...committedRows, ...tailRows], request)
      }
      const rows = buildSessionTurns(session, fullEvents).map(turnToTimelineRow)
      return historyPage(rows, request)
    }
    case 'thread/search': {
      const query = (string(request.searchTerm) ?? string(request.query) ?? '').trim().toLowerCase()
      if (!query) return failure('bad-request', 'A search query is required.')
      const includeArchived = request.includeArchived === true
      const archivedOnly = !includeArchived && request.archived === true
      const limit = optionalPositiveInteger(request.limit) ?? 50
      let offset = 0
      if (request.cursor != null && request.cursor !== '') {
        if (typeof request.cursor !== 'string' || !/^\d+$/.test(request.cursor)) {
          return failure('bad-request', 'Invalid search cursor.')
        }
        offset = Number(request.cursor)
      }
      const candidates = [...ctx.sessions.values()]
        .filter(s => includeArchived ? true : archivedOnly ? ctx.archivedSessionIds.has(s.sessionId) : !ctx.archivedSessionIds.has(s.sessionId))
        .sort((a, b) => b.updatedAt - a.updatedAt || a.acpSessionId.localeCompare(b.acpSessionId))
      const data: Array<JsonRecord> = []
      let nextCursor: string | null = null
      let visited = 0
      let lastYield = performance.now()
      for (let idx = offset; idx < candidates.length; idx++) {
        const session = candidates[idx]!
        if (++visited % 8 === 0 || performance.now() - lastYield >= 20) {
          await new Promise<void>(resolve => setImmediate(resolve))
          lastYield = performance.now()
        }
        const fullEvents = await resolveFullSessionEvents(ctx, session).catch(() => session.events)
        const titleHit = searchSnippetWithRange(session.title ?? '', query)
        let matchedEvent: {
          id: string
          turnId: string
          messageId: string
          seq: number
          type: string
          turn: number
          snippet: string
          matchStart: number
          matchEnd: number
          timestamp: number
        } | undefined
        let currentTurn = 1
        for (let eventIdx = 0; eventIdx < fullEvents.length; eventIdx++) {
          const { event } = fullEvents[eventIdx]!
          if (performance.now() - lastYield >= 20) {
            await new Promise<void>(resolve => setImmediate(resolve))
            lastYield = performance.now()
          }
          const evData = record(event.data)
          if (typeof evData.turn === 'number' && evData.turn > 0) currentTurn = evData.turn
          const hit = searchSnippetWithRange(extractSearchableEventText(event), query)
          if (hit) {
            const msg = record(evData.message)
            const indexSeq = eventIdx + 1
            const syntheticPrefix = event.type === 'tool/call' ? 'tool' : event.type === 'tool/result' ? 'result' : 'item'
            const messageId = string(evData.id) ?? string(msg.id) ?? string(evData.callId) ?? `${syntheticPrefix}:${indexSeq}`
            matchedEvent = {
              id: `${session.acpSessionId}:${event.seq}`,
              turnId: `turn:${currentTurn}`,
              messageId,
              seq: event.seq,
              type: event.type,
              turn: currentTurn,
              snippet: hit.snippet,
              matchStart: hit.start,
              matchEnd: hit.end,
              timestamp: event.time,
            }
            break
          }
        }
        if (titleHit || matchedEvent) {
          const hit = matchedEvent ?? {
            id: `${session.acpSessionId}:title`,
            turnId: 'turn:1',
            messageId: 'title',
            seq: 0,
            type: 'title',
            turn: 1,
            snippet: titleHit!.snippet,
            matchStart: titleHit!.start,
            matchEnd: titleHit!.end,
            timestamp: session.updatedAt,
          }
          data.push({
            thread: nativeThreadShape(ctx, session, false),
            threadId: session.acpSessionId,
            ...hit,
          })
          if (data.length >= limit) {
            if (idx + 1 < candidates.length) {
              nextCursor = String(idx + 1)
            }
            break
          }
        }
      }
      return success({ data, nextCursor })
    }
    case 'thread/searchOccurrences': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const fullEvents = await resolveFullSessionEvents(ctx, session)
      const query = (string(request.searchTerm) ?? string(request.query) ?? '').trim().toLowerCase()
      if (!query) return failure('bad-request', 'A search query is required.')
      const limit = optionalPositiveInteger(request.limit) ?? 50
      let offset = 0
      if (request.cursor != null && request.cursor !== '') {
        if (typeof request.cursor !== 'string' || !/^\d+$/.test(request.cursor)) {
          return failure('bad-request', 'Invalid search cursor.')
        }
        offset = Number(request.cursor)
      }
      const occurrences: Array<JsonRecord> = []
      let currentTurn = 1
      for (let eventIdx = 0; eventIdx < fullEvents.length; eventIdx++) {
        const { event } = fullEvents[eventIdx]!
        const evData = record(event.data)
        if (typeof evData.turn === 'number' && evData.turn > 0) currentTurn = evData.turn
        const hit = searchSnippetWithRange(extractSearchableEventText(event), query)
        if (hit) {
          const msg = record(evData.message)
          const indexSeq = eventIdx + 1
          const syntheticPrefix = event.type === 'tool/call' ? 'tool' : event.type === 'tool/result' ? 'result' : 'item'
          const itemId = string(evData.id) ?? string(msg.id) ?? string(evData.callId) ?? `${syntheticPrefix}:${indexSeq}`
          const turnId = `turn:${currentTurn}`
          occurrences.push({
            id: `${session.acpSessionId}:${event.seq}`,
            threadId: session.acpSessionId,
            turnId,
            itemId,
            messageId: itemId,
            turnCursor: turnId,
            seq: event.seq,
            type: event.type,
            turn: currentTurn,
            snippet: hit.snippet,
            matchStart: hit.start,
            matchEnd: hit.end,
            snippetMatchRange: { start: hit.start, end: hit.end },
            timestamp: event.time,
          })
        }
      }
      const page = occurrences.slice(offset, offset + limit)
      const nextCursor = offset + limit < occurrences.length ? String(offset + limit) : null
      return success({ data: page, nextCursor })
    }

    // 7. Persistent Goals, Skills, Plugins, Hooks & Memory
    case 'thread/goal/get': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      if (!session.goal) return success({ goal: null })
      const elapsed = session.goal.status === 'active'
        ? session.goal.timeUsedSeconds + Math.max(0, Math.floor((Date.now() - session.goal.startedAt) / 1000))
        : session.goal.timeUsedSeconds
      return success({
        goal: {
          threadId: session.acpSessionId,
          revision: session.goal.revision ?? 1,
          objective: session.goal.objective,
          status: session.goal.status,
          tokenBudget: session.goal.tokenBudget,
          tokensUsed: session.goal.tokensUsed,
          ...(session.goal.tokensEstimated !== undefined ? { tokensEstimated: session.goal.tokensEstimated } : {}),
          timeUsedSeconds: elapsed,
          roundsStarted: session.goal.roundsStarted ?? 0,
          ...(typeof session.goal.maxGoalRounds === 'number' ? { maxGoalRounds: session.goal.maxGoalRounds } : {}),
        },
      })
    }
    case 'thread/goal/set': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const objective = requiredString(request.objective, 'objective').trim()
      if (!objective) return failure('bad-request', 'A goal objective is required.')
      const rawBudget = request.tokenBudget
      const tokenBudget = rawBudget === null || rawBudget === undefined ? null : Number(rawBudget)
      if (tokenBudget !== null && (!Number.isSafeInteger(tokenBudget) || tokenBudget <= 0)) {
        return failure('bad-request', 'Token budget must be a positive integer or null.')
      }
      const rawMaxRounds = request.maxGoalRounds
      if (rawMaxRounds !== undefined && rawMaxRounds !== null && (!Number.isSafeInteger(Number(rawMaxRounds)) || Number(rawMaxRounds) < 0)) {
        return failure('bad-request', 'maxGoalRounds must be a non-negative integer or null.')
      }
      const validStates = new Set<AcpGoalStatus>(['active', 'paused', 'blocked', 'usageLimited', 'budgetLimited', 'complete'])
      const requestedStatus = string(request.status) as AcpGoalStatus | undefined
      const status: AcpGoalStatus = requestedStatus && validStates.has(requestedStatus) ? requestedStatus : 'active'
      const now = Date.now()
      const prior = session.goal
      if (prior && typeof request.expectedRevision === 'number' && request.expectedRevision !== (prior.revision ?? 1)) {
        return failure('conflict', 'Goal revision conflict.')
      }
      const maxGoalRounds = rawMaxRounds === null
        ? (ctx.backend !== 'antigravity' ? 25 : undefined)
        : rawMaxRounds !== undefined
          ? Number(rawMaxRounds)
          : (prior?.objective === objective && prior.maxGoalRounds !== undefined
              ? prior.maxGoalRounds
              : (ctx.backend !== 'antigravity' ? 25 : undefined))
      const accumulatedTime = prior
        ? prior.status === 'active'
          ? prior.timeUsedSeconds + Math.max(0, Math.floor((now - prior.startedAt) / 1000))
          : prior.timeUsedSeconds
        : 0
      const shouldKickoff = status === 'active'
        && (!prior || prior.status !== 'active' || prior.objective !== objective)
        && request.autoDispatch !== false
      const prevGoal = session.goal ? structuredClone(session.goal) : session.goal
      const prevGoalRevisionCounter = session.goalRevisionCounter
      const prevUpdatedAt = session.updatedAt
      const nextRevision = Math.max(session.goalRevisionCounter ?? 0, prior?.revision ?? 0) + 1
      const goal: AcpGoalState = {
        threadId: session.acpSessionId,
        objective,
        status,
        tokenBudget,
        revision: nextRevision,
        tokensUsed: prior?.objective === objective ? prior.tokensUsed : 0,
        ...(prior?.objective === objective && prior.tokensEstimated !== undefined ? { tokensEstimated: prior.tokensEstimated } : {}),
        usageAfterSeq: prior?.objective === objective
          ? prior.usageAfterSeq ?? -1
          : (session.events.at(-1)?.event.seq ?? session.committedSeqMax ?? -1),
        ...(ctx.backend === 'antigravity' && status === 'active' ? { optimisticUntil: now + 15_000 } : {}),
        timeUsedSeconds: accumulatedTime,
        startedAt: now,
        roundsStarted: prior && prior.objective === objective ? (prior.roundsStarted ?? 0) : 0,
        ...(maxGoalRounds !== undefined ? { maxGoalRounds } : {}),
      }
      if (shouldKickoff && ctx.backend === 'antigravity') {
        // Antigravity owns `/goal` natively via `goal_stop_hook.go`. Dispatch to native FIRST
        // (or enqueue when a turn is in flight) so native remains Single Source of Truth and
        // failed dispatches never persist a phantom optimistic goal or swallow the error.
        const nativeGoalText = `/goal ${objective}`
        if (!session.running) {
          const rollbackGoal = () => {
            session.goal = prevGoal
            if (prevGoalRevisionCounter === undefined) delete session.goalRevisionCounter
            else session.goalRevisionCounter = prevGoalRevisionCounter
            session.updatedAt = prevUpdatedAt
            ctx.syncSessionCache(session)
            ctx.persistDurableState()
          }
          let promptResult: JsonRecord
          try {
            promptResult = record(await ctx.prompt({
              sessionId: session.sessionId,
              content: [{ type: 'text', text: nativeGoalText }],
            }, signal))
          } catch (error) {
            rollbackGoal()
            throw error
          }
          if (promptResult.ok === false) {
            rollbackGoal()
            return promptResult
          }
        } else if (ctx.brokerExecutorCall) {
          await ctx.brokerExecutorCall('dsh/executorEnqueue', {
            sessionId: session.acpSessionId,
            operationId: `native-goal:${now}`,
            itemId: `native-goal:${now}`,
            holdInQueue: true,
            payload: {
              prompt: [{ type: 'text', text: nativeGoalText }],
              text: nativeGoalText,
              ...(session.cwd ? { cwd: session.cwd } : {}),
            },
          }, signal)
        }
      }
      session.goalRevisionCounter = nextRevision
      session.goal = goal
      session.updatedAt = now
      if (ctx.backend === 'antigravity' && status === 'paused') {
        if (ctx.brokerExecutorCall) {
          const snapRes = await ctx.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal).catch(() => null)
          const rawQueue = snapRes && isRecord(snapRes.snapshot) && Array.isArray(snapRes.snapshot.queue) ? snapRes.snapshot.queue : []
          for (const rawItem of rawQueue) {
            const r = record(rawItem)
            const id = string(r.itemId)
            const ver = typeof r.version === 'number' ? r.version : undefined
            if (id?.startsWith('native-goal:') && r.state === 'queued' && ver !== undefined) {
              await ctx.brokerExecutorCall('dsh/executorOperate', {
                sessionId: session.acpSessionId,
                operationId: `drop-goal:${id}:${now}`,
                action: 'remove',
                itemId: id,
                expectedVersion: ver,
              }, signal).catch(() => null)
            }
          }
        }
        if (session.running) {
          void ctx.cancel({ sessionId: session.sessionId }, signal).catch(() => undefined)
        }
      }
      ctx.syncSessionCache(session)
      ctx.persistDurableState()
      if (shouldKickoff && ctx.backend !== 'antigravity' && !session.running) {
        void ctx.prompt({
          sessionId: session.sessionId,
          content: [{
            type: 'text',
            text: `[Persistent Goal]\n${objective}\n\nWork autonomously and thoroughly until this goal is genuinely fulfilled, then include <!-- GOAL_COMPLETE --> in your final response.`,
          }],
        }, new AbortController().signal).catch(() => undefined)
      }
      return success({
        goal: {
          threadId: session.acpSessionId,
          revision: goal.revision,
          objective: goal.objective,
          status: goal.status,
          tokenBudget: goal.tokenBudget,
          tokensUsed: goal.tokensUsed,
          ...(goal.tokensEstimated !== undefined ? { tokensEstimated: goal.tokensEstimated } : {}),
          timeUsedSeconds: goal.timeUsedSeconds,
          roundsStarted: goal.roundsStarted ?? 0,
          ...(typeof goal.maxGoalRounds === 'number' ? { maxGoalRounds: goal.maxGoalRounds } : {}),
        },
      })
    }
    case 'thread/goal/clear': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const prior = session.goal
      if (prior && typeof request.expectedRevision === 'number' && request.expectedRevision !== (prior.revision ?? 1)) {
        return failure('conflict', 'Goal revision conflict.')
      }
      if (ctx.backend === 'antigravity') {
        if (ctx.brokerExecutorCall) {
          const snapRes = await ctx.brokerExecutorCall('dsh/executorSnapshot', { sessionId: session.acpSessionId }, signal).catch(() => null)
          const rawQueue = snapRes && isRecord(snapRes.snapshot) && Array.isArray(snapRes.snapshot.queue) ? snapRes.snapshot.queue : []
          const clearNow = Date.now()
          for (const rawItem of rawQueue) {
            const r = record(rawItem)
            const id = string(r.itemId)
            const ver = typeof r.version === 'number' ? r.version : undefined
            if (id?.startsWith('native-goal:') && r.state === 'queued' && ver !== undefined) {
              await ctx.brokerExecutorCall('dsh/executorOperate', {
                sessionId: session.acpSessionId,
                operationId: `clear-goal:${id}:${clearNow}`,
                action: 'remove',
                itemId: id,
                expectedVersion: ver,
              }, signal).catch(() => null)
            }
          }
        }
        if (session.running && session.goal?.status === 'active') {
          void ctx.cancel({ sessionId: session.sessionId }, signal).catch(() => undefined)
        }
      }
      const now = Date.now()
      session.goalRevisionCounter = Math.max(session.goalRevisionCounter ?? 0, prior?.revision ?? 0)
      session.goal = null
      session.goalClearedAtSeq = Math.max(session.goalClearedAtSeq ?? -1, session.events.at(-1)?.event.seq ?? session.committedSeqMax ?? -1)
      session.goalClearedAt = now
      session.updatedAt = now
      ctx.syncSessionCache(session)
      ctx.persistDurableState()
      return success({ goal: null })
    }
    case 'skills/list': {
      const data = await scanSkillsForBackend(ctx.backend, ecosystemCwds(ctx, request), ctx.homeDirOverride)
      const items = data.flatMap(g => g.skills)
      return success({ data, items, skills: items, nextCursor: null })
    }
    case 'plugin/installed': {
      return success(await scanInstalledPlugins(ctx.backend, ecosystemCwds(ctx, request), ctx.homeDirOverride))
    }
    case 'hooks/list': {
      return success(await scanConfiguredHooks(ctx.backend, ecosystemCwds(ctx, request), ctx.homeDirOverride))
    }
    case 'thread/memory/read': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const { entries } = await readThreadMemory(ctx.backend, session.cwd, 'enabled', ctx.homeDirOverride)
      return success({ threadId: session.acpSessionId, mode: entries.length > 0 ? 'enabled' : 'empty', entries })
    }
    case 'memory/status': {
      const cwds = ecosystemCwds(ctx, request)
      const seen = new Set<string>()
      let entryCount = 0
      for (const cwd of cwds.length > 0 ? cwds : [process.cwd()]) {
        const { entries } = await readThreadMemory(ctx.backend, cwd, 'enabled', ctx.homeDirOverride)
        for (const entry of entries) {
          if (!seen.has(entry.path)) {
            seen.add(entry.path)
            entryCount++
          }
        }
      }
      const available = entryCount > 0
      return success({
        enabled: available,
        available,
        mode: available ? 'enabled' : 'unavailable',
        entryCount,
        backend: ctx.backend,
      })
    }

    // 8. Background Terminals & MCP Status
    case 'mcpServerStatus/list': {
      return success(await scanMcpServerStatus(ctx.backend, ecosystemCwds(ctx, request), ctx.homeDirOverride))
    }
    case 'thread/backgroundTerminals/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const data = await listBackgroundTerminals(ctx.backend, session, ctx.terminatedBackgroundTerminals, ctx.homeDirOverride, ctx.transcriptOverrides?.antigravityBrainDir)
      return success({ data, nextCursor: null })
    }
    case 'thread/backgroundTerminals/terminate': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const processId = requiredString(request.processId, 'processId')
      return success(await terminateBackgroundTerminal(
        ctx.backend, session, processId, ctx.terminatedBackgroundTerminals, ctx.homeDirOverride, ctx.transcriptOverrides?.antigravityBrainDir,
      ))
    }
    case 'thread/backgroundTerminals/dismiss':
    case 'thread/backgroundTerminals/clean': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const dismissOnly = endpoint === 'thread/backgroundTerminals/dismiss'
        || request.mode === 'dismiss_interrupted'
        || request.dismissInterruptedOnly === true
      const rawIds = Array.isArray(request.processIds)
        ? request.processIds.filter((v): v is string => typeof v === 'string' && v.trim().length > 0 && !v.startsWith('meta:'))
        : []
      const expectedUpdatedAt = typeof request.expectedUpdatedAt === 'number' && Number.isFinite(request.expectedUpdatedAt)
        ? request.expectedUpdatedAt
        : undefined
      if (dismissOnly) {
        const existingDismissed = new Set(session.interruptedBackground?.dismissedIds ?? [])
        const prevDismissedUpTo = session.interruptedBackground?.dismissedUpTo ?? 0
        if (rawIds.length > 0) {
          const requestedSet = new Set(rawIds)
          if (session.interruptedBackground) {
            const removedTasks = session.interruptedBackground.tasks.filter(t => {
              if (!requestedSet.has(t.processId)) return false
              // When caller provides expectedUpdatedAt, NEVER delete a newer instance (e.g. same-name swarm B)
              // whose timestamp is newer than expectedUpdatedAt!
              if (expectedUpdatedAt !== undefined && (t.endedAt ?? t.startedAt ?? 0) > expectedUpdatedAt) return false
              return true
            })
            const removedKeySet = new Set(removedTasks.map(t => `${t.processId}@${t.startedAt ?? 0}`))
            for (const rt of removedTasks) existingDismissed.add(`${rt.processId}@${rt.startedAt ?? 0}`)
            // Never record unbounded bare processId when expectedUpdatedAt is supplied — instead record a
            // timestamp-bounded key `${pid}@<=${expectedUpdatedAt}` so a future same-name instance (e.g. B@3000)
            // arriving AFTER this dismiss is NEVER hidden!
            for (const pid of rawIds) {
              if (expectedUpdatedAt !== undefined) {
                existingDismissed.add(`${pid}@<=${expectedUpdatedAt}`)
              } else {
                const surviving = session.interruptedBackground.tasks.some(
                  t => t.processId === pid && !removedKeySet.has(`${t.processId}@${t.startedAt ?? 0}`),
                )
                if (!surviving) existingDismissed.add(pid)
              }
            }
            const remaining = session.interruptedBackground.tasks.filter(t => !removedKeySet.has(`${t.processId}@${t.startedAt ?? 0}`))
            const prevVersion = Math.max(
              session.interruptedBackground.updatedAt ?? session.interruptedBackground.interruptedAt,
              session.backgroundWait?.updatedAt ?? 0,
            )
            const nextVersion = Math.max(prevVersion + 1, Date.now())
            session.interruptedBackground = {
              ...session.interruptedBackground,
              updatedAt: nextVersion,
              tasks: remaining,
              // Never set blanket dismissed=true for a per-ID dismiss so unselected transcript tasks stay visible!
              dismissed: false,
              dismissedIds: [...existingDismissed],
            }
            if (session.backgroundWait) session.backgroundWait.updatedAt = Math.max(session.backgroundWait.updatedAt, nextVersion)
          } else {
            const now = Date.now()
            const bound = expectedUpdatedAt ?? now
            for (const pid of rawIds) {
              existingDismissed.add(`${pid}@<=${bound}`)
            }
            const nextVersion = Math.max((session.backgroundWait?.updatedAt ?? 0) + 1, now)
            session.interruptedBackground = {
              turn: session.turnCounter ?? 0,
              interruptedAt: now,
              updatedAt: nextVersion,
              cause: 'engine_restarted',
              dismissed: false,
              dismissedIds: [...existingDismissed],
              tasks: [],
            }
            if (session.backgroundWait) session.backgroundWait.updatedAt = Math.max(session.backgroundWait.updatedAt, nextVersion)
          }
        } else {
          // Version-scoped dismiss: require explicit expectedUpdatedAt so we never silently sweep
          // newer interruptions that arrived after the user clicked Dismiss!
          if (expectedUpdatedAt === undefined) {
            return failure('bad-request', 'Either processIds or expectedUpdatedAt is required to dismiss interrupted tasks.')
          }
          const cutoff = expectedUpdatedAt
          const nextDismissedUpTo = Math.max(prevDismissedUpTo, cutoff)
          const now = Date.now()
          if (session.interruptedBackground) {
            const remaining = session.interruptedBackground.tasks.filter(t => (t.endedAt ?? t.startedAt ?? 0) > nextDismissedUpTo)
            for (const t of session.interruptedBackground.tasks) {
              if ((t.endedAt ?? t.startedAt ?? 0) <= nextDismissedUpTo) {
                existingDismissed.add(`${t.processId}@${t.startedAt ?? 0}`)
                existingDismissed.add(`${t.processId}@<=${nextDismissedUpTo}`)
              }
            }
            const prevVersion = Math.max(
              session.interruptedBackground.updatedAt ?? session.interruptedBackground.interruptedAt,
              session.backgroundWait?.updatedAt ?? 0,
            )
            const nextVersion = Math.max(prevVersion + 1, now)
            session.interruptedBackground = {
              ...session.interruptedBackground,
              updatedAt: nextVersion,
              tasks: remaining,
              dismissed: remaining.length === 0 && session.interruptedBackground.interruptedAt <= nextDismissedUpTo,
              dismissedUpTo: nextDismissedUpTo,
              dismissedIds: [...existingDismissed],
            }
            if (session.backgroundWait) session.backgroundWait.updatedAt = Math.max(session.backgroundWait.updatedAt, nextVersion)
          } else {
            const nextVersion = Math.max((session.backgroundWait?.updatedAt ?? 0) + 1, nextDismissedUpTo, now)
            session.interruptedBackground = {
              turn: session.turnCounter ?? 0,
              interruptedAt: nextDismissedUpTo,
              updatedAt: nextVersion,
              cause: 'engine_restarted',
              dismissed: false,
              dismissedUpTo: nextDismissedUpTo,
              dismissedIds: [...existingDismissed],
              tasks: [],
            }
            if (session.backgroundWait) session.backgroundWait.updatedAt = Math.max(session.backgroundWait.updatedAt, nextVersion)
          }
        }
        session.updatedAt = Date.now()
        ctx.persistDurableState()
        ctx.publishWorkspaceBaseline?.()
        return success({ dismissed: true, preservedRunning: true, cleaned: 0 })
      }
      if (session.interruptedBackground) {
        session.interruptedBackground = { ...session.interruptedBackground, dismissed: true }
        ctx.persistDurableState()
      }
      return success(await cleanBackgroundTerminals(
        ctx.backend, session, ctx.terminatedBackgroundTerminals, ctx.homeDirOverride, ctx.transcriptOverrides?.antigravityBrainDir,
      ))
    }

    default:
      return undefined
  }
}
