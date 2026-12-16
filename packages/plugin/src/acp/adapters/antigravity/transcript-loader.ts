import { AGY_IMAGE_ROOT, stripAgyImageReferences, agyImageReferences, readAgyImage } from './image-store.js'
import { promises as fs, constants, closeSync, openSync, readSync } from 'node:fs'
import { isDeepStrictEqual } from 'node:util'
import { MAX_AGENT_ACP_TRANSFER_BYTES } from '@dsh-remote/protocol'
import { basename, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path'
import { createHash } from 'node:crypto'
import { fileURLToPath } from 'node:url'
import { homedir, tmpdir } from 'node:os'
import { createRequire } from 'node:module'
import { type FileCursor, type HydratedSessionEvent, readRange, readDelta, freezeEvent, requireComplete, sameFile } from '../transcript-jsonl.js'
import { resolveAgyDisplayModel, type AgyCatalog, type AgySelection } from './models.js'
import {
  parseAntigravityWorkspaceUri,
  resolveAntigravityBrainDirSync,
  resolveAntigravityConversationRootSync,
  resolveAntigravityRoots,
} from './roots.js'
import type { StepLogRecord, SubagentLink } from './types.js'
import { AgyBackgroundWorkTracker, scanAllTurnsBackgroundWork } from './background-tasks.js'
import { RpcError } from '../../../safe-error.js'
import { normalizeAcpToolCall, normalizeAcpToolResult } from '../../tool-normalizer.js'
import { AGY_MAX_IMAGE_BYTES, AGY_MAX_IMAGES, acpImageContent, imageDimensionsFromBytes, parseAcpImage, validateAcpImageDimensions } from '../../image-content.js'

// Load prefix-only Node builtins natively, including under older Vite runners.
const nodeRequire = createRequire(import.meta.url)

export type { HydratedSessionEvent } from '../transcript-jsonl.js'

export function extractUserRequestInner(raw?: string): string {
  if (!raw) return ''
  const match = raw.match(/<USER_REQUEST>([\s\S]*?)<\/USER_REQUEST>/)
  return (match !== null ? match[1]! : raw).trim()
}

function extractAgyImageReferences(raw?: string): string[] {
  if (!raw) return []
  const inner = agyImageReferences(extractUserRequestInner(raw))
  return inner.length > 0 ? inner : agyImageReferences(raw)
}

export function cleanUserPrompt(raw?: string): string {
  if (!raw) return ''
  return stripAgyImageReferences(extractUserRequestInner(raw)).trim()
}

function firstPreviewLine(raw?: string): string {
  if (!raw) return ''
  const cleaned = cleanUserPrompt(raw)
  const line = cleaned.split('\n').map(l => l.trim()).find(Boolean) ?? ''
  return line.slice(0, 80)
}

const NATIVE_MEDIA_MIME_TYPES = new Set(['image/png', 'image/jpeg', 'image/webp', 'image/gif'])

async function readNativeMediaImage(
  baseDir: string,
  conversationId: string,
  entry: { mime_type?: string; uri?: string },
  omitImageData = false,
): Promise<Record<string, unknown> | undefined> {
  if (!entry || typeof entry.uri !== 'string') return undefined
  if (typeof entry.mime_type !== 'string' || !NATIVE_MEDIA_MIME_TYPES.has(entry.mime_type)) return undefined
  const rawPath = entry.uri.startsWith('file://')
    ? parseAntigravityWorkspaceUri(entry.uri)
    : isAbsolute(entry.uri)
      ? entry.uri
      : undefined
  if (!rawPath) return undefined
  try {
    const convRoot = await fs.realpath(join(baseDir, conversationId))
    const lstat = await fs.lstat(rawPath)
    if (!lstat.isFile() || lstat.isSymbolicLink() || lstat.size <= 0 || lstat.size > AGY_MAX_IMAGE_BYTES) return undefined
    const realFile = await fs.realpath(rawPath)
    const rel = relative(convRoot, realFile)
    if (!rel || isAbsolute(rel) || rel === '..' || rel.startsWith(`..${sep}`)) return undefined
    const file = await fs.open(realFile, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
    try {
      const current = await file.stat()
      if (current.ino !== lstat.ino || current.dev !== lstat.dev || current.size !== lstat.size) return undefined
      if (omitImageData) {
        const headerCap = Math.min(current.size, entry.mime_type === 'image/jpeg' ? 196_608 : 64)
        const headerBuf = Buffer.allocUnsafe(headerCap)
        let readTotal = 0
        while (readTotal < headerCap) {
          const { bytesRead } = await file.read(headerBuf, readTotal, headerCap - readTotal, readTotal)
          if (!bytesRead) break
          readTotal += bytesRead
        }
        const dimensions = imageDimensionsFromBytes(entry.mime_type, headerBuf.subarray(0, readTotal))
        if (!validateAcpImageDimensions(dimensions)) return undefined
        return {
          type: 'image',
          attachment: {
            attachmentId: `agy-media:${basename(realFile)}`,
            mediaType: entry.mime_type,
            bytes: current.size,
            ...dimensions,
          },
          mediaType: entry.mime_type,
        }
      }
      const image = parseAcpImage({
        type: 'image',
        mimeType: entry.mime_type,
        data: (await file.readFile()).toString('base64'),
      })
      return acpImageContent(image, `agy-media:${basename(realFile)}`)
    } finally {
      await file.close()
    }
  } catch {
    return undefined
  }
}

const MAX_CACHED_TRANSCRIPTS = 96
const ACTIVE_TRANSCRIPT_TURN_WINDOW_MS = 15 * 60_000
const ACTIVE_RETRY_ERROR_WINDOW_MS = 45_000

function extractErrorRecordText(record: StepLogRecord): string {
  const raw = typeof record.error === 'string' && record.error.trim().length > 0
    ? record.error
    : typeof record.content === 'string' && record.content.trim().length > 0
      ? record.content
      : ''
  return raw.trim() || 'Antigravity request failed.'
}

function parseRetryAttempt(errorText: string): number | undefined {
  const m = /\(attempt\s+(\d+)\)/i.exec(errorText)
  if (!m) return undefined
  const n = Number(m[1])
  return Number.isInteger(n) && n >= 1 ? n : undefined
}

function hasActiveTurnBackgroundTask(records: readonly StepLogRecord[]): boolean {
  let startIdx = 0
  for (let i = records.length - 1; i >= 0; i--) {
    if (records[i]!.type === 'USER_INPUT') {
      startIdx = i + 1
      break
    }
  }
  const tracker = new AgyBackgroundWorkTracker()
  for (let i = startIdx; i < records.length; i++) {
    tracker.ingest(records[i]!)
  }
  return tracker.activeNonDaemonItems().length > 0
}

function boundTurnInterruptionTime(
  endedAt: number | undefined,
  lastEventTime: number | undefined,
  boundaryTime: number | undefined,
): number | undefined {
  if (endedAt === undefined || !Number.isFinite(endedAt)) return undefined
  let bounded = endedAt
  if (boundaryTime !== undefined && Number.isFinite(boundaryTime) && bounded > boundaryTime) {
    bounded = boundaryTime
  }
  if (lastEventTime !== undefined && Number.isFinite(lastEventTime) && bounded < lastEventTime) {
    bounded = boundaryTime !== undefined && Number.isFinite(boundaryTime)
      ? Math.min(lastEventTime, boundaryTime)
      : lastEventTime
  }
  return bounded
}

function resolveTurnClosure(params: {
  lastError: { message: string; time: number } | undefined
  plannerSeen: boolean
  atNextInput: boolean
  turnBg: { interrupted: boolean; outcome?: 'interrupted' | 'user_aborted'; endedAt?: number }
  danglingFallback: boolean
  lastEventTime: number | undefined
  boundaryTime: number | undefined
}): { reason: Record<string, unknown>; endAt: number } {
  const { lastError, plannerSeen, atNextInput, turnBg, danglingFallback, lastEventTime, boundaryTime } = params
  if (lastError) {
    return {
      reason: { kind: 'error', error: { code: 'PROVIDER_ERROR', message: lastError.message } },
      endAt: lastError.time,
    }
  }
  if (!atNextInput && !plannerSeen) {
    return {
      reason: { kind: 'aborted', reason: { kind: 'system' } },
      endAt: lastEventTime ?? Date.now(),
    }
  }
  if (atNextInput && !plannerSeen) {
    // Outage-dropped turn: USER_INPUT appeared with no PLANNER_RESPONSE before the next USER_INPUT.
    // Never fabricate a completed turn when the model never responded.
    return {
      reason: { kind: 'interrupted' },
      endAt: lastEventTime ?? boundaryTime ?? Date.now(),
    }
  }
  const interruptedBackground = turnBg.interrupted || danglingFallback
  if (interruptedBackground) {
    const bounded = boundTurnInterruptionTime(turnBg.endedAt, lastEventTime, boundaryTime)
    const fallbackTime = atNextInput ? (lastEventTime ?? boundaryTime ?? Date.now()) : (lastEventTime ?? Date.now())
    return {
      reason: turnBg.outcome === 'user_aborted'
        ? { kind: 'aborted', reason: { kind: 'user' } }
        : { kind: 'interrupted' },
      endAt: bounded ?? fallbackTime,
    }
  }
  return {
    reason: { kind: 'completed' },
    endAt: lastEventTime ?? boundaryTime ?? Date.now(),
  }
}

function hasInterruptedOrDanglingTurnBackgroundWork(records: readonly StepLogRecord[]): boolean {
  let startIdx = 0
  for (let i = records.length - 1; i >= 0; i--) {
    if (records[i]!.type === 'USER_INPUT') {
      startIdx = i + 1
      break
    }
  }
  const tracker = new AgyBackgroundWorkTracker()
  for (let i = startIdx; i < records.length; i++) {
    tracker.ingest(records[i]!)
  }
  if (tracker.activeNonDaemonItems().length > 0) return true
  return tracker.latestTurnInterruptedItems().some(item => item.status === 'interrupted')
}

function tailTurnInFlight(records: readonly StepLogRecord[], trailingUnflushedTruncated: boolean, now = Date.now()) {
  const settled = { inFlight: false, expiresAt: 0 }
  const last = records.at(-1)
  if (!last) return settled
  if (trailingUnflushedTruncated) return { inFlight: true, expiresAt: now + ACTIVE_TRANSCRIPT_TURN_WINDOW_MS }
  const lastTime = typeof last.created_at === 'string' ? Date.parse(last.created_at) : NaN
  if (!Number.isFinite(lastTime) || now - lastTime >= ACTIVE_TRANSCRIPT_TURN_WINDOW_MS || lastTime - now >= 60_000) return settled
  const active = { inFlight: true, expiresAt: lastTime + ACTIVE_TRANSCRIPT_TURN_WINDOW_MS }
  let pendingAfterPlanner = false
  for (let i = records.length - 1; i >= 0; i--) {
    const record = records[i]!
    if (record.type === 'ERROR_MESSAGE') {
      // Antigravity writes one ERROR_MESSAGE per retry attempt (attempt 1..8) while still
      // retrying; keep in-flight briefly during active backoff (DB idle check settles early
      // as soon as agy actually exits). Terminal/stale errors settle immediately.
      const errText = extractErrorRecordText(record)
      if (i === records.length - 1 && parseRetryAttempt(errText) !== undefined && now - lastTime < ACTIVE_RETRY_ERROR_WINDOW_MS) {
        return { inFlight: true, expiresAt: lastTime + ACTIVE_RETRY_ERROR_WINDOW_MS }
      }
      return settled
    }
    if (record.type === 'PLANNER_RESPONSE') {
      if (record.status === 'ERROR') return settled
      const callsTools = (Array.isArray(record.tool_calls) && record.tool_calls.length > 0) || record.truncated_fields?.includes('tool_calls')
      return callsTools || (record.status && record.status !== 'DONE') || pendingAfterPlanner || hasActiveTurnBackgroundTask(records) ? active : settled
    }
    if (record.type === 'USER_INPUT' || (i === 0 && record.step_index === 0 && record.type === 'SYSTEM_MESSAGE')) return active
    if (record.type === 'SYSTEM_MESSAGE' || (record.status && record.status !== 'DONE' && record.status !== 'ERROR' && record.status !== 'INVALID')) pendingAfterPlanner = true
  }
  return settled
}

interface TurnErrorState {
  message: string
  time: number
  retryCount: number
}

export interface AgyTranscriptSlice {
  baseOffset: number
  totalLength: number
  settledCount: number
  settledAnchor?: HydratedSessionEvent['event']
  entries: HydratedSessionEvent[]
  inFlight: boolean
  paged?: boolean
  hasMore?: boolean
  maxTurn?: number
}

interface FullRecordSpan {
  offset: number
  length: number
}

interface SettledTurnCheckpoint {
  recordIndex: number
  seq: number
  turn: number
  step: number
  turnOpen: boolean
  plannerSeen: boolean
  lastError?: TurnErrorState
  stepCounts: ReadonlyMap<number, number>
  hasPriorUserInput: boolean
}

interface TranscriptEntry {
  sessionId?: string
  compact?: FileCursor
  full?: FileCursor
  compactOnly?: boolean
  totalRecordCount: number
  fullSpansByIdentity: Map<string, FullRecordSpan>
  settledTruncatedIdentities: Set<string>
  settledCheckpoint: SettledTurnCheckpoint
  settledAnchor?: HydratedSessionEvent['event']
  recentSettledOffset: number
  recentSettledEvents: HydratedSessionEvent[]
  tailCompactRecords: StepLogRecord[]
  tailHydratedRecords: StepLogRecord[]
  tailEvents: HydratedSessionEvent[]
  inFlight: boolean
  inFlightExpiresAt: number
  trailingUnflushedTruncated: boolean
  bindingsDigest: string
  appliedBindings?: Readonly<Record<string, string>>
  omitImageData?: boolean
  bgTracker?: import('./background-tasks.js').AgyBackgroundWorkTracker
  ephemeralPrefix?: HydratedSessionEvent[]
  ephemeralTimer?: ReturnType<typeof setTimeout>
  dirty: boolean
}

const MAX_RECENT_SETTLED_EVENTS = 4096
const EPHEMERAL_AGY_PREFIX_TTL_MS = 2500
let activeAgyEphemeralEntry: TranscriptEntry | undefined
const transcripts = new Map<string, TranscriptEntry>()
const pendingReads = new Map<string, Promise<unknown>>()
const recordTimes = new WeakMap<StepLogRecord, number>()

function emptySettledCheckpoint(): SettledTurnCheckpoint {
  return {
    recordIndex: 0,
    seq: 0,
    turn: 0,
    step: 1,
    turnOpen: false,
    plannerSeen: false,
    stepCounts: new Map(),
    hasPriorUserInput: false,
  }
}

function clearAgyEphemeralPrefix(entry: TranscriptEntry | undefined): void {
  if (!entry) return
  if (entry.ephemeralTimer !== undefined) {
    clearTimeout(entry.ephemeralTimer)
    entry.ephemeralTimer = undefined
  }
  entry.ephemeralPrefix = undefined
  if (activeAgyEphemeralEntry === entry) activeAgyEphemeralEntry = undefined
}

function touchAgyEphemeralPrefix(entry: TranscriptEntry): void {
  if (!entry.ephemeralPrefix || entry.ephemeralPrefix.length === 0) return
  if (activeAgyEphemeralEntry && activeAgyEphemeralEntry !== entry) {
    clearAgyEphemeralPrefix(activeAgyEphemeralEntry)
  }
  if (entry.ephemeralTimer !== undefined) clearTimeout(entry.ephemeralTimer)
  activeAgyEphemeralEntry = entry
  const timer = setTimeout(() => {
    entry.ephemeralPrefix = undefined
    entry.ephemeralTimer = undefined
    if (activeAgyEphemeralEntry === entry) activeAgyEphemeralEntry = undefined
  }, EPHEMERAL_AGY_PREFIX_TTL_MS)
  timer.unref?.()
  entry.ephemeralTimer = timer
}

function setAgyEphemeralPrefix(entry: TranscriptEntry, prefix: HydratedSessionEvent[]): void {
  if (activeAgyEphemeralEntry && activeAgyEphemeralEntry !== entry) {
    clearAgyEphemeralPrefix(activeAgyEphemeralEntry)
  }
  clearAgyEphemeralPrefix(entry)
  if (prefix.length === 0) return
  entry.ephemeralPrefix = prefix
  touchAgyEphemeralPrefix(entry)
}

function appendRecentSettledAgyEvents(entry: TranscriptEntry, priorSettledCount: number, newlySettled: readonly HydratedSessionEvent[]): void {
  if (newlySettled.length === 0) return
  if (entry.recentSettledOffset + entry.recentSettledEvents.length !== priorSettledCount) {
    entry.recentSettledOffset = priorSettledCount
    entry.recentSettledEvents = []
  }
  for (let i = 0; i < newlySettled.length; i++) {
    entry.recentSettledEvents.push(newlySettled[i]!)
  }
  if (entry.recentSettledEvents.length > MAX_RECENT_SETTLED_EVENTS) {
    const drop = entry.recentSettledEvents.length - MAX_RECENT_SETTLED_EVENTS
    entry.recentSettledEvents = entry.recentSettledEvents.slice(drop)
    entry.recentSettledOffset += drop
  }
}

function bindingsOnlyChangedOutsideSettledPrefix(
  prevBindings: Readonly<Record<string, string>> | undefined,
  nextBindings: Readonly<Record<string, string>> | undefined,
  settledStepCounts: ReadonlyMap<number, number>,
): boolean {
  const keys = new Set<string>([
    ...Object.keys(prevBindings ?? {}),
    ...Object.keys(nextBindings ?? {}),
  ])
  for (const key of keys) {
    if ((prevBindings?.[key] ?? '') === (nextBindings?.[key] ?? '')) continue
    const match = /^(?:user:|step:)?(-?\d+)(?::\d+)?$/.exec(key)
    if (!match) return false
    const stepIdx = Number(match[1])
    if (!Number.isInteger(stepIdx) || settledStepCounts.has(stepIdx)) return false
  }
  return true
}

function sliceAgyPagedWindowFromSplit(
  prefix: readonly HydratedSessionEvent[],
  tail: readonly HydratedSessionEvent[],
  options: { beforeSeq?: number; throughSeq?: number; limit?: number },
): { baseOffset: number; entries: HydratedSessionEvent[]; hasMore: boolean } {
  const totalLen = prefix.length + tail.length
  const limit = options.limit ?? 50
  if (totalLen === 0) return { baseOffset: 0, entries: [], hasMore: false }
  const at = (i: number): HydratedSessionEvent => (i < prefix.length ? prefix[i]! : tail[i - prefix.length]!)
  const lastSeq = at(totalLen - 1).event.seq
  const throughSeq = Math.min(options.throughSeq ?? lastSeq, lastSeq)
  const endSeq = Math.min(throughSeq, options.beforeSeq === undefined ? throughSeq : options.beforeSeq - 1)
  let end = totalLen
  if (endSeq < lastSeq) {
    let low = 0
    while (low < end) {
      const mid = low + Math.floor((end - low) / 2)
      if (at(mid).event.seq <= endSeq) low = mid + 1
      else end = mid
    }
  }
  const start = Math.max(0, end - limit)
  const entries: HydratedSessionEvent[] = new Array(Math.max(0, end - start))
  for (let i = start; i < end; i++) {
    entries[i - start] = at(i)
  }
  return {
    baseOffset: start,
    entries,
    hasMore: end > entries.length,
  }
}

function computeAgyMaxTurn(settledTurn: number, tail: readonly HydratedSessionEvent[]): number {
  let maxTurn = settledTurn
  for (let i = 0; i < tail.length; i++) {
    const d = tail[i]!.event.data
    if (d && typeof d === 'object' && typeof (d as { turn?: unknown }).turn === 'number' && (d as { turn: number }).turn > maxTurn) {
      maxTurn = (d as { turn: number }).turn
    }
  }
  return maxTurn
}

function computeAgyBindingsDigest(bindings?: Readonly<Record<string, string>>): string {
  if (!bindings) return ''
  const keys = Object.keys(bindings).sort()
  if (keys.length === 0) return ''
  return keys.map(k => `${k}=${bindings[k]}`).join('\0')
}

interface DbFileStamp {
  ino: number
  size: number
  mtimeMs: number
  walSize: number
  walMtimeMs: number
}

interface DbSummaryRow {
  conversation_id: string
  title?: string
  preview?: string
  parent_conversation_id?: string
  agent_name?: string
  killed?: number
  workspace_uris?: string
  step_count?: number
  last_modified_time?: string
  workspaces: Set<string>
}

interface DbRunStatusRow {
  status?: string
  not_fully_idle?: number
  killed?: number
  step_count?: number
  last_modified_time?: string
}

const dbColumnsCache = new Map<string, { stamp: DbFileStamp; columns: Set<string> }>()
const dbSummariesCache = new Map<string, { stamp: DbFileStamp; rows: DbSummaryRow[] }>()
const dbRunStatusCache = new Map<string, { stamp: DbFileStamp; row: DbRunStatusRow | undefined }>()
const inFlightLineage = new Map<string, Promise<{ files: Map<string, LineageFile>; children: Map<string, { parentNativeId: string; role?: string }> }>>()
const persistedLineagePaths = new Set<string>()
let cacheGeneration = 0

async function getDbSummaryColumns(dbPath: string, stamp: DbFileStamp): Promise<Set<string>> {
  const key = resolve(dbPath)
  const cached = dbColumnsCache.get(key)
  if (cached && sameDbStamp(cached.stamp, stamp)) return cached.columns
  const generation = cacheGeneration
  let columns = new Set<string>()
  try {
    const info = await querySqliteJson<{ name?: string }>(dbPath, 'PRAGMA table_info(conversation_summaries);')
    columns = new Set(info.map(c => c.name).filter((n): n is string => typeof n === 'string'))
  } catch {
    // Fallback to empty optional column set
  }
  if (generation === cacheGeneration) {
    dbColumnsCache.delete(key)
    dbColumnsCache.set(key, { stamp, columns })
    if (dbColumnsCache.size > 16) dbColumnsCache.delete(dbColumnsCache.keys().next().value!)
  }
  return columns
}

function sameDbStamp(a: DbFileStamp, b: DbFileStamp): boolean {
  return a.ino === b.ino && a.size === b.size && a.mtimeMs === b.mtimeMs
    && a.walSize === b.walSize && a.walMtimeMs === b.walMtimeMs
}

async function statDbWithWal(dbPath: string, dbStat?: { ino: number; size: number; mtimeMs: number }): Promise<DbFileStamp | undefined> {
  const main = dbStat ?? await fs.stat(dbPath).catch(error => {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined
    throw error
  })
  if (!main) return undefined
  const wal = await fs.stat(`${dbPath}-wal`).catch(() => undefined)
  return {
    ino: main.ino,
    size: main.size,
    mtimeMs: main.mtimeMs,
    walSize: wal?.size ?? -1,
    walMtimeMs: wal?.mtimeMs ?? -1,
  }
}

async function isConversationIdleInDb(
  baseDir: string,
  conversationId: string,
  records: readonly StepLogRecord[],
): Promise<boolean> {
  const dbPath = join(dirname(resolve(baseDir)), 'conversation_summaries.db')
  const stamp = await statDbWithWal(dbPath).catch(() => undefined)
  if (!stamp) return false
  const cacheKey = `${resolve(dbPath)}\0${conversationId}`
  let row: DbRunStatusRow | undefined
  const cached = dbRunStatusCache.get(cacheKey)
  if (cached && sameDbStamp(cached.stamp, stamp)) {
    row = cached.row
  } else {
    const generation = cacheGeneration
    try {
      const cols = await getDbSummaryColumns(dbPath, stamp)
      const selectCols = ['status', 'not_fully_idle', 'step_count', 'last_modified_time']
      if (cols.has('killed')) selectCols.push('killed')
      const rows = await querySqliteJson<DbRunStatusRow>(
        dbPath,
        `SELECT ${selectCols.join(', ')} FROM conversation_summaries WHERE conversation_id = ? LIMIT 1;`,
        [conversationId],
      )
      row = rows[0]
    } catch {
      row = undefined
    }
    if (generation === cacheGeneration) {
      dbRunStatusCache.delete(cacheKey)
      dbRunStatusCache.set(cacheKey, { stamp, row })
      if (dbRunStatusCache.size > 128) dbRunStatusCache.delete(dbRunStatusCache.keys().next().value!)
    }
  }
  if (!row) return false
  if (Number(row.killed ?? 0) === 1) return true
  const isExplicitIdle = row.status === 'CASCADE_RUN_STATUS_IDLE' && Number(row.not_fully_idle ?? 0) === 0
  const isEmptyNonBusy = (row.status === '' || row.status == null) && Number(row.not_fully_idle ?? 0) === 0
  if (!isExplicitIdle && !isEmptyNonBusy) return false
  // Trailing SYSTEM_MESSAGE / CHECKPOINT rows can share a step_index equal to
  // conversation_summaries.step_count (when Antigravity does not increment
  // step_count for system notifications). Anchor freshness on the last user/model
  // record so an IDLE DB row for an interrupted turn is not dismissed as stale.
  let anchor = records.at(-1)
  for (let i = records.length - 1; i >= 0; i--) {
    const candidate = records[i]!
    if (candidate.type !== 'SYSTEM_MESSAGE' && candidate.type !== 'CHECKPOINT') {
      anchor = candidate
      break
    }
  }
  // Guard against a fresh mid-turn race where DB still holds the previous turn's
  // IDLE row for a brand-new prompt (< 60s old), or where an active multi-step turn
  // is mid-thinking (>60s, <150s) and DB step_count (>0) has not yet caught up to JSONL.
  // Older sessions whose DB step_count lags behind JSONL (e.g. step_count=0 after abnormal exit)
  // or have legacy empty status with not_fully_idle=0 still settle cleanly as idle.
  const anchorMs = anchor && typeof anchor.created_at === 'string' ? Date.parse(anchor.created_at) : NaN
  const anchorAgeMs = Number.isFinite(anchorMs) ? Date.now() - anchorMs : Infinity
  const isFreshAnchor = anchorAgeMs < 60_000
  const isActiveLaggingStepAnchor = anchorAgeMs < 150_000
  if (isEmptyNonBusy && isFreshAnchor) return false
  if (anchor && typeof anchor.step_index === 'number' && typeof row.step_count === 'number') {
    // Antigravity step_index is 0-based while step_count is the total persisted count.
    if (row.step_count <= anchor.step_index && (isFreshAnchor || (row.step_count > 0 && isActiveLaggingStepAnchor))) return false
  } else if (isFreshAnchor && anchor && typeof anchor.created_at === 'string' && typeof row.last_modified_time === 'string') {
    const dbMs = Date.parse(row.last_modified_time.replace(/^(\d{4}-\d{2}-\d{2}) /, '$1T'))
    if (Number.isFinite(anchorMs) && Number.isFinite(dbMs) && dbMs + 2_000 < anchorMs) return false
  }
  return true
}

export async function queryAntigravityDbRunStatus(
  conversationId: string,
  baseDir?: string,
): Promise<{ status?: string; notFullyIdle: boolean; killed: boolean; running: boolean; activeRun: boolean; dbError?: boolean } | undefined> {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(conversationId)) return undefined
  const effectiveBaseDir = baseDir ?? resolveAntigravityBrainDirSync(conversationId)
  const dbPath = join(dirname(resolve(effectiveBaseDir)), 'conversation_summaries.db')
  let stamp: DbFileStamp | undefined
  try {
    stamp = await statDbWithWal(dbPath)
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code
    if (code === 'ENOENT') return undefined
    return { notFullyIdle: false, killed: false, activeRun: false, running: false, dbError: true }
  }
  if (!stamp) return undefined
  const cacheKey = `${resolve(dbPath)}\0${conversationId}`
  let row: DbRunStatusRow | undefined
  let dbError = false
  const cached = dbRunStatusCache.get(cacheKey)
  if (cached && sameDbStamp(cached.stamp, stamp)) {
    row = cached.row
  } else {
    const generation = cacheGeneration
    try {
      const cols = await getDbSummaryColumns(dbPath, stamp)
      const selectCols = ['status', 'not_fully_idle', 'step_count', 'last_modified_time']
      if (cols.has('killed')) selectCols.push('killed')
      const rows = await querySqliteJson<DbRunStatusRow>(
        dbPath,
        `SELECT ${selectCols.join(', ')} FROM conversation_summaries WHERE conversation_id = ? LIMIT 1;`,
        [conversationId],
      )
      row = rows[0]
    } catch {
      row = undefined
      dbError = true
    }
    if (!dbError && generation === cacheGeneration) {
      dbRunStatusCache.delete(cacheKey)
      dbRunStatusCache.set(cacheKey, { stamp, row })
      if (dbRunStatusCache.size > 128) dbRunStatusCache.delete(dbRunStatusCache.keys().next().value!)
    }
  }
  if (dbError) {
    return { notFullyIdle: false, killed: false, activeRun: false, running: false, dbError: true }
  }
  if (!row) return undefined
  const killed = Number(row.killed ?? 0) === 1
  const notFullyIdle = Number(row.not_fully_idle ?? 0) !== 0
  const activeRun = !killed && row.status === 'CASCADE_RUN_STATUS_RUNNING'
  return {
    status: row.status,
    notFullyIdle,
    killed,
    activeRun,
    running: activeRun || (!killed && notFullyIdle),
  }
}

function lineageCacheFilePath(root: string): string {
  const digest = createHash('sha256').update(root).digest('hex').slice(0, 24)
  const p = join(tmpdir(), `dsh-agy-lineage-v2-${digest}.json`)
  persistedLineagePaths.add(p)
  return p
}

async function loadPersistedLineageIndex(root: string): Promise<Map<string, LineageFile> | undefined> {
  try {
    const raw = await fs.readFile(lineageCacheFilePath(root), 'utf8')
    const parsed = JSON.parse(raw) as { version?: number; entries?: Array<[string, LineageFile]> }
    if (parsed?.version !== 2 || !Array.isArray(parsed.entries)) return undefined
    const map = new Map<string, LineageFile>()
    for (const entry of parsed.entries) {
      if (Array.isArray(entry) && typeof entry[0] === 'string' && entry[1] && typeof entry[1] === 'object') {
        map.set(entry[0], entry[1])
      }
    }
    return map
  } catch {
    return undefined
  }
}

async function savePersistedLineageIndex(root: string, files: Map<string, LineageFile>): Promise<void> {
  const target = lineageCacheFilePath(root)
  const temp = `${target}.${process.pid}.${Date.now()}.tmp`
  try {
    const payload = JSON.stringify({ version: 2, entries: [...files.entries()] })
    await fs.writeFile(temp, payload, { mode: 0o600 })
    await fs.rename(temp, target)
  } catch {
    await fs.unlink(temp).catch(() => {})
  }
}

export function clearTranscriptLoaderCache(conversationId?: string): void {
  if (conversationId && /^[a-zA-Z0-9_-]{1,256}$/.test(conversationId)) {
    const posixFrag = `/${conversationId}/`
    const winFrag = `\\${conversationId}\\`
    for (const [k, entry] of transcripts) {
      if (k.includes(posixFrag) || k.includes(winFrag)) {
        clearAgyEphemeralPrefix(entry)
        transcripts.delete(k)
      }
    }
    for (const [root, files] of lineageIndexes) {
      let changed = false
      if (files.delete(conversationId)) changed = true
      for (const file of files.values()) {
        if (file.swarmParent?.parentNativeId === conversationId) {
          delete file.swarmParent
          changed = true
        }
        if (file.links.some(l => l.childId === conversationId)) {
          file.links = file.links.filter(l => l.childId !== conversationId)
          changed = true
        }
      }
      if (changed) void savePersistedLineageIndex(root, files)
    }
    for (const [dbKey, cached] of dbSummariesCache) {
      if (cached.rows.some(r => r.conversation_id === conversationId)) {
        dbSummariesCache.set(dbKey, {
          stamp: cached.stamp,
          rows: cached.rows.filter(r => r.conversation_id !== conversationId),
        })
      }
    }
    const runStatusSuffix = `\0${conversationId}`
    for (const k of dbRunStatusCache.keys()) {
      if (k.endsWith(runStatusSuffix)) dbRunStatusCache.delete(k)
    }
    return
  }
  cacheGeneration++
  for (const entry of transcripts.values()) clearAgyEphemeralPrefix(entry)
  transcripts.clear()
  lineageIndexes.clear()
  dbColumnsCache.clear()
  dbSummariesCache.clear()
  dbRunStatusCache.clear()
  inFlightLineage.clear()
  for (const p of persistedLineagePaths) {
    void fs.unlink(p).catch(() => {})
  }
}

function identity(record: StepLogRecord): string {
  return JSON.stringify([record.step_index, record.type, record.created_at])
}

export function getCachedBackgroundTracker(
  conversationId: string,
  baseDir?: string,
): import('./background-tasks.js').AgyBackgroundWorkTracker | undefined {
  const effectiveBaseDir = baseDir ?? resolveAntigravityBrainDirSync(conversationId)
  const expectedPath = join(effectiveBaseDir, conversationId, '.system_generated', 'logs', 'transcript.jsonl')
  return transcripts.get(expectedPath)?.bgTracker
}

export async function loadTranscriptEventsSlice(
  conversationId: string,
  sessionId: string,
  baseDir?: string,
  options?: {
    knownSettledCount?: number
    operationBindings?: Readonly<Record<string, string>>
    immutableEntries?: boolean
    omitImageData?: boolean
    beforeSeq?: number
    throughSeq?: number
    limit?: number
  },
): Promise<AgyTranscriptSlice> {
  const effectiveBaseDir = baseDir ?? resolveAntigravityBrainDirSync(conversationId)
  const path = await transcriptPath(effectiveBaseDir, conversationId)
  if (!path) throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript is unavailable.')
  const previous = pendingReads.get(path)
  const read = () => loadCachedTranscript(path, effectiveBaseDir, conversationId, sessionId, {
    sliceMode: true,
    knownSettledCount: options?.knownSettledCount,
    operationBindings: options?.operationBindings,
    omitImageData: options?.omitImageData,
    beforeSeq: options?.beforeSeq,
    throughSeq: options?.throughSeq,
    limit: options?.limit,
  })
  const pending = previous ? previous.then(read, read) : read()
  pendingReads.set(path, pending)
  try {
    const slice = await pending
    return {
      ...slice,
      entries: options?.immutableEntries ? slice.entries.slice() : slice.entries.map(e => ({ ...e })),
    }
  } catch (error) {
    if (error instanceof RpcError) throw error
    if ((error as NodeJS.ErrnoException).code) throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript could not be read.')
    throw error
  } finally {
    if (pendingReads.get(path) === pending) pendingReads.delete(path)
  }
}

export async function loadTranscriptEvents(
  conversationId: string,
  sessionId: string,
  baseDir?: string,
  options?: {
    immutableEntries?: boolean
    operationBindings?: Readonly<Record<string, string>>
  },
): Promise<HydratedSessionEvent[]> {
  const effectiveBaseDir = baseDir ?? resolveAntigravityBrainDirSync(conversationId)
  const path = await transcriptPath(effectiveBaseDir, conversationId)
  if (!path) throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript is unavailable.')
  // Readers with different projected session IDs share the two file cursors.
  const previous = pendingReads.get(path)
  const read = () => loadCachedTranscript(path, effectiveBaseDir, conversationId, sessionId, {
    sliceMode: false,
    operationBindings: options?.operationBindings,
  })
  const pending = previous ? previous.then(read, read) : read()
  pendingReads.set(path, pending)
  try {
    const slice = await pending
    return options?.immutableEntries ? slice.entries.slice() : slice.entries.map(e => ({ ...e }))
  }
  catch (error) {
    if (error instanceof RpcError) throw error
    if ((error as NodeJS.ErrnoException).code) throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript could not be read.')
    throw error
  } finally { if (pendingReads.get(path) === pending) pendingReads.delete(path) }
}

function decodeCompactToolCallArgs(record: StepLogRecord): StepLogRecord {
  if (!Array.isArray(record.tool_calls) || record.tool_calls.length === 0) return record
  const truncated = record.truncated_fields?.includes('tool_calls')
  const calls = record.tool_calls.map(call => {
    if (!call?.args || typeof call.args !== 'object' || Array.isArray(call.args)) return call
    const entries = Object.entries(call.args)
    if (!entries.length || !entries.every(([, v]) => typeof v === 'string')
      || !entries.some(([, v]) => /^["{[]/.test(v as string))) return call

    const decoded: [string, unknown][] = []
    for (const [key, value] of entries) {
      let arg = value
      if (!truncated || /^(?:["{[]|-?\d|true$|false$|null$)/.test(value as string)) {
        try { arg = JSON.parse(value as string) }
        catch { if (!truncated) return call }
      }
      decoded.push([key, arg])
    }
    return { ...call, args: Object.fromEntries(decoded) }
  })
  return { ...record, tool_calls: calls }
}

const FAST_FULL_RECORD_HEADER_RE = /^\{"step_index":(-?\d+),"source":"[^"\\]*","type":"([^"\\]+)"(?:,"status":"[^"\\]*")?,"created_at":"([^"\\]+)"/
const FULL_SCAN_STREAM_CHUNK_BYTES = 4 * 1024 * 1024

function tryFastUnneededFullRecordIdentity(
  buf: Buffer,
  startIdx: number,
  endIdx: number,
  neededIds: ReadonlySet<string> | undefined,
): string | undefined {
  if (!neededIds) return undefined
  let trimEnd = endIdx
  while (trimEnd > startIdx && (buf[trimEnd - 1] === 13 || buf[trimEnd - 1] === 32 || buf[trimEnd - 1] === 9)) {
    trimEnd--
  }
  if (trimEnd - startIdx < 40 || buf[trimEnd - 1] !== 125) return undefined
  const header = buf.toString('utf8', startIdx, Math.min(trimEnd, startIdx + 256))
  const match = FAST_FULL_RECORD_HEADER_RE.exec(header)
  if (!match) return undefined
  const idKey = JSON.stringify([Number(match[1]), match[2], match[3]])
  return neededIds.has(idKey) ? undefined : idKey
}

async function scanFullTranscriptSpans(
  fullPath: string,
  fullStat: import('node:fs').Stats,
  previous: FileCursor | undefined,
  spans: Map<string, FullRecordSpan>,
  neededIds?: ReadonlySet<string>,
): Promise<{
  cursor: FileCursor
  append: boolean
  updatedIds: Set<string>
  justScanned: Map<string, StepLogRecord>
}> {
  const append = previous !== undefined
    && previous.ino === fullStat.ino
    && fullStat.size > previous.byteOffset
    && (fullStat.size > previous.size || (fullStat.size === previous.size && fullStat.mtimeMs === previous.mtimeMs))
  if (!append) spans.clear()
  const start = append ? previous!.byteOffset : 0
  const rangeBytes = fullStat.size - start
  const updatedIds = new Set<string>()
  const justScanned = new Map<string, StepLogRecord>()

  if (rangeBytes <= FULL_SCAN_STREAM_CHUNK_BYTES) {
    const bytes = await readRange(fullPath, fullStat, start, fullStat.size)
    let needsNewline = Boolean(append && previous?.needsNewline)
    let consumed = 0
    while (consumed < bytes.length) {
      const newline = bytes.indexOf(10, consumed)
      const end = newline < 0 ? bytes.length : newline
      if (newline >= 0 && !needsNewline) {
        const fastId = tryFastUnneededFullRecordIdentity(bytes, consumed, end, neededIds)
        if (fastId !== undefined) {
          spans.set(fastId, { offset: start + consumed, length: end - consumed })
          updatedIds.add(fastId)
          needsNewline = false
          consumed = newline + 1
          continue
        }
      }
      const line = bytes.toString('utf8', consumed, end)
      if (needsNewline && /[^ \t\r]/.test(line)) {
        throw new RpcError('HISTORY_INCOMPLETE', 'Adjacent transcript records lack a newline.')
      }
      if (line.trim()) {
        let parsed: StepLogRecord
        try {
          parsed = JSON.parse(line) as StepLogRecord
        } catch {
          if (newline >= 0 && append) return scanFullTranscriptSpans(fullPath, fullStat, undefined, spans, neededIds)
          if (newline >= 0) throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
          break
        }
        if (!parsed || typeof parsed.type !== 'string') {
          throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
        }
        const idKey = identity(parsed)
        spans.set(idKey, { offset: start + consumed, length: end - consumed })
        updatedIds.add(idKey)
        if (!neededIds || neededIds.has(idKey)) justScanned.set(idKey, parsed)
        needsNewline = true
      }
      if (newline >= 0) needsNewline = false
      consumed = newline < 0 ? end : newline + 1
    }
    const cursor: FileCursor = {
      ino: fullStat.ino,
      size: fullStat.size,
      mtimeMs: fullStat.mtimeMs,
      byteOffset: start + consumed,
      needsNewline,
    }
    return { cursor, append, updatedIds, justScanned }
  }

  // Stream large (>4 MiB) transcript_full.jsonl files in bounded chunks without allocating the whole file or parsing unneeded rows.
  const handle = await fs.open(fullPath, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
  let needsNewline = Boolean(append && previous?.needsNewline)
  let totalConsumed = 0
  try {
    const opened = await handle.stat()
    if (rangeBytes > MAX_AGENT_ACP_TRANSFER_BYTES) {
      throw new RpcError('HISTORY_TOO_LARGE', 'The native transcript exceeds the history transfer limit.')
    }
    if (!opened.isFile()) throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript is unavailable.')
    if (opened.dev !== fullStat.dev || opened.ino !== fullStat.ino || opened.size < fullStat.size) {
      throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript changed during the read.')
    }
    let buf = Buffer.allocUnsafe(FULL_SCAN_STREAM_CHUNK_BYTES)
    let buffered = 0
    let filePos = start
    while (filePos < fullStat.size || buffered > 0) {
      if (filePos < fullStat.size) {
        if (buffered === buf.length) {
          if (buf.length >= MAX_AGENT_ACP_TRANSFER_BYTES) {
            throw new RpcError('HISTORY_TOO_LARGE', 'A native transcript record exceeds the history transfer limit.')
          }
          const nextBuf = Buffer.allocUnsafe(Math.min(MAX_AGENT_ACP_TRANSFER_BYTES, buf.length * 2))
          buf.copy(nextBuf, 0, 0, buffered)
          buf = nextBuf
        }
        const toRead = Math.min(buf.length - buffered, fullStat.size - filePos)
        const { bytesRead } = await handle.read(buf, buffered, toRead, filePos)
        if (!bytesRead) throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript changed during the read.')
        buffered += bytesRead
        filePos += bytesRead
      }
      const atEof = filePos >= fullStat.size
      let chunkConsumed = 0
      while (chunkConsumed < buffered) {
        const newline = buf.indexOf(10, chunkConsumed)
        if (newline < 0 || newline >= buffered) {
          if (!atEof) break
          const end = buffered
          const line = buf.toString('utf8', chunkConsumed, end)
          if (needsNewline && /[^ \t\r]/.test(line)) {
            throw new RpcError('HISTORY_INCOMPLETE', 'Adjacent transcript records lack a newline.')
          }
          if (line.trim()) {
            let parsed: StepLogRecord
            try {
              parsed = JSON.parse(line) as StepLogRecord
            } catch {
              break
            }
            if (!parsed || typeof parsed.type !== 'string') {
              throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
            }
            const idKey = identity(parsed)
            spans.set(idKey, { offset: start + totalConsumed, length: end - chunkConsumed })
            updatedIds.add(idKey)
            if (!neededIds || neededIds.has(idKey)) justScanned.set(idKey, parsed)
            needsNewline = true
          }
          totalConsumed += end - chunkConsumed
          chunkConsumed = end
          break
        }
        const end = newline
        if (!needsNewline) {
          const fastId = tryFastUnneededFullRecordIdentity(buf, chunkConsumed, end, neededIds)
          if (fastId !== undefined) {
            spans.set(fastId, { offset: start + totalConsumed, length: end - chunkConsumed })
            updatedIds.add(fastId)
            needsNewline = false
            totalConsumed += (end - chunkConsumed) + 1
            chunkConsumed = newline + 1
            continue
          }
        }
        const line = buf.toString('utf8', chunkConsumed, end)
        if (needsNewline && /[^ \t\r]/.test(line)) {
          throw new RpcError('HISTORY_INCOMPLETE', 'Adjacent transcript records lack a newline.')
        }
        if (line.trim()) {
          let parsed: StepLogRecord
          try {
            parsed = JSON.parse(line) as StepLogRecord
          } catch {
            if (append) {
              await handle.close().catch(() => {})
              return scanFullTranscriptSpans(fullPath, fullStat, undefined, spans, neededIds)
            }
            throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
          }
          if (!parsed || typeof parsed.type !== 'string') {
            throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
          }
          const idKey = identity(parsed)
          spans.set(idKey, { offset: start + totalConsumed, length: end - chunkConsumed })
          updatedIds.add(idKey)
          if (!neededIds || neededIds.has(idKey)) justScanned.set(idKey, parsed)
          needsNewline = true
        }
        needsNewline = false
        totalConsumed += (end - chunkConsumed) + 1
        chunkConsumed = newline + 1
      }
      if (chunkConsumed > 0 && chunkConsumed < buffered) {
        buf.copy(buf, 0, chunkConsumed, buffered)
      }
      buffered -= chunkConsumed
      if (atEof) break
    }
  } finally {
    await handle.close().catch(() => {})
  }
  const cursor: FileCursor = {
    ino: fullStat.ino,
    size: fullStat.size,
    mtimeMs: fullStat.mtimeMs,
    byteOffset: start + totalConsumed,
    needsNewline,
  }
  return { cursor, append, updatedIds, justScanned }
}

async function resolveTruncatedRecords(
  rawCompactRecords: readonly StepLogRecord[],
  existingHydratedPrefix: readonly StepLogRecord[],
  compactOnly: boolean,
  fullPath: string | undefined,
  spans: ReadonlyMap<string, FullRecordSpan>,
  justScanned: ReadonlyMap<string, StepLogRecord>,
): Promise<{ hydratedRecords: StepLogRecord[]; trailingUnflushedTruncated: boolean }> {
  const hydratedRecords = rawCompactRecords.slice()
  const hasAnyTruncated = hydratedRecords.some(r => Boolean(r.truncated_fields?.length))
  if (!hasAnyTruncated || compactOnly) {
    return { hydratedRecords, trailingUnflushedTruncated: false }
  }
  let trailingUnflushedTruncated = false
  let lastNonGeneric = hydratedRecords.length - 1
  while (lastNonGeneric >= 0 && hydratedRecords[lastNonGeneric]!.type === 'GENERIC') lastNonGeneric--
  let fullHandle: fs.FileHandle | undefined
  try {
    for (let index = 0; index < hydratedRecords.length; index++) {
      const record = hydratedRecords[index]!
      if (!record.truncated_fields?.length) continue
      const idKey = identity(record)
      let restored = justScanned.get(idKey)
      if (!restored && index < existingHydratedPrefix.length && spans.has(idKey)) {
        const prevHydrated = existingHydratedPrefix[index]!
        if (!prevHydrated.truncated_fields?.length && !record.truncated_fields.some(field => !(field in prevHydrated))) {
          restored = prevHydrated
        }
      }
      if (!restored) {
        const span = spans.get(idKey)
        if (span && fullPath && span.length > 0) {
          fullHandle ??= await fs.open(fullPath, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
          const buf = Buffer.allocUnsafe(span.length)
          let offset = 0
          while (offset < span.length) {
            const { bytesRead } = await fullHandle.read(buf, offset, span.length - offset, span.offset + offset)
            if (!bytesRead) break
            offset += bytesRead
          }
          if (offset === span.length) {
            try {
              restored = JSON.parse(buf.toString('utf8')) as StepLogRecord
            } catch {
              restored = undefined
            }
          }
        }
      }
      const missingFields = !restored
        || Boolean(restored.truncated_fields?.length)
        || record.truncated_fields.some(field => !(field in restored!))
      if (missingFields && index >= lastNonGeneric) {
        trailingUnflushedTruncated = true
        continue
      }
      if (missingFields) {
        throw new RpcError('HISTORY_INCOMPLETE', 'The full native transcript has not completed this record.')
      }
      hydratedRecords[index] = restored!
    }
  } finally {
    if (fullHandle) await fullHandle.close().catch(() => {})
  }
  return { hydratedRecords, trailingUnflushedTruncated }
}

function preserveEqualAgyEvents(next: HydratedSessionEvent[], prev: readonly HydratedSessionEvent[]): void {
  const limit = Math.min(next.length, prev.length)
  for (let i = 0; i < limit; i++) {
    if (next[i] === prev[i]) continue
    if (isDeepStrictEqual(prev[i]!.event, next[i]!.event)) {
      next[i] = prev[i]!
      continue
    }
    freezeEvent(next[i]!.event)
    Object.freeze(next[i])
  }
  for (let i = limit; i < next.length; i++) {
    freezeEvent(next[i]!.event)
    Object.freeze(next[i])
  }
}

async function loadCachedTranscript(
  path: string,
  baseDir: string,
  conversationId: string,
  sessionId: string,
  options: {
    sliceMode: boolean
    knownSettledCount?: number
    operationBindings?: Readonly<Record<string, string>>
    omitImageData?: boolean
    beforeSeq?: number
    throughSeq?: number
    limit?: number
  },
): Promise<AgyTranscriptSlice> {
  const stat = await fs.stat(path)
  const bindingsDigest = computeAgyBindingsDigest(options.operationBindings)
  const wantOmitImageData = Boolean(options.omitImageData)
  let entry = transcripts.get(path)
  let bindingsUpdatedInTailOnly = false
  if (
    entry
    && !entry.dirty
    && entry.compact
    && entry.compact.ino === stat.ino
    && stat.size >= entry.compact.byteOffset
    && entry.sessionId === sessionId
    && Boolean(entry.omitImageData) === wantOmitImageData
    && entry.bindingsDigest !== bindingsDigest
    && bindingsOnlyChangedOutsideSettledPrefix(entry.appliedBindings, options.operationBindings, entry.settledCheckpoint.stepCounts)
  ) {
    entry.bindingsDigest = bindingsDigest
    entry.appliedBindings = options.operationBindings ? { ...options.operationBindings } : undefined
    bindingsUpdatedInTailOnly = true
  }
  if (
    !entry
    || !entry.compact
    || entry.compact.ino !== stat.ino
    || stat.size < entry.compact.byteOffset
    || entry.sessionId !== sessionId
    || entry.bindingsDigest !== bindingsDigest
    || Boolean(entry.omitImageData) !== wantOmitImageData
  ) {
    if (entry) clearAgyEphemeralPrefix(entry)
    entry = {
      sessionId,
      totalRecordCount: 0,
      fullSpansByIdentity: new Map(),
      settledTruncatedIdentities: new Set(),
      settledCheckpoint: emptySettledCheckpoint(),
      recentSettledOffset: 0,
      recentSettledEvents: [],
      tailCompactRecords: [],
      tailHydratedRecords: [],
      tailEvents: [],
      inFlight: false,
      inFlightExpiresAt: 0,
      trailingUnflushedTruncated: false,
      bindingsDigest,
      appliedBindings: options.operationBindings ? { ...options.operationBindings } : undefined,
      omitImageData: wantOmitImageData,
      dirty: true,
    }
  }
  transcripts.delete(path)
  transcripts.set(path, entry)
  if (transcripts.size > MAX_CACHED_TRANSCRIPTS) {
    const oldestKey = transcripts.keys().next().value!
    clearAgyEphemeralPrefix(transcripts.get(oldestKey))
    transcripts.delete(oldestKey)
  }

  const isPagedWindow = options.limit !== undefined || options.beforeSeq !== undefined || options.throughSeq !== undefined
  const canServeIncremental = !entry.dirty && (
    options.sliceMode && !isPagedWindow
      ? (options.knownSettledCount !== undefined
        && options.knownSettledCount >= entry.recentSettledOffset
        && options.knownSettledCount <= entry.settledCheckpoint.seq + entry.tailEvents.length)
      : (entry.settledCheckpoint.seq === 0 || Boolean(entry.ephemeralPrefix && entry.ephemeralPrefix.length >= entry.settledCheckpoint.seq))
  )

  const compactUnchanged = sameFile(entry.compact, stat)
  const hadKnownTruncated = entry.settledTruncatedIdentities.size > 0
    || entry.tailCompactRecords.some(r => Boolean(r.truncated_fields?.length))

  let preCheckedFullPath: string | undefined
  let preCheckedFullStat: import('node:fs').Stats | undefined
  let fullUnchanged = true
  if (canServeIncremental && hadKnownTruncated) {
    try {
      preCheckedFullPath = await transcriptPath(baseDir, conversationId, 'transcript_full.jsonl')
      if (preCheckedFullPath) {
        preCheckedFullStat = await fs.stat(preCheckedFullPath)
        if (preCheckedFullStat.size > MAX_AGENT_ACP_TRANSFER_BYTES) {
          fullUnchanged = entry.compactOnly === true
        } else {
          fullUnchanged = !entry.compactOnly && sameFile(entry.full, preCheckedFullStat)
        }
      } else {
        fullUnchanged = entry.full === undefined
      }
    } catch (error) {
      if (error instanceof RpcError && error.code !== 'HISTORY_UNAVAILABLE') throw error
      throw new RpcError('HISTORY_INCOMPLETE', 'The full native transcript is unavailable.')
    }
  }

  // Fast O(1) unchanged check before touching disk!
  if (canServeIncremental && !bindingsUpdatedInTailOnly && compactUnchanged && fullUnchanged && !entry.trailingUnflushedTruncated) {
    let stillValidUnchanged = !entry.inFlight
    if (entry.inFlight && Date.now() < entry.inFlightExpiresAt && !(await isConversationIdleInDb(baseDir, conversationId, entry.tailCompactRecords))) {
      stillValidUnchanged = true
    }
    if (stillValidUnchanged) {
      const settledCount = entry.settledCheckpoint.seq
      if (isPagedWindow) {
        const prefix = settledCount > 0 ? entry.ephemeralPrefix!.slice(0, settledCount) : []
        touchAgyEphemeralPrefix(entry)
        const win = sliceAgyPagedWindowFromSplit(prefix, entry.tailEvents, options)
        return {
          baseOffset: win.baseOffset,
          totalLength: settledCount + entry.tailEvents.length,
          settledCount,
          settledAnchor: entry.settledAnchor,
          entries: win.entries,
          inFlight: entry.inFlight,
          paged: true,
          hasMore: win.hasMore,
          maxTurn: computeAgyMaxTurn(entry.settledCheckpoint.turn, entry.tailEvents),
        }
      }
      if (options.sliceMode) {
        clearAgyEphemeralPrefix(entry)
        const requestedKnown = options.knownSettledCount ?? settledCount
        if (requestedKnown < settledCount) {
          const missedSettled = entry.recentSettledEvents.slice(requestedKnown - entry.recentSettledOffset)
          return {
            baseOffset: requestedKnown,
            totalLength: settledCount + entry.tailEvents.length,
            settledCount,
            settledAnchor: entry.settledAnchor,
            entries: [...missedSettled, ...entry.tailEvents],
            inFlight: entry.inFlight,
          }
        }
        const relCut = Math.max(0, Math.min(entry.tailEvents.length, requestedKnown - settledCount))
        return {
          baseOffset: settledCount + relCut,
          totalLength: settledCount + entry.tailEvents.length,
          settledCount,
          settledAnchor: entry.settledAnchor,
          entries: entry.tailEvents.slice(relCut),
          inFlight: entry.inFlight,
        }
      }
      const prefix = settledCount > 0 ? entry.ephemeralPrefix!.slice(0, settledCount) : []
      const full = [...prefix, ...entry.tailEvents]
      setAgyEphemeralPrefix(entry, full.slice(0, settledCount))
      return {
        baseOffset: 0,
        totalLength: full.length,
        settledCount,
        settledAnchor: entry.settledAnchor,
        entries: full,
        inFlight: entry.inFlight,
      }
    }
  }

  // Decide whether we can read ONLY delta bytes from entry.compact or need a full read from byte 0
  let useIncrementalTail = canServeIncremental
  let deltaRecords: StepLogRecord[] = []
  let nextCompactCursor = entry.compact
  if (useIncrementalTail) {
    if (!compactUnchanged) {
      const delta = await readDelta<StepLogRecord>(path, stat, entry.compact)
      if (!delta.append) {
        useIncrementalTail = false
      } else {
        deltaRecords = delta.records.map(decodeCompactToolCallArgs)
        nextCompactCursor = delta.cursor
        if (entry.totalRecordCount + deltaRecords.length === 0) requireComplete(delta.cursor)
      }
    }
  }

  // Sync compact byte-span index for transcript_full.jsonl whenever truncated records exist
  let fullPath: string | undefined = preCheckedFullPath
  let justScannedFull = new Map<string, StepLogRecord>()
  let updatedFullIds = new Set<string>()
  const mightHaveTruncated = hadKnownTruncated
    || deltaRecords.some(r => Boolean(r.truncated_fields?.length))

  if (useIncrementalTail && mightHaveTruncated) {
    try {
      fullPath ??= await transcriptPath(baseDir, conversationId, 'transcript_full.jsonl')
      if (fullPath) {
        const fullStat = preCheckedFullStat ?? await fs.stat(fullPath)
        if (fullStat.size > MAX_AGENT_ACP_TRANSFER_BYTES) {
          if (!entry.compactOnly) useIncrementalTail = false
          entry.compactOnly = true
          entry.fullSpansByIdentity.clear()
          entry.full = undefined
        } else {
          if (entry.compactOnly) useIncrementalTail = false
          entry.compactOnly = false
          if (!sameFile(entry.full, fullStat)) {
            const incNeededIds = new Set<string>(entry.settledTruncatedIdentities)
            for (const r of entry.tailCompactRecords) {
              if (r.truncated_fields?.length) incNeededIds.add(identity(r))
            }
            for (const r of deltaRecords) {
              if (r.truncated_fields?.length) incNeededIds.add(identity(r))
            }
            const scanned = await scanFullTranscriptSpans(fullPath, fullStat, entry.full, entry.fullSpansByIdentity, incNeededIds)
            entry.full = scanned.cursor
            justScannedFull = scanned.justScanned
            updatedFullIds = scanned.updatedIds
            if (!scanned.append && entry.settledTruncatedIdentities.size > 0) {
              useIncrementalTail = false
            } else {
              for (const idKey of updatedFullIds) {
                if (entry.settledTruncatedIdentities.has(idKey)) {
                  useIncrementalTail = false
                  break
                }
              }
            }
          }
        }
      } else if (entry.full) {
        entry.fullSpansByIdentity.clear()
        entry.full = undefined
        if (entry.settledTruncatedIdentities.size > 0) useIncrementalTail = false
      }
    } catch (error) {
      if (error instanceof RpcError && error.code !== 'HISTORY_UNAVAILABLE') throw error
      throw new RpcError('HISTORY_INCOMPLETE', 'The full native transcript is unavailable.')
    }
  }

  if (useIncrementalTail && entry.bgTracker) {
    const nextBg = entry.bgTracker.clone()
    const prevCount = entry.totalRecordCount
    for (let i = 0; i < deltaRecords.length; i++) {
      nextBg.ingest(deltaRecords[i]!, prevCount + i)
    }
    const lateTurn = prevCount > 0 ? nextBg.earliestLateAffectedTurnSince(prevCount) : undefined
    if (lateTurn !== undefined && lateTurn <= entry.settledCheckpoint.turn) {
      useIncrementalTail = false
    } else {
      const combinedCompact = [...entry.tailCompactRecords, ...deltaRecords]
      const { hydratedRecords, trailingUnflushedTruncated } = await resolveTruncatedRecords(
        combinedCompact,
        entry.tailHydratedRecords,
        Boolean(entry.compactOnly),
        fullPath ?? (mightHaveTruncated ? await transcriptPath(baseDir, conversationId, 'transcript_full.jsonl') : undefined),
        entry.fullSpansByIdentity,
        justScannedFull,
      )
      const priorSettledCount = entry.settledCheckpoint.seq
      const priorEphemeral = entry.ephemeralPrefix
      const projected = await projectRecordsFromCheckpoint({
        conversationId,
        sessionId,
        baseDir,
        compactRecords: combinedCompact,
        records: hydratedRecords,
        startCheckpoint: entry.settledCheckpoint,
        trailingUnflushedTruncated,
        bgTracker: nextBg,
        operationBindings: options.operationBindings,
        omitImageData: wantOmitImageData,
      })
      const prevTailSnapshot = entry.tailEvents
      preserveEqualAgyEvents(projected.events, prevTailSnapshot)
      const requestedKnown = options.sliceMode && !isPagedWindow && options.knownSettledCount !== undefined
        ? options.knownSettledCount
        : priorSettledCount
      const relCut = Math.max(0, requestedKnown - priorSettledCount)
      let tailPrefixUnchanged = relCut <= prevTailSnapshot.length && relCut <= projected.events.length
      if (tailPrefixUnchanged && relCut > 0) {
        for (let i = 0; i < relCut; i++) {
          if (projected.events[i] !== prevTailSnapshot[i] && !isDeepStrictEqual(projected.events[i]!.event, prevTailSnapshot[i]!.event)) {
            tailPrefixUnchanged = false
            break
          }
        }
      }
      const priorMissedSettled = options.sliceMode && !isPagedWindow && requestedKnown < priorSettledCount
        ? entry.recentSettledEvents.slice(
            Math.max(0, requestedKnown - entry.recentSettledOffset),
            Math.max(0, priorSettledCount - entry.recentSettledOffset),
          )
        : undefined
      for (const idKey of projected.newlySettledTruncatedIds) {
        entry.settledTruncatedIdentities.add(idKey)
      }
      const settledRelOffset = projected.nextSettledCheckpoint.seq - priorSettledCount
      if (settledRelOffset > 0) {
        appendRecentSettledAgyEvents(entry, priorSettledCount, projected.events.slice(0, settledRelOffset))
      }
      const nextSettledAnchor = settledRelOffset > 0
        ? projected.events[settledRelOffset - 1]!.event
        : entry.settledAnchor
      entry.compact = nextCompactCursor
      entry.totalRecordCount = prevCount + deltaRecords.length
      entry.settledCheckpoint = projected.nextSettledCheckpoint
      entry.settledAnchor = nextSettledAnchor
      entry.tailCompactRecords = projected.nextTailCompactRecords
      entry.tailHydratedRecords = projected.nextTailHydratedRecords
      entry.tailEvents = projected.events.slice(settledRelOffset)
      entry.inFlight = projected.inFlight
      entry.inFlightExpiresAt = projected.inFlightExpiresAt
      entry.trailingUnflushedTruncated = trailingUnflushedTruncated
      entry.bgTracker = nextBg
      entry.dirty = false

      if (isPagedWindow) {
        const prefix = priorSettledCount > 0 ? priorEphemeral!.slice(0, priorSettledCount) : []
        const fullSettledPrefix = settledRelOffset > 0
          ? [...prefix, ...projected.events.slice(0, settledRelOffset)]
          : prefix
        setAgyEphemeralPrefix(entry, fullSettledPrefix)
        const win = sliceAgyPagedWindowFromSplit(fullSettledPrefix, entry.tailEvents, options)
        return {
          baseOffset: win.baseOffset,
          totalLength: fullSettledPrefix.length + entry.tailEvents.length,
          settledCount: projected.nextSettledCheckpoint.seq,
          settledAnchor: nextSettledAnchor,
          entries: win.entries,
          inFlight: projected.inFlight,
          paged: true,
          hasMore: win.hasMore,
          maxTurn: computeAgyMaxTurn(entry.settledCheckpoint.turn, entry.tailEvents),
        }
      }
      if (options.sliceMode) {
        clearAgyEphemeralPrefix(entry)
        if (priorMissedSettled !== undefined) {
          return {
            baseOffset: requestedKnown,
            totalLength: priorSettledCount + projected.events.length,
            settledCount: projected.nextSettledCheckpoint.seq,
            settledAnchor: nextSettledAnchor,
            entries: [...priorMissedSettled, ...projected.events],
            inFlight: projected.inFlight,
          }
        }
        const effectiveRelCut = tailPrefixUnchanged ? relCut : 0
        return {
          baseOffset: priorSettledCount + effectiveRelCut,
          totalLength: priorSettledCount + projected.events.length,
          settledCount: projected.nextSettledCheckpoint.seq,
          settledAnchor: nextSettledAnchor,
          entries: effectiveRelCut > 0 ? projected.events.slice(effectiveRelCut) : projected.events,
          inFlight: projected.inFlight,
        }
      } else {
        const prefix = priorSettledCount > 0 ? priorEphemeral!.slice(0, priorSettledCount) : []
        const fullEvents = [...prefix, ...projected.events]
        setAgyEphemeralPrefix(entry, fullEvents.slice(0, projected.nextSettledCheckpoint.seq))
        return {
          baseOffset: 0,
          totalLength: fullEvents.length,
          settledCount: projected.nextSettledCheckpoint.seq,
          settledAnchor: nextSettledAnchor,
          entries: fullEvents,
          inFlight: projected.inFlight,
        }
      }
    }
  }

  // Full on-demand read from byte 0 (releases rawRecords & prefix events immediately after projection!)
  const fullCompactDelta = await readDelta<StepLogRecord>(path, stat, undefined)
  if (!fullCompactDelta.records.length) requireComplete(fullCompactDelta.cursor)
  const allCompactRecords = fullCompactDelta.records.map(decodeCompactToolCallArgs)
  const neededTruncatedIds = new Set<string>()
  for (let i = 0; i < allCompactRecords.length; i++) {
    const rec = allCompactRecords[i]!
    if (rec.truncated_fields?.length) neededTruncatedIds.add(identity(rec))
  }
  const anyTruncated = neededTruncatedIds.size > 0
  entry.compactOnly = false
  justScannedFull = new Map()
  if (anyTruncated) {
    try {
      fullPath = await transcriptPath(baseDir, conversationId, 'transcript_full.jsonl')
      if (fullPath) {
        const fullStat = await fs.stat(fullPath)
        if (fullStat.size > MAX_AGENT_ACP_TRANSFER_BYTES) {
          entry.compactOnly = true
          entry.fullSpansByIdentity.clear()
          entry.full = undefined
        } else if (!sameFile(entry.full, fullStat)) {
          const scanned = await scanFullTranscriptSpans(fullPath, fullStat, entry.full, entry.fullSpansByIdentity, neededTruncatedIds)
          entry.full = scanned.cursor
          justScannedFull = scanned.justScanned
        }
      } else {
        entry.fullSpansByIdentity.clear()
        entry.full = undefined
      }
    } catch (error) {
      if (error instanceof RpcError && error.code !== 'HISTORY_UNAVAILABLE') throw error
      throw new RpcError('HISTORY_INCOMPLETE', 'The full native transcript is unavailable.')
    }
  }

  const { hydratedRecords, trailingUnflushedTruncated } = await resolveTruncatedRecords(
    allCompactRecords,
    [],
    Boolean(entry.compactOnly),
    fullPath,
    entry.fullSpansByIdentity,
    justScannedFull,
  )
  const bgTracker = scanAllTurnsBackgroundWork(hydratedRecords)
  const projected = await projectRecordsFromCheckpoint({
    conversationId,
    sessionId,
    baseDir,
    compactRecords: allCompactRecords,
    records: hydratedRecords,
    startCheckpoint: emptySettledCheckpoint(),
    trailingUnflushedTruncated,
    bgTracker,
    operationBindings: options.operationBindings,
    omitImageData: wantOmitImageData,
  })
  const settledCount = projected.nextSettledCheckpoint.seq
  const nextTailEvents = projected.events.slice(settledCount)
  if (!entry.dirty && entry.settledCheckpoint.seq === settledCount) {
    preserveEqualAgyEvents(nextTailEvents, entry.tailEvents)
    for (let i = 0; i < nextTailEvents.length; i++) {
      projected.events[settledCount + i] = nextTailEvents[i]!
    }
    for (let i = 0; i < settledCount; i++) {
      freezeEvent(projected.events[i]!.event)
      Object.freeze(projected.events[i])
    }
  } else {
    for (let i = 0; i < projected.events.length; i++) {
      freezeEvent(projected.events[i]!.event)
      Object.freeze(projected.events[i])
    }
  }
  const settledAnchor = settledCount > 0 ? projected.events[settledCount - 1]!.event : undefined
  entry.compact = fullCompactDelta.cursor
  entry.totalRecordCount = allCompactRecords.length
  entry.settledTruncatedIdentities = projected.newlySettledTruncatedIds
  entry.settledCheckpoint = projected.nextSettledCheckpoint
  entry.settledAnchor = settledAnchor
  entry.recentSettledOffset = Math.max(0, settledCount - MAX_RECENT_SETTLED_EVENTS)
  entry.recentSettledEvents = projected.events.slice(entry.recentSettledOffset, settledCount)
  entry.tailCompactRecords = projected.nextTailCompactRecords
  entry.tailHydratedRecords = projected.nextTailHydratedRecords
  entry.tailEvents = projected.events.slice(settledCount)
  entry.inFlight = projected.inFlight
  entry.inFlightExpiresAt = projected.inFlightExpiresAt
  entry.trailingUnflushedTruncated = trailingUnflushedTruncated
  entry.bindingsDigest = bindingsDigest
  entry.appliedBindings = options.operationBindings ? { ...options.operationBindings } : undefined
  entry.bgTracker = bgTracker
  entry.dirty = false

  if (isPagedWindow) {
    setAgyEphemeralPrefix(entry, projected.events.slice(0, settledCount))
    const win = sliceAgyPagedWindowFromSplit(projected.events, [], options)
    return {
      baseOffset: win.baseOffset,
      totalLength: projected.events.length,
      settledCount,
      settledAnchor,
      entries: win.entries,
      inFlight: projected.inFlight,
      paged: true,
      hasMore: win.hasMore,
      maxTurn: computeAgyMaxTurn(entry.settledCheckpoint.turn, entry.tailEvents),
    }
  }
  if (options.sliceMode) {
    clearAgyEphemeralPrefix(entry)
    if (options.knownSettledCount !== undefined && options.knownSettledCount >= 0 && options.knownSettledCount <= settledCount) {
      return {
        baseOffset: options.knownSettledCount,
        totalLength: projected.events.length,
        settledCount,
        settledAnchor,
        entries: projected.events.slice(options.knownSettledCount),
        inFlight: projected.inFlight,
      }
    }
  } else {
    setAgyEphemeralPrefix(entry, projected.events.slice(0, settledCount))
  }
  return {
    baseOffset: 0,
    totalLength: projected.events.length,
    settledCount,
    settledAnchor,
    entries: projected.events,
    inFlight: projected.inFlight,
  }
}

async function projectRecordsFromCheckpoint(params: {
  conversationId: string
  sessionId: string
  baseDir?: string
  compactRecords: readonly StepLogRecord[]
  records: readonly StepLogRecord[]
  startCheckpoint: SettledTurnCheckpoint
  trailingUnflushedTruncated: boolean
  bgTracker: import('./background-tasks.js').AgyBackgroundWorkTracker
  operationBindings?: Readonly<Record<string, string>>
  omitImageData?: boolean
}): Promise<{
  events: HydratedSessionEvent[]
  inFlight: boolean
  inFlightExpiresAt: number
  nextSettledCheckpoint: SettledTurnCheckpoint
  nextTailCompactRecords: StepLogRecord[]
  nextTailHydratedRecords: StepLogRecord[]
  newlySettledTruncatedIds: Set<string>
}> {
  const {
    conversationId,
    sessionId,
    baseDir,
    compactRecords,
    records,
    startCheckpoint,
    trailingUnflushedTruncated,
    bgTracker,
    operationBindings,
    omitImageData = false,
  } = params

  const stepCounts = new Map<number, number>(startCheckpoint.stepCounts)
  const stepKeys: string[] = []
  let localLastUserIdx = -1
  for (let idx = 0; idx < records.length; idx++) {
    const record = records[idx]!
    if (record.type === 'USER_INPUT') localLastUserIdx = idx
    if (record.type !== 'USER_INPUT' && record.type !== 'PLANNER_RESPONSE') {
      stepKeys.push(String(record.step_index))
      continue
    }
    const count = stepCounts.get(record.step_index) ?? 0
    stepCounts.set(record.step_index, count + 1)
    stepKeys.push(count === 0 ? String(record.step_index) : `${record.step_index}_${count}`)
  }

  const runningCounts = new Map<number, number>(startCheckpoint.stepCounts)
  const events: HydratedSessionEvent[] = []
  let currentSeq = startCheckpoint.seq
  let currentTurn = startCheckpoint.turn
  let currentStep = startCheckpoint.step
  let turnOpen = startCheckpoint.turnOpen
  let plannerSeen = startCheckpoint.plannerSeen
  let lastError = startCheckpoint.lastError ? { ...startCheckpoint.lastError } : undefined
  let nextSettledCheckpoint: SettledTurnCheckpoint = {
    ...startCheckpoint,
    stepCounts: new Map(startCheckpoint.stepCounts),
  }
  let settledLocalCutIndex = 0
  const hasAnyUserInput = startCheckpoint.hasPriorUserInput || localLastUserIdx >= 0

  const push = (type: string, data: unknown, time: number, surface = false) => {
    events.push({
      type: 'event',
      event: {
        type,
        seq: ++currentSeq,
        time,
        data,
        ...(surface ? { surfaceOp: 'append' } : {}),
      },
    })
  }

  for (let recordIndex = 0; recordIndex < records.length; recordIndex++) {
    const record = records[recordIndex]!
    const stepKey = stepKeys[recordIndex]!
    const countsBeforeThisRecord = (recordIndex === localLastUserIdx && localLastUserIdx > 0)
      ? new Map(runningCounts)
      : undefined
    if (record.type === 'PLANNER_RESPONSE' || record.type === 'USER_INPUT') {
      runningCounts.set(record.step_index, (runningCounts.get(record.step_index) ?? 0) + 1)
    }
    const time = record.created_at ? new Date(record.created_at).getTime() : recordTimes.get(record) ?? Date.now()
    if (!record.created_at) recordTimes.set(record, time)

    if (
      record.type === 'USER_INPUT'
      || (record.type === 'SYSTEM_MESSAGE' && record.step_index === 0 && startCheckpoint.recordIndex === 0 && recordIndex === 0 && !hasAnyUserInput)
    ) {
      if (turnOpen) {
        const turnBg = !lastError ? bgTracker.turnInterruptionSummary(currentTurn) : { interrupted: false }
        const lastEventTime = events.at(-1)?.event.time
        const closure = resolveTurnClosure({
          lastError,
          plannerSeen,
          atNextInput: true,
          turnBg,
          danglingFallback: false,
          lastEventTime,
          boundaryTime: time,
        })
        push('step/end', { turn: currentTurn, step: currentStep }, closure.endAt)
        push('turn/end', {
          turn: currentTurn,
          reason: closure.reason,
        }, closure.endAt)
        turnOpen = false
      }
      if (recordIndex === localLastUserIdx && localLastUserIdx > 0 && countsBeforeThisRecord) {
        settledLocalCutIndex = recordIndex
        nextSettledCheckpoint = {
          recordIndex: startCheckpoint.recordIndex + recordIndex,
          seq: currentSeq,
          turn: currentTurn,
          step: 1,
          turnOpen: false,
          plannerSeen: false,
          stepCounts: countsBeforeThisRecord,
          hasPriorUserInput: true,
        }
      }
      currentTurn += 1
      currentStep = 1
      plannerSeen = false
      lastError = undefined
      turnOpen = true
      push('turn/start', { turn: currentTurn }, time)
      push('step/start', { turn: currentTurn, step: currentStep }, time)

      const text = cleanUserPrompt(record.content)
      const stagedRefs = extractAgyImageReferences(record.content)
      const stagedAttachments = stagedRefs.length > 0
        ? await Promise.all(stagedRefs.map(path => readAgyImage(conversationId, path, undefined, omitImageData)))
        : []
      const stagedImages = stagedAttachments.filter(image => image !== undefined)
      const nativeAttachments = stagedImages.length === 0 && Array.isArray(record.media) && record.media.length > 0 && baseDir
        ? await Promise.all(record.media.slice(0, AGY_MAX_IMAGES).map(entry => readNativeMediaImage(baseDir, conversationId, entry, omitImageData)))
        : []
      const images = stagedImages.length > 0 ? stagedImages : nativeAttachments.filter(image => image !== undefined)
      const attempted = stagedAttachments.length > 0 ? stagedAttachments.length : nativeAttachments.length
      const prompt = text || (!images.length && attempted > 0 ? '[Image attachment unavailable]' : '')
      const recWithOp = record as StepLogRecord & { operation_id?: unknown; operationId?: unknown }
      const explicitOpId = (typeof recWithOp.operation_id === 'string' && recWithOp.operation_id.trim())
        ? recWithOp.operation_id.trim()
        : (typeof recWithOp.operationId === 'string' && recWithOp.operationId.trim() ? recWithOp.operationId.trim() : undefined)
      const userAnchor = `user:${stepKey}`
      const boundOpId = explicitOpId ?? operationBindings?.[userAnchor] ?? operationBindings?.[stepKey] ?? operationBindings?.[`step:${stepKey}`]
      push('user/message', {
        id: userAnchor,
        role: 'user',
        content: [...(prompt ? [{ type: 'text', text: prompt }] : []), ...images],
        source: boundOpId ? { kind: 'user', rpcId: boundOpId } : { kind: 'user' },
      }, time, true)
    } else if (record.type === 'ERROR_MESSAGE') {
      if (!turnOpen) {
        currentTurn += 1
        currentStep = 1
        plannerSeen = false
        turnOpen = true
        push('turn/start', { turn: currentTurn }, time)
        push('step/start', { turn: currentTurn, step: currentStep }, time)
      }
      const errText = extractErrorRecordText(record)
      const retryCount = (lastError?.retryCount ?? 0) + 1
      const attemptNum = parseRetryAttempt(errText)
      lastError = { message: errText, time, retryCount }
      if (attemptNum !== undefined) {
        push('llm/retry', {
          turn: currentTurn,
          step: currentStep,
          retryId: `${sessionId}:t${currentTurn}:s${currentStep}`,
          retry: retryCount,
          delayMs: 0,
          failure: { code: 'PROVIDER_ERROR', message: errText },
        }, time)
      }
    } else if (record.type === 'PLANNER_RESPONSE') {
      if (!turnOpen) {
        currentTurn += 1
        turnOpen = true
        push('turn/start', { turn: currentTurn }, time)
        push('step/start', { turn: currentTurn, step: currentStep }, time)
      }

      // A failed PLANNER_RESPONSE records a terminal provider/stream error for this turn;
      // a successful planner step supersedes any earlier transient retry errors in this turn.
      if (record.status === 'ERROR' || (typeof record.error === 'string' && record.error.trim().length > 0)) {
        const errText = extractErrorRecordText(record)
        lastError = { message: errText, time, retryCount: (lastError?.retryCount ?? 0) + 1 }
      } else {
        lastError = undefined
      }

      // A planner record is a distinct native step, not a revision of the
      // previous assistant message. DSH keys its assistant nodes by turn/step.
      if (plannerSeen) {
        push('step/end', { turn: currentTurn, step: currentStep }, time)
        currentStep += 1
        push('step/start', { turn: currentTurn, step: currentStep }, time)
      }
      plannerSeen = true

      const stepUsage =
        typeof record.input_tokens === 'number' ||
        typeof record.output_tokens === 'number' ||
        typeof record.cache_read_tokens === 'number'
          ? {
              inputTokens: Math.max(0, Math.round(typeof record.input_tokens === 'number' ? record.input_tokens : 0)),
              outputTokens: Math.max(0, Math.round(typeof record.output_tokens === 'number' ? record.output_tokens : 0)),
              ...(typeof record.cache_read_tokens === 'number'
                ? { cacheReadTokens: Math.max(0, Math.round(record.cache_read_tokens)) }
                : {}),
              ...(typeof record.cache_write_tokens === 'number'
                ? { cacheWriteTokens: Math.max(0, Math.round(record.cache_write_tokens)) }
                : {}),
              ...(typeof record.reasoning_tokens === 'number'
                ? { reasoningTokens: Math.max(0, Math.round(record.reasoning_tokens)) }
                : {}),
            }
          : undefined

      if (record.content?.trim() || record.thinking?.trim() || record.tool_calls?.length) {
        const contentBlocks: Array<Record<string, unknown>> = []
        if (record.thinking && record.thinking.trim() !== '') {
          contentBlocks.push({ type: 'reasoning', text: record.thinking.trim() })
        }
        if (record.content?.trim()) contentBlocks.push({ type: 'text', text: record.content })
        const names = new Map<string, number>()
        for (const call of record.tool_calls ?? []) {
          const rawName = typeof call.name === 'string' && call.name.length > 0 ? call.name : 'tool'
          const normalized = normalizeAcpToolCall(rawName, call.args)
          const index = names.get(rawName) ?? 0
          names.set(rawName, index + 1)
          contentBlocks.push({
            type: 'tool-call',
            id: `${stepKey}:${rawName}${index ? `:${index}` : ''}`,
            name: normalized.name,
            arguments: JSON.stringify(normalized.args),
          })
        }


        push('assistant/message', {
          turn: currentTurn,
          step: currentStep,
          message: {
            id: `${sessionId}:${stepKey}`,
            role: 'assistant',
            content: contentBlocks,
            source: { kind: 'model', provider: 'antigravity', model: typeof record.model === 'string' ? record.model : '' },
          },
          ...(stepUsage ? { usage: stepUsage } : {}),
          // The official reader requires both the model route and an iterable
          // stream even when restoring history without token usage samples.
          stream: [],
        }, time, true)
      }

      if (Array.isArray(record.tool_calls)) {
        // Native AGY appends GENERIC tool returns sequentially as each parallel
        // tool call finishes, and an interrupted batch may settle with fewer returns.
        const returns: StepLogRecord[] = []
        let settledBatch = false
        for (let index = recordIndex + 1; index < records.length; index++) {
          const next = records[index]!
          if (next.type === 'PLANNER_RESPONSE' || next.type === 'USER_INPUT') {
            settledBatch = true
            break
          }
          if (next.type === 'GENERIC') returns.push(next)
        }
        let toolIndex = 0
        const names = new Map<string, number>()
        for (const call of record.tool_calls) {
          const nativeReturn = toolIndex < returns.length ? returns[toolIndex] : undefined
          toolIndex += 1
          const missingSettledReturn = settledBatch && returns.length > 0 && nativeReturn === undefined && call.result === undefined
          const runningBackgroundReturn = settledBatch && nativeReturn?.status === 'RUNNING' && nativeReturn.content === undefined && nativeReturn.error === undefined && call.result === undefined
          const pendingLiveReturn = !settledBatch && nativeReturn === undefined && call.result === undefined
          const output = call.result ?? nativeReturn?.content ?? nativeReturn?.error ?? (runningBackgroundReturn ? 'Tool is running in the background.' : missingSettledReturn ? 'Tool execution was interrupted before returning output.' : undefined)
          const header = typeof output === 'string' ? output.replace(/^(?:(?:Created|Completed) At: [^\n]*\n)+/, '') : ''
          const exitCode = /^Command exited with code (-?\d+)\./.exec(header)?.[1]
          const failed = missingSettledReturn || call.status === 'ERROR' || nativeReturn?.status === 'ERROR' || nativeReturn?.status === 'INVALID' || (exitCode !== undefined && Number(exitCode) !== 0)
          const rawToolName = (typeof call.name === 'string' && call.name.length > 0) ? call.name : 'tool'
          const normalized = normalizeAcpToolCall(rawToolName, call.args)
          const index = names.get(rawToolName) ?? 0
          names.set(rawToolName, index + 1)
          const callId = `${stepKey}:${rawToolName}${index ? `:${index}` : ''}`
          const normalizedResult = output !== undefined
            ? normalizeAcpToolResult(normalized.name, normalized.args, output, failed)
            : undefined
          const isError = normalizedResult ? normalizedResult.isError : failed
          push('tool/call', {
            turn: currentTurn,
            step: currentStep,
            callId,
            name: normalized.name,
            arguments: JSON.stringify(normalized.args),
            toolCallId: callId,
            toolName: normalized.name,
            status: isError ? 'failed' : (pendingLiveReturn || call.status === 'CALLING' || call.status === 'EXECUTING') ? 'pending' : 'finished',
          }, time, false)
          if (normalized.name === 'todo_write' && Array.isArray(normalized.args.todos) && normalized.args.todos.length > 0) {
            push('todo/write', { todos: normalized.args.todos }, time, false)
          }
          if (
            !isError &&
            normalized.name === 'write' &&
            typeof normalized.args.file_path === 'string' &&
            normalized.args.file_path.trim().length > 0 &&
            call.args &&
            typeof call.args === 'object' &&
            'ArtifactMetadata' in call.args
          ) {
            const rawMeta = (call.args as Record<string, unknown>).ArtifactMetadata
            const meta =
              typeof rawMeta === 'string'
                ? (() => {
                    try {
                      return JSON.parse(rawMeta) as Record<string, unknown>
                    } catch {
                      return undefined
                    }
                  })()
                : rawMeta && typeof rawMeta === 'object'
                  ? (rawMeta as Record<string, unknown>)
                  : undefined
            if (meta && meta.UserFacing === true) {
              const summary = typeof meta.Summary === 'string' ? meta.Summary.trim().split('\n')[0] : undefined
              push(
                'deliverables/presented',
                {
                  turn: currentTurn,
                  callId,
                  files: [
                    {
                      path: normalized.args.file_path,
                      ...(summary ? { description: summary } : {}),
                    },
                  ],
                },
                time,
                false,
              )
            }
          }
          if (normalizedResult !== undefined) push('tool/result', {
            turn: currentTurn, step: currentStep, message: {
              id: `${callId}:result`, role: 'user', content: [{
                type: 'tool-result', toolCallId: callId,
                content: [{ type: 'text', text: normalizedResult.text }],
                ...(normalizedResult.isError ? { isError: true } : {}),
              }], source: { kind: 'tool', callId },
            },
            ...(normalizedResult.meta ? { meta: normalizedResult.meta } : {}),
          }, nativeReturn?.created_at ? new Date(nativeReturn.created_at).getTime() : time, true)
        }
      }


    }
  }

  let { inFlight, expiresAt } = tailTurnInFlight(records, trailingUnflushedTruncated)
  if (inFlight && !trailingUnflushedTruncated && baseDir && await isConversationIdleInDb(baseDir, conversationId, records)) {
    inFlight = false
    expiresAt = 0
  }
  if (turnOpen && !inFlight) {
    // Hydration must not extend a settled turn until the time of the read.
    const turnBg = !lastError && plannerSeen ? bgTracker.turnInterruptionSummary(currentTurn) : { interrupted: false }
    const lastEventTime = events.at(-1)?.event.time
    const closure = resolveTurnClosure({
      lastError,
      plannerSeen,
      atNextInput: false,
      turnBg,
      danglingFallback: !lastError && plannerSeen && hasInterruptedOrDanglingTurnBackgroundWork(records),
      lastEventTime,
      boundaryTime: undefined,
    })
    push('step/end', { turn: currentTurn, step: currentStep }, closure.endAt)
    push('turn/end', {
      turn: currentTurn,
      reason: closure.reason,
    }, closure.endAt)
  }

  const newlySettledTruncatedIds = new Set<string>()
  for (let i = 0; i < settledLocalCutIndex; i++) {
    const rawRec = compactRecords[i]!
    if (rawRec.truncated_fields?.length) {
      newlySettledTruncatedIds.add(identity(rawRec))
    }
  }
  const nextTailCompactRecords = compactRecords.slice(settledLocalCutIndex)
  const nextTailHydratedRecords = records.slice(settledLocalCutIndex)
  return {
    events,
    inFlight,
    inFlightExpiresAt: expiresAt,
    nextSettledCheckpoint,
    nextTailCompactRecords,
    nextTailHydratedRecords,
    newlySettledTruncatedIds,
  }
}

export interface DiscoveredSession {
  selection?: AgySelection
  conversationId: string
  parentNativeId?: string
  agentRole?: string
  cwd?: string
  workspaces?: string[]
  title: string
  createdAt: number
  updatedAt: number
}

async function querySqliteJson<T = unknown>(dbPath: string, sql: string, params: Array<string | number> = []): Promise<T[]> {
  try {
    const { DatabaseSync } = nodeRequire('node:sqlite') as typeof import('node:sqlite')
    const db = new DatabaseSync(dbPath, { readOnly: true })
    try {
      const stmt = db.prepare(sql)
      const rows = stmt.all(...params)
      return rows as T[]
    } finally {
      db.close()
    }
  } catch {
    // fallback to sqlite3 CLI
  }

  try {
    const { execFile } = await import('node:child_process')
    const { promisify } = await import('node:util')
    const execFileAsync = promisify(execFile)
    let formattedSql = sql
    for (const p of params) {
      const val = typeof p === 'number' ? String(p) : `'${String(p).replace(/'/g, "''")}'`
      formattedSql = formattedSql.replace('?', val)
    }
    const { stdout } = await execFileAsync('sqlite3', [dbPath, '-json', formattedSql])
    return JSON.parse(stdout || '[]') as T[]
  } catch {
    throw new RpcError('HISTORY_UNAVAILABLE', 'The native conversation database could not be read.')
  }
}

export async function discoverAntigravityWorkspaces(
  dbPath?: string,
  baseDir?: string,
): Promise<string[]> {
  const roots = resolveAntigravityRoots(baseDir, dbPath)
  const paths = new Set<string>()
  const seenKeys = new Set<string>()
  let anyDbReadable = false
  let nonEnoentError: unknown

  for (const root of roots) {
    let dbStat: Awaited<ReturnType<typeof fs.stat>>
    try {
      dbStat = await fs.stat(root.dbPath)
      anyDbReadable = true
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') continue
      nonEnoentError ??= error
      continue
    }

    const rows = [...await loadCachedDbSummaries(root.dbPath, dbStat)].sort((a, b) => (b.step_count ?? 0) - (a.step_count ?? 0))
    for (const row of rows) {
      if (!row?.workspace_uris) continue
      const candidatePaths: string[] = []
      try {
        const uris = JSON.parse(row.workspace_uris)
        if (Array.isArray(uris)) {
          for (const u of uris) {
            if (typeof u === 'string' && u.startsWith('file://')) {
              const p = parseAntigravityWorkspaceUri(u)
              if (!p) continue
              const imageRelative = relative(AGY_IMAGE_ROOT, p)
              const imageCache = imageRelative === '' || (!isAbsolute(imageRelative)
                && imageRelative !== '..' && !imageRelative.startsWith(`..${sep}`))
              const key = process.platform === 'win32' ? p.toLowerCase() : p
              if (!imageCache && !seenKeys.has(key)) candidatePaths.push(p)
            }
          }
        }
      } catch {
        // ignore
      }
      if (!candidatePaths.length) continue
      if (!(row.step_count && row.step_count > 0) && !row.title?.trim() && !await readTranscriptSummary(root.brainDir, row.conversation_id)) continue
      for (const p of candidatePaths) {
        const key = process.platform === 'win32' ? p.toLowerCase() : p
        if (seenKeys.add(key)) paths.add(p)
      }
    }
  }

  if (!anyDbReadable && nonEnoentError !== undefined) {
    throw new RpcError('HISTORY_UNAVAILABLE', 'The native workspace index could not be read.')
  }

  const verified = (await Promise.all([...paths].map(async p => {
    try {
      const s = await fs.stat(p)
      return s.isDirectory() ? p : undefined
    } catch {
      return undefined
    }
  }))).filter((p): p is string => p !== undefined)
  return verified
}

export async function discoverAntigravityWorkspaceCounts(
  dbPath?: string,
): Promise<Map<string, number>> {
  const roots = resolveAntigravityRoots(undefined, dbPath)
  const seenByWorkspace = new Map<string, Set<string>>()
  for (const root of roots) {
    try {
      const dbStat = await fs.stat(root.dbPath)
      const rows = await loadCachedDbSummaries(root.dbPath, dbStat)
      for (const row of rows) {
        if (!row.step_count && !row.title?.trim()) continue
        for (const workspace of row.workspaces) {
          let ids = seenByWorkspace.get(workspace)
          if (!ids) {
            ids = new Set<string>()
            seenByWorkspace.set(workspace, ids)
          }
          ids.add(row.conversation_id)
        }
      }
    } catch {
      // ignore missing or unreadable index; callers fall back to 0
    }
  }
  const counts = new Map<string, number>()
  for (const [workspace, ids] of seenByWorkspace) counts.set(workspace, ids.size)
  return counts
}

async function readTranscriptSummary(baseDir: string, conversationId: string): Promise<DiscoveredSession | undefined> {
  const path = await transcriptPath(baseDir, conversationId)
  if (path === undefined) return undefined
  try {
    const stat = await fs.stat(path)
    const handle = await fs.open(path, 'r')
    let firstLine: string
    try {
      const parts: Buffer[] = []
      let size = 0
      while (true) {
        const buffer = Buffer.alloc(Math.min(4096, MAX_AGENT_ACP_TRANSFER_BYTES + 1 - size))
        const { bytesRead } = await handle.read(buffer)
        if (!bytesRead) break
        const newline = buffer.subarray(0, bytesRead).indexOf(10)
        const part = buffer.subarray(0, newline < 0 ? bytesRead : newline)
        size += part.length
        if (size > MAX_AGENT_ACP_TRANSFER_BYTES) throw new RpcError('HISTORY_TOO_LARGE', 'The native transcript summary exceeds the history limit.')
        parts.push(part)
        if (newline >= 0) break
      }
      firstLine = Buffer.concat(parts).toString('utf8')
    } finally { await handle.close() }
    return parseSummary(firstLine, conversationId, stat.mtimeMs)
  } catch (error) {
    if (error instanceof RpcError) throw error
    throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript summary could not be read.')
  }
}

function parseSummary(firstLine: string, conversationId: string, mtimeMs: number): DiscoveredSession | undefined {
  if (!firstLine.trim()) return undefined
  let record: StepLogRecord
  try { record = JSON.parse(firstLine) as StepLogRecord }
  catch { throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript summary contains an invalid record.') }
  if (!record || typeof record.type !== 'string' || (record.content !== undefined && typeof record.content !== 'string')) {
    throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript summary contains an invalid record.')
  }
  // A leading system record still establishes a durable conversation.
  const title = record.type === 'USER_INPUT'
    ? cleanUserPrompt(record.content).split('\n')[0]?.trim().slice(0, 40) || (extractAgyImageReferences(record.content).length > 0 ? 'Image' : 'Untitled Session')
    : 'Untitled Session'
  return { conversationId, title, createdAt: record.created_at ? new Date(record.created_at).getTime() : mtimeMs, updatedAt: mtimeMs }
}

interface LineageFile {
  ino: number
  size: number
  mtimeMs: number
  scannedOffset: number
  pendingCalls?: StepLogRecord['tool_calls']
  pendingCallIndex?: number
  modelLabel?: string
  swarmParent?: { parentNativeId: string; role?: string }
  links: SubagentLink[]
  summary?: DiscoveredSession | null
}

const lineageIndexes = new Map<string, Map<string, LineageFile>>()
const NEEDLE_SUBAGENT = Buffer.from('invoke_subagent')
const NEEDLE_SETTINGS = Buffer.from('<USER_SETTINGS_CHANGE>')
const NEEDLE_SWARM_ASSIGNMENT = Buffer.from('recorded on the board as #')
const NEEDLE_SYSTEM_STEP0 = Buffer.from('"step_index":0,"source":"SYSTEM","type":"SYSTEM_MESSAGE"')
const LINEAGE_SCAN_CONCURRENCY = 8

function decodeCompactString(value: unknown): string {
  if (typeof value !== 'string') return ''
  const trimmed = value.trim()
  if (trimmed.startsWith('"') && trimmed.endsWith('"')) {
    try {
      const parsed = JSON.parse(trimmed)
      if (typeof parsed === 'string') return parsed.trim()
    } catch { /* Keep the original text if the quoted value is incomplete. */ }
  }
  return trimmed
}

function extractModelLabelFromContent(content: string): string | undefined {
  let latest: string | undefined
  for (const change of content.matchAll(/<USER_SETTINGS_CHANGE>([\s\S]*?)(?:<\/USER_SETTINGS_CHANGE>|$)/g)) {
    const label = /The user changed setting `Model Selection` from [^\n]*? to ([^\n]+?)\.(?=\s|$)/.exec(change[1]!)?.[1]
    if (label) latest = label.trim().replace(/^`(.*)`$/, '$1')
  }
  return latest
}

interface TranscriptScanState {
  calls?: StepLogRecord['tool_calls']
  index: number
  links: SubagentLink[]
  modelLabel?: string
  swarmParent?: { parentNativeId: string; role?: string }
}

function scanTranscriptChunk(bytes: Buffer, state: TranscriptScanState): { consumed: number; corruptedLine: boolean } {
  const hasSubagent = bytes.includes(NEEDLE_SUBAGENT)
  const hasSettings = bytes.includes(NEEDLE_SETTINGS)
  const hasSwarm = (!state.swarmParent || !state.swarmParent.role?.startsWith('Swarm: @')) && bytes.includes(NEEDLE_SWARM_ASSIGNMENT)
  const hasSystemStep0 = !state.swarmParent && bytes.includes(NEEDLE_SYSTEM_STEP0)
  if (!hasSubagent && !hasSettings && !hasSwarm && !hasSystemStep0 && !state.calls) {
    const lastNl = bytes.lastIndexOf(10)
    if (lastNl === bytes.length - 1) return { consumed: bytes.length, corruptedLine: false }
    const tailStart = lastNl < 0 ? 0 : lastNl + 1
    const tailLine = bytes.toString('utf8', tailStart).trim()
    if (!tailLine) return { consumed: bytes.length, corruptedLine: false }
    try {
      JSON.parse(tailLine)
      return { consumed: bytes.length, corruptedLine: false }
    } catch {
      return { consumed: tailStart, corruptedLine: false }
    }
  }

  let pos = 0
  while (pos < bytes.length) {
    const nl = bytes.indexOf(10, pos)
    const hasNewline = nl >= 0
    const end = hasNewline ? nl : bytes.length
    let trimEnd = end
    if (trimEnd > pos && bytes[trimEnd - 1] === 13) trimEnd--
    if (trimEnd === pos) {
      if (!hasNewline) return { consumed: bytes.length, corruptedLine: false }
      pos = nl + 1
      continue
    }
    const lineSlice = bytes.subarray(pos, trimEnd)
    const lineHasSubagent = hasSubagent && lineSlice.includes(NEEDLE_SUBAGENT)
    const lineHasSettings = hasSettings && lineSlice.includes(NEEDLE_SETTINGS)
    const lineHasSwarm = hasSwarm && (!state.swarmParent || !state.swarmParent.role?.startsWith('Swarm: @')) && lineSlice.includes(NEEDLE_SWARM_ASSIGNMENT)
    const lineHasSystemStep0 = hasSystemStep0 && !state.swarmParent && pos === 0 && lineSlice.includes(NEEDLE_SYSTEM_STEP0)
    if (!state.calls && !lineHasSubagent && !lineHasSettings && !lineHasSwarm && !lineHasSystemStep0) {
      if (!hasNewline) {
        const tailText = lineSlice.toString('utf8').trim()
        if (!tailText) return { consumed: bytes.length, corruptedLine: false }
        try {
          JSON.parse(tailText)
          return { consumed: bytes.length, corruptedLine: false }
        } catch {
          return { consumed: pos, corruptedLine: false }
        }
      }
      pos = nl + 1
      continue
    }
    const line = lineSlice.toString('utf8').trim()
    if (!line) {
      if (!hasNewline) return { consumed: bytes.length, corruptedLine: false }
      pos = nl + 1
      continue
    }
    let record: StepLogRecord
    try {
      record = JSON.parse(line)
    } catch {
      return { consumed: pos, corruptedLine: hasNewline }
    }
    if (lineHasSettings && typeof record?.content === 'string') {
      const found = extractModelLabelFromContent(record.content)
      if (found) state.modelLabel = found
    }
    if ((lineHasSwarm || lineHasSystemStep0) && record?.type === 'SYSTEM_MESSAGE' && typeof record?.content === 'string') {
      const parent = /\bsender=([a-zA-Z0-9_-]{8,256})(?=\s|$)/.exec(record.content)?.[1]
      const worker = /recorded on the board as #\d+ for @([a-zA-Z0-9_-]{1,64})/.exec(record.content)?.[1]
      if (parent && worker) {
        state.swarmParent = { parentNativeId: parent, role: `Swarm: @${worker}` }
      } else if (parent && record.step_index === 0 && !state.swarmParent) {
        const promptLine = /\bcontent=([^\n]+)/.exec(record.content)?.[1]?.trim()
        const role = promptLine && !promptLine.startsWith('[swarm]') ? promptLine.slice(0, 48) : 'Subagent'
        state.swarmParent = { parentNativeId: parent, role }
      }
    }
    if (record?.type === 'PLANNER_RESPONSE') {
      const toolCalls = Array.isArray(record.tool_calls) ? record.tool_calls : undefined
      state.calls = toolCalls?.some(call => call?.name === 'invoke_subagent') ? toolCalls : undefined
      state.index = 0
    } else if (record?.type === 'USER_INPUT') {
      state.calls = undefined
      state.index = 0
    } else if (record?.type === 'GENERIC' && state.calls) {
      const call = state.calls[state.index++]
      if (call?.name === 'invoke_subagent' && typeof record.content === 'string') {
        const childId = /"conversationId"\s*:\s*"([a-zA-Z0-9_-]{1,256})"/.exec(record.content)?.[1]
        if (childId) {
          const role = decodeCompactString(call.args?.Role)
          const typeName = decodeCompactString(call.args?.TypeName)
          state.links.push({ childId, ...(role && { role }), ...(typeName && { typeName }) })
        }
      }
      if (state.index >= state.calls.length) {
        state.calls = undefined
        state.index = 0
      }
    }
    if (!hasNewline) return { consumed: bytes.length, corruptedLine: false }
    pos = nl + 1
  }
  return { consumed: pos, corruptedLine: false }
}

const defaultBrain = () => join(homedir(), '.gemini/antigravity-cli/brain')
const catalogsByBrain = new Map<string, AgyCatalog>()

async function settingsModel(brain: string): Promise<string | undefined> {
  const path = join(brain, '..', 'settings.json')
  try {
    const stat = await fs.lstat(path)
    if (!stat.isFile() || stat.size > 1024 * 1024) return undefined
    const { model } = JSON.parse((await readRange(path, stat, 0)).toString('utf8'))
    return typeof model === 'string' ? model : undefined
  } catch { return undefined }
}

function readSmallTranscript(path: string, size: number): Buffer {
  const fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
  try {
    const bytes = Buffer.allocUnsafe(size)
    if (readSync(fd, bytes, 0, size, 0) !== size) {
      throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript changed during the read.')
    }
    return bytes
  } finally { closeSync(fd) }
}

async function updateLineageEntry(
  path: string,
  stat: Parameters<typeof readRange>[1],
  previous: LineageFile | undefined,
  wantSummary: boolean,
  id: string,
): Promise<LineageFile> {
  if (
    previous
    && previous.ino === stat.ino
    && previous.size === stat.size
    && previous.mtimeMs === stat.mtimeMs
    && previous.scannedOffset === stat.size
    && (!wantSummary || previous.summary !== undefined)
  ) {
    return previous
  }
  const canAppend = previous !== undefined
    && previous.ino === stat.ino
    && stat.size > previous.scannedOffset
    && stat.size <= MAX_AGENT_ACP_TRANSFER_BYTES
    && (stat.size > previous.size || (stat.size === previous.size && stat.mtimeMs === previous.mtimeMs))

  const runScan = async (append: boolean): Promise<LineageFile> => {
    const startOffset = append && previous ? previous.scannedOffset : 0
    const state: TranscriptScanState = {
      calls: append && previous ? previous.pendingCalls : undefined,
      index: append && previous ? (previous.pendingCallIndex ?? 0) : 0,
      links: append && previous ? previous.links.slice() : [],
      modelLabel: append && previous ? previous.modelLabel : undefined,
      swarmParent: append && previous ? previous.swarmParent : undefined,
    }
    let scannedOffset = startOffset
    let summary = append && previous ? previous.summary : undefined
    if (stat.size <= MAX_AGENT_ACP_TRANSFER_BYTES && stat.size > startOffset) {
      if (stat.size - startOffset > 16_384) {
        await new Promise<void>(resolveYield => setImmediate(resolveYield))
      }
      const bytes = startOffset === 0 && stat.size <= 4096
        ? readSmallTranscript(path, stat.size)
        : await readRange(path, stat, startOffset)
      const scanned = scanTranscriptChunk(bytes, state)
      if (scanned.corruptedLine && append) return runScan(false)
      scannedOffset = startOffset + scanned.consumed
      if (wantSummary && summary === undefined && startOffset === 0) {
        const end = bytes.indexOf(10)
        summary = parseSummary(bytes.toString('utf8', 0, end < 0 ? bytes.length : end), id, stat.mtimeMs) ?? null
      }
    }
    return {
      ino: stat.ino,
      size: stat.size,
      mtimeMs: stat.mtimeMs,
      scannedOffset,
      ...(state.calls ? { pendingCalls: state.calls, pendingCallIndex: state.index } : {}),
      ...(state.modelLabel !== undefined ? { modelLabel: state.modelLabel } : {}),
      ...(state.swarmParent !== undefined ? { swarmParent: state.swarmParent } : {}),
      links: state.links,
      ...(summary !== undefined ? { summary } : {}),
    }
  }
  return runScan(canAppend)
}

export async function effectiveAgySelection(id: string, brain?: string, catalog?: AgyCatalog) {
  const effectiveBrain = brain ?? resolveAntigravityBrainDirSync(id)
  if (catalog) catalogsByBrain.set(resolve(effectiveBrain), catalog)
  const path = await transcriptPath(effectiveBrain, id)
  let label: string | undefined
  if (path) {
    const generation = cacheGeneration
    const root = await fs.realpath(effectiveBrain)
    const stat = await fs.stat(path)
    let index = lineageIndexes.get(root)
    const entry = await updateLineageEntry(path, stat, index?.get(id), false, id)
    if (generation === cacheGeneration) {
      if (!index) {
        index = new Map()
        lineageIndexes.set(root, index)
        if (lineageIndexes.size > MAX_CACHED_TRANSCRIPTS) lineageIndexes.delete(lineageIndexes.keys().next().value!)
      }
      index.set(id, entry)
    }
    label = entry.modelLabel
  }
  return resolveAgyDisplayModel(catalog, label ?? await settingsModel(effectiveBrain))
    ?? resolveAgyDisplayModel(catalog, catalog?.groups[0]?.models[0]?.id)
}

async function scanLineage(baseDir: string, needsSummary: (id: string) => boolean) {
  const generation = cacheGeneration
  const files = new Map<string, LineageFile>()
  const children = new Map<string, { parentNativeId: string; role?: string }>()
  let root: string
  let ids: string[]
  try {
    root = await fs.realpath(baseDir)
    ids = await fs.readdir(root)
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return { files, children }
    throw new RpcError('HISTORY_UNAVAILABLE', 'The native history directory could not be read.')
  }
  let previous = lineageIndexes.get(root)
  if (!previous) {
    previous = await loadPersistedLineageIndex(root)
    if (previous && generation === cacheGeneration) lineageIndexes.set(root, previous)
  }
  const validIds = ids.filter(id => id !== 'tempmediaStorage' && /^[a-zA-Z0-9_-]{1,256}$/.test(id))
  const results = new Array<LineageFile | undefined>(validIds.length)
  let nextIdx = 0
  let fatalError: unknown
  let dirty = false
  const scanDeadline = Date.now() + 2_000
  await Promise.all(Array.from({ length: Math.min(LINEAGE_SCAN_CONCURRENCY, validIds.length) }, async () => {
    while (fatalError === undefined) {
      const idx = nextIdx++
      if (idx >= validIds.length) break
      const id = validIds[idx]!
      const prev = previous?.get(id)
      // Enforce a strict wall-clock budget so catalog scans never starve hhpi/read or exceed sourceTimeoutMs.
      if (Date.now() > scanDeadline && prev) {
        results[idx] = prev
        continue
      }
      const path = join(root, id, '.system_generated', 'logs', 'transcript.jsonl')
      try {
        const lstat = await fs.lstat(path)
        if (lstat.isSymbolicLink() || !lstat.isFile()) continue
        const wantSummary = needsSummary(id)
        if (
          prev
          && prev.ino === lstat.ino
          && prev.size === lstat.size
          && prev.mtimeMs === lstat.mtimeMs
          && prev.scannedOffset === lstat.size
          && (!wantSummary || prev.summary !== undefined)
        ) {
          results[idx] = prev
          continue
        }
        if (await fs.realpath(path) !== path) continue
        const stat = await fs.stat(path)
        if (!stat.isFile()) continue
        const file = await updateLineageEntry(path, stat, prev, wantSummary, id)
        if (wantSummary && file.summary === undefined) file.summary = await readTranscriptSummary(baseDir, id) ?? null
        if (file !== prev) dirty = true
        results[idx] = file
      } catch (error) {
        if (error instanceof ReferenceError || error instanceof TypeError || error instanceof SyntaxError || error instanceof RangeError) {
          throw error
        }
        if ((error as NodeJS.ErrnoException).code === 'ENOENT' || (error as NodeJS.ErrnoException).code === 'ENOTDIR') continue
        if (!needsSummary(id)) continue // Optional lineage must not hide a catalog row with a durable title.
        fatalError = error instanceof RpcError ? error : new RpcError('HISTORY_UNAVAILABLE', 'The native transcript summary could not be read.')
      }
    }
  }))
  if (fatalError !== undefined) throw fatalError
  for (let i = 0; i < validIds.length; i++) {
    const file = results[i]
    if (!file) continue
    const id = validIds[i]!
    files.set(id, file)
    if (file.swarmParent && file.swarmParent.parentNativeId !== id && !children.has(id)) {
      children.set(id, file.swarmParent)
    }
    for (const link of file.links) children.set(link.childId, { parentNativeId: id, role: link.role })
  }
  if (generation === cacheGeneration) {
    lineageIndexes.delete(root)
    lineageIndexes.set(root, files)
    if (lineageIndexes.size > MAX_CACHED_TRANSCRIPTS) lineageIndexes.delete(lineageIndexes.keys().next().value!)
    if (dirty) void savePersistedLineageIndex(root, files)
  }
  return { files, children }
}

async function applyLineage(sessions: DiscoveredSession[], children: Map<string, { parentNativeId: string; role?: string }>, files: Map<string, LineageFile>, brain: string) {
  const fallback = await settingsModel(brain)
  const catalog = catalogsByBrain.get(resolve(brain))
  return sessions.map(session => {
    const selection = resolveAgyDisplayModel(catalog, files.get(session.conversationId)?.modelLabel ?? fallback)
      ?? resolveAgyDisplayModel(catalog, catalog?.groups[0]?.models[0]?.id)
    if (selection) session = { ...session, selection }
    const child = children.get(session.conversationId)
    if (!child) return session
    const defaultTitle = !session.title || session.title === 'Antigravity' || session.title === 'Untitled Session'
    return { ...session, parentNativeId: child.parentNativeId, ...(child.role && { agentRole: child.role }),
      title: defaultTitle && child.role ? child.role : session.title }
  })
}

async function loadCachedDbSummaries(dbPath: string, dbStat: { ino: number; size: number; mtimeMs: number }): Promise<DbSummaryRow[]> {
  const key = resolve(dbPath)
  const stamp = (await statDbWithWal(dbPath, dbStat))!
  const cached = dbSummariesCache.get(key)
  if (cached && sameDbStamp(cached.stamp, stamp)) return cached.rows
  const generation = cacheGeneration
  const cols = await getDbSummaryColumns(dbPath, stamp)
  const selectCols = ['conversation_id', 'title', 'workspace_uris', 'step_count', 'last_modified_time']
  for (const optional of ['preview', 'parent_conversation_id', 'agent_name', 'killed']) {
    if (cols.has(optional)) selectCols.push(optional)
  }
  const raw = await querySqliteJson<Omit<DbSummaryRow, 'workspaces'>>(dbPath,
    `SELECT ${selectCols.join(', ')} FROM conversation_summaries ORDER BY last_modified_time DESC;`)
  const rows: DbSummaryRow[] = raw.map(row => {
    const workspaces = new Set<string>()
    if (row?.workspace_uris) {
      try {
        const uris: unknown = JSON.parse(row.workspace_uris)
        if (Array.isArray(uris)) {
          for (const uri of uris) {
            if (typeof uri === 'string') {
              const resolved = parseAntigravityWorkspaceUri(uri)
              if (resolved && !basename(resolved).startsWith('dsh-remote-agy-images-')) workspaces.add(resolved)
            }
          }
        }
      } catch { /* ignore */ }
    }
    return { ...row, workspaces }
  })
  if (generation === cacheGeneration) {
    dbSummariesCache.delete(key)
    dbSummariesCache.set(key, { stamp, rows })
    if (dbSummariesCache.size > 16) dbSummariesCache.delete(dbSummariesCache.keys().next().value!)
  }
  return rows
}

async function coalescedScanLineage(baseDir: string, needsSummary: (id: string) => boolean) {
  const key = resolve(baseDir)
  const ensureSummaries = async (result: { files: Map<string, LineageFile>; children: Map<string, { parentNativeId: string; role?: string }> }) => {
    for (const [id, file] of result.files) {
      if (needsSummary(id) && file.summary === undefined) file.summary = await readTranscriptSummary(baseDir, id) ?? null
    }
    return result
  }
  const active = inFlightLineage.get(key)
  if (active) return ensureSummaries(await active)

  const work = scanLineage(baseDir, needsSummary).finally(() => {
    if (inFlightLineage.get(key) === work) inFlightLineage.delete(key)
  })
  inFlightLineage.set(key, work)
  return work
}

export async function antigravitySessionCwd(sessionId: string, dbPath?: string): Promise<string | undefined> {
  const roots = dbPath !== undefined
    ? resolveAntigravityRoots(undefined, dbPath)
    : [
        resolveAntigravityConversationRootSync(sessionId),
        ...resolveAntigravityRoots(),
      ].filter((root, idx, arr) => arr.findIndex(r => r.dbPath === root.dbPath) === idx)
  for (const root of roots) {
    const dbStat = await fs.stat(root.dbPath).catch(error => {
      if (error.code !== 'ENOENT') throw error
      return undefined
    })
    if (!dbStat) continue
    const rows = await loadCachedDbSummaries(root.dbPath, dbStat)
    const paths = rows.find(row => row.conversation_id === sessionId)?.workspaces
    if (paths?.size === 1) return paths.values().next().value
  }
  return undefined
}

async function readTrashedConversationIds(baseDir: string): Promise<Set<string>> {
  const trashed = new Set<string>()
  try {
    const names = await fs.readdir(join(baseDir, '.trash'))
    for (const name of names) {
      const match = /^(.+)-\d+$/.exec(name)
      if (match?.[1]) trashed.add(match[1])
    }
  } catch { /* No trash directory means nothing was trashed on disk. */ }
  return trashed
}

export async function resolveAntigravityBlankSession(
  sessionId: string,
  baseDir?: string,
  dbPath?: string,
): Promise<{ conversationId: string; cwd: string; title: string; createdAt: number; updatedAt: number; source: 'cli' | 'desktop' } | undefined> {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(sessionId)) return undefined
  const roots = (baseDir !== undefined || dbPath !== undefined)
    ? resolveAntigravityRoots(baseDir, dbPath)
    : [
        resolveAntigravityConversationRootSync(sessionId),
        ...resolveAntigravityRoots(),
      ].filter((root, idx, arr) => arr.findIndex(r => r.dbPath === root.dbPath) === idx)

  let merged: {
    row: DbSummaryRow
    cwd: string
    time: number
    ownerKind: 'cli' | 'desktop'
  } | undefined

  for (const root of roots) {
    if ((await readTrashedConversationIds(root.brainDir)).has(sessionId)) continue
    const dbStat = await fs.stat(root.dbPath).catch(error => {
      if (error.code !== 'ENOENT') throw error
      return undefined
    })
    if (!dbStat) continue
    const row = (await loadCachedDbSummaries(root.dbPath, dbStat)).find(row => row.conversation_id === sessionId)
    if (!row) continue
    const cwd = row.workspaces.size >= 1
      ? row.workspaces.values().next().value!
      : (root.kind === 'desktop' ? homedir() : undefined)
    if (!cwd) continue
    const timestamp = row.last_modified_time?.replace(/^(\d{4}-\d{2}-\d{2}) /, '$1T')
    let time = Date.parse(timestamp ?? '')
    if (Number.isNaN(time) || time <= 0) {
      time = (await fs.stat(join(dirname(root.dbPath), 'conversations', `${sessionId}.db`)).catch(() => null))?.mtimeMs
        ?? (await fs.stat(join(root.brainDir, sessionId)).catch(() => null))?.mtimeMs
        ?? Date.now()
    }
    if (!merged) {
      merged = { row: { ...row, workspaces: new Set(row.workspaces) }, cwd, time, ownerKind: root.kind }
      continue
    }
    // Merge CLI and Desktop summary rows so an empty mirrored Desktop title never shadows a real CLI title.
    for (const ws of row.workspaces) merged.row.workspaces.add(ws)
    if (!merged.row.title?.trim() && row.title?.trim()) merged.row.title = row.title
    if (!merged.row.preview?.trim() && row.preview?.trim()) merged.row.preview = row.preview
    if ((row.step_count ?? 0) > (merged.row.step_count ?? 0)) merged.row.step_count = row.step_count
    if (Number.isFinite(time) && (!Number.isFinite(merged.time) || time > merged.time)) merged.time = time
  }
  if (!merged) return undefined
  return {
    conversationId: sessionId,
    cwd: merged.cwd,
    title: merged.row.title?.trim() || firstPreviewLine(merged.row.preview) || 'Untitled Session',
    createdAt: Math.trunc(merged.time),
    updatedAt: Math.trunc(merged.time),
    source: merged.ownerKind,
  }
}

function sameWorkspacePath(a: string, b: string): boolean {
  return process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b
}

function parseRowTimeMs(raw?: string): number {
  if (!raw) return NaN
  return Date.parse(raw.replace(/^(\d{4}-\d{2}-\d{2}) /, '$1T'))
}

export async function discoverAntigravitySessions(
  workspacePath: string,
  limit: number = 30,
  baseDir?: string,
  dbPath?: string,
): Promise<DiscoveredSession[]> {
  const requestedWorkspace = workspacePath.trim() === ''
    ? undefined
    : (process.platform === 'win32'
        ? resolve(workspacePath).replace(/^([a-z]):\\/, (_, d: string) => `${d.toUpperCase()}:\\`)
        : resolve(workspacePath))
  const roots = resolveAntigravityRoots(baseDir, dbPath)

  const mergedRows = new Map<string, { row: DbSummaryRow; timeMs: number; ownerKind: 'cli' | 'desktop' }>()
  const allTrashed = new Set<string>()
  const loadedRoots: typeof roots = []
  let fatalDbError: unknown

  for (const root of roots) {
    try {
      const [dbStat, trashed] = await Promise.all([fs.stat(root.dbPath), readTrashedConversationIds(root.brainDir)])
      for (const id of trashed) allTrashed.add(id)
      const rows = await loadCachedDbSummaries(root.dbPath, dbStat)
      loadedRoots.push(root)
      for (const row of rows) {
        const timeMs = parseRowTimeMs(row.last_modified_time)
        const existing = mergedRows.get(row.conversation_id)
        if (!existing) {
          mergedRows.set(row.conversation_id, {
            row: { ...row, workspaces: new Set(row.workspaces) },
            timeMs,
            ownerKind: root.kind,
          })
          continue
        }
        // Merge duplicate rows mirrored between CLI and Desktop DBs without losing title, preview, lineage, or workspaces.
        for (const ws of row.workspaces) existing.row.workspaces.add(ws)
        if (!existing.row.title?.trim() && row.title?.trim()) existing.row.title = row.title
        if (!existing.row.preview?.trim() && row.preview?.trim()) existing.row.preview = row.preview
        if (!existing.row.parent_conversation_id?.trim() && row.parent_conversation_id?.trim()) existing.row.parent_conversation_id = row.parent_conversation_id
        if (!existing.row.agent_name?.trim() && row.agent_name?.trim()) existing.row.agent_name = row.agent_name
        if ((row.step_count ?? 0) > (existing.row.step_count ?? 0)) existing.row.step_count = row.step_count
        if (Number.isFinite(timeMs) && (!Number.isFinite(existing.timeMs) || timeMs > existing.timeMs)) {
          existing.timeMs = timeMs
          existing.row.last_modified_time = row.last_modified_time
        }
      }
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') {
        fatalDbError ??= error
      }
    }
  }

  if (loadedRoots.length === 0) {
    if (fatalDbError !== undefined) throw fatalDbError
    if (requestedWorkspace !== undefined) throw new RpcError('HISTORY_UNAVAILABLE', 'The native workspace history index is unavailable.')
    const fallbackFiles = new Map<string, LineageFile>()
    const fallbackChildren = new Map<string, { parentNativeId: string; role?: string }>()
    for (const root of roots) {
      const scanned = await scanLineage(root.brainDir, id => id.includes('-'))
      for (const [id, file] of scanned.files) {
        const prev = fallbackFiles.get(id)
        if (!prev || file.mtimeMs > prev.mtimeMs) fallbackFiles.set(id, file)
      }
      for (const [childId, parent] of scanned.children) fallbackChildren.set(childId, parent)
    }
    const results: DiscoveredSession[] = []
    for (const [id, file] of fallbackFiles) {
      if (id.includes('-') && file.summary) results.push({ ...file.summary })
    }
    results.sort((a, b) => b.updatedAt - a.updatedAt)
    return applyLineage(results.slice(0, limit), fallbackChildren, fallbackFiles, roots[0]!.brainDir)
  }

  const scoped = [...mergedRows.values()]
    .filter(({ row }) => !allTrashed.has(row.conversation_id))
    .filter(({ row }) => requestedWorkspace === undefined || [...row.workspaces].some(ws => sameWorkspacePath(ws, requestedWorkspace)))
  if (!scoped.length) return []

  const untitled = new Set(scoped.filter(({ row }) => !row.title?.trim()).map(({ row }) => row.conversation_id))
  const files = new Map<string, LineageFile>()
  const children = new Map<string, { parentNativeId: string; role?: string }>()
  for (const root of loadedRoots) {
    const scanned = await coalescedScanLineage(root.brainDir, id => untitled.has(id))
    for (const [id, file] of scanned.files) {
      const prev = files.get(id)
      if (!prev || file.mtimeMs > prev.mtimeMs) files.set(id, file)
    }
    for (const [childId, parent] of scanned.children) children.set(childId, parent)
  }
  // Authoritative subagent lineage stored directly in conversation_summaries.db fills in
  // parent/role links even when the parent transcript was not scanned or lives in another root.
  for (const { row } of mergedRows.values()) {
    const parentId = row.parent_conversation_id?.trim()
    if (!parentId || parentId === row.conversation_id) continue
    const role = row.agent_name?.trim() || undefined
    const existing = children.get(row.conversation_id)
    if (!existing) {
      children.set(row.conversation_id, { parentNativeId: parentId, ...(role ? { role } : {}) })
    } else if (!existing.role && role) {
      children.set(row.conversation_id, { ...existing, role })
    }
  }

  const summaries: DiscoveredSession[] = []
  for (const { row, timeMs, ownerKind } of scoped) {
    const transcript = files.get(row.conversation_id)?.summary ?? undefined
    let rowWorkspaces = requestedWorkspace === undefined ? [...row.workspaces] : undefined
    if (requestedWorkspace === undefined && rowWorkspaces!.length === 0) {
      // Desktop "outside-of-project" sessions have empty workspace_uris; attach them to homedir
      // if they have actual transcript content so they remain discoverable without hiding CLI behavior.
      if (ownerKind === 'desktop' && (files.has(row.conversation_id) || (row.step_count ?? 0) > 0)) {
        rowWorkspaces = [homedir()]
      } else {
        continue
      }
    }
    if (!row.step_count && !row.title?.trim()) {
      if (transcript !== undefined) {
        summaries.push({
          ...transcript,
          ...(rowWorkspaces ? { cwd: rowWorkspaces[0], workspaces: rowWorkspaces } : {}),
        })
      }
      continue
    }
    const time = Number.isFinite(timeMs) && timeMs > 0
      ? Math.trunc(timeMs)
      : Math.trunc(transcript?.updatedAt ?? files.get(row.conversation_id)?.mtimeMs ?? Date.now())
    summaries.push({
      conversationId: row.conversation_id,
      title: row.title?.trim() || transcript?.title || firstPreviewLine(row.preview) || 'Untitled Session',
      createdAt: time,
      updatedAt: time,
      ...(rowWorkspaces ? { cwd: rowWorkspaces[0], workspaces: rowWorkspaces } : {}),
    })
  }
  const selected = summaries.sort((a, b) => b.updatedAt - a.updatedAt).slice(0, limit)
  for (const item of selected.slice(0, 32)) {
    const file = files.get(item.conversationId)
    if (file && file.mtimeMs > item.updatedAt) item.updatedAt = file.mtimeMs
  }
  return applyLineage(selected.sort((a, b) => b.updatedAt - a.updatedAt), children, files, loadedRoots[0]!.brainDir)
}

/** Remote conversation ids can select only a real transcript inside the AGY brain. */
async function transcriptPath(baseDir: string, conversationId: string, name: 'transcript.jsonl' | 'transcript_full.jsonl' = 'transcript.jsonl'): Promise<string | undefined> {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(conversationId)) return undefined
  try {
    const root = await fs.realpath(baseDir)
    const expected = join(root, conversationId, '.system_generated', 'logs', name)
    if (await fs.realpath(expected) !== expected) throw new Error('Unexpected transcript path.')
    return expected
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined
    throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript path could not be read.')
  }
}

/** True only when a valid non-symlink conversation directory has not written transcript.jsonl yet. */
export async function isUninitializedAntigravityTranscript(
  conversationId: string,
  baseDir?: string,
): Promise<boolean> {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(conversationId)) return false
  const effectiveBaseDir = baseDir ?? resolveAntigravityBrainDirSync(conversationId)
  try {
    const root = await fs.realpath(effectiveBaseDir).catch(err => {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return resolve(effectiveBaseDir)
      throw err
    })
    const convDir = join(root, conversationId)
    const convStat = await fs.lstat(convDir).catch(err => {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null
      throw err
    })
    if (convStat !== null) {
      if (convStat.isSymbolicLink() || !convStat.isDirectory()) return false
      if (await fs.realpath(convDir) !== convDir) return false
    }
    const logPath = join(convDir, '.system_generated', 'logs', 'transcript.jsonl')
    const logStat = await fs.lstat(logPath).catch(err => {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null
      throw err
    })
    return logStat === null
  } catch {
    return false
  }
}
