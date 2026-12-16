import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, statSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { dirname, join } from 'node:path'

export type P0InterruptionSite =
  | 'live_prompt_completed_interrupted_bg'
  | 'deferred_bg_drain_interrupted'
  | 'close_open_turn_as_interrupted'
  | 'promote_bg_wait_interrupted'
  | 'engine_exited_in_flight'
  | 'idle_reopen_synthesis_interrupted'
  | 'reconcile_turn_end_overwrite'
  | 'reconcile_blocked_progressed_disk_turn'
  | 'live_close_unexpected_outcome'

export interface P0InterruptionTaskSnapshot {
  processId: string
  kind?: string
  status?: string
  reason?: string
  turn?: number
}

export interface UnexpectedInterruptionIncident {
  severity: 'P0'
  incidentId: string
  at: number
  iso: string
  backend: string
  sessionId: string
  nativeId: string
  turn: number
  site: P0InterruptionSite
  reasonKind: string
  cause: string
  detail: string
  context: {
    running?: boolean
    brokerInFlight?: boolean
    dbRunning?: boolean
    dbNotFullyIdle?: boolean
    pendingEndTurnOnBackgroundDrain?: boolean
    engineKey?: string
    engineGeneration?: string
    lastExitedGeneration?: string
    prevTurnEventCount?: number
    diskTurnEventCount?: number
    lastEventSeq?: number
    lastEventType?: string
    lastEventTime?: number
    staleMs?: number
    activeTasks?: P0InterruptionTaskSnapshot[]
  }
}

export type P0InterruptionSink = (incident: UnexpectedInterruptionIncident) => void

const SINK_REGISTRY_KEY = Symbol.for('dsh.p0InterruptionSinks')
const DEDUPE_MAX_ENTRIES = 4096
const MAX_LOG_BYTES = 5 * 1024 * 1024
const LINUX_DEFAULT_LOG_DIR = '/mnt/cache/data-cache/hapi-logs'
const seenIncidents = new Set<string>()
const hydratedLogPaths = new Set<string>()

function incidentDedupeKey(input: {
  sessionId: string
  turn: number
  site: string
  reasonKind: string
  cause: string
}): string {
  // Historical turn reconciliation overwrites disk `completed` -> `interrupted` in memory on every reload;
  // deduplicate strictly by `(sessionId, turn, site)` so shifting causes or restarts never re-log it.
  if (input.site === 'reconcile_turn_end_overwrite') {
    return `${input.sessionId}\0${input.turn}\0${input.site}`
  }
  return `${input.sessionId}\0${input.turn}\0${input.site}\0${input.reasonKind}\0${input.cause}`
}

function recordSeenKey(key: string): void {
  seenIncidents.add(key)
  if (seenIncidents.size > DEDUPE_MAX_ENTRIES) {
    const oldest = seenIncidents.values().next().value
    if (oldest) seenIncidents.delete(oldest)
  }
}

function hydrateSeenIncidentsFromFile(filePath: string): void {
  if (hydratedLogPaths.has(filePath)) return
  hydratedLogPaths.add(filePath)
  try {
    const raw = readFileSync(filePath, 'utf8')
    for (const line of raw.split('\n')) {
      const trimmed = line.trim()
      if (!trimmed) continue
      try {
        const parsed = JSON.parse(trimmed) as Partial<UnexpectedInterruptionIncident>
        if (
          typeof parsed.sessionId === 'string'
          && typeof parsed.turn === 'number'
          && typeof parsed.site === 'string'
          && typeof parsed.reasonKind === 'string'
          && typeof parsed.cause === 'string'
        ) {
          recordSeenKey(incidentDedupeKey({
            sessionId: parsed.sessionId,
            turn: parsed.turn,
            site: parsed.site,
            reasonKind: parsed.reasonKind,
            cause: parsed.cause,
          }))
        }
      } catch {
        // Ignore malformed historical lines
      }
    }
  } catch {
    // File does not exist yet or unreadable
  }
}

function getSinkRegistry(): Set<P0InterruptionSink> {
  const g = globalThis as Record<symbol, unknown>
  let set = g[SINK_REGISTRY_KEY] as Set<P0InterruptionSink> | undefined
  if (!set) {
    set = new Set<P0InterruptionSink>()
    g[SINK_REGISTRY_KEY] = set
  }
  return set
}

export function registerP0InterruptionSink(sink: P0InterruptionSink): () => void {
  const registry = getSinkRegistry()
  registry.add(sink)
  return () => { registry.delete(sink) }
}

export function clearP0InterruptionDedupeForTests(): void {
  seenIncidents.clear()
  hydratedLogPaths.clear()
}

export function resolveP0LogPath(storageDir?: string): string | undefined {
  const envPath = process.env.HAPI_DSH_P0_LOG_PATH?.trim()
  if (envPath) return envPath
  // Never pollute production P0 incident log during unit tests unless explicitly configured.
  if (process.env.VITEST || process.env.NODE_TEST_CONTEXT) return undefined
  if (existsSync(LINUX_DEFAULT_LOG_DIR)) {
    return join(LINUX_DEFAULT_LOG_DIR, 'p0-session-interruptions.jsonl')
  }
  if (storageDir) {
    return join(storageDir, 'p0-session-interruptions.jsonl')
  }
  return undefined
}

function appendIncidentJsonl(filePath: string, line: string): void {
  try {
    mkdirSync(dirname(filePath), { recursive: true })
    try {
      const st = statSync(filePath)
      if (st.size >= MAX_LOG_BYTES) {
        const rotated = filePath.replace(/\.jsonl$/, '.1.jsonl')
        renameSync(filePath, rotated)
      }
    } catch {
      // File does not exist yet
    }
    appendFileSync(filePath, line, { encoding: 'utf8', mode: 0o600 })
  } catch {
    // Best-effort diagnostic logging must never break session execution.
  }
}

export function recordP0SessionInterruption(
  input: Omit<UnexpectedInterruptionIncident, 'severity' | 'incidentId' | 'at' | 'iso'> & { at?: number },
  storageDir?: string,
): UnexpectedInterruptionIncident | undefined {
  // User-initiated cancellation is expected, not a P0 fault.
  if (input.reasonKind === 'aborted' && input.cause === 'user_canceled') return undefined
  const logPath = resolveP0LogPath(storageDir)
  if (logPath) {
    hydrateSeenIncidentsFromFile(logPath)
  }
  const dedupeKey = incidentDedupeKey(input)
  if (seenIncidents.has(dedupeKey)) return undefined
  recordSeenKey(dedupeKey)

  const at = typeof input.at === 'number' && Number.isFinite(input.at) ? input.at : Date.now()
  const incident: UnexpectedInterruptionIncident = {
    severity: 'P0',
    incidentId: `p0-${randomUUID().slice(0, 12)}`,
    at,
    iso: new Date(at).toISOString(),
    backend: input.backend,
    sessionId: input.sessionId,
    nativeId: input.nativeId,
    turn: input.turn,
    site: input.site,
    reasonKind: input.reasonKind,
    cause: input.cause,
    detail: input.detail,
    context: input.context,
  }

  if (logPath) {
    appendIncidentJsonl(logPath, `${JSON.stringify(incident)}\n`)
  }
  for (const sink of getSinkRegistry()) {
    try {
      sink(incident)
    } catch {
      // Isolate sink failures from session runtime.
    }
  }
  return incident
}
