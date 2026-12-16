import type { DatabaseSync, StatementSync } from 'node:sqlite'
import { createRequire } from 'node:module'
import { openSync, closeSync, existsSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync, rmSync } from 'node:fs'
import { dirname } from 'node:path'
import { randomUUID } from 'node:crypto'
import type { AcpTurnOutcomeRecord, JsonRecord, PiTurnOutcome } from './virtual-contract.js'
import type { PersistedAcpHarnessData, PersistedAcpSessionState } from './virtual-state-machine.js'

// Load the Node builtin at runtime so bundlers do not resolve it as an npm package.
const { DatabaseSync: SQLite } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')

type LegacySession = PersistedAcpSessionState & {
  turnEndOverrides?: Record<string, JsonRecord>
  interruptedTurns?: number[]
  settledTurnReceipts?: Record<string, { outcome: PiTurnOutcome; completed: boolean }>
  pendingTurnReceipts?: Record<string, { outcome: PiTurnOutcome; completed: boolean }>
  pendingTurnOutcomeKind?: 'interrupted' | 'aborted' | 'error'
  deferredBrokerTerminalKind?: AcpTurnOutcomeRecord['kind']
}

export function turnOutcome(reason: JsonRecord, updatedAt: number, outcome?: PiTurnOutcome): AcpTurnOutcomeRecord {
  const kind = reason.kind === 'aborted' || reason.kind === 'interrupted' || reason.kind === 'error' ? reason.kind : 'completed'
  return { kind, reason, ...(outcome && { outcome }), completed: kind === 'completed', updatedAt }
}

function migrateSession(raw: LegacySession): PersistedAcpSessionState {
  const { turnEndOverrides, interruptedTurns, settledTurnReceipts, pendingTurnReceipts, deferredBrokerTerminalKind, pendingTurnOutcomeKind, ...session } = raw
  const outcomes = { ...session.turnOutcomes }
  const updatedAt = session.updatedAt || 0
  for (const [turn, receipt] of Object.entries(settledTurnReceipts ?? {})) {
    outcomes[Number(turn)] = turnOutcome(receipt.outcome, updatedAt, receipt.outcome)
  }
  for (const [turn, receipt] of Object.entries(pendingTurnReceipts ?? {})) {
    outcomes[Number(turn)] ??= turnOutcome(receipt.outcome, updatedAt, receipt.outcome)
  }
  for (const turn of interruptedTurns ?? []) {
    if (!outcomes[turn] || outcomes[turn].completed) outcomes[turn] = turnOutcome({kind: 'interrupted'}, updatedAt)
  }
  for (const [turn, reason] of Object.entries(turnEndOverrides ?? {})) {
    outcomes[Number(turn)] = turnOutcome(reason, updatedAt, outcomes[Number(turn)]?.outcome)
  }
  if (deferredBrokerTerminalKind && deferredBrokerTerminalKind !== 'completed') {
    const turn = session.backgroundWait?.turn
    if (turn) {
      if (!outcomes[turn] || outcomes[turn].completed) outcomes[turn] = turnOutcome({kind: deferredBrokerTerminalKind}, updatedAt)
    } else outcomes[0] ??= turnOutcome({kind: deferredBrokerTerminalKind}, updatedAt)
  }
  if (pendingTurnOutcomeKind) outcomes[0] ??= turnOutcome({kind: pendingTurnOutcomeKind}, updatedAt)
  if (Object.keys(outcomes).length) session.turnOutcomes = outcomes
  return session
}

function isPlainObject(value: unknown): value is JsonRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

export class AcpLedgerDb {
  private readonly db: DatabaseSync
  private readonly selectMetaStmt: StatementSync
  private readonly upsertMetaStmt: StatementSync
  private readonly selectSessionsStmt: StatementSync
  private readonly selectOutcomesStmt: StatementSync
  private readonly selectSessionJsonStmt: StatementSync
  private readonly upsertSessionStmt: StatementSync
  private readonly deleteOutcomeStmt: StatementSync
  private readonly upsertOutcomeStmt: StatementSync
  private readonly deleteSessionStmt: StatementSync
  private readonly deleteSessionOutcomesStmt: StatementSync
  private readonly upsertOpBindingStmt: StatementSync
  private readonly selectOpBindingsStmt: StatementSync
  private readonly hasAnySessionStmt: StatementSync
  private readonly dataVersionStmt: StatementSync
  private lastVersion = -1
  private lastMirror?: string
  private previousConfig?: string
  private previous = new Map<string, string>()
  private previousIds: Record<'archivedSessionIds' | 'deletedSessionIds', string[]> = {
    archivedSessionIds: [], deletedSessionIds: [],
  }

  private readonly jsonPath?: string
  private readonly sqlitePrimary: boolean
  constructor(private readonly path?: string) {
    this.sqlitePrimary = path?.endsWith('.sqlite') ?? false
    this.jsonPath = this.sqlitePrimary ? path!.slice(0, -7) + '.json' : path
    const databasePath = this.sqlitePrimary ? path! : path ? path + '.sqlite' : ':memory:'
    if (path) {
      mkdirSync(dirname(path), {recursive: true, mode: 0o700})
      closeSync(openSync(databasePath, 'a', 0o600))
    }
    this.db = new SQLite(databasePath)
    this.db.exec(`PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS acp_meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS acp_sessions(session_id TEXT PRIMARY KEY, state_json TEXT NOT NULL, updated_at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS acp_turn_outcomes(session_id TEXT NOT NULL, turn INTEGER NOT NULL, kind TEXT NOT NULL,
        reason_json TEXT NOT NULL, outcome_json TEXT, completed INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL, PRIMARY KEY(session_id,turn));
      CREATE TABLE IF NOT EXISTS acp_operation_bindings(backend TEXT NOT NULL, session_id TEXT NOT NULL, native_user_anchor TEXT NOT NULL,
        operation_id TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY(backend, session_id, native_user_anchor));`)
    this.selectMetaStmt = this.db.prepare('SELECT value FROM acp_meta WHERE key=?')
    this.upsertMetaStmt = this.db.prepare('INSERT OR REPLACE INTO acp_meta VALUES (?,?)')
    this.selectSessionsStmt = this.db.prepare('SELECT * FROM acp_sessions')
    this.selectOutcomesStmt = this.db.prepare('SELECT * FROM acp_turn_outcomes')
    this.selectSessionJsonStmt = this.db.prepare('SELECT state_json FROM acp_sessions WHERE session_id=?')
    this.upsertSessionStmt = this.db.prepare('INSERT OR REPLACE INTO acp_sessions VALUES (?,?,?)')
    this.deleteOutcomeStmt = this.db.prepare('DELETE FROM acp_turn_outcomes WHERE session_id=? AND turn=?')
    this.upsertOutcomeStmt = this.db.prepare('INSERT OR REPLACE INTO acp_turn_outcomes VALUES (?,?,?,?,?,?,?)')
    this.deleteSessionStmt = this.db.prepare('DELETE FROM acp_sessions WHERE session_id=?')
    this.deleteSessionOutcomesStmt = this.db.prepare('DELETE FROM acp_turn_outcomes WHERE session_id=?')
    this.upsertOpBindingStmt = this.db.prepare('INSERT OR REPLACE INTO acp_operation_bindings VALUES (?,?,?,?,?)')
    this.selectOpBindingsStmt = this.db.prepare('SELECT native_user_anchor, operation_id FROM acp_operation_bindings WHERE backend=? AND session_id=? ORDER BY created_at ASC')
    this.hasAnySessionStmt = this.db.prepare('SELECT 1 FROM acp_sessions LIMIT 1')
    this.dataVersionStmt = this.db.prepare('PRAGMA data_version')
  }
  get database(): DatabaseSync { return this.db }
  close() { this.db.close() }

  bindOperationAnchor(backend: string, sessionId: string, nativeUserAnchor: string, operationId: string): void {
    if (!backend || !sessionId || !nativeUserAnchor || !operationId) return
    this.upsertOpBindingStmt.run(backend, sessionId, nativeUserAnchor, operationId, Date.now())
  }

  getOperationBindings(backend: string, sessionId: string): Record<string, string> {
    const out: Record<string, string> = Object.create(null)
    if (!backend || !sessionId) return out
    for (const row of this.selectOpBindingsStmt.all(backend, sessionId)) {
      out[String(row.native_user_anchor)] = String(row.operation_id)
    }
    return out
  }

  private mirrorKey() {
    if (!this.jsonPath || !existsSync(this.jsonPath)) return undefined
    const s = statSync(this.jsonPath, {bigint: true})
    return String(s.mtimeNs)
  }
  private meta(key: string, metaStmt = this.selectMetaStmt) { return metaStmt.get(key)?.value as string | undefined }
  private putMeta(key: string, value: string) { this.upsertMetaStmt.run(key, value) }

  private snapshot(
    sessionsStmt = this.selectSessionsStmt,
    outcomesStmt = this.selectOutcomesStmt,
    metaStmt = this.selectMetaStmt,
  ): PersistedAcpHarnessData {
    const sessions: Record<string, PersistedAcpSessionState> = Object.create(null)
    const sessionRows = sessionsStmt.all()
    for (const row of sessionRows) sessions[String(row.session_id)] = JSON.parse(String(row.state_json))
    const outcomeRows = outcomesStmt.all()
    for (const r of outcomeRows) {
      const s = sessions[String(r.session_id)]
      if (!s) continue
      ;(s.turnOutcomes ??= {})[Number(r.turn)] = { kind: r.kind as AcpTurnOutcomeRecord['kind'], reason: JSON.parse(String(r.reason_json)),
        ...(r.outcome_json !== null ? { outcome: JSON.parse(String(r.outcome_json)) } : {}), completed: Boolean(r.completed), updatedAt: Number(r.updated_at) }
    }
    return { version: 1, archivedSessionIds: JSON.parse(this.meta('archivedSessionIds', metaStmt) ?? '[]'),
      deletedSessionIds: JSON.parse(this.meta('deletedSessionIds', metaStmt) ?? '[]'), configStore: JSON.parse(this.meta('configStore', metaStmt) ?? '{}'), sessions }
  }
  private writeSession(id: string, session: PersistedAcpSessionState, previous?: PersistedAcpSessionState) {
    const { turnOutcomes, ...state } = session
    // Separate facades can persist different fields or turns of the same session.
    const row = this.selectSessionJsonStmt.get(id)
    const merged: JsonRecord = row ? JSON.parse(String(row.state_json)) : {}
    for (const [key, value] of Object.entries(state)) {
      if (!row || !previous || JSON.stringify(previous[key as keyof typeof previous]) !== JSON.stringify(value)) {
        merged[key] = value
      }
    }
    for (const key of Object.keys(previous ?? {})) {
      if (key !== 'turnOutcomes' && !Object.hasOwn(state, key)) delete merged[key]
    }
    this.upsertSessionStmt.run(id, JSON.stringify(merged), Number(merged.updatedAt ?? 0))
    for (const turn of Object.keys(previous?.turnOutcomes ?? {})) {
      if (!turnOutcomes?.[Number(turn)]) this.deleteOutcomeStmt.run(id, Number(turn))
    }
    for (const [turn, r] of Object.entries(turnOutcomes ?? {})) {
      if (JSON.stringify(previous?.turnOutcomes?.[Number(turn)]) === JSON.stringify(r)) continue
      this.upsertOutcomeStmt.run(id, Number(turn), r.kind, JSON.stringify(r.reason), r.outcome ? JSON.stringify(r.outcome) : null, Number(r.completed ?? r.kind === 'completed'), r.updatedAt)
    }
  }
  private importSnapshot(data: PersistedAcpHarnessData) {
    const current = this.snapshot()
    for (const [id, raw] of Object.entries(data.sessions)) {
      const incoming = migrateSession(raw)
      const local = current.sessions[id]
      if (!local) {
        this.writeSession(id, incoming)
        continue
      }
      // The file timestamp detects a changed export. Only row timestamps order its contents.
      const merged = (incoming.updatedAt ?? 0) > (local.updatedAt ?? 0)
        ? { ...local, ...incoming } : { ...local }
      merged.turnOutcomes = { ...local.turnOutcomes }
      for (const [key, value] of Object.entries(incoming.turnOutcomes ?? {})) {
        const turn = Number(key)
        const prior = merged.turnOutcomes[turn]
        if (!prior || (prior.kind === 'completed' && value.kind !== 'completed')
          || ((prior.kind === 'completed') === (value.kind === 'completed') && value.updatedAt > prior.updatedAt)) {
          merged.turnOutcomes[turn] = value
        }
      }
      this.writeSession(id, merged, local)
    }
    for (const key of ['archivedSessionIds', 'deletedSessionIds'] as const) {
      this.putMeta(key, JSON.stringify([...new Set([...(current[key] ?? []), ...(data[key] ?? [])])]))
    }
    if (data.configStore !== undefined) {
      const existing = this.meta('configStore')
      if (!existing) this.putMeta('configStore', JSON.stringify(data.configStore))
      else if (isPlainObject(current.configStore) && isPlainObject(data.configStore)) {
        this.putMeta('configStore', JSON.stringify({ ...data.configStore, ...current.configStore }))
      }
    }
  }

  private migrateDatabase() {
    if (this.meta('schemaVersion') === '2') return
    // Older SQLite ledgers kept the unnumbered settlement alongside session metadata.
    this.db.exec(`
      INSERT OR IGNORE INTO acp_turn_outcomes (session_id, turn, kind, reason_json, completed, updated_at)
      SELECT session_id, 0, json_extract(state_json,'$.pendingTurnOutcomeKind'),
        json_object('kind',json_extract(state_json,'$.pendingTurnOutcomeKind')), 0, updated_at
      FROM acp_sessions WHERE json_extract(state_json,'$.pendingTurnOutcomeKind') IN ('aborted','interrupted','error');
      UPDATE acp_sessions SET state_json=json_remove(state_json,'$.pendingTurnOutcomeKind')
      WHERE json_type(state_json,'$.pendingTurnOutcomeKind') IS NOT NULL;
    `)
    const previousDb = this.sqlitePrimary && this.jsonPath + '.sqlite'
    if (previousDb && existsSync(previousDb)) {
      const legacy = new SQLite(previousDb, {readOnly: true})
      try {
        legacy.exec('BEGIN')
        this.importSnapshot(this.snapshot(
          legacy.prepare('SELECT * FROM acp_sessions'),
          legacy.prepare('SELECT * FROM acp_turn_outcomes'),
          legacy.prepare('SELECT value FROM acp_meta WHERE key=?'),
        ))
      } finally { legacy.close() }
    }
    this.putMeta('schemaVersion', '2')
  }

  private version() { return Number(this.dataVersionStmt.get()?.data_version) }
  loadIfChanged() {
    if (this.lastVersion === this.version() && this.lastMirror === this.mirrorKey()) return undefined
    return this.load()
  }
  load() {
    this.db.exec('BEGIN IMMEDIATE')
    try {
      this.migrateDatabase()
      let quarantinedWithoutState = false
      const marker = this.meta('mirrorMtime')
      const key = this.mirrorKey()
      if (this.jsonPath && key && (!marker || (!this.sqlitePrimary && BigInt(key) > BigInt(marker)))) {
        let parsed: PersistedAcpHarnessData | undefined
        try { parsed = JSON.parse(readFileSync(this.jsonPath, 'utf8')) }
        catch (error) {
          if (!(error instanceof SyntaxError)) throw error
          renameSync(this.jsonPath, this.jsonPath + '.corrupt-' + Date.now())
          quarantinedWithoutState = !marker && !this.meta('archivedSessionIds')
            && !this.hasAnySessionStmt.get()
        }
        if (parsed?.sessions) {
          this.importSnapshot(parsed)
          this.putMeta('mirrorMtime', key)
        }
      }
      const data = this.snapshot()
      this.previousConfig = JSON.stringify(data.configStore)
      this.previous = new Map(Object.entries(data.sessions).map(([id, s]) => [id, JSON.stringify(s)]))
      this.previousIds = {archivedSessionIds: [...data.archivedSessionIds], deletedSessionIds: [...(data.deletedSessionIds ?? [])]}
      this.lastVersion = this.version()
      this.lastMirror = this.mirrorKey()
      this.db.exec('COMMIT')
      return quarantinedWithoutState ? undefined : data
    } catch (e) { this.db.exec('ROLLBACK'); throw e }
  }

  savePersistedStateSync(data: PersistedAcpHarnessData, singleSessionId?: string) {
    if (this.lastVersion < 0) this.load()
    this.db.exec('BEGIN IMMEDIATE')
    const tmp = this.path?.endsWith('.json') ? this.path + '.' + randomUUID() + '.tmp' : undefined
    try {
      let next: Map<string, string> | undefined
      let changedSingle: { id: string; json?: string } | undefined
      if (singleSessionId !== undefined && !tmp) {
        const session = data.sessions[singleSessionId]
        if (session !== undefined) {
          const json = JSON.stringify(session)
          const previous = this.previous.get(singleSessionId)
          if (previous !== json) {
            this.writeSession(singleSessionId, session, previous ? JSON.parse(previous) : undefined)
            changedSingle = { id: singleSessionId, json }
          }
        } else if (this.previous.has(singleSessionId)) {
          this.deleteSessionStmt.run(singleSessionId)
          this.deleteSessionOutcomesStmt.run(singleSessionId)
          changedSingle = { id: singleSessionId }
        }
      } else {
        next = new Map<string, string>()
        for (const [id, session] of Object.entries(data.sessions)) {
          const json = JSON.stringify(session)
          next.set(id, json)
          const previous = this.previous.get(id)
          if (previous !== json) this.writeSession(id, session, previous ? JSON.parse(previous) : undefined)
        }
        for (const id of this.previous.keys()) if (!next.has(id)) {
          this.deleteSessionStmt.run(id)
          this.deleteSessionOutcomesStmt.run(id)
        }
      }
      for (const key of ['archivedSessionIds', 'deletedSessionIds'] as const) {
        const incomingList = data[key] ?? []
        const prevList = this.previousIds[key]
        if (incomingList.length === prevList.length && incomingList.every((v, idx) => v === prevList[idx])) continue
        const ids = new Set(incomingList)
        const previous = new Set(prevList)
        const merged = new Set<string>(JSON.parse(this.meta(key) ?? '[]'))
        for (const id of ids) if (!previous.has(id)) merged.add(id)
        for (const id of previous) if (!ids.has(id)) merged.delete(id)
        this.putMeta(key, JSON.stringify([...merged]))
      }
      const config = JSON.stringify(data.configStore)
      if (config !== undefined && config !== this.previousConfig) this.putMeta('configStore', config)
      if (tmp && this.path) {
        mkdirSync(dirname(tmp), {recursive: true, mode: 0o700})
        writeFileSync(tmp, JSON.stringify(this.snapshot()), {mode: 0o600})
        renameSync(tmp, this.path)
        this.lastMirror = this.mirrorKey()
        this.putMeta('mirrorMtime', this.lastMirror!)
      }
      this.db.exec('COMMIT')
      if (config !== undefined) this.previousConfig = config
      if (next) this.previous = next
      else if (changedSingle) {
        if (changedSingle.json !== undefined) this.previous.set(changedSingle.id, changedSingle.json)
        else this.previous.delete(changedSingle.id)
      }
      this.previousIds = {archivedSessionIds: [...data.archivedSessionIds], deletedSessionIds: [...(data.deletedSessionIds ?? [])]}
    } catch (e) { this.db.exec('ROLLBACK'); throw e }
    finally { if (tmp) rmSync(tmp, {force:true}) }
  }
}
