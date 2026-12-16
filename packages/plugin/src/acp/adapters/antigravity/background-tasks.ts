import { basename } from 'node:path'
import { fileURLToPath } from 'node:url'
import type { StepLogRecord } from './types.js'

export type AgyBackgroundWorkKind = 'command' | 'subagent' | 'timer' | 'workflow' | 'swarm'
export type AgyBackgroundWorkStatus = 'running' | 'completed' | 'failed' | 'canceled' | 'interrupted'
export type AgyBackgroundEndReason =
  | 'completed'
  | 'task_failed'
  | 'server_restart'
  | 'user_force_cancellation'
  | 'task_canceled'
  | 'engine_restarted'

export interface AgyBackgroundWorkItem {
  id: string
  kind: AgyBackgroundWorkKind
  title: string | null
  command: string
  logPath: string
  startedAt: number
  endedAt?: number
  status: AgyBackgroundWorkStatus
  reason?: AgyBackgroundEndReason
  isDaemon: boolean
  subagentConversationId?: string
  /** 1-based turn index (incremented on USER_INPUT, or initial step-0 SYSTEM_MESSAGE when no USER_INPUT preceded it). */
  turnIndex: number
  /** True when the cancellation/interruption receipt arrived in a later turn than `turnIndex`. */
  lateCrossTurn?: boolean
  /** True when terminated by an explicit foreground agent kill tool (manage_task/manage_subagents/swarm kill). */
  killedByAgent?: boolean
  /** 0-based StepLogRecord index where this item transitioned to a terminal state. */
  endedRecordIndex?: number
  /** True in snapshot() when an explicit agent kill was followed by continued planner work in the same turn. */
  foregroundSettled?: boolean
}

export interface AgyBackgroundScanResult {
  items: Map<string, AgyBackgroundWorkItem>
  latestTurnIndex: number
  lastRestartNoticeAt?: number
  lastRestartNoticeReason?: 'server_restart' | 'user_force_cancellation' | 'engine_restarted'
}

interface PendingToolCallMeta {
  name: string
  action?: string
  command: string
  summary: string | null
  isDaemon: boolean
  role?: string
  typeName?: string
  killTargets?: string[]
  killAllSubagents?: boolean
}

const START_BG_ID_RE = /^Tool is running as a background task with task id:\s*([a-zA-Z0-9._:/-]+)(?=\r?\n|$)/
const START_BG_DESC_RE = /\nTask Description:\s*([\s\S]*?)(?=\nTask logs are available at:|\nLog output:|$)/
const START_BG_LOG_RE = /\nTask logs are available at:\s*file:\/\/([^\s\n]+)/
const FINISH_BG_RE = /Task(?:\s+id)?\s+"([^"]+)"\s+finished with result:/gi
const CANCEL_BG_RE = /Task(?:\s+id)?\s+"([^"]+)"\s+(?:was\s+)?cancel(?:ed|led)(?:\s+with result:)?/gi
const EXIT_BG_RE = /Task(?:\s+id)?\s+"([^"]+)"\s+(?:failed|exited)(?:\s+with result:)?/gi
const RUNNING_LIST_RE = /You have \d+ background task\(s\) currently running:\n(\[[\s\S]*?\])(?:\n|$)/
const SUBAGENT_CREATED_RE = /Created the following subagent:\s*\n?(\{[\s\S]*?\})/
const SUBAGENT_SENDER_RE = /\[Message\][^\n]*?\bsender=([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\b/gi
const RESTART_NOTICE_RE = /\[Notice\]\s+All your subagents and background tasks have been stopped due to\s+([^.\n]+)/i
const EMBEDDED_MSG_TS_RE = /\[Message\][^\n]*?\btimestamp=([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+(?:Z|[+-][0-9:]+))/i
const NON_ZERO_EXIT_RE = /Command exited with (?:code|status)\s+([1-9]\d*)/i
const KILL_ERROR_RE = /\b(?:error|failed|permission denied|access denied|not found|no such file|cannot kill|unable to|refused|invalid|unauthorized)\b|失败|权限不足|报错/i
const NEGATED_FAIL_RE = /\b(?:no|zero|0|without|none|never|not)\s+(?:[\w-]+\s+){0,2}(?:failed|errors?|failures?|crashes?|crashed|aborted|killed)\b|无(?:错误|失败|异常)|没有(?:错误|失败|异常)|0\s*(?:个)?(?:错误|失败)/i
const SUBAGENT_FAIL_RE = /\b(?:failed|crashed|timed out|aborted|killed|canceled|cancelled|fatal error|unhandled error)\b|执行失败|已中断|崩溃|报错/i
const SUBAGENT_PROGRESS_ONLY_RE = /(?:\b\d{1,2}%|\bin progress\b|\bongoing\b|\bhalfway\b|\bpartially\b|\bunderway\b|\bstill \w+ing\b|\bcontinues?\s+in\s+the\s+background\b|\bworking on\b|\bprogress update\b|\bstatus update\b|\bneed your input\b|\bneed your confirmation\b|\bwaiting (?:on|for)\b|\bawaiting\b|\bpending (?:your|user|approval|review|confirmation|input)\b|\bblocked (?:on|until)\b|\bcannot continue until\b|\buntil\b[^\n]{0,60}\bapproves?\b|\bplease clarify\b|\bplease confirm\b|\bquestion for you\b|正在|进行中|继续处理|进度|尚未完成|还在运行|需要你|请确认|等待你的|我在等|等待审批|待审批|等待确认)/i
const SUBAGENT_QUESTION_RE = /(?:[?？]\s*$|^\s*(?:which|what|should i|can i|could you|would you|do you want|do you prefer|please specify|let me know)\b|请问|是否需要|你希望|选哪)/im
const UNAMBIGUOUS_FILE_BODY_RE = /^(?:File(?:\s+content|\s+path)?:|Showing lines \d+|Error reading file\b)/i
const AGY_GENERIC_HEADER_RE = /^(?:(?:Created At|Completed At):\s+[^\n]+\n)+/
const EXPLICIT_KILL_CONFIRM_RE = /^(?:Successfully\s+)?(?:Killed|Terminated|Stopped|Canceled|Cancelled)\b|^Task\s+(?:id\s+)?"?[^"\s]+"?\s+(?:was\s+)?(?:killed|terminated|stopped|canceled|cancelled)\b|^Subagent\b.*(?:killed|terminated|stopped)\b|^Worker\b.*(?:killed|terminated|stopped)\b|^No active subagents\b/i
const BG_LAUNCH_TOOL_NAMES = new Set(['run_command', 'schedule', 'run_workflow', 'default_api:run_command', 'default_api:schedule', 'default_api:run_workflow'])
const RECEIPT_BOUNDARY_RE = /(?:\[Message\]\s+(?:timestamp=|sender=)|Task(?:\s+id)?\s+"[^"]+"\s+(?:finished|exited|failed|(?:was\s+)?cancel(?:ed|led))|\[Notice\]\s+All your subagents)/gi

/**
 * Slice the segment belonging to a single task/subagent receipt starting at `matchStart`,
 * stopping cleanly at the next receipt header (unbounded length within the same receipt so
 * >400 chars of command output before `Command exited with code 1` is NEVER truncated, while
 * an adjacent task's exit code in the same system message NEVER cross-contaminates!).
 */
export function sliceTaskReceiptSegment(text: string, matchStart: number, matchLength: number): string {
  RECEIPT_BOUNDARY_RE.lastIndex = matchStart + Math.max(1, matchLength)
  const next = RECEIPT_BOUNDARY_RE.exec(text)
  return next ? text.slice(matchStart, next.index) : text.slice(matchStart)
}

export function sliceSubagentMessageSegment(text: string, matchStart: number, matchLength: number): string {
  RECEIPT_BOUNDARY_RE.lastIndex = matchStart + Math.max(1, matchLength)
  const next = RECEIPT_BOUNDARY_RE.exec(text)
  return next ? text.slice(matchStart, next.index) : text.slice(matchStart)
}

function stripGenericTimestamps(content: string): string {
  return content.trimStart().replace(AGY_GENERIC_HEADER_RE, '').trimStart()
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

/** Exact token-boundary check so `j1` NEVER matches `j10` or `j12`. */
function contentMentionsTaskId(content: string, id: string): boolean {
  const short = id.replace(/^subagent:|^swarm:/, '').trim()
  if (!short) return false
  return new RegExp(`(?:^|[^A-Za-z0-9_-])${escapeRegExp(short)}(?:$|[^A-Za-z0-9_-])`).test(content)
}

export function hasNonNegatedFailureClause(text: string): boolean {
  const clauses = text.split(/\b(?:but|however|yet|although|though)\b|[,.;!\n]+/i)
  for (const raw of clauses) {
    const clause = raw.trim()
    if (!clause) continue
    if (SUBAGENT_FAIL_RE.test(clause) && !NEGATED_FAIL_RE.test(clause)) return true
  }
  return false
}

function isToolErrorText(text: string): boolean {
  const clauses = text.split(/\b(?:but|however|yet|although|though)\b|[,.;!\n]+/i)
  for (const raw of clauses) {
    const clause = raw.trim()
    if (!clause) continue
    if (KILL_ERROR_RE.test(clause) && !NEGATED_FAIL_RE.test(clause)) return true
  }
  return false
}

export function isSubagentInterimOrQuestion(text: string): boolean {
  return SUBAGENT_PROGRESS_ONLY_RE.test(text) || SUBAGENT_QUESTION_RE.test(text.trim())
}

function unquoteArg(val: unknown): string {
  if (typeof val !== 'string') return ''
  let s = val.trim()
  if ((s.startsWith('"') && s.endsWith('"')) || (s.startsWith("'") && s.endsWith("'"))) {
    s = s.slice(1, -1)
  }
  return s.replace(/\\n/g, '\n').replace(/\\"/g, '"').replace(/\\\\/g, '\\').trim()
}

function isTruthyArg(val: unknown): boolean {
  if (val === true) return true
  if (typeof val === 'string') return val.trim().toLowerCase() === 'true'
  return false
}

function normalizeTaskShortId(rawId: string, logPath = ''): string {
  const trimmed = rawId.trim()
  const tail = trimmed.split('/').pop()
  if (tail) return tail
  return logPath ? basename(logPath, '.log') : trimmed
}

function normalizeLogPath(raw: string | undefined): string {
  if (!raw) return ''
  const trimmed = raw.trim()
  if (!trimmed) return ''
  if (trimmed.startsWith('file://')) {
    try { return fileURLToPath(trimmed) } catch { return trimmed.replace(/^file:\/\//, '') }
  }
  try { return fileURLToPath(`file://${trimmed}`) } catch { return trimmed }
}

function classifyBgTaskKind(
  description: string,
  toolName: string,
): AgyBackgroundWorkKind {
  if (toolName === 'schedule' || /^Timer:/i.test(description) || /^Cron:/i.test(description)) {
    return 'timer'
  }
  if (toolName === 'run_workflow') {
    return 'workflow'
  }
  return 'command'
}

function extractEmbeddedTimestamp(content: string): number | undefined {
  const m = EMBEDDED_MSG_TS_RE.exec(content)
  if (!m?.[1]) return undefined
  const parsed = Date.parse(m[1])
  return Number.isFinite(parsed) ? parsed : undefined
}

export class AgyBackgroundWorkTracker {
  readonly items = new Map<string, AgyBackgroundWorkItem>()
  private readonly itemsByTurn = new Map<number, Set<string>>()
  private readonly lastPlannerRecordIndexByTurn = new Map<number, number>()
  private readonly userForceCancelByTurn = new Map<number, { time: number; recordIndex: number }>()
  private readonly lateCrossTurnEvents: Array<{ recordIndex: number; affectedTurn: number }> = []
  latestTurnIndex = 0
  lastRestartNoticeAt?: number
  lastRestartNoticeReason?: 'server_restart' | 'user_force_cancellation' | 'engine_restarted'

  private readonly pendingToolCalls: PendingToolCallMeta[] = []
  private readonly batchKillTargets = new Set<string>()
  private batchHadKillAllSubagents = false
  private batchUnconfirmedArbCount = 0
  private batchDeclaredSubagent = false
  private readonly batchSubagentMetas: PendingToolCallMeta[] = []
  private batchSawError = false
  private batchSawUnattributedError = false
  private batchRemainingGenericCount = 0
  private readonly pendingTentativeSubagents: AgyBackgroundWorkItem[] = []
  private readonly pendingTentativeListSnapshots: Array<{ createdAt: number; recordIndex: number; rows?: Array<Record<string, unknown>> }> = []
  private readonly pendingTentativeKills: Array<{ targets: string[]; killAllSubagents: boolean; createdAt: number; recordIndex: number }> = []
  private subagentHintsById: Record<string, AgyBackgroundWorkItem> = {}
  private readonly recentSummaries = new Map<string, string>()
  private readonly recentDaemons = new Map<string, boolean>()
  private ingestedCount = 0

  private static isArbitraryTextToolName(name: string): boolean {
    return !BG_LAUNCH_TOOL_NAMES.has(name)
      && name !== 'invoke_subagent'
      && name !== 'default_api:invoke_subagent'
      && name !== 'manage_task'
      && name !== 'default_api:manage_task'
      && name !== 'manage_subagents'
      && name !== 'default_api:manage_subagents'
      && name !== 'swarm'
  }

  private hasUnconsumedArbitraryTextTool(): boolean {
    return this.pendingToolCalls.some(c => AgyBackgroundWorkTracker.isArbitraryTextToolName(c.name))
  }

  private applyListSnapshot(snap: { createdAt: number; recordIndex: number; rows?: Array<Record<string, unknown>> }): void {
    const { createdAt, recordIndex, rows } = snap
    const activeIds = new Set<string>()
    if (rows) {
      for (const row of rows) {
        const tid = typeof row.taskId === 'string' ? normalizeTaskShortId(row.taskId) : ''
        if (!tid) continue
        activeIds.add(tid)
        const logPath = normalizeLogPath(typeof row.logUri === 'string' ? row.logUri : '')
        const prev = this.items.get(tid)
        const desc = typeof row.description === 'string' ? row.description : (prev?.command ?? tid)
        this.setItem({
          id: tid,
          kind: prev?.kind ?? classifyBgTaskKind(desc, ''),
          title: typeof row.toolSummary === 'string' ? row.toolSummary : (prev?.title ?? null),
          command: desc,
          logPath: logPath || prev?.logPath || '',
          startedAt: typeof row.startTime === 'string' ? (Date.parse(row.startTime) || createdAt) : (prev?.startedAt ?? createdAt),
          status: 'running',
          isDaemon: prev?.isDaemon ?? false,
          turnIndex: prev?.turnIndex ?? Math.max(1, this.latestTurnIndex),
        })
      }
    }
    for (const [tid, item] of this.items) {
      if ((item.kind === 'command' || item.kind === 'timer' || item.kind === 'workflow')
        && item.status === 'running'
        && item.startedAt <= createdAt
        && !activeIds.has(tid)) {
        item.status = 'completed'
        item.reason = 'completed'
        item.endedAt = createdAt
        if (this.latestTurnIndex > item.turnIndex) {
          this.recordLateCrossTurn(recordIndex, item)
        }
      }
    }
  }

  private applyKillEntry(entry: { targets: string[]; killAllSubagents: boolean; createdAt: number; recordIndex: number }): void {
    const { targets, killAllSubagents, createdAt, recordIndex } = entry
    if (killAllSubagents) {
      for (const item of this.items.values()) {
        if (item.kind === 'subagent' && item.status === 'running') {
          item.status = 'canceled'
          item.reason = 'task_canceled'
          item.killedByAgent = true
          item.endedAt = createdAt
          item.endedRecordIndex = recordIndex
          if (this.latestTurnIndex > item.turnIndex) {
            this.recordLateCrossTurn(recordIndex, item)
          }
        }
      }
    }
    for (const targetId of targets) {
      const existing = this.items.get(targetId)
      if (existing && existing.status === 'running') {
        existing.status = 'canceled'
        existing.reason = 'task_canceled'
        existing.killedByAgent = true
        existing.endedAt = createdAt
        existing.endedRecordIndex = recordIndex
        if (this.latestTurnIndex > existing.turnIndex) {
          this.recordLateCrossTurn(recordIndex, existing)
        }
      }
    }
  }

  private revokeFailedKillTargetsFromText(trimmedStart: string): boolean {
    let matchedNamedTarget = false
    for (const tid of [...this.batchKillTargets]) {
      if (contentMentionsTaskId(trimmedStart, tid)) {
        this.batchKillTargets.delete(tid)
        matchedNamedTarget = true
      }
    }
    for (let i = this.pendingTentativeKills.length - 1; i >= 0; i--) {
      const entry = this.pendingTentativeKills[i]!
      const before = entry.targets.length
      entry.targets = entry.targets.filter(tid => !contentMentionsTaskId(trimmedStart, tid))
      if (entry.targets.length !== before) matchedNamedTarget = true
      if (entry.targets.length === 0 && !entry.killAllSubagents) {
        this.pendingTentativeKills.splice(i, 1)
      }
    }
    return matchedNamedTarget
  }

  private commitPendingTentativeBatchEffectsIfSafe(): void {
    const noUnconsumedArb = !this.hasUnconsumedArbitraryTextTool()
    // When NO error occurred in the batch, positional consumption (noUnconsumedArb) suffices.
    // When ANY error occurred (e.g. a named kill failure like "Permission denied killing c/j10"),
    // require ALL arbitrary-text tools to be unambiguously confirmed (batchUnconfirmedArbCount === 0)
    // AND zero unattributed errors (!batchSawUnattributedError) before committing deferred subagents/lists/kills!
    const safeToCommit = !this.batchSawUnattributedError && (
      this.batchSawError ? this.batchUnconfirmedArbCount === 0 : noUnconsumedArb
    )
    if (safeToCommit) {
      if (this.pendingTentativeSubagents.length > 0) {
        for (const item of this.pendingTentativeSubagents) this.setItem(item)
        this.pendingTentativeSubagents.length = 0
      }
      if (this.pendingTentativeListSnapshots.length > 0) {
        for (const snap of this.pendingTentativeListSnapshots) this.applyListSnapshot(snap)
        this.pendingTentativeListSnapshots.length = 0
      }
    }
    if ((safeToCommit || (!this.batchSawError && this.batchRemainingGenericCount <= 0)) && this.pendingTentativeKills.length > 0) {
      for (const k of this.pendingTentativeKills) {
        const filteredTargets = k.targets.filter(tid => this.batchKillTargets.has(tid))
        const allowAll = Boolean(k.killAllSubagents && this.batchHadKillAllSubagents)
        if (filteredTargets.length > 0 || allowAll) {
          this.applyKillEntry({ ...k, targets: filteredTargets, killAllSubagents: allowAll })
        }
      }
      this.pendingTentativeKills.length = 0
    }
  }

  get ingestedRecordCount(): number {
    return this.ingestedCount
  }

  reset(): void {
    this.items.clear()
    this.itemsByTurn.clear()
    this.lastPlannerRecordIndexByTurn.clear()
    this.userForceCancelByTurn.clear()
    this.lateCrossTurnEvents.length = 0
    this.latestTurnIndex = 0
    this.lastRestartNoticeAt = undefined
    this.lastRestartNoticeReason = undefined
    this.pendingToolCalls.length = 0
    this.batchKillTargets.clear()
    this.batchHadKillAllSubagents = false
    this.batchUnconfirmedArbCount = 0
    this.batchDeclaredSubagent = false
    this.batchSubagentMetas.length = 0
    this.batchSawError = false
    this.batchSawUnattributedError = false
    this.batchRemainingGenericCount = 0
    this.pendingTentativeSubagents.length = 0
    this.pendingTentativeListSnapshots.length = 0
    this.pendingTentativeKills.length = 0
    this.subagentHintsById = {}
    this.recentSummaries.clear()
    this.recentDaemons.clear()
    this.ingestedCount = 0
  }

  private setItem(item: AgyBackgroundWorkItem): void {
    this.items.set(item.id, item)
    let bucket = this.itemsByTurn.get(item.turnIndex)
    if (!bucket) {
      bucket = new Set()
      this.itemsByTurn.set(item.turnIndex, bucket)
    }
    bucket.add(item.id)
  }

  private recordLateCrossTurn(recordIndex: number, item: AgyBackgroundWorkItem): void {
    item.lateCrossTurn = true
    this.lateCrossTurnEvents.push({ recordIndex, affectedTurn: item.turnIndex })
  }

  private takeMatchingLaunchCall(desc: string): PendingToolCallMeta | undefined {
    const launchNames = new Set(['run_command', 'schedule', 'run_workflow'])
    const normDesc = desc.trim()
    if (normDesc) {
      const exactIdx = this.pendingToolCalls.findIndex(c =>
        launchNames.has(c.name) && (
          (c.command && c.command.trim() === normDesc)
          || (c.summary && c.summary.trim() === normDesc)
        ))
      if (exactIdx >= 0) return this.pendingToolCalls.splice(exactIdx, 1)[0]
      const substrIdx = this.pendingToolCalls.findIndex(c =>
        launchNames.has(c.name) && (
          (c.command && (normDesc.includes(c.command.trim()) || c.command.trim().includes(normDesc)))
          || (c.summary && (normDesc.includes(c.summary.trim()) || c.summary.trim().includes(normDesc)))
        ))
      if (substrIdx >= 0) return this.pendingToolCalls.splice(substrIdx, 1)[0]
    }
    const fifoIdx = this.pendingToolCalls.findIndex(c => launchNames.has(c.name))
    if (fifoIdx >= 0) return this.pendingToolCalls.splice(fifoIdx, 1)[0]
    return undefined
  }

  private matchesPendingLaunchDesc(desc: string): boolean {
    const normDesc = desc.trim()
    if (!normDesc) return false
    const launchNames = new Set(['run_command', 'schedule', 'run_workflow'])
    return this.pendingToolCalls.some(c =>
      launchNames.has(c.name) && (
        (c.command && (c.command.trim() === normDesc || normDesc.includes(c.command.trim()) || c.command.trim().includes(normDesc)))
        || (c.summary && (c.summary.trim() === normDesc || normDesc.includes(c.summary.trim()) || c.summary.trim().includes(normDesc)))
      ))
  }

  private takePendingSubagentCall(): PendingToolCallMeta | undefined {
    const idx = this.pendingToolCalls.findIndex(c => c.name === 'invoke_subagent' || c.name === 'default_api:invoke_subagent')
    if (idx >= 0) {
      this.batchSubagentMetas.shift()
      return this.pendingToolCalls.splice(idx, 1)[0]
    }
    return undefined
  }

  clone(): AgyBackgroundWorkTracker {
    const copy = new AgyBackgroundWorkTracker()
    for (const [id, item] of this.items) copy.items.set(id, { ...item })
    for (const [turn, set] of this.itemsByTurn) copy.itemsByTurn.set(turn, new Set(set))
    for (const [turn, idx] of this.lastPlannerRecordIndexByTurn) copy.lastPlannerRecordIndexByTurn.set(turn, idx)
    for (const [turn, info] of this.userForceCancelByTurn) copy.userForceCancelByTurn.set(turn, { ...info })
    for (const ev of this.lateCrossTurnEvents) copy.lateCrossTurnEvents.push({ ...ev })
    copy.latestTurnIndex = this.latestTurnIndex
    copy.lastRestartNoticeAt = this.lastRestartNoticeAt
    copy.lastRestartNoticeReason = this.lastRestartNoticeReason
    for (const pc of this.pendingToolCalls) {
      copy.pendingToolCalls.push({
        ...pc,
        ...(pc.killTargets ? { killTargets: [...pc.killTargets] } : {}),
      })
    }
    for (const kt of this.batchKillTargets) copy.batchKillTargets.add(kt)
    copy.batchHadKillAllSubagents = this.batchHadKillAllSubagents
    copy.batchUnconfirmedArbCount = this.batchUnconfirmedArbCount
    copy.batchDeclaredSubagent = this.batchDeclaredSubagent
    for (const sm of this.batchSubagentMetas) copy.batchSubagentMetas.push({ ...sm })
    copy.batchSawError = this.batchSawError
    copy.batchSawUnattributedError = this.batchSawUnattributedError
    copy.batchRemainingGenericCount = this.batchRemainingGenericCount
    for (const ts of this.pendingTentativeSubagents) copy.pendingTentativeSubagents.push({ ...ts })
    for (const ls of this.pendingTentativeListSnapshots) {
      copy.pendingTentativeListSnapshots.push({ ...ls, ...(ls.rows ? { rows: ls.rows.map(r => ({ ...r })) } : {}) })
    }
    for (const tk of this.pendingTentativeKills) {
      copy.pendingTentativeKills.push({ ...tk, targets: [...tk.targets] })
    }
    for (const [k, v] of Object.entries(this.subagentHintsById)) copy.subagentHintsById[k] = { ...v }
    for (const [k, v] of this.recentSummaries) copy.recentSummaries.set(k, v)
    for (const [k, v] of this.recentDaemons) copy.recentDaemons.set(k, v)
    copy.ingestedCount = this.ingestedCount
    return copy
  }

  private takePendingKillCall(content: string, status?: string): PendingToolCallMeta | undefined {
    const head = this.pendingToolCalls[0]
    if (!head) return undefined
    const bodyStart = stripGenericTimestamps(content)
    // Never attribute file-reader output (e.g. "File: previously killed job-1" or "File content of ...") to a pending kill call!
    if (UNAMBIGUOUS_FILE_BODY_RE.test(bodyStart)) {
      const nonKillIdx = this.pendingToolCalls.findIndex(c => !c.killTargets?.length && !c.killAllSubagents)
      if (nonKillIdx >= 0) this.pendingToolCalls.splice(nonKillIdx, 1)
      return undefined
    }
    const isKillError = status === 'ERROR' || isToolErrorText(bodyStart)
    const isExplicitKillConfirm = EXPLICIT_KILL_CONFIRM_RE.test(bodyStart)
    const looksLikeKillReceipt = isKillError || isExplicitKillConfirm
    // First: if content explicitly looks like a kill receipt/error naming a pending kill target,
    // match that kill call even if an earlier view_file hasn't returned yet (handles out-of-order returns!).
    if (looksLikeKillReceipt) {
      const byTarget = this.pendingToolCalls.findIndex(c =>
        (c.killTargets?.length || c.killAllSubagents)
        && (c.killTargets?.some(tid => contentMentionsTaskId(bodyStart, tid)) ?? false))
      if (byTarget >= 0) return this.pendingToolCalls.splice(byTarget, 1)[0]
      // Only attribute a non-ID-bearing error/confirmation to a pending kill call when head IS a kill call
      // (or no non-kill tool precedes it) — otherwise a view_file returning "Permission denied" would steal
      // a subsequent real "Killed task <id>" call!
      if (head.killTargets?.length || head.killAllSubagents) {
        return this.pendingToolCalls.shift()
      }
      if (!isKillError && isExplicitKillConfirm) {
        const anyKillIdx = this.pendingToolCalls.findIndex(c => Boolean(c.killTargets?.length || c.killAllSubagents))
        if (anyKillIdx >= 0) return this.pendingToolCalls.splice(anyKillIdx, 1)[0]
      }
    }
    // Never intercept or steal structured list/subagent/bg-launch outputs (e.g. "No background tasks are currently running.")
    // before their dedicated handlers below run!
    const looksLikeStructuredNonKill = bodyStart.includes('No background tasks are currently running.')
      || (bodyStart.startsWith('You have ') && RUNNING_LIST_RE.test(bodyStart))
      || bodyStart.startsWith('Created the following subagent:')
      || bodyStart.startsWith('Tool is running as a background task')
    if (looksLikeStructuredNonKill) return undefined
    // Second: if head IS a kill call, consume it ONLY if content does NOT clearly belong to a remaining arbitrary-text tool
    // and content actually looks like a kill receipt (never consume a kill call or steal a manage_task(list)/subagent slot!).
    if (head.killTargets?.length || head.killAllSubagents) {
      const arbIdx = this.pendingToolCalls.findIndex(c => AgyBackgroundWorkTracker.isArbitraryTextToolName(c.name))
      if (arbIdx > 0) {
        this.pendingToolCalls.splice(arbIdx, 1)
        return undefined
      }
      return looksLikeKillReceipt ? this.pendingToolCalls.shift() : undefined
    }
    // Third: head is an unrelated arbitrary-text tool (e.g. view_file whose file body happens to mention "job-1")
    // and content did NOT look like a kill receipt -> consume the unrelated head cleanly.
    if (AgyBackgroundWorkTracker.isArbitraryTextToolName(head.name)) {
      this.pendingToolCalls.shift()
      return undefined
    }
    return undefined
  }

  private takePendingManageTaskListCall(): PendingToolCallMeta | undefined {
    // Only manage_task with Action === 'list' (never Action === 'status' or 'kill') may emit an empty-list snapshot!
    const idx = this.pendingToolCalls.findIndex(c =>
      (c.name === 'manage_task' || c.name === 'default_api:manage_task') && c.action === 'list')
    if (idx >= 0) return this.pendingToolCalls.splice(idx, 1)[0]
    return undefined
  }

  ingest(record: StepLogRecord, recordIndex = this.ingestedCount): void {
    this.ingestedCount = Math.max(this.ingestedCount + 1, recordIndex + 1)
    const createdAt = typeof record.created_at === 'string' ? (Date.parse(record.created_at) || Date.now()) : Date.now()

    if (record.type === 'USER_INPUT') {
      this.latestTurnIndex += 1
      this.pendingToolCalls.length = 0
      this.batchKillTargets.clear()
      this.batchHadKillAllSubagents = false
      this.batchUnconfirmedArbCount = 0
      this.batchDeclaredSubagent = false
      this.batchSubagentMetas.length = 0
      this.batchSawError = false
      this.batchSawUnattributedError = false
      this.batchRemainingGenericCount = 0
      this.pendingTentativeSubagents.length = 0
      this.pendingTentativeListSnapshots.length = 0
      this.pendingTentativeKills.length = 0
    } else if (this.latestTurnIndex === 0 && record.type === 'SYSTEM_MESSAGE' && record.step_index === 0) {
      this.latestTurnIndex = 1
    }

    if (record.type === 'PLANNER_RESPONSE') {
      const activeTurn = Math.max(1, this.latestTurnIndex)
      const prevPlanner = this.lastPlannerRecordIndexByTurn.get(activeTurn)
      if (prevPlanner === undefined || recordIndex > prevPlanner) {
        this.lastPlannerRecordIndexByTurn.set(activeTurn, recordIndex)
      }
    }

    if (record.type === 'PLANNER_RESPONSE' && Array.isArray(record.tool_calls) && record.tool_calls.length > 0) {
      // A new PLANNER_RESPONSE starts a fresh tool_calls batch; clear any unmatched remnants from a prior interrupted batch.
      this.pendingToolCalls.length = 0
      this.batchKillTargets.clear()
      this.batchHadKillAllSubagents = false
      this.batchUnconfirmedArbCount = 0
      this.batchDeclaredSubagent = false
      this.batchSubagentMetas.length = 0
      this.batchSawError = false
      this.batchSawUnattributedError = false
      this.batchRemainingGenericCount = record.tool_calls.length
      this.pendingTentativeSubagents.length = 0
      this.pendingTentativeListSnapshots.length = 0
      this.pendingTentativeKills.length = 0
      for (const tc of record.tool_calls) {
        if (!tc || typeof tc !== 'object') continue
        const call = tc as { name?: string; args?: Record<string, unknown> }
        const name = typeof call.name === 'string' ? call.name : ''
        if (!name) continue

        if (name === 'run_command' && call.args) {
          const cmd = unquoteArg(call.args.CommandLine)
          const sum = unquoteArg(call.args.toolSummary)
          const isDaemon = isTruthyArg(call.args.IsDaemon)
          if (cmd) {
            if (sum) this.recentSummaries.set(cmd, sum)
            this.recentDaemons.set(cmd, isDaemon)
          }
          this.pendingToolCalls.push({ name, command: cmd, summary: sum || null, isDaemon })
        } else if (name === 'schedule' && call.args) {
          const isDaemon = isTruthyArg(call.args.IsDaemon)
          const prompt = unquoteArg(call.args.Prompt)
          const dur = unquoteArg(call.args.DurationSeconds)
          const cron = unquoteArg(call.args.CronExpression)
          const cmd = cron ? `Cron(${cron}): ${prompt}` : `Timer(${dur}s): ${prompt}`
          const sum = cron ? `定时任务 (${cron})` : `定时器 (${dur}s)`
          this.pendingToolCalls.push({ name, command: cmd, summary: sum, isDaemon })
        } else if (name === 'run_workflow' && call.args) {
          const desc = unquoteArg(call.args.Description)
          this.pendingToolCalls.push({ name, command: desc || 'workflow', summary: desc || 'Workflow', isDaemon: false })
        } else if ((name === 'invoke_subagent' || name === 'default_api:invoke_subagent') && call.args) {
          const subMeta: PendingToolCallMeta = {
            name,
            command: unquoteArg(call.args.Role) || unquoteArg(call.args.TypeName) || 'subagent',
            summary: unquoteArg(call.args.Role) || unquoteArg(call.args.TypeName) || null,
            isDaemon: false,
            role: unquoteArg(call.args.Role),
            typeName: unquoteArg(call.args.TypeName),
          }
          this.batchDeclaredSubagent = true
          this.batchSubagentMetas.push({ ...subMeta })
          this.pendingToolCalls.push(subMeta)
        } else if ((name === 'manage_task' || name === 'default_api:manage_task') && call.args) {
          const action = unquoteArg(call.args.Action ?? call.args.action).toLowerCase()
          if (action === 'kill') {
            const shortId = normalizeTaskShortId(unquoteArg(call.args.TaskId))
            if (shortId) this.batchKillTargets.add(shortId)
            this.pendingToolCalls.push({ name, action, command: '', summary: null, isDaemon: false, ...(shortId ? { killTargets: [shortId] } : {}) })
          } else {
            this.pendingToolCalls.push({ name, action, command: '', summary: null, isDaemon: false })
          }
        } else if (name === 'manage_subagents' && call.args) {
          const action = unquoteArg(call.args.Action)
          if (action === 'kill_all') {
            this.batchHadKillAllSubagents = true
            this.pendingToolCalls.push({ name, command: '', summary: null, isDaemon: false, killAllSubagents: true })
          } else if (action === 'kill') {
            const rawIds = call.args.ConversationIds
            const idList = Array.isArray(rawIds)
              ? rawIds.map(v => unquoteArg(v)).filter(Boolean)
              : typeof rawIds === 'string'
                ? [...rawIds.matchAll(/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/gi)].map(m => m[0])
                : []
            for (const cid of idList) this.batchKillTargets.add(`subagent:${cid}`)
            this.pendingToolCalls.push({
              name, command: '', summary: null, isDaemon: false,
              ...(idList.length > 0 ? { killTargets: idList.map(cid => `subagent:${cid}`) } : {}),
            })
          } else {
            this.pendingToolCalls.push({ name, command: '', summary: null, isDaemon: false })
          }
        } else if (name === 'swarm' && call.args) {
          const action = unquoteArg(call.args.Action ?? call.args.action)
          const workerName = unquoteArg(call.args.Name ?? call.args.name)
          if (action === 'add' && workerName) {
            const id = `swarm:${workerName}`
            this.setItem({
              id,
              kind: 'swarm',
              title: `Swarm · ${workerName}`,
              command: unquoteArg(call.args.Brief ?? call.args.brief) || workerName,
              logPath: '',
              startedAt: createdAt,
              status: 'running',
              isDaemon: false,
              turnIndex: Math.max(1, this.latestTurnIndex),
            })
            this.pendingToolCalls.push({ name, command: '', summary: null, isDaemon: false })
          } else if (action === 'kill' && workerName) {
            this.batchKillTargets.add(`swarm:${workerName}`)
            this.pendingToolCalls.push({ name, command: '', summary: null, isDaemon: false, killTargets: [`swarm:${workerName}`] })
          } else {
            this.pendingToolCalls.push({ name, command: '', summary: null, isDaemon: false })
          }
        } else {
          this.batchUnconfirmedArbCount += 1
          this.pendingToolCalls.push({ name, command: '', summary: null, isDaemon: false })
        }
      }
    }

    const content = typeof record.content === 'string' ? record.content : ''
    if (!content) return

    const eventTime = (record.type === 'SYSTEM_MESSAGE' ? extractEmbeddedTimestamp(content) : undefined) ?? createdAt

    // Only GENERIC tool-return records may launch background tasks, create subagents, or confirm kills/lists.
    // Never parse USER_INPUT, PLANNER_RESPONSE, or file-read prose (e.g. view_file quoting docs) as live tool launches/clears!
    if (record.type === 'GENERIC') {
      if (this.batchRemainingGenericCount > 0) this.batchRemainingGenericCount -= 1
      const trimmedStart = stripGenericTimestamps(content)
      const isFileBody = UNAMBIGUOUS_FILE_BODY_RE.test(trimmedStart)
      // Explicit file-reader output ("File: ...", "Showing lines ...", "Error reading file ...") unambiguously
      // consumes one pending arbitrary-text tool call and decrements batchUnconfirmedArbCount!
      // Note: generic "No such file or directory" (especially with status=ERROR) is NOT exclusive to file readers
      // and is classified below as an error so a failing list_tasks cannot be mistaken for view_file!
      if (isFileBody) {
        const arbIdx = this.pendingToolCalls.findIndex(c => AgyBackgroundWorkTracker.isArbitraryTextToolName(c.name))
        if (arbIdx >= 0) this.pendingToolCalls.splice(arbIdx, 1)
        if (this.batchUnconfirmedArbCount > 0) this.batchUnconfirmedArbCount -= 1
        this.commitPendingTentativeBatchEffectsIfSafe()
        return
      }
      const isErrorReturn = record.status === 'ERROR' || isToolErrorText(trimmedStart)
      if (isErrorReturn) {
        this.batchSawError = true
        const revokedNamedTarget = this.revokeFailedKillTargetsFromText(trimmedStart)
        if (!revokedNamedTarget) {
          // Unattributed error (not scoped to a specific named kill target) taints speculative subagents, lists, and kills!
          this.batchSawUnattributedError = true
          this.pendingTentativeSubagents.length = 0
          this.pendingTentativeListSnapshots.length = 0
          if (this.batchUnconfirmedArbCount > 0) {
            this.pendingTentativeKills.length = 0
          }
        }
      }
      const unconfirmedArb = this.batchUnconfirmedArbCount > 0
      const ambiguousMixedBatch = this.batchSawUnattributedError && unconfirmedArb
      const hadPendingToolsBeforeRecord = this.pendingToolCalls.length > 0
      const headBeforeRecord = this.pendingToolCalls[0]
      const hasUnconsumedArb = this.hasUnconsumedArbitraryTextTool()
      const headIsNonBgNonList = Boolean(
        headBeforeRecord
        && !BG_LAUNCH_TOOL_NAMES.has(headBeforeRecord.name)
        && headBeforeRecord.name !== 'invoke_subagent'
        && headBeforeRecord.name !== 'default_api:invoke_subagent'
        && headBeforeRecord.name !== 'manage_task'
        && headBeforeRecord.name !== 'default_api:manage_task'
        && !headBeforeRecord.killTargets?.length
        && !headBeforeRecord.killAllSubagents,
      )
      const hasPendingBgLaunch = this.pendingToolCalls.some(c => BG_LAUNCH_TOOL_NAMES.has(c.name))
      const mStart = trimmedStart.startsWith('Tool is running as a background task') ? START_BG_ID_RE.exec(trimmedStart) : null
      const startDesc = mStart ? (START_BG_DESC_RE.exec(content)?.[1]?.trim() ?? '') : ''
      // While ANY arbitrary-text tool (e.g. view_file) remains unconsumed in this batch, ONLY an authentic
      // status === 'RUNNING' record may launch a background task (real Antigravity background launches ALWAYS set status: 'RUNNING',
      // whereas file-read prose NEVER does — even if the file quotes matching Task Description + file:// log URI!).
      const authenticBgLaunch = Boolean(
        mStart && (hasPendingBgLaunch || !hadPendingToolsBeforeRecord)
        && (!hasUnconsumedArb || record.status === 'RUNNING'),
      )
      if (authenticBgLaunch && mStart) {
        const rawId = mStart[1]!.trim()
        const desc = startDesc
        const logPath = normalizeLogPath(START_BG_LOG_RE.exec(content)?.[1])
        const shortId = normalizeTaskShortId(rawId, logPath)
        const matchedCall = this.takeMatchingLaunchCall(desc)
        const toolName = matchedCall?.name ?? ''
        const cmd = desc || matchedCall?.command || shortId
        const matchedSummary = matchedCall?.summary ?? this.recentSummaries.get(cmd) ?? null
        const isDaemon = matchedCall !== undefined
          ? matchedCall.isDaemon
          : (this.recentDaemons.get(cmd) ?? false)
        const kind = classifyBgTaskKind(desc, toolName)
        this.setItem({
          id: shortId,
          kind,
          title: matchedSummary,
          command: cmd,
          logPath,
          startedAt: createdAt,
          status: 'running',
          isDaemon,
          turnIndex: Math.max(1, this.latestTurnIndex),
        })
        return
      }

      const hasPendingSubagent = this.pendingToolCalls.some(c => c.name === 'invoke_subagent' || c.name === 'default_api:invoke_subagent')
      const mSub = trimmedStart.startsWith('Created the following subagent:') ? SUBAGENT_CREATED_RE.exec(content) : null
      if (
        mSub?.[1]
        && (hasPendingSubagent || this.batchDeclaredSubagent || !hadPendingToolsBeforeRecord)
      ) {
        const matchedCall = this.takePendingSubagentCall() ?? this.batchSubagentMetas.shift()
        let cid = ''
        let logPath = ''
        try {
          const parsed = JSON.parse(mSub[1]) as { conversationId?: string; logAbsoluteUri?: string }
          cid = typeof parsed.conversationId === 'string' ? parsed.conversationId.trim() : ''
          logPath = normalizeLogPath(parsed.logAbsoluteUri)
        } catch {
          cid = /"conversationId"\s*:\s*"([0-9a-f-]{8,64})"/i.exec(content)?.[1] ?? ''
        }
        if (cid) {
          const title = matchedCall?.role || matchedCall?.typeName || matchedCall?.summary || `Subagent ${cid.slice(0, 8)}`
          const id = `subagent:${cid}`
          const subItem: AgyBackgroundWorkItem = {
            id,
            kind: 'subagent',
            title,
            command: title,
            logPath,
            startedAt: createdAt,
            status: 'running',
            isDaemon: false,
            subagentConversationId: cid,
            turnIndex: Math.max(1, this.latestTurnIndex),
          }
          // ALWAYS save hint metadata across all 4 declaration/return permutations (even if an earlier
          // unattributed error shifted pendingToolCalls or set batchSawError!) so a subsequent
          // authoritative SYSTEM_MESSAGE [Message] sender=<cid> can rescue the real subagent!
          this.subagentHintsById[id] = { ...subItem }
          if (!ambiguousMixedBatch && (hasPendingSubagent || !hadPendingToolsBeforeRecord)) {
            if (this.hasUnconsumedArbitraryTextTool()) {
              if (!this.batchSawError) this.pendingTentativeSubagents.push(subItem)
            } else {
              this.setItem(subItem)
            }
          }
        }
        return
      }

      const pendingKill = this.takePendingKillCall(content, record.status)
      if (pendingKill) {
        const killFailed = isErrorReturn
        if (!killFailed && !ambiguousMixedBatch) {
          const allowedTargets = (pendingKill.killTargets ?? []).filter(tid => this.batchKillTargets.has(tid))
          const allowedKillAll = Boolean(pendingKill.killAllSubagents && this.batchHadKillAllSubagents)
          if (allowedTargets.length > 0 || allowedKillAll) {
            const killEntry = {
              targets: allowedTargets,
              killAllSubagents: allowedKillAll,
              createdAt,
              recordIndex,
            }
            // If an arbitrary-text tool is still unconfirmed (e.g. File: README hasn't arrived yet), defer instead of
            // committing or dropping, so a later File: README can cleanly re-evaluate and commit valid targets!
            const mustDefer = (this.batchSawError && unconfirmedArb) || (this.hasUnconsumedArbitraryTextTool() && this.batchRemainingGenericCount > 0)
            if (mustDefer) {
              this.pendingTentativeKills.push(killEntry)
            } else {
              this.applyKillEntry(killEntry)
            }
          }
        } else if (killFailed) {
          const remainingArb = this.hasUnconsumedArbitraryTextTool()
          for (const targetId of pendingKill.killTargets ?? []) {
            if (!remainingArb || contentMentionsTaskId(trimmedStart, targetId)) {
              this.batchKillTargets.delete(targetId)
            }
          }
          if (pendingKill.killAllSubagents && !remainingArb) {
            this.batchHadKillAllSubagents = false
          }
          this.commitPendingTentativeBatchEffectsIfSafe()
        }
        return
      } else if (
        !isErrorReturn
        && !ambiguousMixedBatch
        && EXPLICIT_KILL_CONFIRM_RE.test(trimmedStart)
        && (this.batchKillTargets.size > 0 || this.batchHadKillAllSubagents)
      ) {
        const matchedTargets: string[] = []
        for (const item of this.items.values()) {
          const allowedByBatch = this.batchKillTargets.has(item.id)
            || (this.batchHadKillAllSubagents && item.kind === 'subagent')
          if (item.status === 'running' && allowedByBatch && contentMentionsTaskId(trimmedStart, item.id)) {
            matchedTargets.push(item.id)
          }
        }
        if (matchedTargets.length > 0) {
          const killEntry = { targets: matchedTargets, killAllSubagents: false, createdAt, recordIndex }
          const mustDefer = (this.batchSawError && unconfirmedArb) || (this.hasUnconsumedArbitraryTextTool() && this.batchRemainingGenericCount > 0)
          if (mustDefer) {
            this.pendingTentativeKills.push(killEntry)
          } else {
            this.applyKillEntry(killEntry)
          }
        }
        return
      }

      // 3. Explicit "No background tasks are currently running." — blocked on unattributed error + unconfirmed arb,
      //    deferred while arb is unconfirmed (so a later File: README cleanly resolves named-kill-error batches!).
      if (!ambiguousMixedBatch && trimmedStart.includes('No background tasks are currently running.')) {
        const hasPendingList = this.pendingToolCalls.some(c =>
          (c.name === 'manage_task' || c.name === 'default_api:manage_task') && c.action === 'list')
        const mustDeferList = hasUnconsumedArb || (this.batchSawError && unconfirmedArb)
        if (!mustDeferList) {
          const matchedManageTask = !headIsNonBgNonList ? this.takePendingManageTaskListCall() : undefined
          const allowEmptySnapshot = matchedManageTask !== undefined
            || (!hadPendingToolsBeforeRecord && trimmedStart.trim() === 'No background tasks are currently running.')
          if (allowEmptySnapshot) {
            this.applyListSnapshot({ createdAt, recordIndex })
            return
          }
        } else if (hasPendingList && !this.batchSawUnattributedError) {
          this.takePendingManageTaskListCall()
          this.pendingTentativeListSnapshots.push({ createdAt, recordIndex })
          return
        }
      }

      // 4. Explicit running task snapshot from manage_task(Action=list) — same defer/resolve discipline!
      const mList = trimmedStart.startsWith('You have ') ? RUNNING_LIST_RE.exec(trimmedStart) : null
      if (!ambiguousMixedBatch && mList?.[1]) {
        const hasPendingList = this.pendingToolCalls.some(c =>
          (c.name === 'manage_task' || c.name === 'default_api:manage_task') && c.action === 'list')
        const mustDeferList = hasUnconsumedArb || (this.batchSawError && unconfirmedArb)
        if (!mustDeferList) {
          const matchedManageTask = !headIsNonBgNonList ? this.takePendingManageTaskListCall() : undefined
          if (matchedManageTask !== undefined || !hadPendingToolsBeforeRecord) {
            try {
              const parsed = JSON.parse(mList[1]) as Array<Record<string, unknown>>
              this.applyListSnapshot({ createdAt, recordIndex, rows: parsed })
            } catch {
              // Ignore malformed JSON list
            }
            return
          }
        } else if (hasPendingList && !this.batchSawUnattributedError) {
          try {
            const parsed = JSON.parse(mList[1]) as Array<Record<string, unknown>>
            this.takePendingManageTaskListCall()
            this.pendingTentativeListSnapshots.push({ createdAt, recordIndex, rows: parsed })
          } catch {
            // Ignore malformed JSON list
          }
          return
        }
      }
      // Consume unmatched positional head (e.g. synchronous run_command / clean view_file / manage_task status)
      // so subsequent GENERIC records align and deferred batch effects settle cleanly!
      if (headBeforeRecord && this.pendingToolCalls[0] === headBeforeRecord && !headBeforeRecord.killTargets?.length && !headBeforeRecord.killAllSubagents) {
        this.pendingToolCalls.shift()
        this.commitPendingTentativeBatchEffectsIfSafe()
      } else if (!isErrorReturn && (this.pendingTentativeSubagents.length > 0 || this.pendingTentativeListSnapshots.length > 0 || this.pendingTentativeKills.length > 0)) {
        const arbIdx = this.pendingToolCalls.findIndex(c => AgyBackgroundWorkTracker.isArbitraryTextToolName(c.name))
        if (arbIdx >= 0) {
          this.pendingToolCalls.splice(arbIdx, 1)
          this.commitPendingTentativeBatchEffectsIfSafe()
        }
      } else {
        this.commitPendingTentativeBatchEffectsIfSafe()
      }
      return
    }

    if (record.type !== 'SYSTEM_MESSAGE') return

    // 5. Task completion / cancellation / failure notifications
    FINISH_BG_RE.lastIndex = 0
    let m: RegExpExecArray | null
    while ((m = FINISH_BG_RE.exec(content)) !== null) {
      const shortId = normalizeTaskShortId(m[1]!)
      const existing = this.items.get(shortId)
      if (existing) {
        const segment = sliceTaskReceiptSegment(content, m.index, m[0].length)
        const nonZeroExit = NON_ZERO_EXIT_RE.test(segment)
        existing.status = nonZeroExit ? 'failed' : 'completed'
        existing.reason = nonZeroExit ? 'task_failed' : 'completed'
        existing.killedByAgent = false
        existing.endedAt = eventTime
        existing.endedRecordIndex = recordIndex
        if (this.latestTurnIndex > existing.turnIndex) {
          this.recordLateCrossTurn(recordIndex, existing)
        }
      }
    }

    CANCEL_BG_RE.lastIndex = 0
    while ((m = CANCEL_BG_RE.exec(content)) !== null) {
      const shortId = normalizeTaskShortId(m[1]!)
      const existing = this.items.get(shortId)
      if (existing) {
        const segment = sliceTaskReceiptSegment(content, m.index, m[0].length).toLowerCase()
        if (/server[_ ]restart|engine[_ ]restart/.test(segment)) {
          existing.status = 'interrupted'
          existing.reason = 'server_restart'
          existing.killedByAgent = false
          existing.endedAt = eventTime
          existing.endedRecordIndex = recordIndex
        } else if (/user[_ ]force[_ ]cancell?ation|user[_ ]cancel/.test(segment)) {
          existing.status = 'canceled'
          existing.reason = 'user_force_cancellation'
          existing.killedByAgent = false
          existing.endedAt = eventTime
          existing.endedRecordIndex = recordIndex
        } else {
          existing.status = 'canceled'
          existing.reason = 'task_canceled'
          if (!existing.killedByAgent) {
            existing.endedAt = eventTime
            existing.endedRecordIndex = recordIndex
          } else {
            existing.endedAt = existing.endedAt ?? eventTime
            existing.endedRecordIndex = existing.endedRecordIndex ?? recordIndex
          }
        }
        if (this.latestTurnIndex > existing.turnIndex && !existing.killedByAgent) {
          this.recordLateCrossTurn(recordIndex, existing)
        }
      }
    }

    EXIT_BG_RE.lastIndex = 0
    while ((m = EXIT_BG_RE.exec(content)) !== null) {
      const shortId = normalizeTaskShortId(m[1]!)
      const existing = this.items.get(shortId)
      if (existing) {
        existing.status = 'failed'
        existing.reason = 'task_failed'
        existing.killedByAgent = false
        existing.endedAt = eventTime
        existing.endedRecordIndex = recordIndex
        if (this.latestTurnIndex > existing.turnIndex) {
          this.recordLateCrossTurn(recordIndex, existing)
        }
      }
    }

    // 6. Subagent message delivery (check progress/input-needed FIRST, guard negated failure phrases)
    SUBAGENT_SENDER_RE.lastIndex = 0
    while ((m = SUBAGENT_SENDER_RE.exec(content)) !== null) {
      const cid = m[1]!
      const subKey = `subagent:${cid}`
      const tentativeIdx = this.pendingTentativeSubagents.findIndex(item => item.id === subKey)
      if (tentativeIdx >= 0) {
        const [promoted] = this.pendingTentativeSubagents.splice(tentativeIdx, 1)
        if (promoted) this.setItem(promoted)
      } else if (!this.items.has(subKey)) {
        // Authoritative runtime SYSTEM_MESSAGE from a real subagent UUID: rescue from saved creation hint
        // (even if an unrelated view_file ERROR in the same batch previously discarded the tentative creation)!
        const hint = this.subagentHintsById[subKey]
        if (hint) {
          this.setItem({ ...hint, status: 'running' })
        }
      }
      const existing = this.items.get(subKey)
      if (existing && existing.status === 'running') {
        const msgSlice = sliceSubagentMessageSegment(content, m.index, m[0].length)
        const looksNonNegatedFailure = hasNonNegatedFailureClause(msgSlice)
        const looksProgressOrQuestion = isSubagentInterimOrQuestion(msgSlice)
        // Explicit non-negated failure MUST take precedence over waiting/progress phrases
        // (e.g. "The operation failed while waiting for approval." -> failed, NOT running!).
        if (looksNonNegatedFailure) {
          existing.status = 'failed'
          existing.reason = 'task_failed'
          existing.endedAt = eventTime
          if (this.latestTurnIndex > existing.turnIndex) {
            this.recordLateCrossTurn(recordIndex, existing)
          }
        } else if (looksProgressOrQuestion) {
          // Interim progress update or question needing input — keep running!
        } else {
          existing.status = 'completed'
          existing.reason = 'completed'
          existing.endedAt = eventTime
          if (this.latestTurnIndex > existing.turnIndex) {
            this.recordLateCrossTurn(recordIndex, existing)
          }
        }
      }
    }

    // 7. Server restart / user force cancellation notice
    const mNotice = RESTART_NOTICE_RE.exec(content)
    if (mNotice?.[1]) {
      const rawReason = mNotice[1].trim().toLowerCase()
      const reason: 'server_restart' | 'user_force_cancellation' | 'engine_restarted' =
        rawReason.includes('user force') || rawReason.includes('user cancel')
          ? 'user_force_cancellation'
          : rawReason.includes('server restart')
            ? 'server_restart'
            : 'engine_restarted'
      const nextStatus: AgyBackgroundWorkStatus = reason === 'user_force_cancellation' ? 'canceled' : 'interrupted'
      this.lastRestartNoticeAt = eventTime
      this.lastRestartNoticeReason = reason
      if (reason === 'user_force_cancellation' && this.latestTurnIndex >= 1) {
        this.userForceCancelByTurn.set(this.latestTurnIndex, { time: eventTime, recordIndex })
      }
      for (const item of this.items.values()) {
        const canUpgradeNonAgentCancel = item.status === 'canceled'
          && item.reason === 'task_canceled'
          && !item.killedByAgent
          && (reason === 'user_force_cancellation'
            ? item.turnIndex === this.latestTurnIndex
            : item.turnIndex >= Math.max(1, this.latestTurnIndex - 1))
        if (item.status === 'running' || canUpgradeNonAgentCancel) {
          item.status = nextStatus
          item.reason = reason
          item.killedByAgent = false
          item.endedAt = item.endedAt ?? eventTime
          item.endedRecordIndex = item.endedRecordIndex ?? recordIndex
          if (this.latestTurnIndex > item.turnIndex) {
            this.recordLateCrossTurn(recordIndex, item)
          }
        }
      }
    }
  }

  /**
   * Returns true if a subsequent PLANNER_RESPONSE in `turnIndex` occurred after `item` ended.
   */
  hasPlannerContinuationAfter(item: AgyBackgroundWorkItem, turnIndex = item.turnIndex): boolean {
    if (item.endedRecordIndex === undefined) return false
    const lastPlanner = this.lastPlannerRecordIndexByTurn.get(turnIndex)
    return lastPlanner !== undefined && lastPlanner > item.endedRecordIndex
  }

  /**
   * Returns true if `item` should interrupt turn `turnIndex` (i.e., turn cannot be classified as cleanly completed).
   * Task-local explicit agent kills (`manage_task(kill)` / `manage_subagents(kill)` / `swarm(kill)`) followed by
   * continued planner work in the same turn do NOT interrupt the turn.
   */
  isItemInterruptingTurn(item: AgyBackgroundWorkItem, turnIndex = item.turnIndex): boolean {
    if (item.isDaemon) return false
    if (item.status === 'interrupted' || item.status === 'running') return true
    if (item.status !== 'canceled') return false
    if (item.reason === 'server_restart' || item.reason === 'engine_restarted') return true
    if ((item.killedByAgent || item.reason === 'user_force_cancellation') && this.hasPlannerContinuationAfter(item, turnIndex)) {
      return false
    }
    return true
  }

  activeNonDaemonItems(): AgyBackgroundWorkItem[] {
    const out: AgyBackgroundWorkItem[] = []
    for (const item of this.items.values()) {
      if (item.status === 'running' && !item.isDaemon) out.push(item)
    }
    return out
  }

  allRunningItems(): AgyBackgroundWorkItem[] {
    const out: AgyBackgroundWorkItem[] = []
    for (const item of this.items.values()) {
      if (item.status === 'running') out.push(item)
    }
    return out
  }

  latestTurnInterruptedItems(): AgyBackgroundWorkItem[] {
    const out: AgyBackgroundWorkItem[] = []
    for (const item of this.items.values()) {
      if (
        (item.status === 'interrupted' || item.status === 'canceled')
        && !item.isDaemon
        && item.turnIndex >= Math.max(1, this.latestTurnIndex - 1)
        && this.isItemInterruptingTurn(item)
      ) {
        out.push(item)
      }
    }
    return out
  }

  /**
   * Returns whether turn `turnIndex` (1-based) had non-daemon background work
   * that interrupted the turn (including via late cross-turn receipts!) or was
   * stopped by user force-cancellation or left dangling without ever completing.
   */
  turnInterruptionSummary(turnIndex: number): {
    interrupted: boolean
    outcome?: 'interrupted' | 'user_aborted'
    endedAt?: number
    reason?: AgyBackgroundEndReason
  } {
    const ids = this.itemsByTurn.get(turnIndex)
    let hasEngineOrUnknownInterrupt = false
    let hasUserForceCancel = false
    let earliestEndedAt: number | undefined
    let dominantReason: AgyBackgroundEndReason | undefined
    if (ids && ids.size > 0) {
      for (const id of ids) {
        const item = this.items.get(id)
        if (!item || !this.isItemInterruptingTurn(item, turnIndex)) continue
        if (item.reason === 'user_force_cancellation') {
          hasUserForceCancel = true
        } else {
          hasEngineOrUnknownInterrupt = true
        }
        if (typeof item.endedAt === 'number' && Number.isFinite(item.endedAt)) {
          if (earliestEndedAt === undefined || item.endedAt < earliestEndedAt) {
            earliestEndedAt = item.endedAt
          }
        }
        if (item.reason === 'server_restart' || item.reason === 'engine_restarted') {
          dominantReason = item.reason
        } else if (!dominantReason && item.reason) {
          dominantReason = item.reason
        }
      }
    }
    const turnForceCancel = this.userForceCancelByTurn.get(turnIndex)
    if (turnForceCancel) {
      const lastPlanner = this.lastPlannerRecordIndexByTurn.get(turnIndex)
      if (lastPlanner === undefined || lastPlanner <= turnForceCancel.recordIndex) {
        hasUserForceCancel = true
        if (Number.isFinite(turnForceCancel.time) && (earliestEndedAt === undefined || turnForceCancel.time < earliestEndedAt)) {
          earliestEndedAt = turnForceCancel.time
        }
        if (!dominantReason) dominantReason = 'user_force_cancellation'
      }
    }
    if (!hasEngineOrUnknownInterrupt && !hasUserForceCancel) return { interrupted: false }
    const outcome: 'interrupted' | 'user_aborted' =
      hasUserForceCancel && !hasEngineOrUnknownInterrupt ? 'user_aborted' : 'interrupted'
    return {
      interrupted: true,
      outcome,
      ...(earliestEndedAt !== undefined ? { endedAt: earliestEndedAt } : {}),
      ...(dominantReason !== undefined ? { reason: dominantReason } : {}),
    }
  }

  hasCrossTurnLateInterruption(): boolean {
    return this.lateCrossTurnEvents.length > 0
  }

  earliestLateAffectedTurnSince(fromRecordIndex: number): number | undefined {
    let earliest: number | undefined
    for (const ev of this.lateCrossTurnEvents) {
      if (ev.recordIndex >= fromRecordIndex) {
        if (earliest === undefined || ev.affectedTurn < earliest) earliest = ev.affectedTurn
      }
    }
    return earliest
  }

  snapshot(): AgyBackgroundScanResult {
    const items = new Map<string, AgyBackgroundWorkItem>()
    for (const [id, item] of this.items) {
      const foregroundSettled = Boolean(item.killedByAgent && !this.isItemInterruptingTurn(item))
      items.set(id, foregroundSettled ? { ...item, foregroundSettled: true } : { ...item })
    }
    return {
      items,
      latestTurnIndex: this.latestTurnIndex,
      ...(this.lastRestartNoticeAt !== undefined ? { lastRestartNoticeAt: this.lastRestartNoticeAt } : {}),
      ...(this.lastRestartNoticeReason !== undefined ? { lastRestartNoticeReason: this.lastRestartNoticeReason } : {}),
    }
  }
}

export function scanAntigravityBackgroundWork(records: readonly StepLogRecord[]): AgyBackgroundScanResult {
  const tracker = new AgyBackgroundWorkTracker()
  for (let i = 0; i < records.length; i++) {
    tracker.ingest(records[i]!, i)
  }
  return tracker.snapshot()
}

export function scanAllTurnsBackgroundWork(records: readonly StepLogRecord[]): AgyBackgroundWorkTracker {
  const tracker = new AgyBackgroundWorkTracker()
  for (let i = 0; i < records.length; i++) {
    tracker.ingest(records[i]!, i)
  }
  return tracker
}
