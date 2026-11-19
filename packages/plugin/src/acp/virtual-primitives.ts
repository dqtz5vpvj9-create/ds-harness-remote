import { promises as fs } from 'node:fs'
import { homedir } from 'node:os'
import { basename, dirname, isAbsolute, join, resolve } from 'node:path'
import type { AcpCatalogBackend } from './virtual-catalog.js'
import { acpBackendLabel, acpBackendProvider, createAcpWorkspaceView } from './virtual-catalog.js'
import type { AcpGoalState, AcpGoalStatus, AcpPromptSubmission, AcpSessionState, JsonRecord, NativeEvent } from './virtual-contract.js'
import {
  array,
  extractPromptText,
  extractSessionId,
  failure,
  isAcpPermissionPreset,
  isRecord,
  nativeAcpId,
  optionalPositiveInteger,
  record,
  requiredString,
  sessionPrefix,
  string,
  success,
} from './virtual-contract.js'
import { parseAcpImage, acpImageContent } from './image-content.js'

const GOAL_STATES = new Set<AcpGoalStatus>(['active', 'paused', 'blocked', 'usageLimited', 'budgetLimited', 'complete'])

export interface AcpPrimitivesContext {
  readonly backend: AcpCatalogBackend
  readonly sessions: Map<string, AcpSessionState>
  readonly archivedSessionIds: Set<string>
  readonly configStore: Map<string, unknown>
  readonly terminatedBackgroundTerminals: Set<string>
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
  hydrateSession(session: AcpSessionState): Promise<void>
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
  setPermissionSelection(sessionId: string, preset: 'workspace-write' | 'danger-full-access' | undefined): void
  createSession(request: JsonRecord, signal: AbortSignal): Promise<unknown>
  prompt(request: JsonRecord, signal: AbortSignal): Promise<unknown>
  cancel(request: JsonRecord, signal: AbortSignal): Promise<unknown>
  renameSession(request: JsonRecord): Promise<unknown>
  applyArchived(sessionId: string): void
  cacheImageAttachments(sessionId: string, content: unknown[]): void
}

function nativeThreadShape(ctx: AcpPrimitivesContext, session: AcpSessionState, includeTurns = false): JsonRecord {
  const modelSel = ctx.permissionSelection(session.sessionId)
  const turns = includeTurns ? buildSessionTurns(session) : []
  return {
    id: session.acpSessionId,
    sessionId: session.sessionId,
    title: session.title ?? acpBackendLabel(ctx.backend),
    name: session.title ?? acpBackendLabel(ctx.backend),
    cwd: session.cwd,
    createdAt: Math.floor(session.createdAt / 1000),
    updatedAt: Math.floor(session.updatedAt / 1000),
    status: { type: session.running ? 'active' : 'idle', activeFlags: [] },
    archived: ctx.archivedSessionIds.has(session.sessionId),
    ...(session.parentNativeId ? { parentThreadId: session.parentNativeId } : {}),
    ...(session.agentRole ? { agentNickname: session.agentRole } : {}),
    ...(session.metadata ? { metadata: session.metadata } : {}),
    threadSettings: {
      activePermissionProfile: { id: modelSel ?? 'workspace-write' },
      approvalPolicy: modelSel === 'danger-full-access' ? 'never' : 'on-request',
      collaborationMode: session.collaborationMode ?? { mode: 'default' },
      serviceTier: 'standard',
    },
    ...(includeTurns ? { turns } : {}),
  }
}

export function buildSessionTurns(session: AcpSessionState): Array<{
  id: string
  turnNumber: number
  status: string
  items: Array<JsonRecord>
}> {
  const turns = new Map<number, { id: string; turnNumber: number; status: string; items: Array<JsonRecord> }>()
  const ensureTurn = (turnNum: number) => {
    let entry = turns.get(turnNum)
    if (!entry) {
      entry = { id: `turn:${turnNum}`, turnNumber: turnNum, status: 'completed', items: [] }
      turns.set(turnNum, entry)
    }
    return entry
  }
  let currentTurn = 1
  for (const { event } of session.events) {
    const data = record(event.data)
    const turnNum = typeof data.turn === 'number' && data.turn > 0 ? data.turn : currentTurn
    currentTurn = turnNum
    if (event.type === 'turn/start') {
      const t = ensureTurn(turnNum)
      t.status = 'inProgress'
    } else if (event.type === 'turn/end') {
      const t = ensureTurn(turnNum)
      t.status = 'completed'
    } else if (event.type === 'user/message') {
      const t = ensureTurn(turnNum)
      t.items.push({
        id: string(data.id) ?? `item:${event.seq}`,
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
        id: string(msg.id) ?? `item:${event.seq}`,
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
        id: string(data.callId) ?? `tool:${event.seq}`,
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
        id: string(msg.id) ?? `result:${event.seq}`,
        turnId: t.id,
        seq: event.seq,
        type: 'toolResult',
        callId: string(record(msg.source).callId) ?? '',
        content: array(msg.content),
        createdAt: event.time,
      })
    }
  }
  return [...turns.values()].sort((a, b) => a.turnNumber - b.turnNumber)
}

function parseInputToContent(input: unknown[]): Array<JsonRecord> {
  const content: Array<JsonRecord> = []
  for (const raw of input) {
    const part = record(raw)
    if (part.type === 'text' && typeof part.text === 'string') {
      content.push({ type: 'text', text: part.text })
    } else if ((part.type === 'skill' || part.type === 'mention') && typeof part.name === 'string') {
      content.push({ type: 'text', text: `@${part.name}` })
    } else if (part.type === 'image' && typeof part.url === 'string') {
      const match = /^data:(image\/[a-zA-Z0-9.+-]+);base64,(.+)$/.exec(part.url)
      if (match) content.push({ type: 'image', mimeType: match[1]!, data: match[2]! })
    } else if (part.type === 'image' && typeof part.data === 'string') {
      content.push({ type: 'image', mimeType: string(part.mimeType) ?? string(part.mediaType) ?? 'image/png', data: part.data })
    }
  }
  return content
}

async function copyTranscriptForFork(backend: AcpCatalogBackend, sourceNativeId: string, targetNativeId: string, cwd: string): Promise<void> {
  try {
    if (backend === 'antigravity') {
      const brain = join(homedir(), '.gemini', 'antigravity-cli', 'brain')
      const srcDir = join(brain, sourceNativeId, '.system_generated', 'logs')
      const dstDir = join(brain, targetNativeId, '.system_generated', 'logs')
      const stat = await fs.stat(join(srcDir, 'transcript.jsonl')).catch(() => undefined)
      if (stat?.isFile()) {
        await fs.mkdir(dstDir, { recursive: true })
        await fs.copyFile(join(srcDir, 'transcript.jsonl'), join(dstDir, 'transcript.jsonl'))
        const fullStat = await fs.stat(join(srcDir, 'transcript_full.jsonl')).catch(() => undefined)
        if (fullStat?.isFile()) {
          await fs.copyFile(join(srcDir, 'transcript_full.jsonl'), join(dstDir, 'transcript_full.jsonl'))
        }
      }
    } else if (backend === 'claude') {
      const projects = join(homedir(), '.claude', 'projects')
      const root = await fs.realpath(projects).catch(() => undefined)
      if (!root) return
      for await (const rel of fs.glob(`*/${sourceNativeId}.jsonl`, { cwd: root })) {
        const srcPath = join(root, rel)
        const dstPath = join(dirname(srcPath), `${targetNativeId}.jsonl`)
        await fs.copyFile(srcPath, dstPath)
        break
      }
    }
  } catch {
    // In-memory events are already cloned into the forked session state.
  }
}

async function scanSkillsForCwds(cwds: string[]): Promise<Array<{ cwd: string; skills: Array<JsonRecord> }>> {
  const builtinRoot = join(homedir(), '.gemini', 'antigravity-cli', 'builtin', 'skills')
  const readSkillsInDir = async (dir: string): Promise<Array<JsonRecord>> => {
    const items: Array<JsonRecord> = []
    const entries = await fs.readdir(dir, { withFileTypes: true }).catch(() => [])
    for (const entry of entries) {
      if (!entry.isDirectory()) continue
      const skillPath = join(dir, entry.name, 'SKILL.md')
      const content = await fs.readFile(skillPath, 'utf8').catch(() => undefined)
      if (content === undefined) continue
      const nameMatch = /^name:\s*(.+)$/m.exec(content)
      const descMatch = /^description:\s*(.+)$/m.exec(content)
      const name = (nameMatch?.[1] ?? entry.name).trim().replace(/^['"]|['"]$/g, '')
      const description = (descMatch?.[1] ?? '').trim().replace(/^['"]|['"]$/g, '')
      items.push({
        name,
        path: skillPath,
        description,
        enabled: true,
        interface: { displayName: name, shortDescription: description },
      })
    }
    return items
  }
  const builtin = await readSkillsInDir(builtinRoot)
  const targets = cwds.length > 0 ? cwds : [process.cwd()]
  const data: Array<{ cwd: string; skills: Array<JsonRecord> }> = []
  for (const cwd of targets) {
    const localSkills = await readSkillsInDir(join(cwd, '.agents', 'skills'))
    const byName = new Map<string, JsonRecord>()
    for (const s of [...localSkills, ...builtin]) byName.set(String(s.name), s)
    data.push({ cwd, skills: [...byName.values()] })
  }
  return data
}

async function listBackgroundTerminals(
  backend: AcpCatalogBackend,
  session: AcpSessionState,
  terminated: Set<string>,
): Promise<Array<JsonRecord>> {
  if (backend !== 'antigravity') return []
  const tasksDir = join(homedir(), '.gemini', 'antigravity-cli', 'brain', session.acpSessionId, '.system_generated', 'tasks')
  const files = await fs.readdir(tasksDir).catch(() => [])
  const rows: Array<JsonRecord> = []
  for (const file of files) {
    if (!file.endsWith('.log')) continue
    const processId = basename(file, '.log')
    if (terminated.has(`${session.acpSessionId}:${processId}`)) continue
    const fullPath = join(tasksDir, file)
    const stat = await fs.stat(fullPath).catch(() => undefined)
    if (!stat?.isFile()) continue
    const sample = await fs.readFile(fullPath, 'utf8').catch(() => '')
    const firstLine = sample.split(/\r?\n/).find(line => line.trim().length > 0) ?? processId
    rows.push({
      processId,
      itemId: processId,
      command: firstLine.slice(0, 240),
      cwd: session.cwd,
      osPid: null,
      cpuPercent: null,
      rssKb: Math.max(1, Math.round(stat.size / 1024)),
    })
  }
  return rows
}

export async function dispatchAcpPrimitive(
  ctx: AcpPrimitivesContext,
  endpoint: string,
  request: JsonRecord,
  signal: AbortSignal,
): Promise<unknown | undefined> {
  switch (endpoint) {
    // 1. Thread Lifecycle & Session Management
    case 'thread/list': {
      const archived = request.archived === true
      const data = [...ctx.sessions.values()]
        .filter(s => archived ? ctx.archivedSessionIds.has(s.sessionId) : !ctx.archivedSessionIds.has(s.sessionId))
        .sort((a, b) => b.updatedAt - a.updatedAt)
        .map(s => nativeThreadShape(ctx, s, false))
      return success({ data, nextCursor: null })
    }
    case 'thread/loaded/list': {
      const data = [...ctx.sessions.values()]
        .filter(s => !ctx.archivedSessionIds.has(s.sessionId) && (s.hydrated || s.running || s.events.length > 0))
        .map(s => s.acpSessionId)
      return success({ data, nextCursor: null })
    }
    case 'thread/read': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const includeTurns = request.includeTurns === true
      if (includeTurns) await ctx.hydrateSession(session)
      const models = await ctx.hostSessionModels(session.sessionId).catch(() => undefined)
      const current = models?.current
      const thread = {
        ...nativeThreadShape(ctx, session, includeTurns),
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
      await ctx.hydrateSession(session)
      const forkNativeId = crypto.randomUUID()
      const forkTitle = `${session.title ?? acpBackendLabel(ctx.backend)} (Fork)`
      let clonedEvents = structuredClone(session.events)
      const lastTurnId = string(request.lastTurnId)
      if (lastTurnId) {
        const turnMatch = /^turn:(\d+)$/.exec(lastTurnId)
        const maxTurn = turnMatch ? Number(turnMatch[1]) : Number(lastTurnId)
        if (Number.isSafeInteger(maxTurn) && maxTurn > 0) {
          clonedEvents = clonedEvents.filter(entry => {
            const turn = record(entry.event.data).turn
            return typeof turn !== 'number' || turn <= maxTurn
          })
        }
      }
      await copyTranscriptForFork(ctx.backend, session.acpSessionId, forkNativeId, session.cwd)
      const forked = ctx.registerSession(forkNativeId, session.cwd, forkTitle, Date.now(), Date.now(), clonedEvents.length === 0, {
        parentNativeId: session.acpSessionId,
      })
      forked.events = clonedEvents
      forked.hydrated = true
      forked.blank = clonedEvents.length === 0
      ctx.attachSessionToWorkspace(session.cwd, forked.sessionId)
      ctx.syncSessionCache(forked)
      ctx.publishWorkspaceBaseline()
      return success({
        sessionId: forked.sessionId,
        thread: nativeThreadShape(ctx, forked, false),
      })
    }
    case 'thread/name/set': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const name = (string(request.name) ?? string(request.title))?.trim()
      if (!name) return failure('bad-request', 'A thread name is required.')
      await ctx.renameSession({ sessionId: session.sessionId, title: name })
      return success({ thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/archive': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      ctx.applyArchived(session.sessionId)
      return success({ archived: true, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/unarchive': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      ctx.archivedSessionIds.delete(session.sessionId)
      ctx.attachSessionToWorkspace(session.cwd, session.sessionId)
      ctx.publishWorkspaceBaseline()
      return success({ archived: false, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/delete': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      ctx.applyArchived(session.sessionId)
      ctx.sessions.delete(session.sessionId)
      return success({ deleted: true })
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
      return success({ metadata: session.metadata, thread: nativeThreadShape(ctx, session, false) })
    }

    // 2. Turn Execution & History Surgery
    case 'turn/start': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const input = array(request.input)
      const content = input.length > 0 ? parseInputToContent(input) : array(request.content)
      const requestId = string(request.clientUserMessageId) ?? string(request.requestId)
      return ctx.prompt({ sessionId: session.sessionId, content, ...(requestId ? { requestId } : {}) }, signal)
    }
    case 'turn/steer': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const input = array(request.input)
      const content = input.length > 0 ? parseInputToContent(input) : array(request.content)
      const requestId = string(request.clientUserMessageId) ?? string(request.requestId)
      return ctx.prompt({ sessionId: session.sessionId, content, steer: true, ...(requestId ? { requestId } : {}) }, signal)
    }
    case 'turn/interrupt': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      return ctx.cancel({ sessionId: session.sessionId }, signal)
    }
    case 'turn/settings/update':
    case 'thread/settings/update': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const model = string(request.model)
      const effort = string(request.effort) ?? string(request.reasoningEffort)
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
          if (res.ok === false) return res
        }
      }
      const perm = string(request.permissions) ?? string(request.approvalPolicy)
      if (perm) {
        const preset = perm === 'danger-full-access' || perm === 'never' ? 'danger-full-access' : 'workspace-write'
        if (isAcpPermissionPreset(preset)) ctx.setPermissionSelection(session.sessionId, preset)
      }
      if (isRecord(request.collaborationMode)) {
        const mode = request.collaborationMode.mode === 'plan' ? 'plan' : 'default'
        session.collaborationMode = {
          mode,
          ...(isRecord(request.collaborationMode.settings) ? { settings: request.collaborationMode.settings } : {}),
        }
      }
      session.updatedAt = Date.now()
      ctx.syncSessionCache(session)
      return success({ thread: nativeThreadShape(ctx, session, false) })
    }
    case 'review/start': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const target = record(request.target)
      const promptText = target.type === 'commit' && typeof target.sha === 'string'
        ? `Please review the changes in commit ${target.sha} and report any bugs, regressions, or missing tests.`
        : 'Please review the current uncommitted changes in the workspace (git status / git diff) and report any bugs, regressions, or missing tests.'
      return ctx.prompt({
        sessionId: session.sessionId,
        content: [{ type: 'text', text: promptText }],
      }, signal)
    }
    case 'thread/compact/start':
    case 'rollout/compress': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const turns = buildSessionTurns(session)
      const summaryText = `[Context compacted: ${turns.length} turns, ${session.events.length} events retained in native checkpoint]`
      session.metadata = { ...(session.metadata ?? {}), lastCompactedAt: Date.now(), compactedEvents: session.events.length, summary: summaryText }
      session.updatedAt = Date.now()
      ctx.syncSessionCache(session)
      return success({ compacted: true, summary: summaryText, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/revert': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const turnId = string(request.turnId)
      const toTurn = typeof request.turn === 'number'
        ? request.turn
        : turnId && /^turn:(\d+)$/.exec(turnId)
          ? Number(/^turn:(\d+)$/.exec(turnId)![1])
          : undefined
      if (toTurn !== undefined && Number.isSafeInteger(toTurn) && toTurn >= 0) {
        session.events = session.events.filter(entry => {
          const turn = record(entry.event.data).turn
          return typeof turn !== 'number' || turn <= toTurn
        })
      } else if (typeof request.seq === 'number' && Number.isSafeInteger(request.seq)) {
        session.events = session.events.filter(entry => entry.event.seq <= Number(request.seq))
      }
      session.updatedAt = Date.now()
      ctx.syncSessionCache(session)
      return success({ reverted: true, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/inject_items': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const items = array(request.items)
      if (items.length === 0) return failure('bad-request', 'At least one item is required to inject.')
      let nextSeq = session.events.length === 0 ? 0 : Math.max(...session.events.map(e => e.event.seq)) + 1
      let nextTurn = Math.max(0, ...session.events.map(e => typeof record(e.event.data).turn === 'number' ? Number(record(e.event.data).turn) : 0)) + 1
      const now = Date.now()
      const push = (type: string, data: unknown, surface = false) => {
        const event: NativeEvent = { type, seq: nextSeq++, time: now, data, ...(surface ? { surfaceOp: 'append' } : {}) }
        session.events.push({ type: 'event', event })
      }
      push('turn/start', { turn: nextTurn })
      push('step/start', { turn: nextTurn, step: 1 })
      for (const raw of items) {
        const item = record(raw)
        const role = string(item.role) ?? (item.type === 'agentMessage' ? 'assistant' : 'user')
        const text = string(item.text) ?? extractPromptText(array(item.content)) ?? JSON.stringify(item)
        if (role === 'assistant') {
          push('assistant/message', {
            turn: nextTurn,
            step: 1,
            message: {
              id: string(item.id) ?? `injected:${nextSeq}`,
              role: 'assistant',
              content: [{ type: 'text', text }],
              source: { kind: 'model', provider: acpBackendProvider(ctx.backend), model: 'injected' },
            },
            stream: [],
          }, true)
        } else {
          push('user/message', {
            id: string(item.id) ?? `injected:${nextSeq}`,
            role: 'user',
            content: [{ type: 'text', text }],
            source: { kind: 'user' },
          }, true)
        }
      }
      push('step/end', { turn: nextTurn, step: 1 })
      push('turn/end', { turn: nextTurn, reason: { kind: 'completed' } })
      session.blank = false
      session.hydrated = true
      session.updatedAt = now
      ctx.syncSessionCache(session)
      return success({ injected: items.length, thread: nativeThreadShape(ctx, session, false) })
    }
    case 'thread/shellCommand': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const command = requiredString(request.command, 'command')
      return ctx.prompt({
        sessionId: session.sessionId,
        content: [{ type: 'text', text: `Run this shell command in ${session.cwd} and report the output:\n\`\`\`bash\n${command}\n\`\`\`` }],
      }, signal)
    }

    // 3. Input Queue Additions (add & reorder)
    case 'thread/queue/add': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const input = array(request.input)
      if (input.length === 0) return failure('bad-request', 'Queue input cannot be empty.')
      const content = parseInputToContent(input)
      const text = extractPromptText(content)
      const images = content.filter(part => part.type === 'image').map(parseAcpImage)
      const imageBlocks = images.map(image => acpImageContent(image, `agy-image:${crypto.randomUUID()}.${image.mimeType === 'image/jpeg' ? 'jpg' : image.mimeType.slice(6)}`))
      ctx.cacheImageAttachments(session.sessionId, imageBlocks)
      const requestId = string(request.clientUserMessageId) ?? string(request.requestId) ?? crypto.randomUUID()
      const queue = session.queuedPrompts ??= []
      const existing = queue.find(item => item.requestId === requestId)
      if (existing) {
        return success({
          queuedSubmission: { id: existing.id ?? requestId, clientUserMessageId: requestId },
        })
      }
      if (queue.length >= 32) return failure('rate-limited', 'Too many queued prompts for this session.')
      const id = `queue:${crypto.randomUUID()}`
      const prompt: AcpPromptSubmission = { id, text, images, imageBlocks, requestId }
      queue.push(prompt)
      return success({
        queuedSubmission: { id, clientUserMessageId: requestId },
      })
    }
    case 'thread/queue/reorder': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const ids = array(request.queuedSubmissionIds).map(id => String(id))
      const queue = session.queuedPrompts ?? []
      if (ids.length !== queue.length) {
        return failure('bad-request', 'The queue changed before reordering. Refresh the queue and try again.')
      }
      const byId = new Map(queue.map((item, idx) => [item.id ?? item.requestId ?? `queued:${idx}`, item]))
      const reordered: AcpPromptSubmission[] = []
      for (const id of ids) {
        const item = byId.get(id)
        if (!item) return failure('queue-item-not-found', 'One or more queued messages are no longer in the queue.')
        reordered.push(item)
        byId.delete(id)
      }
      session.queuedPrompts = reordered
      return success({ reordered: true })
    }

    // 4. Autonomous Goals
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
          objective: session.goal.objective,
          status: session.goal.status,
          tokenBudget: session.goal.tokenBudget,
          tokensUsed: session.goal.tokensUsed,
          timeUsedSeconds: elapsed,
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
      const requestedStatus = string(request.status) as AcpGoalStatus | undefined
      const status: AcpGoalStatus = requestedStatus && GOAL_STATES.has(requestedStatus) ? requestedStatus : 'active'
      const now = Date.now()
      const prior = session.goal
      const accumulatedTime = prior
        ? prior.status === 'active'
          ? prior.timeUsedSeconds + Math.max(0, Math.floor((now - prior.startedAt) / 1000))
          : prior.timeUsedSeconds
        : 0
      const goal: AcpGoalState = {
        threadId: session.acpSessionId,
        objective,
        status,
        tokenBudget,
        tokensUsed: prior?.tokensUsed ?? session.events.length * 120,
        timeUsedSeconds: accumulatedTime,
        startedAt: now,
      }
      session.goal = goal
      session.updatedAt = now
      ctx.syncSessionCache(session)
      return success({
        goal: {
          threadId: session.acpSessionId,
          objective: goal.objective,
          status: goal.status,
          tokenBudget: goal.tokenBudget,
          tokensUsed: goal.tokensUsed,
          timeUsedSeconds: goal.timeUsedSeconds,
        },
      })
    }
    case 'thread/goal/clear': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      session.goal = null
      session.updatedAt = Date.now()
      ctx.syncSessionCache(session)
      return success({ goal: null })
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
    case 'modelProvider/capabilities/read': {
      return success({
        provider: acpBackendProvider(ctx.backend),
        supportsImages: ctx.backend === 'antigravity' || ctx.backend === 'hermes',
        supportsSteer: true,
        supportsQueue: true,
        supportsGoals: true,
        supportsModelSwitchWhileRunning: ctx.backend === 'antigravity' || ctx.backend === 'claude',
      })
    }
    case 'permissionProfile/list': {
      return success({
        data: [
          { id: 'workspace-write', name: 'Workspace Write', allowed: true, description: 'Standard workspace sandbox with interactive approval.' },
          { id: 'danger-full-access', name: 'Full Access', allowed: true, description: 'Full host access without interactive prompts.' },
        ],
        nextCursor: null,
      })
    }
    case 'collaborationMode/list': {
      return success({
        data: [
          { mode: 'default', name: 'Execution Mode', description: 'Execute changes and commands directly.' },
          { mode: 'plan', name: 'Plan Mode', description: 'Align on an implementation plan before making changes.' },
        ],
        nextCursor: null,
      })
    }
    case 'config/read': {
      const key = string(request.key)
      if (key !== undefined) {
        return success({ key, value: ctx.configStore.get(key) ?? null })
      }
      return success({ config: Object.fromEntries(ctx.configStore) })
    }
    case 'config/value/write': {
      const key = requiredString(request.key, 'key')
      ctx.configStore.set(key, request.value)
      return success({ key, value: request.value })
    }

    // 6. Fine-Grained History, Turns, Items & Search
    case 'thread/turns/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const turns = buildSessionTurns(session)
      const limit = optionalPositiveInteger(request.limit) ?? 100
      return success({ data: turns.slice(-limit), nextCursor: null })
    }
    case 'thread/items/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const turnId = string(request.turnId)
      const turns = buildSessionTurns(session)
      const items = turns
        .filter(t => !turnId || t.id === turnId || String(t.turnNumber) === turnId)
        .flatMap(t => t.items)
      const limit = optionalPositiveInteger(request.limit) ?? 100
      return success({ data: items.slice(-limit), nextCursor: null })
    }
    case 'thread/items/read': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const itemId = requiredString(request.itemId ?? request.id, 'itemId')
      const items = buildSessionTurns(session).flatMap(t => t.items)
      const found = items.find(item => item.id === itemId || String(item.seq) === itemId)
      if (!found) return failure('item-not-found', 'The requested history item was not found.')
      return success({ item: found })
    }
    case 'thread/timeline/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const turns = buildSessionTurns(session)
      const data = turns.map(t => {
        const userItem = t.items.find(i => i.type === 'userMessage')
        const firstPart = array(userItem?.content)[0]
        const summary = string(record(firstPart).text) ?? `Turn ${t.turnNumber}`
        return {
          turnId: t.id,
          turnNumber: t.turnNumber,
          status: t.status,
          itemCount: t.items.length,
          summary,
        }
      })
      return success({ data, nextCursor: null })
    }
    case 'thread/search': {
      const query = (string(request.query) ?? '').trim().toLowerCase()
      if (!query) return failure('bad-request', 'A search query is required.')
      const data: Array<JsonRecord> = []
      for (const session of ctx.sessions.values()) {
        if (ctx.archivedSessionIds.has(session.sessionId)) continue
        await ctx.hydrateSession(session).catch(() => undefined)
        const titleMatch = (session.title ?? '').toLowerCase().includes(query)
        let snippet: string | undefined
        for (const { event } of session.events) {
          const text = JSON.stringify(event.data)
          if (text.toLowerCase().includes(query)) {
            snippet = text.slice(0, 200)
            break
          }
        }
        if (titleMatch || snippet) {
          data.push({
            thread: nativeThreadShape(ctx, session, false),
            snippet: snippet ?? session.title ?? '',
          })
        }
      }
      return success({ data, nextCursor: null })
    }
    case 'thread/searchOccurrences': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      await ctx.hydrateSession(session)
      const query = (string(request.query) ?? '').trim().toLowerCase()
      if (!query) return failure('bad-request', 'A search query is required.')
      const occurrences: Array<JsonRecord> = []
      for (const { event } of session.events) {
        const text = JSON.stringify(event.data)
        if (text.toLowerCase().includes(query)) {
          occurrences.push({
            seq: event.seq,
            type: event.type,
            turn: record(event.data).turn ?? 1,
            snippet: text.slice(0, 200),
          })
        }
      }
      return success({ data: occurrences, nextCursor: null })
    }

    // 7. Skills, Plugins, Hooks & Memory
    case 'skills/list': {
      const session = ctx.resolveQueueSession(request)
      const cwds = array(request.cwds).filter((c): c is string => typeof c === 'string' && isAbsolute(c))
      if (cwds.length === 0 && session?.cwd) cwds.push(session.cwd)
      const data = await scanSkillsForCwds(cwds)
      return success({ data, items: data.flatMap(g => g.skills), nextCursor: null })
    }
    case 'plugin/installed': {
      return success({ marketplaces: [], data: [], nextCursor: null })
    }
    case 'hooks/list': {
      return success({ data: [], nextCursor: null })
    }
    case 'thread/memory/read': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      return success({
        threadId: session.acpSessionId,
        mode: session.memoryMode ?? 'enabled',
        entries: [],
      })
    }
    case 'thread/memoryMode/set': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const mode = requiredString(request.mode, 'mode')
      session.memoryMode = mode
      session.updatedAt = Date.now()
      ctx.syncSessionCache(session)
      return success({ threadId: session.acpSessionId, mode })
    }
    case 'memory/status': {
      const session = ctx.resolveQueueSession(request)
      return success({
        enabled: (session?.memoryMode ?? 'enabled') !== 'disabled',
        mode: session?.memoryMode ?? 'enabled',
        backend: ctx.backend,
      })
    }

    // 8. Background Terminals & MCP Status
    case 'mcpServerStatus/list': {
      return success({ data: [], nextCursor: null })
    }
    case 'thread/backgroundTerminals/list': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const data = await listBackgroundTerminals(ctx.backend, session, ctx.terminatedBackgroundTerminals)
      return success({ data, nextCursor: null })
    }
    case 'thread/backgroundTerminals/terminate': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const processId = requiredString(request.processId, 'processId')
      ctx.terminatedBackgroundTerminals.add(`${session.acpSessionId}:${processId}`)
      return success({ terminated: true, processId })
    }
    case 'thread/backgroundTerminals/clean': {
      const session = ctx.resolveQueueSession(request)
      if (!session) return failure('session-not-found', 'The Session was not found.')
      const rows = await listBackgroundTerminals(ctx.backend, session, ctx.terminatedBackgroundTerminals)
      for (const row of rows) {
        ctx.terminatedBackgroundTerminals.add(`${session.acpSessionId}:${String(row.processId)}`)
      }
      return success({ cleaned: rows.length })
    }

    default:
      return undefined
  }
}
