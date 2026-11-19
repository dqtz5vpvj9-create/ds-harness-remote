import { promises as fs, constants, type Stats } from 'node:fs'
import { createInterface } from 'node:readline'
import { basename, dirname, isAbsolute, join, sep } from 'node:path'
import { homedir } from 'node:os'
import { isDeepStrictEqual } from 'node:util'
import { RpcError } from '../../../safe-error.js'
import { freezeEvent, readDelta, readRange, requireComplete, sameFile, type FileCursor, type HydratedSessionEvent } from '../transcript-jsonl.js'
import { record } from '../../virtual-contract.js'

const projects = () => join(homedir(), '.claude', 'projects')
const validId = /^[a-zA-Z0-9_-]{1,240}$/
interface ClaudeRecord {
  type: string; timestamp?: string; cwd?: string; attachment?: { snapshot?: { workingDirectory?: string } }
  isMeta?: boolean; aiTitle?: string; message?: { content?: unknown; model?: string }
}
const missing = (e: unknown) => (e as NodeJS.ErrnoException)?.code === 'ENOENT'

interface TranscriptFile {
  path: string
  stat: Stats
  parentNativeId?: string
}

async function* files(dir: string, pattern: string | string[]) {
  let root: string
  try { root = await fs.realpath(dir) } catch (e) { if (missing(e)) return; throw e }
  for await (const relative of fs.glob(pattern, { cwd: root })) {
    const path = join(root, relative)
    try {
      if (await fs.realpath(path) !== path) continue
      const stat = await fs.lstat(path)
      if (stat.isFile()) yield { path, stat, parentNativeId: relative.split(sep).length === 4 ? basename(dirname(dirname(path))) : undefined }
    } catch (e) { if (!missing(e)) throw e }
  }
}

export async function locateClaudeTranscript(id: string, dir = projects(), expectedCwd?: string) {
  if (!validId.test(id)) throw new RpcError('INVALID_MESSAGE', 'Invalid Claude session identity.')
  const name = id + '.jsonl'
  let found: TranscriptFile | undefined
  for await (const file of files(dir, id.startsWith('agent-') ? ['*/' + name, '*/*/subagents/' + name] : '*/' + name)) {
    if (found) throw new RpcError('HISTORY_UNAVAILABLE', 'Claude session identity is ambiguous.')
    found = file
  }
  if (found && expectedCwd && await workspaceOf(found) !== expectedCwd) {
    throw new RpcError('ACP_WORKSPACE_UNAVAILABLE', 'Claude session workspace changed.')
  }
  return found
}

function blocks(r: ClaudeRecord) {
  const content = r.message?.content
  return typeof content === 'string' ? [{ type: 'text', text: content } as Record<string, unknown>]
    : Array.isArray(content) ? content.map(record) : []
}
function human(r: ClaudeRecord) {
  if (r.type !== 'user' || r.isMeta) return ''
  return blocks(r).flatMap(b => b.type === 'text' && typeof b.text === 'string'
    && !/^\s*<(?:local-command-|command-)/.test(b.text) ? [b.text] : []).join('\n').trim()
}
function commandTitle(r: ClaudeRecord) {
  if (r.type !== 'user' || r.isMeta) return ''
  for (const b of blocks(r)) {
    if (b.type !== 'text' || typeof b.text !== 'string' || !/^\s*<(?:command-message|command-name)(?:\s|>)/.test(b.text)) continue
    const cmd = /<command-name>\s*([^<]+?)\s*<\/command-name>/.exec(b.text)?.[1]?.trim()
    if (!cmd || /^\/(?:resume|clear|exit|quit|login|logout|status)\b/i.test(cmd)) continue
    const args = /<command-args>\s*([^<]*?)\s*<\/command-args>/.exec(b.text)?.[1]?.trim()
    return [cmd, args].filter(Boolean).join(' ').trim()
  }
  return ''
}
function timestamp(r: ClaudeRecord, fallback: number) {
  const ms = Date.parse(r.timestamp ?? '')
  return Number.isFinite(ms) ? ms : fallback
}
interface Info { cwd: string; firstText: string; commandText: string; title: string; createdAt: number }
const summaries = new Map<string, { stat: Stats; info: Info }>()
async function summarize(path: string, stat: Stats) {
  const prior = summaries.get(path)
  if (prior && prior.stat.ino === stat.ino && prior.stat.mtimeMs === stat.mtimeMs && prior.stat.size === stat.size) return prior.info
  const info: Info = { cwd: '', title: '', firstText: '', commandText: '', createdAt: stat.birthtimeMs || stat.mtimeMs }
  const handle = await fs.open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
  try {
    const opened = await handle.stat()
    if (opened.ino !== stat.ino || opened.dev !== stat.dev || !opened.isFile()) throw new RpcError('HISTORY_INCOMPLETE', 'Claude transcript changed.')
    if (stat.size) {
      const lines = createInterface({ input: handle.createReadStream({ autoClose: false, end: stat.size - 1 }), crlfDelay: Infinity })
      let first = true
      for await (const line of lines) {
        let r: ClaudeRecord
        try { r = JSON.parse(line) } catch { continue }
        if (!r || typeof r.type !== 'string') continue
        if (first && Number.isFinite(Date.parse(r.timestamp ?? ''))) { info.createdAt = timestamp(r, info.createdAt); first = false }
        if (!info.cwd) {
          const cwd = [r.cwd, r.attachment?.snapshot?.workingDirectory].find(path =>
            typeof path === 'string' && isAbsolute(path) && !path.includes('\0'))
          if (cwd) info.cwd = cwd
        }
        if (r.type === 'ai-title' && typeof r.aiTitle === 'string' && r.aiTitle.trim()) info.title = r.aiTitle.trim()
        if (!info.firstText) info.firstText = human(r).replace(/\s+/gu, ' ').slice(0, 160)
        if (!info.commandText) info.commandText = commandTitle(r).replace(/\s+/gu, ' ').slice(0, 160)
      }
    }
  } finally { await handle.close() }
  if (info.cwd) {
    try {
      info.cwd = (await fs.stat(info.cwd)).isDirectory() ? await fs.realpath(info.cwd) : ''
    } catch (e) { if (!missing(e)) info.cwd = '' }
  }
  summaries.delete(path); summaries.set(path, { stat, info })
  if (summaries.size > 4096) summaries.delete(summaries.keys().next().value!)
  return info
}

// A growing transcript retains its original workspace. Recheck metadata on
// replacement or rewrite, including when a previously bound ID moves projects.
async function workspaceOf(file: TranscriptFile): Promise<string> {
  const prior = summaries.get(file.path)
  const info = prior?.info.cwd && prior.stat.ino === file.stat.ino && prior.stat.size < file.stat.size
    ? prior.info : await summarize(file.path, file.stat)
  if (info.cwd || !file.parentNativeId) return info.cwd
  const parent = join(dirname(dirname(dirname(file.path))), file.parentNativeId + '.jsonl')
  try {
    if (await fs.realpath(parent) !== parent) return ''
    const stat = await fs.lstat(parent)
    return stat.isFile() ? (await summarize(parent, stat)).cwd : ''
  } catch (e) { if (missing(e)) return ''; throw e }
}

async function lineage(path: string) {
  const meta = path.slice(0, -6) + '.meta.json'
  try {
    if (await fs.realpath(meta) !== meta) return {}
    const stat = await fs.lstat(meta)
    if (!stat.isFile() || stat.size > 64 * 1024) return {}
    const data = record(JSON.parse((await readRange(meta, stat, 0)).toString()))
    const label = [data.name, data.agentType].find((v): v is string => typeof v === 'string' && !!v.trim())
    return { agentRole: label?.trim(), description: typeof data.description === 'string' ? data.description : undefined }
  } catch (e) { if (missing(e) || e instanceof SyntaxError) return {}; throw e }
}

async function scanClaudeSessions(projectsDir: string) {
  const items = []
  for await (const file of files(projectsDir, ['*/*.jsonl', '*/*/subagents/agent-*.jsonl'])) {
    const { path, stat, parentNativeId } = file
    const id = basename(path, '.jsonl')
    if (!validId.test(id)) continue
    const info = await summarize(path, stat)
    const cwd = info.cwd || await workspaceOf(file)
    if (!cwd) continue
    const meta = parentNativeId ? await lineage(path) : {}
    items.push({ conversationId: id, cwd, title: info.title || info.firstText || info.commandText || meta.agentRole || meta.description || 'Claude',
      createdAt: info.createdAt, updatedAt: stat.mtimeMs, ...(parentNativeId && { parentNativeId }), ...(meta.agentRole && { agentRole: meta.agentRole }) })
  }
  return items.sort((a, b) => b.updatedAt - a.updatedAt || a.conversationId.localeCompare(b.conversationId))
}

type SessionCatalog = Awaited<ReturnType<typeof scanClaudeSessions>>
const catalogs = new Map<string, { expiresAt: number; items: SessionCatalog }>()
const scans = new Map<string, Promise<SessionCatalog>>()
async function sessionCatalog(dir: string, refresh = false) {
  const pending = scans.get(dir)
  if (pending) return pending
  const cached = catalogs.get(dir)
  if (!refresh && cached && cached.expiresAt > Date.now()) return cached.items
  const scan = scanClaudeSessions(dir).then(items => {
    catalogs.delete(dir)
    catalogs.set(dir, { expiresAt: Date.now() + 250, items })
    if (catalogs.size > 8) catalogs.delete(catalogs.keys().next().value!)
    return items
  }).finally(() => scans.delete(dir))
  scans.set(dir, scan)
  return scan
}

export async function discoverClaudeSessions(filterPath = '', limit = Infinity, projectsDir = projects()) {
  const all = await sessionCatalog(projectsDir)
  return (filterPath ? all.filter(session => session.cwd === filterPath) : all).slice(0, limit).map(session => ({ ...session }))
}

export async function discoverClaudeWorkspaces(projectsDir = projects()) {
  const workspaces = new Map<string, { path: string; title: string; sessionCount: number; updatedAt: number }>()
  // Workspace discovery starts a new catalog cycle. Its session-list fanout
  // shares the same freshly observed snapshot, including new subagents.
  for (const { cwd, parentNativeId, updatedAt } of await sessionCatalog(projectsDir, true)) {
    if (parentNativeId) continue
    const workspace = workspaces.get(cwd) ?? { path: cwd, title: basename(cwd) || cwd, sessionCount: 0, updatedAt: 0 }
    workspace.sessionCount++; workspace.updatedAt = Math.max(workspace.updatedAt, updatedAt)
    workspaces.set(cwd, workspace)
  }
  return [...workspaces.values()].sort((a, b) => b.updatedAt - a.updatedAt).map(({ updatedAt, ...workspace }) => workspace)
}

const ACTIVE_TRANSCRIPT_TURN_WINDOW_MS = 15 * 60_000

type Timed = { r: ClaudeRecord; time: number }
interface Projection {
  inFlight?: boolean; inFlightExpiresAt?: number
  cursor?: FileCursor; records: number; events: HydratedSessionEvent[]; tail: Timed[]; checkpoint: number; turn: number
}
const cache = new Map<string, Projection>()
const pending = new Map<string, Promise<HydratedSessionEvent[]>>()

function claudeTailTurnInFlight(tail: readonly Timed[], now = Date.now()) {
  const last = tail.at(-1)?.r
  const time = typeof last?.timestamp === 'string' ? Date.parse(last.timestamp) : NaN
  if (!last || !Number.isFinite(time) || now - time >= ACTIVE_TRANSCRIPT_TURN_WINDOW_MS || time - now >= 60_000) {
    return { inFlight: false, expiresAt: 0 }
  }
  const inFlight = last.type === 'user' || (last.type === 'assistant' && blocks(last).some(b => b.type === 'tool_use'))
  return { inFlight, expiresAt: inFlight ? time + ACTIVE_TRANSCRIPT_TURN_WINDOW_MS : 0 }
}

function projectTurn(sessionId: string, p: Projection, inFlight = false) {
  const events = p.events, turn = p.turn
  let step = 0
  const push = (type: string, data: unknown, time: number, surface = false) => {
    const event = { seq: events.length, type, time, data, ...(surface ? { surfaceOp: 'append' as const } : {}) }
    freezeEvent(event)
    events.push({ type: 'event', event })
  }
  const results = new Map<string, { block: Record<string, unknown>; time: number }>()
  for (const { r, time } of p.tail) if (r.type === 'user') for (const block of blocks(r)) {
    if (block.type === 'tool_result' && typeof block.tool_use_id === 'string') results.set(block.tool_use_id, { block, time })
  }
  push('turn/start', { turn }, p.tail[0]!.time)
  for (const { r, time } of p.tail) {
    const text = human(r)
    if (text) push('user/message', { id: sessionId + ':user:' + turn, role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text }] }, time, true)
    if (r.type !== 'assistant') continue
    for (const b of blocks(r)) {
      const tool = b.type === 'tool_use' && typeof b.id === 'string' && typeof b.name === 'string'
      const value = b.type === 'thinking' ? b.thinking : b.type === 'text' ? b.text : undefined
      if (!tool && !(typeof value === 'string' && value.trim())) continue
      step++
      const args = tool ? JSON.stringify(b.input ?? {}) : undefined
      const part = tool ? { type: 'tool-call', id: b.id, name: b.name, arguments: args } : { type: b.type === 'thinking' ? 'reasoning' : 'text', text: value }
      const id = sessionId + ':' + turn + ':' + step
      push('step/start', { turn, step }, time)
      push('assistant/message', { turn, step, message: { id, role: 'assistant', content: [part],
        source: { kind: 'model', provider: 'claude', model: r.message?.model || 'native' } }, stream: [] }, time, true)
      const result = tool ? results.get(String(b.id)) : undefined
      if (tool) push('tool/call', { turn, step, callId: b.id, name: b.name, arguments: args }, time)
      if (result) {
        const output = result.block.content
        const content = typeof output === 'string' ? [{ type: 'text', text: output }]
          : Array.isArray(output) ? output.map(record).filter(v => v.type === 'text' && typeof v.text === 'string').map(v => ({ type: 'text', text: v.text })) : []
        push('tool/result', { turn, step, message: { id: id + ':result', role: 'user', source: { kind: 'tool', callId: b.id },
          content: [{ type: 'tool-result', toolCallId: b.id, content, ...(result.block.is_error === true && { isError: true }) }] } }, result.time, true)
      }
      if (!inFlight || !tool || result) push('step/end', { turn, step }, result?.time ?? time)
    }
  }
  if (!inFlight) push('turn/end', { turn, reason: { kind: 'completed' } }, p.tail.at(-1)!.time)
}

export async function loadClaudeTranscriptEvents(conversationId: string, sessionId: string, projectsDir = projects(), expectedCwd?: string) {
  const key = JSON.stringify([projectsDir, conversationId, sessionId])
  const read = async () => {
    const file = await locateClaudeTranscript(conversationId, projectsDir, expectedCwd)
    if (!file) throw new RpcError('HISTORY_UNAVAILABLE', 'The Claude transcript is unavailable.')
    let p = cache.get(key)
    const unchanged = p?.cursor && sameFile(p.cursor, file.stat) ? p.cursor : undefined
    if (!p || !unchanged || (p.inFlight && p.inFlightExpiresAt !== undefined && Date.now() >= p.inFlightExpiresAt)) {
      const delta = unchanged ? { records: [], cursor: unchanged, append: true }
        : await readDelta<ClaudeRecord>(file.path, file.stat, p?.cursor)
      if (!p || !delta.append) p = { events: [], records: 0, checkpoint: 0, tail: [], turn: 0 }
      const records = p.records + delta.records.length
      if (!records) requireComplete(delta.cursor)
      const resumeAt = p.checkpoint
      const previous = p.events
      // Publish cursor, events and the replayable final turn together. A failed
      // projection must leave the last accepted snapshot available for retry.
      p = { ...p, records, events: previous.slice(0, p.checkpoint), tail: p.tail.slice() }
      for (const r of delta.records) {
        if (r.isMeta || (r.type !== 'user' && r.type !== 'assistant')) continue
        const time = timestamp(r, file.stat.mtimeMs)
        const prompt = human(r)
        const results = r.type === 'user' ? blocks(r).filter(block => block.type === 'tool_result') : []
        if (results.length && p.tail.length) {
          p.tail.push({ r: { ...r, message: { content: results } }, time })
        }
        if (r.type === 'user' && !prompt) continue
        if (prompt && p.tail.length) {
          projectTurn(sessionId, p)
          p.checkpoint = p.events.length
          p.tail = []
        }
        if (!p.tail.length) p.turn++
        p.tail.push({ r, time })
      }
      const { inFlight, expiresAt } = claudeTailTurnInFlight(p.tail)
      p.inFlight = inFlight
      p.inFlightExpiresAt = expiresAt
      if (p.tail.length) projectTurn(sessionId, p, inFlight)
      for (let i = resumeAt; i < previous.length && i < p.events.length; i++) {
        if (previous[i] === p.events[i]) continue
        if (!isDeepStrictEqual(previous[i], p.events[i])) break
        p.events[i] = previous[i]!
      }
      p.cursor = delta.cursor
    }
    cache.delete(key); cache.set(key, p)
    if (cache.size > 96) cache.delete(cache.keys().next().value!)
    return p.events.map(row => ({ ...row }))
  }
  const prior = pending.get(key)
  const work = prior ? prior.then(read, read) : read()
  pending.set(key, work)
  try { return await work } finally { if (pending.get(key) === work) pending.delete(key) }
}
