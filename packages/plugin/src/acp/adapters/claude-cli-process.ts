import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { promises as fs } from 'node:fs'
import { delimiter, dirname, isAbsolute, join, resolve } from 'node:path'
import { StringDecoder } from 'node:string_decoder'
import { defaultCheckExecutable } from '../backend-installer.js'
import { CursorAcpError, type CursorAcpLike, type CursorAcpInboundHandler } from './cursor-process.js'
import { discoverClaudeSessions, loadClaudeTranscriptEvents, locateClaudeTranscript } from './claude/transcript-loader.js'
import { record } from '../virtual-contract.js'

const efforts = ['low', 'medium', 'high', 'xhigh', 'max']
const models = ['sonnet', 'claude-sonnet-4-6', 'opus', 'claude-opus-4-6', 'haiku', 'claude-haiku-4-5']
const catalog = [{ id: 'claude', name: 'Claude', models: models.map(id => ({ id, name: id,
  reasoning: { efforts: efforts.map(value => ({ id: value, name: value })) } })) }]
type Spawn = (binary: string, args: string[], cwd: string) => ChildProcessWithoutNullStreams
interface Selection { provider: 'claude'; model: string; reasoningEffort?: string }
interface Turn {
  resolve(value: { stopReason: string }): void; reject(error: Error): void
  streamed: Map<string, string>; tools: Set<string>; partialTools: Map<number, { id: string; name: string; json: string }>
}
interface Worker {
  child: ChildProcessWithoutNullStreams; done: Promise<void>; mtimeMs: number; stopping?: boolean; idle?: NodeJS.Timeout; turn?: Turn
}
interface Session { cwd: string; fresh: boolean; selection?: Selection; worker?: Worker; active?: AbortController }

function executable(binary: string) {
  const paths = isAbsolute(binary) || /[/\\]/.test(binary) ? [resolve(binary)] : (process.env.PATH ?? '').split(delimiter).filter(Boolean)
    .flatMap(dir => process.platform === 'win32' && !/\.(cmd|exe)$/i.test(binary) ? [join(dir, binary + '.exe'), join(dir, binary + '.cmd')] : [join(dir, binary)])
  const path = paths.find(candidate => defaultCheckExecutable(candidate))
  if (path) return path
  throw new CursorAcpError('CLAUDE_BINARY_UNAVAILABLE', 'The Claude CLI executable is unavailable.')
}

/** An npm .cmd shim cannot be passed to CreateProcess. Launch its package bin
 * directly so cwd, prompts and arguments never pass through a command shell. */
async function invocation(binary: string) {
  const path = executable(binary)
  if (process.platform !== 'win32' || !path.toLowerCase().endsWith('.cmd')) return { path, prefix: [] }
  const dir = join(dirname(path), 'node_modules', '@anthropic-ai', 'claude-code')
  const manifest = JSON.parse(await fs.readFile(join(dir, 'package.json'), 'utf8'))
  const bin = typeof manifest.bin === 'string' ? manifest.bin : manifest.bin?.claude
  if (typeof bin !== 'string') throw new CursorAcpError('CLAUDE_BINARY_UNAVAILABLE', 'The Claude npm shim has no package executable.')
  const target = resolve(dir, bin)
  return /\.exe$/i.test(target) ? { path: target, prefix: [] } : { path: process.execPath, prefix: [target] }
}

export class ClaudeCliAcpClient implements CursorAcpLike {
  private readonly sessions = new Map<string, Session>()
  private readonly listeners = new Set<CursorAcpInboundHandler>()
  private closed = false
  private command?: { path: string; prefix: string[] }
  constructor(private readonly binary = 'claude', private readonly options: { args?: string[]; projectsDir?: string; idleMs?: number; spawn?: Spawn } = {}) {}

  async start() {
    if (this.closed) throw new CursorAcpError('ACP_CLOSED', 'The Claude backend is closed.')
    this.command ??= this.options.spawn ? { path: this.binary, prefix: [] } : await invocation(this.binary)
  }
  isReady() { return !!this.command && !this.closed }
  onInbound(handler: CursorAcpInboundHandler) { this.listeners.add(handler); return () => { this.listeners.delete(handler) } }
  onUnavailable() { return () => {} } // A worker exit belongs to one session.
  async respond() { throw new CursorAcpError('METHOD_NOT_SUPPORTED', 'Claude CLI does not expose ACP approval replies.') }
  async respondError() { return this.respond() }

  async history(id: string, cwd: string) {
    const session = this.sessions.get(id)
    if (session?.fresh && session.cwd === cwd && !await locateClaudeTranscript(id, this.options.projectsDir, cwd)) return []
    return loadClaudeTranscriptEvents(id, 'claude:' + id, this.options.projectsDir, cwd)
  }

  async call(method: string, params: unknown, timeoutMs?: number): Promise<unknown> {
    if (!this.isReady()) await this.start()
    const p = record(params), id = String(p.sessionId ?? '')
    if (method === 'session/list') {
      const rows = await discoverClaudeSessions(typeof p.cwd === 'string' ? p.cwd : '', Infinity, this.options.projectsDir)
      return { sessions: rows.map(row => ({ ...row, sessionId: row.conversationId, updatedAt: new Date(row.updatedAt).toISOString() })) }
    }
    if (method === 'session/new') {
      if (typeof p.cwd !== 'string' || !isAbsolute(p.cwd)) throw new CursorAcpError('ACP_WORKSPACE_UNAVAILABLE', 'Claude requires an absolute workspace.')
      const uuid = randomUUID()
      this.sessions.set(uuid, { cwd: p.cwd, fresh: true })
      return { sessionId: uuid }
    }
    const session = this.sessions.get(id)
    if (method === 'session/load') {
      if (typeof p.cwd !== 'string' || !isAbsolute(p.cwd) || (session && session.cwd !== p.cwd)) throw new CursorAcpError('ACP_WORKSPACE_UNAVAILABLE', 'Claude workspace mismatch.')
      if (!session) {
        if (!await locateClaudeTranscript(id, this.options.projectsDir, p.cwd)) throw new CursorAcpError('HISTORY_UNAVAILABLE', 'Claude session is unavailable.')
        this.sessions.set(id, { cwd: p.cwd, fresh: false })
      }
      return { sessionId: id }
    }
    if (['dsh/models', 'dsh/sessionModels', 'session/models'].includes(method)) {
      return { current: session?.selection ?? { provider: 'claude', model: 'host-settings' }, routable: true, groups: catalog, failures: [] }
    }
    if (!session) throw new CursorAcpError('ACP_SESSION_NOT_LOADED', 'Load the Claude session first.')
    if (method === 'session/cancel') {
      session.active?.abort()
      await this.stop(session)
      return { cancelled: true }
    }
    if (method === 'dsh/selectModel' || method === 'session/selectModel') {
      if (typeof p.model !== 'string' || !models.includes(p.model) || (p.reasoningEffort !== undefined && !efforts.includes(String(p.reasoningEffort)))) {
        throw new CursorAcpError('INVALID_MESSAGE', 'Unsupported Claude model or effort.')
      }
      session.selection = { provider: 'claude', model: p.model, ...(p.reasoningEffort ? { reasoningEffort: String(p.reasoningEffort) } : {}) }
      if (!session.active) await this.stop(session)
      return { selected: session.selection }
    }
    if (session.active) throw new CursorAcpError('PROMPT_IN_PROGRESS', 'A Claude prompt is active.')
    if (method !== 'session/prompt') throw new CursorAcpError('METHOD_NOT_SUPPORTED', 'Unsupported Claude CLI method.')
    if (!Array.isArray(p.prompt) || !p.prompt.length || !p.prompt.every(v => v?.type === 'text' && typeof v.text === 'string')) throw new CursorAcpError('INVALID_MESSAGE', 'Claude requires a text prompt.')
    const active = new AbortController()
    session.active = active
    let timer: NodeJS.Timeout | undefined
    try {
      let file = await locateClaudeTranscript(id, this.options.projectsDir, session.cwd)
      active.signal.throwIfAborted()
      if (file) session.fresh = false
      if (!file && !session.fresh) throw new CursorAcpError('HISTORY_UNAVAILABLE', 'The Claude transcript is unavailable.')
      let worker = session.worker
      if (worker && (worker.stopping || Math.abs((file?.stat.mtimeMs ?? 0) - worker.mtimeMs) > 50)) { await this.stop(session); worker = undefined }
      active.signal.throwIfAborted()
      if (!worker) {
        if ([...this.sessions.values()].filter(s => s.worker).length >= 30) throw new CursorAcpError('ACP_PROCESS_LIMIT', 'Too many Claude workers are active.')
        worker = this.launch(id, session, !!file)
      }
      clearTimeout(worker.idle)
      const result = new Promise<{ stopReason: string }>((resolve, reject) => {
        worker.turn = { resolve, reject, streamed: new Map(), tools: new Set(), partialTools: new Map() }
        if (timeoutMs !== undefined && Number.isFinite(timeoutMs)) {
          timer = setTimeout(() => { reject(new CursorAcpError('ACP_TIMEOUT', 'Claude prompt timed out.')); void this.stop(session) }, timeoutMs)
        }
        worker.child.stdin.write(JSON.stringify({ type: 'user', session_id: id, parent_tool_use_id: null, message: { role: 'user', content: p.prompt } }) + '\n')
      })
      const completed = await result
      if (!active.signal.aborted && session.worker === worker) {
        file = await locateClaudeTranscript(id, this.options.projectsDir, session.cwd)
        worker.mtimeMs = file?.stat.mtimeMs ?? 0
        if (file) session.fresh = false
        worker.idle = setTimeout(() => { if (!session.active && session.worker === worker) void this.stop(session) }, this.options.idleMs ?? 45 * 60_000)
        worker.idle.unref()
      }
      return completed
    } catch (error) {
      if (active.signal.aborted) return { stopReason: 'cancelled' }
      await this.stop(session)
      throw error
    } finally { clearTimeout(timer); session.active = undefined }
  }

  private launch(id: string, session: Session, resume: boolean) {
    const selection = session.selection
    const args = [...this.command!.prefix, ...(this.options.args ?? []), '--print', '--input-format', 'stream-json', '--output-format', 'stream-json',
      '--verbose', '--include-partial-messages', resume ? '--resume' : '--session-id', id,
      ...(selection ? ['--model', selection.model] : []), ...(selection?.reasoningEffort ? ['--effort', selection.reasoningEffort] : []), '--permission-mode', 'acceptEdits']
    const child = this.options.spawn ? this.options.spawn(this.command!.path, args, session.cwd)
      : spawn(this.command!.path, args, { cwd: session.cwd, stdio: 'pipe', windowsHide: true })
    let finish!: () => void
    const worker: Worker = { child, done: new Promise<void>(resolve => { finish = resolve }), mtimeMs: 0 }
    session.worker = worker
    const fail = () => {
      worker.turn?.reject(new CursorAcpError('CLAUDE_WORKER_FAILED', 'Claude stopped before completing the turn.'))
      worker.turn = undefined
    }
    child.stderr.resume()
    child.on('error', fail)
    child.stdin.on('error', () => { fail(); child.kill() })
    child.once('close', () => { fail(); clearTimeout(worker.idle); if (session.worker === worker) session.worker = undefined; finish() })
    const decoder = new StringDecoder('utf8')
    let buffer = ''
    child.stdout.on('data', (chunk: Buffer) => {
      if (!session.active) worker.idle?.refresh()
      buffer += decoder.write(chunk)
      let end: number
      try {
        while ((end = buffer.indexOf('\n')) >= 0) {
          if (end > 8 * 1024 * 1024) throw new Error('Claude stream frame is too large.')
          const line = buffer.slice(0, end); buffer = buffer.slice(end + 1)
          if (line.trim() && worker.turn) this.frame(id, worker, JSON.parse(line))
        }
        if (buffer.length > 8 * 1024 * 1024) throw Error()
      } catch { fail(); child.kill() }
    })
    return worker
  }

  private frame(id: string, worker: Worker, frame: Record<string, unknown>) {
    const t = worker.turn!
    if (frame.session_id && frame.session_id !== id) throw new CursorAcpError('SESSION_MISMATCH', 'Claude returned a different session.')
    const emit = (update: Record<string, unknown>) => {
      for (const listener of this.listeners) listener({ kind: 'notification', method: 'session/update', params: { sessionId: id, update } })
    }
    const chunk = (kind: string, text: unknown) => {
      if (typeof text === 'string' && text) emit({ sessionUpdate: kind === 'thinking' ? 'agent_thought_chunk' : 'agent_message_chunk', content: { type: 'text', text } })
    }
    const tool = (toolId: unknown, title: unknown, input: unknown) => {
      if (typeof toolId !== 'string' || t.tools.has(toolId)) return
      t.tools.add(toolId); emit({ sessionUpdate: 'tool_call', toolCallId: toolId, title, rawInput: input, status: 'in_progress' })
    }
    if (frame.type === 'stream_event') {
      const e = record(frame.event), b = record(e.content_block), d = record(e.delta), index = Number(e.index)
      if (e.type === 'message_start') t.streamed.clear()
      if (e.type === 'content_block_start' && b.type === 'tool_use') t.partialTools.set(index, { id: String(b.id), name: String(b.name), json: '' })
      if (e.type === 'content_block_delta') {
        const partial = t.partialTools.get(index)
        if (partial && typeof d.partial_json === 'string') partial.json += d.partial_json
        const kind = d.type === 'thinking_delta' ? 'thinking' : 'text'
        const text = d[kind]
        if (typeof text === 'string') { t.streamed.set(kind, (t.streamed.get(kind) ?? '') + text); chunk(kind, text) }
      }
      if (e.type === 'content_block_stop') {
        const partial = t.partialTools.get(index)
        if (partial) {
          let input: unknown = {}
          try { input = JSON.parse(partial.json) } catch { /* max_tokens can interrupt a tool input */ }
          tool(partial.id, partial.name, input)
          t.partialTools.delete(index)
        }
      }
    } else if (frame.type === 'assistant' || frame.type === 'user') {
      const content = record(frame.message).content
      for (const b of Array.isArray(content) ? content.map(record) : []) {
        if (b.type === 'tool_use') tool(b.id, b.name, b.input)
        if (b.type === 'tool_result') emit({ sessionUpdate: 'tool_call_update', toolCallId: b.tool_use_id, status: b.is_error ? 'failed' : 'completed', rawOutput: b.content })
        if (frame.type === 'assistant' && (b.type === 'text' || b.type === 'thinking')) {
          const full = b[b.type], streamed = t.streamed.get(b.type) ?? ''
          if (typeof full === 'string' && streamed.startsWith(full)) t.streamed.set(b.type, streamed.slice(full.length))
          else if (typeof full === 'string') { chunk(b.type, full.startsWith(streamed) ? full.slice(streamed.length) : full); t.streamed.delete(b.type) }
        }
      }
    } else if (frame.type === 'result') {
      worker.turn = undefined
      if (frame.is_error || frame.subtype !== 'success') t.reject(new CursorAcpError('CLAUDE_TURN_FAILED', 'Claude could not complete the turn.'))
      else t.resolve({ stopReason: 'end_turn' })
    }
  }

  private async stop(session: Session) {
    const worker = session.worker
    if (!worker) return
    if (worker.stopping) return worker.done
    worker.stopping = true
    clearTimeout(worker.idle)
    worker.turn?.resolve({ stopReason: 'cancelled' }); worker.turn = undefined
    worker.child.kill()
    const force = setTimeout(() => worker.child.kill('SIGKILL'), 1000)
    try { await worker.done } finally { clearTimeout(force) }
  }
  async close() {
    this.closed = true
    for (const session of this.sessions.values()) session.active?.abort()
    await Promise.all([...this.sessions.values()].map(session => this.stop(session)))
    this.sessions.clear(); this.listeners.clear()
  }
}
