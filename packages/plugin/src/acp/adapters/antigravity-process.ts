import { terminateProcess } from './terminate-process.js'
import { readAgyModels, cachedAgyModels, agySelectionArgs, type AgyCatalog, type AgySelection } from './antigravity/models.js'
import { prepareAgyImageDirectory, stageAgyImages, agyImagePrompt } from './antigravity/image-store.js'
import { parseAcpImage, type AcpImage } from '../image-content.js'
import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { Buffer } from 'node:buffer'
import { accessSync, constants, existsSync, statSync } from 'node:fs'
import { stat } from 'node:fs/promises'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'
import type { SafeLogger } from '../../logging.js'
import type {
  CursorAcpInbound,
  CursorAcpInboundHandler,
  CursorAcpLike,
  CursorAcpUnavailableHandler,
} from './cursor-process.js'

import { effectiveAgySelection, isUninitializedAntigravityTranscript } from './antigravity/transcript-loader.js'
import { TranscriptWatcher } from './antigravity/transcript-watcher.js'

const ACP_REQUEST_TIMEOUT_MS = 60_000
const ACP_START_TIMEOUT_MS = 20_000
const SESSION_WORKER_IDLE_MS = 45 * 60_000
const MAX_STDERR_CAPTURE_BYTES = 4 * 1024

export type SpawnAntigravityAcp = (binary: string, args: string[], cwd?: string) => ChildProcessWithoutNullStreams

export class AntigravityAcpError extends Error {
  constructor(readonly code: string, message: string, options?: ErrorOptions) {
    super(message, options)
    this.name = 'AntigravityAcpError'
  }
}

export function antigravitySpawnEnv(baseEnv: NodeJS.ProcessEnv = process.env, homeDir: string = homedir()): NodeJS.ProcessEnv {
  if (process.platform === 'linux' && !baseEnv.SSH_CONNECTION && !baseEnv.SSH_CLIENT && !baseEnv.SSH_TTY) {
    if ((!baseEnv.DISPLAY && !baseEnv.WAYLAND_DISPLAY)
      || Boolean(baseEnv.INVOCATION_ID || baseEnv.JOURNAL_STREAM)
      || existsSync(join(baseEnv.HOME || homeDir, '.gemini/antigravity-cli/antigravity-oauth-token'))) {
      return { ...baseEnv, SSH_CONNECTION: '127.0.0.1 0 127.0.0.1 22' }
    }
  }
  return baseEnv
}

export function resolveAntigravityBinary(preferred?: string): string {
  if (preferred && preferred.trim() !== '' && preferred !== 'agent' && preferred !== 'cursor' && preferred !== 'agy') {
    return preferred.trim()
  }
  for (const path of [join(homedir(), '.local/bin/agy'), '/var/lib/dsh/.local/bin/agy']) {
    try {
      accessSync(path, constants.X_OK)
      if (statSync(path).isFile()) return path
    } catch { /* Try the next installation, then PATH. */ }
  }
  return 'agy'
}

interface AgyPrompt {
  sessionId: string
  promptText: string
  images: AcpImage[]
  timeoutMs?: number
  timer?: NodeJS.Timeout
  resolve: (value: unknown) => void
  reject: (error: Error) => void
}

export interface AntigravityAcpClientOptions {
  skipPermissions?: boolean
  conversationId?: string
  /** Internal process bound to one conversation. */
  sessionWorker?: boolean
  cwd?: string
  args?: string[]
  readModels?: () => Promise<AgyCatalog>
  brainDir?: string
  idleTimeoutMs?: number
}

/**
 * Host-local stdio client for Google Antigravity CLI (`agy --input-format stream-json --output-format stream-json`).
 * Maps Antigravity's stream-json NDJSON events to the standard Agent ACP gateway protocol.
 */
export class AntigravityAcpClient implements CursorAcpLike {
  private process?: ChildProcessWithoutNullStreams
  private readonly inboundHandlers = new Set<CursorAcpInboundHandler>()
  private readonly unavailableHandlers = new Set<CursorAcpUnavailableHandler>()
  private watcher?: TranscriptWatcher
  private stdoutBuffer: Buffer = Buffer.alloc(0)
  private stderrBytes = 0
  private ready = false
  private closed = false
  private startPromise?: Promise<void>
  private activeConversationId?: string
  private readonly skipPermissions: boolean
  private readonly sessionWorker: boolean
  private initialConversationClaimed = false
  private readonly sessions = new Map<string, AntigravityAcpClient>()
  private syncedTranscriptMtimeMs = 0
  private startedAtMs = 0
  private idleTimer?: ReturnType<typeof setTimeout>
  private readonly idleTimeoutMs: number
  private onIdleClose?: () => void
  private readonly sessionCwds = new Map<string, string>()
  private spare?: Promise<AntigravityAcpClient>
  private spareCwd?: string
  private readonly args: string[]
  private readonly cwd: string
  private readonly readModels: () => Promise<AgyCatalog>
  private readonly brainDir?: string
  private readonly dispatchedThinkingSteps = new Set<number>()
  private readonly selections = new Map<string, AgySelection>()
  private readonly deferredSelections = new Set<string>()
  private readonly sessionLocks = new Map<string, Promise<void>>()
  private readonly pendingPromptRoutes = new Map<string, Set<{ cancelled: boolean }>>()
  private readonly queuedPrompts: AgyPrompt[] = []
  private unsolicitedTurnActive = false
  private currentPromptPending?: AgyPrompt

  constructor(
    private readonly binary: string = 'agy',
    private readonly logger?: SafeLogger,
    private readonly spawnAcp: SpawnAntigravityAcp = (bin, args, cwd) => spawn(bin, args, {
      cwd,
      stdio: ['pipe', 'pipe', 'pipe'],
      windowsHide: true,
      env: antigravitySpawnEnv(process.env),
    }),
    options: AntigravityAcpClientOptions = {},
  ) {
    const loadModels = options.readModels ?? (() => readAgyModels(resolveAntigravityBinary(this.binary)))
    this.readModels = options.sessionWorker ? loadModels : cachedAgyModels(loadModels)
    this.args = options.args ?? ['--input-format', 'stream-json', '--output-format', 'stream-json']
    this.cwd = options.cwd ?? process.cwd()
    this.idleTimeoutMs = options.idleTimeoutMs ?? SESSION_WORKER_IDLE_MS
    this.brainDir = options.brainDir
    this.sessionWorker = options.sessionWorker === true
    this.initialConversationClaimed = options.conversationId !== undefined
    this.skipPermissions = options.skipPermissions === true
    this.activeConversationId = options.conversationId
  }

  start(): Promise<void> {
    if (this.closed) return Promise.reject(new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'The Antigravity domain is closed.'))
    if (this.ready) return Promise.resolve()
    this.startPromise ??= this.startOnce().finally(() => { this.startPromise = undefined })
    return this.startPromise
  }

  isReady(): boolean { return this.ready }

  private async readOAuthTokenMtimeMs(): Promise<number> {
    const configDir = this.brainDir ? dirname(this.brainDir) : join(homedir(), '.gemini/antigravity-cli')
    try {
      return (await stat(join(configDir, 'antigravity-oauth-token'))).mtimeMs
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return 0
      throw error
    }
  }

  private async readTranscriptMtimeMs(conversationId = this.activeConversationId): Promise<number> {
    if (!conversationId) return 0
    const brain = this.brainDir ?? join(homedir(), '.gemini/antigravity-cli/brain')
    try {
      return (await stat(join(brain, conversationId, '.system_generated/logs/transcript.jsonl'))).mtimeMs
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return 0
      throw error
    }
  }

  private resetIdleTimer(): void {
    clearTimeout(this.idleTimer)
    if (!this.onIdleClose || this.closed || this.currentPromptPending) return
    this.idleTimer = setTimeout(() => {
      if (!this.currentPromptPending) this.onIdleClose?.()
    }, this.idleTimeoutMs)
    this.idleTimer.unref?.()
  }

  private prepareSession(conversationId?: string, cwd = this.cwd, selectionArgs?: string[], onSpareIdle?: () => void): Promise<AntigravityAcpClient> {
    if (this.closed) return Promise.reject(new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'The Antigravity domain is closed.'))
    const worker = new AntigravityAcpClient(this.binary, this.logger, this.spawnAcp, {
      args: selectionArgs ? [...withoutSelectionArgs(this.args), ...selectionArgs] : this.args,
      readModels: this.readModels,
      skipPermissions: this.skipPermissions,
      sessionWorker: true,
      idleTimeoutMs: this.idleTimeoutMs,
      cwd,
      brainDir: this.brainDir,
      ...(conversationId === undefined ? {} : { conversationId }),
    })
    worker.onIdleClose = () => {
      const id = worker.activeConversationId
      if (id && this.sessions.get(id) === worker) this.sessions.delete(id)
      onSpareIdle?.()
      void worker.close()
    }
    worker.onInbound(frame => { for (const handler of this.inboundHandlers) handler(frame) })
    return worker.start().then(async () => {
      if (this.closed) {
        await worker.close()
        throw new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'The Antigravity domain is closed.')
      }
      if (!worker.activeConversationId || (conversationId !== undefined && worker.activeConversationId !== conversationId)) {
        await worker.close()
        throw new AntigravityAcpError('SESSION_MISMATCH', 'Antigravity initialized the wrong conversation.')
      }
      return worker
    }).catch(async error => { await worker.close(); throw error })
  }

  private warmNextSession(cwd = this.cwd): void {
    if (this.sessionWorker || this.closed || this.spare !== undefined) return
    const spare = this.prepareSession(undefined, cwd, undefined, () => {
      if (this.spare === spare) this.spare = undefined
    })
    this.spareCwd = cwd
    this.spare = spare
    // Observe startup failures even when nobody has requested the spare yet.
    void spare.catch(() => { if (this.spare === spare) this.spare = undefined })
  }

  prewarmSession(cwd: string): void {
    if (this.sessionWorker || this.closed || (this.spare !== undefined && this.spareCwd === cwd)) return
    const previous = this.spare
    this.spare = undefined
    if (previous !== undefined) void previous.then(worker => worker.close()).catch(() => undefined)
    this.warmNextSession(cwd)
  }

  private withSessionLock<T>(sessionId: string, run: () => Promise<T>): Promise<T> {
    const previous = this.sessionLocks.get(sessionId) ?? Promise.resolve()
    const work = previous.then(() => {
      if (this.closed) throw new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'The Antigravity domain is closed.')
      return run()
    })
    const release = () => { if (this.sessionLocks.get(sessionId) === tail) this.sessionLocks.delete(sessionId) }
    const tail = work.then(release, release)
    this.sessionLocks.set(sessionId, tail)
    return work
  }

  async call(method: string, params: unknown, timeoutMs?: number): Promise<unknown> {
    if (!this.ready) {
      if (this.startPromise) {
        await this.startPromise
      } else if (!this.closed) {
        await this.start()
      }
    }
    if (!this.ready) throw new AntigravityAcpError('ANTIGRAVITY_UNAVAILABLE', 'Antigravity ACP is not ready.')

    if (method === 'initialize') {
      return {
        protocolVersion: 1,
        capabilities: {
          loadSession: true,
          promptTypes: ['text', 'image'],
        },
        agentInfo: {
          name: 'antigravity',
          version: '1.2.16',
        },
        backend: 'antigravity',
      }
    }

    if (method === 'session/new') {
      if (this.currentPromptPending || this.unsolicitedTurnActive) throw new AntigravityAcpError('PROMPT_IN_PROGRESS', 'A prompt is in progress.')
      const cwd = typeof (params as Record<string, unknown>)?.cwd === 'string' ? (params as Record<string, unknown>).cwd as string : this.cwd
      if (!this.initialConversationClaimed && this.activeConversationId !== undefined && cwd === this.cwd) {
        this.initialConversationClaimed = true
        this.warmNextSession(cwd)
        return { sessionId: this.activeConversationId }
      }
      const cached = this.spare
      const pending = cached !== undefined && this.spareCwd === cwd ? cached : this.prepareSession(undefined, cwd)
      if (cached !== undefined && this.spareCwd !== cwd) void cached.then(worker => worker.close()).catch(() => undefined)
      this.spare = undefined
      let worker = await pending
      if (pending === cached && await worker.readOAuthTokenMtimeMs() > worker.startedAtMs) {
        await worker.close()
        worker = await this.prepareSession(undefined, cwd)
      }
      const sessionId = worker.activeConversationId!
      if (sessionId === this.activeConversationId || this.sessions.has(sessionId)) {
        await worker.close()
        throw new AntigravityAcpError('SESSION_MISMATCH', 'Antigravity reused an existing conversation for session/new.')
      }
      this.sessions.set(sessionId, worker)
      this.sessionCwds.set(sessionId, worker.cwd)
      worker.resetIdleTimer()
      this.warmNextSession(cwd)
      return { sessionId }
    }

    if (method === 'dsh/sessionModels') {
      const sessionId = String((params as Record<string, unknown>).sessionId)
      const catalog = await this.readModels().catch(() => undefined)
      const current = this.selections.get(sessionId) ?? await effectiveAgySelection(sessionId, this.brainDir, catalog)
      return { current: current ?? { provider: 'antigravity', model: 'host-settings' },
        routable: Boolean(catalog), groups: catalog?.groups ?? [], failures: [] }
    }
    if (method === 'dsh/selectModel') {
      const p = params as { sessionId: string; model: string; reasoningEffort?: string; cwd?: string }
      return this.withSessionLock(p.sessionId, async () => {
        const current = this.sessions.get(p.sessionId) ?? (p.sessionId === this.activeConversationId ? this : undefined)
        if (!current && !p.cwd && !this.sessionCwds.has(p.sessionId)) throw new AntigravityAcpError('SESSION_MISMATCH', 'Load the conversation before selecting its model.')
        if (current?.currentPromptPending || current?.unsolicitedTurnActive) throw new AntigravityAcpError('PROMPT_IN_PROGRESS', 'Stop the reply before changing its model.')
        const chosen = agySelectionArgs(await this.readModels(), p.model, p.reasoningEffort)
        const previous = this.selections.get(p.sessionId)
        if (current?.isReady() && previous?.model === chosen.selection.model
          && previous.reasoningEffort === chosen.selection.reasoningEffort) return { selected: previous }
        // Resume the same conversation with real CLI flags. Keep the old process usable on startup failure.
        const cwd = current?.cwd ?? p.cwd ?? this.sessionCwds.get(p.sessionId)!
        let replacement: AntigravityAcpClient
        try {
          replacement = await this.prepareSession(p.sessionId, cwd, chosen.args)
        } catch (error) {
          if (!(error instanceof AntigravityAcpError && error.code === 'SESSION_MISMATCH')
            || !await isUninitializedAntigravityTranscript(p.sessionId, this.brainDir)) throw error
          // AGY may mint a different id until the original worker writes its first turn.
          // Keep that worker and resume with the selected flags once its transcript exists.
          this.sessionCwds.set(p.sessionId, cwd)
          this.selections.set(p.sessionId, chosen.selection)
          this.deferredSelections.add(p.sessionId)
          return { selected: chosen.selection }
        }
        this.deferredSelections.delete(p.sessionId)
        if (current?.currentPromptPending || current?.unsolicitedTurnActive) { await replacement.close(); throw new AntigravityAcpError('PROMPT_IN_PROGRESS', 'A reply started during model selection.') }
        this.sessions.set(p.sessionId, replacement)
        this.sessionCwds.set(p.sessionId, replacement.cwd)
        this.selections.set(p.sessionId, chosen.selection)
        replacement.selections.set(p.sessionId, chosen.selection)
        if (current && current !== this) await current.close()
        else if (current === this) {
          // The coordinator stays ready and routes this id to the replacement worker.
          this.activeConversationId = undefined
          await this.stopProcess()
        }
        this.emitNotification('session/update', { sessionId: p.sessionId, update: { sessionUpdate: 'model_selection', selected: chosen.selection } })
        return { selected: chosen.selection }
      })
    }

    const sessionId = typeof (params as Record<string, unknown>)?.sessionId === 'string'
      ? (params as Record<string, unknown>).sessionId as string : undefined
    if (!this.sessionWorker && method === 'session/cancel' && sessionId !== undefined) {
      for (const route of this.pendingPromptRoutes.get(sessionId) ?? []) route.cancelled = true
      const worker = this.sessions.get(sessionId) ?? (sessionId === this.activeConversationId && this.process ? this : undefined)
      if (!worker) return { cancelled: true }
      if (worker !== this) return worker.call(method, params, timeoutMs)
      await this.cancelTurn()
      return { cancelled: true }
    }
    if (!this.sessionWorker && sessionId !== undefined) {
      const current = this.sessions.get(sessionId) ?? (sessionId === this.activeConversationId ? this : undefined)
      // An active worker owns its FIFO already. Enqueue synchronously so a timeout
      // or exit in this tick also settles this prompt.
      if (!this.sessionLocks.has(sessionId) && (current?.currentPromptPending || current?.unsolicitedTurnActive)) {
        return current.callWorker(method, params, timeoutMs)
      }
      const ticket = { cancelled: false }
      const waiting = this.pendingPromptRoutes.get(sessionId) ?? new Set<typeof ticket>()
      if (method === 'session/prompt') {
        waiting.add(ticket)
        this.pendingPromptRoutes.set(sessionId, waiting)
      }
      try {
        const worker = await this.withSessionLock(sessionId, () => ticket.cancelled ? Promise.resolve(this) : this.resolveWorker(sessionId, method, params))
        if (ticket.cancelled) return { stopReason: 'cancelled' }
        return worker.callWorker(method, params, timeoutMs)
      } finally {
        waiting.delete(ticket)
        if (!waiting.size && this.pendingPromptRoutes.get(sessionId) === waiting) this.pendingPromptRoutes.delete(sessionId)
      }
    }
    return this.callWorker(method, params, timeoutMs)
  }

  private async resolveWorker(sessionId: string, method: string, params: unknown): Promise<AntigravityAcpClient> {
    const worker = this.sessions.get(sessionId) ?? (sessionId === this.activeConversationId && this.process ? this : undefined)
    if (worker?.currentPromptPending || worker?.unsolicitedTurnActive) return worker
    if (worker) clearTimeout(worker.idleTimer)
    try {
      const checkDisk = method === 'session/prompt' && worker && worker.syncedTranscriptMtimeMs > 0
      const stale = checkDisk && await worker.readTranscriptMtimeMs(sessionId) > worker.syncedTranscriptMtimeMs + 50
      const tokenMtime = method === 'session/prompt' ? await this.readOAuthTokenMtimeMs() : 0
      const authRefreshed = worker && worker.startedAtMs > 0 && tokenMtime > worker.startedAtMs + 50
      const spare = this.spare
      if (tokenMtime && spare) {
        void spare.then(candidate => {
          if (this.spare === spare && tokenMtime > candidate.startedAtMs) {
            this.spare = undefined
            return candidate.close()
          }
        }).catch(() => undefined)
      }
      const applySelection = method === 'session/prompt' && this.deferredSelections.has(sessionId)
        && !await isUninitializedAntigravityTranscript(sessionId, this.brainDir)
      if (worker?.currentPromptPending || worker?.unsolicitedTurnActive) return worker
      if (!worker?.isReady() || stale || authRefreshed || applySelection) {
        const requestedCwd = (params as { cwd?: unknown }).cwd
        const cwd = worker?.cwd ?? this.sessionCwds.get(sessionId) ?? (typeof requestedCwd === 'string' ? requestedCwd : this.cwd)
        this.sessions.delete(sessionId)
        if (worker === this) { this.activeConversationId = undefined; await this.stopProcess() }
        else await worker?.close()
        const selected = this.selections.get(sessionId)
        const args = selected && selected.model !== 'host-settings'
          ? agySelectionArgs(await this.readModels(), selected.model, selected.reasoningEffort).args : undefined
        const replacement = await this.prepareSession(sessionId, cwd, args)
        if (selected) replacement.selections.set(sessionId, selected)
        this.deferredSelections.delete(sessionId)
        this.sessions.set(sessionId, replacement)
        this.sessionCwds.set(sessionId, cwd)
        return replacement
      }
      return worker
    } finally { worker?.resetIdleTimer() }
  }

  private async callWorker(method: string, params: unknown, timeoutMs?: number): Promise<unknown> {
    if (method === 'session/load') {
      const { sessionId } = params as { sessionId: string }
      if (sessionId !== this.activeConversationId) throw new AntigravityAcpError('SESSION_MISMATCH', 'The process is bound to another conversation.')
      return { sessionId }
    }

    if (method === 'session/cancel') {
      await this.cancelTurn()
      return { cancelled: true }
    }

    if (method === 'session/prompt') {
      const p = params as { sessionId: string; prompt: Array<{ type: string; text?: string }> }
      const promptText = p.prompt.filter(item => item.type === 'text').map(item => item.text ?? '').join('\n')
      const images = p.prompt.filter(item => item.type === 'image').map(parseAcpImage)
      if (images.length > 4) throw new AntigravityAcpError('INVALID_MESSAGE', 'Too many AGY image attachments.')
      return this.sendPrompt(p.sessionId, promptText, images, timeoutMs)
    }

    throw new AntigravityAcpError('METHOD_NOT_SUPPORTED', `Method ${method} is not supported by Antigravity ACP adapter.`)
  }

  async respond(_id: string | number, _result: unknown): Promise<void> {
    throw new AntigravityAcpError('METHOD_NOT_SUPPORTED', 'Antigravity interactive approval responses are not supported.')
  }

  async respondError(_id: string | number, _code: number, _message: string): Promise<void> {
    throw new AntigravityAcpError('METHOD_NOT_SUPPORTED', 'Antigravity interactive approval responses are not supported.')
  }

  onInbound(handler: CursorAcpInboundHandler): () => void {
    this.inboundHandlers.add(handler)
    return () => this.inboundHandlers.delete(handler)
  }

  onUnavailable(handler: CursorAcpUnavailableHandler): () => void {
    this.unavailableHandlers.add(handler)
    return () => this.unavailableHandlers.delete(handler)
  }

  private rejectQueuedPrompts(error: Error): void {
    for (const prompt of this.queuedPrompts.splice(0)) prompt.reject(error)
  }

  async cancelTurn(): Promise<void> {
    this.unsolicitedTurnActive = false
    this.rejectQueuedPrompts(new AntigravityAcpError('ANTIGRAVITY_CANCELLED', 'Antigravity turn cancelled.'))
    if (this.currentPromptPending) {
      clearTimeout(this.currentPromptPending.timer)
      const pending = this.currentPromptPending
      this.currentPromptPending = undefined
      pending.resolve({ stopReason: 'cancelled' })
    }

    if (this.watcher) {
      this.watcher.stop()
      this.watcher = undefined
    }

    const child = this.process
    this.process = undefined
    this.ready = false
    this.stdoutBuffer = Buffer.alloc(0)

    if (child !== undefined && child.exitCode === null && !child.killed) {
      child.stdout.removeAllListeners('data')
      child.stderr.removeAllListeners('data')
      terminateProcess(child, 'SIGINT')
    }

    if (this.activeConversationId && !this.closed) {
      void this.start().catch(err => {
        this.logger?.warn('Failed to restart Antigravity process after cancellation', { error: String(err) })
      })
    }
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.rejectQueuedPrompts(new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'Antigravity ACP was closed.'))
    clearTimeout(this.idleTimer)
    const spare = this.spare
    this.spare = undefined
    void spare?.then(worker => worker.close()).catch(() => undefined)
    if (this.sessions.size) await Promise.all([...this.sessions.values()].map(worker => worker.close()))
    this.sessions.clear()
    this.ready = false
    if (this.currentPromptPending) {
      clearTimeout(this.currentPromptPending.timer)
      this.currentPromptPending.reject(new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'Antigravity ACP was closed.'))
      this.currentPromptPending = undefined
    }
    await this.stopProcess()
  }

  private async stopProcess(): Promise<void> {
    if (this.watcher) {
      this.watcher.stop()
      this.watcher = undefined
    }
    const child = this.process
    this.process = undefined
    if (child === undefined || child.exitCode !== null || child.killed) return
    await new Promise<void>(resolve => {
      const timer = setTimeout(() => {
        child.kill('SIGKILL')
        resolve()
      }, 2_000)
      timer.unref?.()
      child.once('exit', () => {
        clearTimeout(timer)
        resolve()
      })
      child.kill('SIGTERM')
    })
  }

  private async startOnce(): Promise<void> {
    if (this.process !== undefined) {
      throw new AntigravityAcpError('ANTIGRAVITY_STARTING', 'Antigravity ACP is already starting.')
    }
    const bin = resolveAntigravityBinary(this.binary)
    const imageDirectory = await prepareAgyImageDirectory()
    if (this.closed) throw new AntigravityAcpError('ANTIGRAVITY_CLOSED', 'The Antigravity domain is closed.')
    const args = [...this.args, '--add-dir', imageDirectory]
    if (this.activeConversationId) {
      args.push('--conversation', this.activeConversationId)
    }
    if (this.skipPermissions) {
      args.push('--dangerously-skip-permissions')
    }
    this.startedAtMs = Date.now()
    const child = this.spawnAcp(bin, args, this.cwd)
    this.process = child
    this.stdoutBuffer = Buffer.alloc(0)
    this.stderrBytes = 0

    let initResolved = false
    let rejectInit: ((error: Error) => void) | undefined
    let initTimer: NodeJS.Timeout | undefined
    const initPromise = new Promise<void>((resolve, reject) => {
      rejectInit = reject
      initTimer = setTimeout(() => {
        if (!initResolved) {
          reject(new AntigravityAcpError('ANTIGRAVITY_INIT_TIMEOUT', 'Timed out waiting for Antigravity init event.'))
        }
      }, ACP_START_TIMEOUT_MS)
      initTimer.unref?.()

      const checkInit = (chunk: Buffer) => {
        this.consumeStdout(chunk, (event) => {
          if (event.event === 'init') {
            initResolved = true
            clearTimeout(initTimer)
            const conversationId = (event as Record<string, unknown>).conversation_id
            if (typeof conversationId === 'string') {
              this.activeConversationId = conversationId
              this.attachWatcher(conversationId)
            }
            resolve()
          }
        })
      }

      child.stdout.on('data', chunk => {
        if (this.process !== child) return
        if (!initResolved) {
          checkInit(Buffer.from(chunk as Uint8Array))
        } else {
          this.consumeStdout(Buffer.from(chunk as Uint8Array))
        }
      })
    })

    child.stderr.on('data', chunk => {
      this.stderrBytes = Math.min(MAX_STDERR_CAPTURE_BYTES, this.stderrBytes + Buffer.byteLength(chunk))
    })

    child.on('error', error => {
      if (this.process !== child) return
      this.ready = false
      if (!initResolved) {
        rejectInit?.(new AntigravityAcpError('ANTIGRAVITY_BINARY_UNAVAILABLE', 'Failed to start the Antigravity CLI.', { cause: error }))
      }
      if (!this.closed) {
        this.logger?.warn('Antigravity binary error', { message: error.message })
        this.notifyUnavailable('ANTIGRAVITY_BINARY_UNAVAILABLE')
      }
    })

    child.on('exit', (code, signal) => {
      if (this.process !== child) return
      this.unsolicitedTurnActive = false
      this.rejectQueuedPrompts(new AntigravityAcpError('ANTIGRAVITY_EXITED', 'Antigravity exited unexpectedly.'))
      this.process = undefined
      this.ready = false
      if (!initResolved) {
        rejectInit?.(new AntigravityAcpError('ANTIGRAVITY_EXITED', 'Antigravity exited before initialization.'))
      }
      if (this.currentPromptPending) {
        clearTimeout(this.currentPromptPending.timer)
        this.currentPromptPending.reject(new AntigravityAcpError('ANTIGRAVITY_EXITED', 'Antigravity exited unexpectedly.'))
        this.currentPromptPending = undefined
      }
      if (!this.closed) {
        this.logger?.warn('Antigravity process exited', { code: code ?? 'none', signal: signal ?? 'none' })
        this.notifyUnavailable('ANTIGRAVITY_EXITED')
      }
    })

    try {
      await initPromise
      this.syncedTranscriptMtimeMs = await this.readTranscriptMtimeMs()
      if (this.process !== child || this.closed) throw new AntigravityAcpError('ANTIGRAVITY_EXITED', 'Antigravity stopped during initialization.')
      this.ready = true
      this.resetIdleTimer()
      this.warmNextSession()
      this.logger?.info('Antigravity ACP ready', { conversationId: this.activeConversationId })
    } catch (err) {
      if (this.process === child) {
        this.process = undefined
        this.ready = false
        this.watcher?.stop()
        this.watcher = undefined
      }
      terminateProcess(child)
      throw err
    } finally {
      clearTimeout(initTimer)
    }
  }

  private sendPrompt(sessionId: string, promptText: string, images: AcpImage[], timeoutMs?: number): Promise<unknown> {
    if (!this.process || this.closed) throw new AntigravityAcpError('ANTIGRAVITY_UNAVAILABLE', 'Antigravity ACP is not ready.')
    if (this.queuedPrompts.length >= 32) throw new AntigravityAcpError('RATE_LIMITED', 'The Antigravity worker already has 32 queued prompts.')
    return new Promise((resolve, reject) => {
      const prompt = { sessionId, promptText, images, timeoutMs, resolve, reject }
      if (this.currentPromptPending || this.unsolicitedTurnActive) this.queuedPrompts.push(prompt)
      else void this.dispatchPrompt(prompt)
    })
  }

  private async dispatchPrompt(prompt: AgyPrompt): Promise<void> {
    this.currentPromptPending = prompt
    clearTimeout(this.idleTimer)
    try {
      const { sessionId, images, timeoutMs } = prompt
      const text = images.length ? agyImagePrompt(prompt.promptText, await stageAgyImages(sessionId, images)) : prompt.promptText
      if (this.closed || this.currentPromptPending !== prompt) return
      const selected = this.selections.get(sessionId)
      if (selected && !this.deferredSelections.has(sessionId)) this.emitNotification('session/update', { sessionId, update: { sessionUpdate: 'model_selection', selected } })
      if (this.closed || this.currentPromptPending !== prompt) return
      if (timeoutMs !== undefined && Number.isFinite(timeoutMs)) {
        prompt.timer = setTimeout(() => {
          prompt.reject(new AntigravityAcpError('ANTIGRAVITY_REQUEST_TIMEOUT', 'Antigravity turn timed out.'))
          // The CLI may still emit a result for this turn. Retire it before another write.
          void this.cancelTurn()
        }, timeoutMs)
        prompt.timer.unref()
      }
      this.process!.stdin.write(JSON.stringify({ event: 'user', message: { content: text } }) + '\n')
    } catch (error) {
      if (this.currentPromptPending !== prompt) return
      clearTimeout(prompt.timer)
      prompt.reject(error as Error)
      this.advancePromptQueue()
    }
  }

  private advancePromptQueue(): void {
    this.currentPromptPending = undefined
    const next = !this.closed && this.process ? this.queuedPrompts.shift() : undefined
    if (next) void this.dispatchPrompt(next)
    else this.resetIdleTimer()
  }

  private attachWatcher(conversationId: string): void {
    if (this.watcher) {
      this.watcher.stop()
      this.watcher = undefined
    }
    const watcher = new TranscriptWatcher(conversationId, this.brainDir, { startFromEnd: true })
    this.watcher = watcher
    this.dispatchedThinkingSteps.clear()

    watcher.on('step', () => { this.resetIdleTimer(); this.currentPromptPending?.timer?.refresh() })
    watcher.on('thinking', ({ stepIndex, thinking }) => {
      if (!this.currentPromptPending && !this.unsolicitedTurnActive) return
      if (this.dispatchedThinkingSteps.has(stepIndex)) return
      const trimmed = thinking?.trim()
      if (!trimmed) return
      this.dispatchedThinkingSteps.add(stepIndex)
      const sessionId = this.currentPromptPending?.sessionId ?? this.activeConversationId ?? 'default'
      this.emitNotification('session/update', {
        sessionId,
        update: {
          sessionUpdate: 'agent_thought_chunk',
          text: `${trimmed}\n\n`,
        },
      })
    })

    watcher.start()
  }

  private consumeStdout(chunk: Buffer, onRawEvent?: (event: Record<string, unknown>) => void): void {
    this.resetIdleTimer()
    this.stdoutBuffer = Buffer.concat([this.stdoutBuffer, chunk])
    while (true) {
      const newlineIndex = this.stdoutBuffer.indexOf(0x0a)
      if (newlineIndex === -1) break

      const line = this.stdoutBuffer.subarray(0, newlineIndex).toString('utf8').trim()
      this.stdoutBuffer = this.stdoutBuffer.subarray(newlineIndex + 1)
      if (line === '') continue

      try {
        const parsed = JSON.parse(line) as Record<string, unknown>
        if (onRawEvent) {
          onRawEvent(parsed)
        }
        this.handleAgyEvent(parsed)
        void this.watcher?.flush().catch(() => undefined)
      } catch (err) {
        this.logger?.debug('Failed to parse agy stdout line', { code: 'INVALID_AGY_STREAM_EVENT' })
      }
    }
  }

  private handleAgyEvent(event: Record<string, unknown>): void {
    const eventName = event.event
    const current = this.currentPromptPending
    current?.timer?.refresh()
    const sessionId = current?.sessionId ?? this.activeConversationId ?? 'default'

    if (eventName === 'step_update' && typeof event.step_update === 'object' && event.step_update !== null) {
      if (!current) this.unsolicitedTurnActive = true
      const step = event.step_update as Record<string, unknown>
      const stepType = step.step_type

      if (stepType === 'agent_response' && typeof step.text_delta === 'string') {
        this.emitNotification('session/update', {
          sessionId,
          update: {
            sessionUpdate: 'agent_message_chunk',
            text: step.text_delta,
          },
        })
      } else if (stepType === 'thought' || stepType === 'reasoning') {
        const text = typeof step.text_delta === 'string'
          ? step.text_delta
          : typeof step.thought === 'string'
            ? step.thought
            : typeof step.reasoning === 'string'
              ? step.reasoning
              : undefined
        if (text) {
          if (typeof step.step_index === 'number') {
            this.dispatchedThinkingSteps.add(step.step_index)
          }
          this.emitNotification('session/update', {
            sessionId,
            update: {
              sessionUpdate: 'agent_thought_chunk',
              text,
            },
          })
        }
      } else if (stepType === 'tool') {
        const toolInfo = (step.tool_info as Record<string, unknown>) ?? {}
        const toolName = typeof step.tool_name === 'string' ? step.tool_name : (toolInfo.name as string) ?? 'tool'
        const callId = String(step.step_index ?? Date.now())

        if (step.state === 'ACTIVE') {
          this.emitNotification('session/update', {
            sessionId,
            update: {
              sessionUpdate: 'tool_call',
              callId,
              name: toolName,
              parameters: toolInfo.parameters ?? {},
            },
          })
        } else if (step.state === 'DONE') {
          const status = step.status === 'ERROR' ? 'failed' : 'completed'
          this.emitNotification('session/update', {
            sessionId,
            update: {
              sessionUpdate: 'tool_call_update',
              callId,
              status,
              output: typeof toolInfo.output === 'string' ? toolInfo.output : JSON.stringify(toolInfo.output ?? ''),
            },
          })
        }
      }
    } else if (eventName === 'result' && typeof event.result === 'object' && event.result !== null) {
      const result = event.result as Record<string, unknown>
      if (current) {
        clearTimeout(current.timer)
        const finish = async () => {
          try {
            await this.watcher?.flush()
          } catch {
            // ignore flush errors
          }
          let mtime: number
          try {
            mtime = await this.readTranscriptMtimeMs()
          } catch (error) {
            if (this.currentPromptPending !== current) return
            current.reject(error as Error)
            this.advancePromptQueue()
            return
          }
          if (this.currentPromptPending !== current) return
          this.syncedTranscriptMtimeMs = mtime
          const retire = result.status === 'ERROR' && !this.queuedPrompts.length && /UNAUTHENTICATED|\b401\b/i.test(String(result.error ?? ''))
          if (result.status === 'ERROR') {
            current.reject(new AntigravityAcpError('ANTIGRAVITY_TURN_FAILED', String(result.error ?? 'Execution error')))
          } else {
            current.resolve({ stopReason: 'end_turn', response: result.response })
          }
          this.advancePromptQueue()
          if (retire) {
            if (this.sessionWorker) this.ready = false
            else this.activeConversationId = undefined // Keep the coordinator available for other sessions.
            void this.stopProcess()
          }
        }
        void finish()
      } else {
        const child = this.process
        void (async () => {
          await this.watcher?.flush().catch(() => undefined)
          if (!this.unsolicitedTurnActive || this.currentPromptPending) return
          const mtime = await this.readTranscriptMtimeMs().catch(() => undefined)
          if (this.closed || this.process !== child || !this.unsolicitedTurnActive) return
          this.unsolicitedTurnActive = false
          if (mtime !== undefined) this.syncedTranscriptMtimeMs = mtime
          this.emitNotification('session/update', { sessionId, update: { sessionUpdate: 'prompt_completed', stopReason: 'end_turn' } })
          if (!this.currentPromptPending) this.advancePromptQueue()
        })()
      }
    }
  }

  private emitNotification(method: string, params: unknown): void {
    const notification: CursorAcpInbound = { kind: 'notification', method, params }
    for (const handler of this.inboundHandlers) {
      try {
        handler(notification)
      } catch (err) {
        this.logger?.warn('Error in inbound ACP handler', { error: String(err) })
      }
    }
  }

  private notifyUnavailable(code: string): void {
    for (const handler of this.unavailableHandlers) {
      try {
        handler(code)
      } catch (err) {
        this.logger?.warn('Error in unavailable ACP handler', { error: String(err) })
      }
    }
  }
}

function withoutSelectionArgs(args: string[]): string[] {
  const filtered: string[] = []
  for (let i = 0; i < args.length; i++) {
    if (args[i] === '--model' || args[i] === '--effort') { i++; continue }
    if (args[i]!.startsWith('--model=') || args[i]!.startsWith('--effort=')) continue
    filtered.push(args[i]!)
  }
  return filtered
}
