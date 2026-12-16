import { randomUUID } from 'node:crypto'
import { readdir, realpath, stat } from 'node:fs/promises'
import { homedir } from 'node:os'
import { basename, isAbsolute, join, relative, resolve } from 'node:path'
import type {
  AcpModelSelection,
  AcpSessionModels,
  AgentAcpStreamClosedData,
} from '@dsh-remote/protocol'
import { z } from 'zod'
import type { ResolvedAcpBackendConfig, ResolvedAcpConfig } from '../config.js'
import type { SafeLogger } from '../logging.js'
import { RpcError, safeErrorCode } from '../safe-error.js'
import { PLUGIN_VERSION } from '../version.js'
import {
  discoverAntigravitySessions,
  discoverAntigravityWorkspaceCounts,
  discoverAntigravityWorkspaces,
  isUninitializedAntigravityTranscript,
  loadTranscriptEventsSlice,
  resolveAntigravityBlankSession,
} from './adapters/antigravity/transcript-loader.js'
import { AntigravityTmuxClient } from './adapters/antigravity-tmux/antigravity-tmux-client.js'
import { resolveAntigravityConversationRootSync } from './adapters/antigravity/roots.js'
import { parseAcpCall } from './method-policy.js'
import { nativeAcpId } from './session-id-codec.js'
import type { AcpClientLike, AcpDiscoveredSession } from './virtual-contract.js'

const ACP_DIRECTORY_ENTRY_LIMIT = 500
const methods = ['initialize', 'dsh/directoryList', 'dsh/workspaceList', 'dsh/sessionList', 'dsh/sessionHistory',
  'dsh/sessionResolve', 'session/new', 'session/load', 'session/resume', 'session/prompt', 'session/cancel',
  'session/close', 'session/set_mode', 'dsh/sessionModels', 'dsh/selectModel', 'dsh/selectPermission']

const terminalPrompt = z.object({
  steer: z.boolean().optional(),
  expectedTurnId: z.string().min(1).max(320).optional(),
  sessionId: z.string().min(1).max(256),
  backend: z.literal('antigravity').optional(),
  cwd: z.string().min(1).max(4096).optional(),
  operationId: z.string().min(1).max(256).optional(),
  prompt: z.array(z.object({ type: z.literal('text'), text: z.string().min(1).max(256 * 1024) }).strict()).min(1).max(16),
}).strict()

const terminalCancel = z.object({
  sessionId: z.string().min(1).max(256),
  backend: z.literal('antigravity').optional(),
  expectedTurnId: z.string().min(1).max(320).optional(),
  expectedOperationId: z.string().min(1).max(256).optional(),
  expectedRunId: z.string().min(1).max(256).optional(),
}).strict()

function nativeId(raw: string) {
  const id = nativeAcpId(raw, 'antigravity', true)
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(id)) throw new RpcError('INVALID_MESSAGE', 'Invalid native conversation ID.')
  return id
}

export interface AntigravityEngineStatus {
  enabled: boolean
  available: boolean
  state: 'disabled' | 'starting' | 'ready' | 'unavailable'
  unavailableCode?: string
  backends: Record<string, { enabled: boolean; available: boolean; state: string }>
}

type Client = Pick<AntigravityTmuxClient, 'start' | 'close' | 'isReady' | 'call' | 'observe' | 'onInbound' | 'getSessionRuntimeState' | 'respond'>
export type AntigravityClientFactory = (binary: string, logger: SafeLogger, backend: ResolvedAcpBackendConfig) => Client

export class AntigravityEngineHost {
  private client?: Client
  private starting?: Promise<void>
  private retry?: NodeJS.Timeout
  private retryDelay = 1000
  private closed = false
  private state: AntigravityEngineStatus['state'] = 'disabled'
  private unavailableCode?: string
  private readonly streams = new Map<string, (reason?: AgentAcpStreamClosedData['reason']) => void>()

  constructor(public config: ResolvedAcpConfig | undefined, private readonly logger: SafeLogger,
    private readonly createClient: AntigravityClientFactory = (binary, logger, backend) => new AntigravityTmuxClient(binary, logger, backend),
    _identityDir?: () => string | undefined) {}

  private backendConfig(): ResolvedAcpBackendConfig | undefined {
    return this.config?.backends.find(item => item.id === 'antigravity')
  }

  private isEnabled(): boolean {
    return Boolean(this.config?.enabled && this.backendConfig()?.enabled)
  }

  async start() {
    if (this.closed) throw new RpcError('ACP_CLOSED', 'Antigravity host is closed.')
    const backend = this.backendConfig()
    if (!backend || !this.isEnabled() || this.isAvailable()) return
    if (this.starting) return this.starting
    clearTimeout(this.retry)
    this.state = 'starting'
    // Share one probe across callers. A cold Windows runner can start before
    // its CLI is available. Never retry a prompt or a terminal mutation here.
    const start = Promise.resolve().then(async () => {
      if (this.closed || this.starting !== start) return
      let client: Client | undefined
      try {
        client = this.createClient(backend.command === 'antigravity' ? 'agy' : backend.command, this.logger, backend)
        this.client = client
        await client.start()
        if (this.client !== client) return
        if (!client.isReady()) throw new RpcError('ACP_UNAVAILABLE', 'Terminal initialization did not complete.')
        this.state = 'ready'
        this.unavailableCode = undefined
        this.retryDelay = 1000
      } catch (error) {
        if (this.starting !== start) return
        this.state = 'unavailable'
        const cause = (error as NodeJS.ErrnoException | undefined)?.code
        const code = ['ENOENT', 'EACCES', 'EPERM', 'ETIMEDOUT'].includes(String(cause)) ? String(cause) : safeErrorCode(error)
        if (this.unavailableCode !== code) this.logger.warn?.('Antigravity terminal startup failed', { code })
        this.unavailableCode = code
        this.client = undefined
        await client?.close().catch(() => {})
        if (this.starting !== start || this.closed || !this.isEnabled() || code === 'INVALID_MESSAGE') return
        this.retry = setTimeout(() => { void this.start() }, this.retryDelay)
        this.retry.unref()
        this.retryDelay = Math.min(60_000, this.retryDelay * 2)
      }
    })
    this.starting = start
    try { await start } finally { if (this.starting === start) this.starting = undefined }
  }

  private async detach(reason: AgentAcpStreamClosedData['reason']) {
    clearTimeout(this.retry)
    this.retryDelay = 1000
    const client = this.client
    this.client = undefined
    this.starting = undefined
    this.state = 'disabled'
    this.unavailableCode = undefined
    for (const stop of [...this.streams.values()]) stop(reason)
    await client?.close()
  }

  async reconfigure(config: ResolvedAcpConfig | undefined) {
    if (this.closed) throw new RpcError('ACP_CLOSED', 'Antigravity host is closed.')
    const before = JSON.stringify([this.isEnabled(), this.backendConfig()])
    this.config = config
    if (before === JSON.stringify([this.isEnabled(), this.backendConfig()])) return
    await this.detach('failed')
    await this.start()
  }

  async close() { this.closed = true; await this.detach('peer-disconnected') }
  isAvailable() { return Boolean(this.state === 'ready' && !this.closed && this.isEnabled() && this.client?.isReady()) }
  status(): AntigravityEngineStatus {
    const enabled = this.isEnabled()
    const available = this.isAvailable()
    return {
      enabled,
      available,
      state: this.state,
      ...(this.unavailableCode !== undefined ? { unavailableCode: this.unavailableCode } : {}),
      backends: {
        antigravity: { enabled, available, state: this.state },
      },
    }
  }

  createDirectClient(): AcpClientLike & { closeAll(): Promise<void> } {
    const ownedStreamIds = new Set<string>()
    let clientClosed = false
    const ensureOpen = (signal?: AbortSignal) => {
      signal?.throwIfAborted()
      if (clientClosed || this.closed) throw new RpcError('ACP_CONNECTION_CLOSED', 'The ACP source connection is closed.')
    }
    const direct: AcpClientLike & { closeAll(): Promise<void> } = {
      isDirectHostClient: true,
      call: async (method, params = {}, signal) => { ensureOpen(signal); return this.dispatchCall(method, params, signal) },
      respond: async (handle, decision, result, signal) => {
        ensureOpen(signal)
        if (decision === 'allow-always' || decision === 'reject-always') throw new RpcError('INVALID_MESSAGE', 'Only single-use decisions are supported.')
        const answer = decision === 'allow-once' ? 'allow_once' : 'reject_once'
        await this.requireClient().respond(handle, { decision: answer, ...(result === undefined ? {} : { elicitation: result }), action: decision === 'cancel' ? 'cancel' : decision === 'reject-once' ? 'decline' : 'accept' }, signal)
        return { resolved: true }
      },
      listWorkspaces: async (_backend, signal) => { ensureOpen(signal); this.requireConfigured(); return this.handleWorkspaceList() },
      listSessions: async (path, _backend, limit, signal) => {
        ensureOpen(signal)
        const page = await this.handleSessionList({ path, limit, offset: 0 })
        return page.items
      },
      loadSessionHistory: async (sessionId, _backend, signal) => {
        ensureOpen(signal)
        const res = await this.dispatchCall('dsh/sessionHistory', { sessionId, backend: 'antigravity' }) as { events: unknown[] }
        return res.events
      },
      createSession: async (cwd, mode, _backend, signal) => {
        ensureOpen(signal)
        return await this.dispatchCall('session/new', { cwd, mode, backend: 'antigravity', mcpServers: [] }, signal) as { sessionId: string; cwd?: string }
      },
      prompt: async (sessionId, text, signal, images = []) => {
        ensureOpen(signal)
        return this.dispatchCall('session/prompt', {
          sessionId,
          backend: 'antigravity',
          prompt: [...(text ? [{ type: 'text', text }] : []), ...images],
        }, signal)
      },
      cancel: async (sessionId, signal, target) => {
        ensureOpen(signal)
        return this.dispatchCall('session/cancel', { sessionId, ...target }, signal)
      },
      listDirectory: async (path, signal) => {
        ensureOpen(signal)
        return this.dispatchCall('dsh/directoryList', { path })
      },
      sessionModels: async (sessionId, _backend, signal) => {
        ensureOpen(signal)
        return await this.dispatchCall('dsh/sessionModels', { sessionId, backend: 'antigravity' }) as AcpSessionModels
      },
      selectModel: async (sessionId, backend, selection, signal) => {
        ensureOpen(signal)
        if (selection.provider !== backend) throw new RpcError('INVALID_MESSAGE', 'The model provider does not match the ACP backend.')
        const res = await this.dispatchCall('dsh/selectModel', {
          sessionId,
          backend: 'antigravity',
          model: selection.model,
          ...(selection.reasoningEffort ? { reasoningEffort: selection.reasoningEffort } : {}),
        }, signal) as { selected: AcpModelSelection; applied?: AcpModelSelection; deferred?: boolean }
        if (res?.selected?.provider !== 'antigravity' || typeof res.selected.model !== 'string') {
          throw new RpcError('INVALID_RESPONSE', 'Antigravity did not confirm the selected model.')
        }
        return {
          ...res.selected,
          ...(res.applied ? { applied: res.applied } : {}),
          ...(res.deferred ? { deferred: true } : {}),
        }
      },
      selectPermission: async (sessionId, _backend, preset, signal) => {
        ensureOpen(signal)
        return this.dispatchCall('dsh/selectPermission', { sessionId, backend: 'antigravity', preset })
      },
      openStream: async (sessionId, onFrame, onClosed, signal) => {
        ensureOpen(signal)
        const client = this.requireClient()
        const id = nativeId(sessionId)
        const streamId = randomUUID()
        const unsubscribe = client.onInbound(msg => {
          if (isRecord(msg.params) && msg.params.sessionId === id) onFrame({ streamId, frame: { method: msg.method, params: msg.params } })
        })
        let release: (() => void) | undefined
        const abort = () => stop('peer-disconnected')
        const stop = (reason?: AgentAcpStreamClosedData['reason']) => {
          if (!ownedStreamIds.delete(streamId)) return
          this.streams.delete(streamId)
          signal?.removeEventListener('abort', abort)
          unsubscribe()
          release?.()
          if (reason) onClosed?.({ streamId, reason })
        }
        ownedStreamIds.add(streamId)
        this.streams.set(streamId, stop)
        signal?.addEventListener('abort', abort, { once: true })
        try {
          release = await client.observe(id)
          if (!ownedStreamIds.has(streamId)) { release(); throw new RpcError('ACP_CONNECTION_CLOSED', 'The stream closed during attachment.') }
          return { close: async () => stop() }
        } catch (error) { stop(); throw error }
      },
      closeAll: async () => {
        clientClosed = true
        for (const id of ownedStreamIds) this.streams.get(id)?.('peer-disconnected')
      },
    }
    return direct
  }

  private requireConfigured() {
    if (this.closed || !this.isEnabled()) throw new RpcError('ACP_BACKEND_DISABLED', 'Antigravity is disabled.')
  }

  private requireClient() {
    if (!this.isAvailable() || !this.client) throw new RpcError('ACP_UNAVAILABLE', 'The Antigravity terminal is unavailable.')
    return this.client
  }

  async dispatchCall(method: string, rawParams: unknown, signal?: AbortSignal) {
    this.requireConfigured()
    if (!methods.includes(method)) throw new RpcError('METHOD_NOT_ALLOWED', 'Unsupported Antigravity terminal method.')
    if (method === 'session/prompt') {
      const parsed = terminalPrompt.safeParse(rawParams)
      if (!parsed.success) throw new RpcError('INVALID_MESSAGE', 'Expected a native text prompt.')
      const { sessionId, prompt, operationId, steer, expectedTurnId } = parsed.data
      return this.requireClient().call(method, {
        sessionId: nativeId(sessionId), prompt, operationId,
        ...(steer ? { steer, ...(expectedTurnId ? { expectedTurnId } : {}) } : {}),
      }, undefined, signal)
    }
    if (method === 'session/cancel') {
      const parsed = terminalCancel.safeParse(rawParams)
      if (!parsed.success) throw new RpcError('CANCEL_TARGET_MISMATCH', 'Invalid cancel parameters.')
      return this.requireClient().call(method, {
        sessionId: nativeId(parsed.data.sessionId),
        ...(parsed.data.expectedTurnId ? { expectedTurnId: parsed.data.expectedTurnId } : {}),
      }, undefined, signal)
    }
    const { params } = parseAcpCall(method, rawParams)
    if (params.backend && params.backend !== 'antigravity') throw new RpcError('INVALID_MESSAGE', 'Unexpected backend.')
    switch (method) {
      case 'initialize':
        return { protocolVersion: params.protocolVersion ?? 1, backend: 'antigravity', agentInfo: { name: 'antigravity', version: PLUGIN_VERSION },
          availableBackends: ['antigravity'], authMethods: [], capabilities: { loadSession: true, promptTypes: ['text'], methods } }
      case 'dsh/directoryList': return this.listDirectory(String(params.path))
      case 'dsh/workspaceList': return this.handleWorkspaceList()
      case 'dsh/sessionList': return this.handleSessionList(params)
      case 'dsh/sessionHistory': return this.handleSessionHistory(params)
      case 'dsh/sessionResolve': {
        const sessionId = nativeId(String(params.sessionId))
        const session = await resolveAntigravityBlankSession(sessionId)
        if (!session) return { found: false }
        const cwd = await this.requireExistingDirectory(session.cwd)
        const readOnly = session.source === 'desktop' || resolveAntigravityConversationRootSync(sessionId).kind === 'desktop'
        const blank = await isUninitializedAntigravityTranscript(sessionId)
        let runtimeUnavailable = false
        const state = readOnly ? undefined : await this.client?.getSessionRuntimeState(sessionId).catch(() => { runtimeUnavailable = true; return undefined })
        const runtimeState = state ? { phase: state.phase, inputIssue: state.inputIssue, mode: state.mode, model: state.model, effort: state.effort, paneId: state.paneId, pid: state.pid,
          runtimeEpoch: state.runtimeEpoch, selection: state.selection, revision: state.revision, turnId: state.turnId, turnIdentityPending: state.turnIdentityPending }
          : runtimeUnavailable ? { phase: 'unknown' } : undefined
        return { found: true, ...session, cwd, blank, runtimeState, inputControl: 'terminal', readOnly }
      }
      case 'session/new': return this.requireClient().call(method, { ...params, cwd: await this.requireExistingDirectory(String(params.cwd)) }, undefined, signal)
      default: return this.requireClient().call(method, { ...params, sessionId: nativeId(String(params.sessionId)) }, undefined, signal)
    }
  }

  private async handleWorkspaceList() {
    const candidates = new Set<string>()
    const cwd = process.cwd()
    if (cwd) candidates.add(cwd)
    for (const candidate of ['/var/lib/dsh/workspace/ds-harness-remote', '/var/lib/dsh/local']) {
      try {
        if ((await stat(candidate)).isDirectory()) candidates.add(candidate)
      } catch { /* ignore */ }
    }
    try {
      for (const dir of await discoverAntigravityWorkspaces()) candidates.add(dir)
    } catch { /* ignore */ }
    const counts = await discoverAntigravityWorkspaceCounts().catch(() => undefined)
    return [...candidates].map(p => {
      const sessionCount = counts?.get(resolve(p)) ?? 0
      return {
        path: p,
        title: basename(p) || 'workspace',
        ...(sessionCount > 0 ? { sessionCount } : {}),
      }
    })
  }

  private async handleSessionList(params: { path?: unknown; limit?: unknown; offset?: unknown }): Promise<{ items: AcpDiscoveredSession[] }> {
    this.requireConfigured()
    const limit = typeof params.limit === 'number' && params.limit > 0 ? params.limit : 30
    const offset = typeof params.offset === 'number' && params.offset >= 0 ? params.offset : 0
    const path = typeof params.path === 'string' ? params.path : ''
    const canonicalPath = path ? await this.requireExistingDirectory(path) : ''
    const items = (await discoverAntigravitySessions(canonicalPath, offset + limit)).slice(offset)
    const paths = new Set(items.flatMap(item => item.workspaces ?? (item.cwd ? [item.cwd] : [])))
    const canonical = new Map<string, string>()
    await Promise.all([...paths].map(async p => {
      const cwd = await this.requireExistingDirectory(p).catch(() => undefined)
      if (cwd) canonical.set(p, cwd)
    }))
    return { items: items.flatMap(item => {
      const workspaces = [...new Set((item.workspaces ?? (item.cwd ? [item.cwd] : [])).map(path => canonical.get(path)).filter((p): p is string => !!p))]
      return workspaces.length ? [{ ...item, cwd: workspaces[0], workspaces }] : []
    }) }
  }

  private async handleSessionHistory(params: Record<string, unknown>): Promise<unknown> {
    this.requireConfigured()
    const rawSessionId = String(params.sessionId)
    const conversationId = nativeId(rawSessionId)
    const knownSettledCount = typeof params.knownSettledCount === 'number' && Number.isInteger(params.knownSettledCount) && params.knownSettledCount >= 0
      ? params.knownSettledCount : undefined
    const beforeSeq = typeof params.beforeSeq === 'number' && Number.isInteger(params.beforeSeq) ? params.beforeSeq : undefined
    const throughSeq = typeof params.throughSeq === 'number' && Number.isInteger(params.throughSeq) ? params.throughSeq : undefined
    const pageLimit = typeof params.limit === 'number' && Number.isInteger(params.limit) && params.limit > 0 ? params.limit : undefined
    const operationBindings = isRecord(params.operationBindings) ? (params.operationBindings as Record<string, string>) : undefined

    let slice: Awaited<ReturnType<typeof loadTranscriptEventsSlice>>
    try {
      slice = await loadTranscriptEventsSlice(conversationId, rawSessionId, undefined, {
        immutableEntries: true,
        omitImageData: true,
        ...(knownSettledCount !== undefined ? { knownSettledCount } : {}),
        ...(beforeSeq !== undefined ? { beforeSeq } : {}),
        ...(throughSeq !== undefined ? { throughSeq } : {}),
        ...(pageLimit !== undefined ? { limit: pageLimit } : {}),
        ...(operationBindings ? { operationBindings } : {}),
      })
    } catch (error) {
      if (error instanceof RpcError && error.code === 'HISTORY_UNAVAILABLE' && await isUninitializedAntigravityTranscript(conversationId)) {
        const session = await resolveAntigravityBlankSession(conversationId)
        if (session) {
          await this.requireExistingDirectory(session.cwd)
          return { events: [] }
        }
      }
      throw error
    }
    return {
      events: slice.entries,
      ...(knownSettledCount !== undefined ? { baseOffset: slice.baseOffset } : {}),
      ...(slice.paged ? { paged: true, hasMore: slice.hasMore, ...(typeof slice.maxTurn === 'number' ? { maxTurn: slice.maxTurn } : {}) } : {}),
      totalLength: slice.totalLength,
      settledCount: slice.settledCount,
      inFlight: slice.inFlight,
    }
  }

  private async requireExistingDirectory(path: string): Promise<string> {
    if (!isAbsolute(path)) throw new RpcError('CURSOR_PATH_NOT_ALLOWED', 'The working directory must be an absolute path.')
    try {
      const canonical = await realpath(path)
      if (!(await stat(canonical)).isDirectory()) {
        throw new RpcError('CURSOR_PATH_NOT_ALLOWED', 'The working directory must be an existing directory.')
      }
      return canonical
    } catch (error) {
      if (error instanceof RpcError) throw error
      throw new RpcError('CURSOR_PATH_NOT_ALLOWED', 'The working directory must be an existing directory.')
    }
  }

  private async listDirectory(path: string) {
    const home = homedir()
    const target = path.trim() === '~' || path.trim() === ''
      ? home
      : path.startsWith('~/') ? join(home, path.slice(2)) : path
    const canonical = await this.requireExistingDirectory(isAbsolute(target) ? target : resolve(target))
    const names = await readdir(canonical)
    const entries: Array<{ name: string; path: string; hidden: boolean }> = []
    let truncated = false
    for (const name of names.sort((a, b) => a.localeCompare(b))) {
      if (entries.length >= ACP_DIRECTORY_ENTRY_LIMIT) { truncated = true; break }
      const child = join(canonical, name)
      try {
        if ((await stat(child)).isDirectory()) entries.push({ name, path: child, hidden: name.startsWith('.') })
      } catch { /* skip unreadable */ }
    }
    return { path: canonical, home, crumbs: buildCrumbs(canonical, home), entries, truncated }
  }
}

function buildCrumbs(path: string, home: string) {
  const crumbs: Array<{ name: string; path: string; hidden: boolean }> = []
  let current = path
  while (true) {
    crumbs.unshift({ name: current === home ? '~' : basename(current) || current, path: current, hidden: false })
    const parent = resolve(current, '..')
    if (parent === current) break
    if (home !== '' && relative(home, current) === '' && current !== home) break
    current = parent
    if (crumbs.length >= 32) break
  }
  return crumbs
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}
