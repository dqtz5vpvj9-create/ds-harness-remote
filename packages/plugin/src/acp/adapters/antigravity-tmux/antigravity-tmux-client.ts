import { AsyncLocalStorage } from 'node:async_hooks'
import { randomUUID } from 'node:crypto'
import { execFile } from 'node:child_process'
import { realpath, stat } from 'node:fs/promises'
import { homedir } from 'node:os'
import { isAbsolute, join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { promisify, stripVTControlCharacters } from 'node:util'
import type { SafeLogger } from '../../../logging.js'
import { RpcError } from '../../../safe-error.js'
import type { AcpInboundHandler, AcpInboundMessage, AcpProcessLike, AcpUnavailableHandler } from '../acp-json-lines.js'
import { antigravityMuxEnvOverrides, antigravitySpawnEnv, resolveAntigravityBinary } from '../antigravity-process.js'
import { agySelectionArgs, cachedAgyModels, readAgyModels, resolveAgyDisplayModel, type AgyCatalog, type AgySelection } from '../antigravity/models.js'
import { modelQuota, readAgyUsage } from '../antigravity/usage.js'
import { sharedAgyAccounts, type AgyAccounts } from '../antigravity/accounts.js'
import { resolveAntigravityConversationRootSync } from '../antigravity/roots.js'
import { effectiveAgySelection, resolveAntigravityBlankSession } from '../antigravity/transcript-loader.js'
import { observeTranscript } from '../antigravity/transcript-watcher.js'
import { ownsNativeConversation } from './pane-identity.js'
import { markNativeInput, readNativeInputIdentity } from './turn-identity.js'
import { bootstrapNativeSession } from './session-bootstrap.js'
import { MuxDriver } from './mux-driver.js'
import { ControlRecovery, IntentRecovery, extractSafeKey, type Decision, type Intent, type Planner, type Advisor } from './deepseek-control.js'
import { terminalNotice, type TerminalNotice } from './terminal-notice.js'
import { TerminalFrameError } from './terminal-frame.js'
import { matchesPaste, parseScreen } from './screen-parser.js'
import type { PaneInfo, ScreenState, VerifiedPaneTarget } from './types.js'

type Driver = Pick<MuxDriver, 'ensure' | 'find' | 'capture' | 'paste' | 'keys' | 'close' | 'resize'>
type Runtime = ScreenState & { paneId: string; pid: number }
type RuntimeSample = ScreenState & { paneId?: string; pid?: number }
type ObservedRuntime = RuntimeSample & { runtimeEpoch: string; revision: number; turnId?: string; turnIdentityPending?: true; selection?: AgySelection }

const controlWidth = 40
const controlHeight = 15

function activeTurn(state: ScreenState) {
  return state.phase === 'running' || state.phase === 'awaiting_approval' || state.phase === 'awaiting_question'
}

interface Options {
  args?: readonly string[]
  cwd?: string
  driver?: Driver
  parse?: typeof parseScreen
  advisor?: Advisor
  planner?: Planner
  ownsConversation?: typeof ownsNativeConversation
  readInputIdentity?: typeof readNativeInputIdentity
  markInput?: typeof markNativeInput
  bootstrap?: typeof bootstrapNativeSession
  readModels?: () => Promise<AgyCatalog>
  resolveSession?: typeof resolveAntigravityBlankSession
  accounts?: AgyAccounts
  readUsage?: typeof readAgyUsage
  confirmMs?: number
}
interface Modal {
  kind: 'approval' | 'question'
  handle: string
  paneId: string
  pid: number
  id: string
  emitted: boolean
  sent: boolean
  turnId: string
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' ? value as Record<string, unknown> : {}
}

function fail(code: string, message: string): never { throw new RpcError(code, message) }
function sanitizeTerminalInput(text: string): string {
  const cleaned = text.replace(/[\u0000-\u0008\u000b-\u001f\u007f-\u009f]/gu, '')
  if (!cleaned.trim()) fail('INVALID_MESSAGE', 'Unsupported terminal input.')
  return cleaned
}

function busy(): never { return fail('AGENT_BUSY', 'The native terminal is busy or has unsubmitted input.') }

function checkedId(raw: unknown): string {
  if (typeof raw !== 'string' || !/^[a-zA-Z0-9_-]{1,256}$/.test(raw)) fail('INVALID_MESSAGE', 'Invalid native session ID.')
  return raw
}

async function directory(raw: unknown) {
  if (typeof raw !== 'string' || !isAbsolute(raw)) fail('ACP_WORKSPACE_UNAVAILABLE', 'An absolute workspace is required.')
  const path = await realpath(raw)
  if (!(await stat(path)).isDirectory()) fail('ACP_WORKSPACE_UNAVAILABLE', 'The workspace is unavailable.')
  return path
}

function launchArgs(args: readonly string[], requested: readonly string[] = []) {
  // Drop retired stream-json settings supplied by older Host configurations.
  const settings = new Map<string, string | undefined>()
  for (let i = 0; i < args.length; i++) {
    const arg = args[i]
    if (['--input-format', '--output-format'].includes(arg)) { i++; continue }
    if (/^--(input|output)-format=/.test(arg) || arg === 'acp' || arg === '--stdio') continue
    if (arg === '--dangerously-skip-permissions') { settings.set(arg, undefined); continue }
    const match = /^(--model|--effort|--mode)(?:=([\w.-]+))?$/.exec(arg)
    if (!match) fail('INVALID_MESSAGE', 'Unsupported interactive Antigravity launch argument.')
    const value = match[2] ?? args[++i]
    if (!value || !/^[\w.-]+$/.test(value) || value.startsWith('--')) fail('INVALID_MESSAGE', 'Missing Antigravity launch argument value.')
    settings.set(match[1], value)
  }
  // A catalog variant may have no separate effort flag (e.g. Thinking).
  if (requested.includes('--model')) settings.delete('--effort')
  for (let i = 0; i < requested.length; i += 2) settings.set(requested[i], requested[i + 1])
  if (settings.has('--mode')) settings.delete('--dangerously-skip-permissions')
  return Array.from(settings).flatMap(([flag, value]) => value === undefined ? [flag] : [flag, value])
}

function permissionKind(label: string) {
  if (/\b(always|persist|session|conversation|never)\b|始终|总是|本会话|永久/i.test(label)) return undefined
  if (/^(yes|allow|approve|run|confirm)\b|^(允许|同意|批准|运行|确认)/i.test(label)) return 'allow_once'
  if (/^(no|deny|reject|cancel|decline)\b|^(拒绝|取消|禁止|否)/i.test(label)) return 'reject_once'
  return undefined
}

function actualSelection(catalog: AgyCatalog, state?: ScreenState): AgySelection | undefined {
  const base = resolveAgyDisplayModel(catalog, state?.model)
  if (!base) return undefined
  const effort = state?.effort?.toLowerCase()
  if (effort && catalog.variants.has(base.model + '/' + effort)) return { ...base, reasoningEffort: effort }
  // resolveAgyDisplayModel can supply a catalog default. Only a visible effort
  // (or an explicit variant label) establishes the current native setting.
  const label = state?.model?.trim().toLowerCase()
  if (base.reasoningEffort && !effort && (label?.endsWith('(' + base.reasoningEffort + ')')
    || label === catalog.variants.get(base.model + '/' + base.reasoningEffort)?.toLowerCase())) return base
  return { provider: base.provider, model: base.model }
}

export class AntigravityTmuxClient implements AcpProcessLike {
  // Scope continuations to the originating request. Concurrent panes and
  // background readers must never inherit another session's pending intent.
  private readonly intent = new AsyncLocalStorage<IntentRecovery>()
  private readonly driver: Driver
  private readonly parse: typeof parseScreen
  private catalog?: AgyCatalog
  private readonly models: () => Promise<AgyCatalog>
  private readonly resolveSession: typeof resolveAntigravityBlankSession
  private readonly listeners = new Set<AcpInboundHandler>()
  private readonly unavailable = new Set<AcpUnavailableHandler>()
  private readonly shutdown = new AbortController()
  private readonly creating = new Set<Promise<string>>()
  private readonly locked = new Map<string, Promise<void>>()
  private readonly runtimeEpoch = randomUUID()
  private nextRevision = 0
  private readonly revisions = new Map<string, number>()
  private readonly inputMarks = new Map<string, NonNullable<ReturnType<typeof markNativeInput>>>()
  private readonly idleInputTimes = new Map<string, string | null | undefined>()
  private readonly modals = new Map<string, Modal>()
  private readonly lastState = new Map<string, string>()
  // CLI advisory banners may scroll away after the first repaint. Pin a
  // conflicting or misdirected launch to that specific native process.
  private readonly unsafePanes = new Map<string, { pid: number; code: string }>()
  private readonly unconfirmedOps = new Map<string, Set<string>>()
  // Only the current control attempt may use a notice. Do not broadcast the
  // option labels or retain them in session state, logs or the transcript.
  private readonly notices = new WeakMap<Runtime, TerminalNotice>()
  private readonly watches = new Map<string, { refs: number; stop: () => void }>()
  private readonly managed = new Map<string, { paneId: string; pid: number; idleSince?: number; account?: string | null }>()
  private readonly activePolls = new Map<string, symbol>()
  private readonly accountRelaunches = new Map<string, Promise<void>>()
  private nextMaintenance = 0
  private timer?: ReturnType<typeof setInterval>
  private ready = false
  private closed = false
  private readonly binary: string
  private readonly accounts?: AgyAccounts

  constructor(binary: string, private readonly logger?: SafeLogger, private readonly options: Options = {}) {
    this.binary = resolveAntigravityBinary(binary)
    this.driver = options.driver ?? new MuxDriver()
    this.parse = options.parse ?? parseScreen
    const loadCatalog = options.readModels ?? (() => readAgyModels(this.binary))
    this.models = cachedAgyModels(async () => {
      this.catalog = await loadCatalog()
      return this.catalog
    })
    this.resolveSession = options.resolveSession ?? resolveAntigravityBlankSession
    // Tests with an injected driver never touch the real credential store.
    this.accounts = options.accounts ?? (options.driver ? undefined : sharedAgyAccounts())
  }

  async start() {
    if (this.closed) fail('ACP_CLOSED', 'The terminal observer is closed.')
    if (this.ready) return
    launchArgs(this.options.args ?? [])
    if (!this.options.driver) {
      await promisify(execFile)(this.binary, ['--version'], { timeout: 5000, windowsHide: true, env: antigravitySpawnEnv() })
    }
    if (this.closed) fail('ACP_CLOSED', 'The terminal observer is closed.')
    this.ready = true
    void this.models().catch(() => undefined)
    this.timer = setInterval(() => {
      const maintenance = Date.now() >= this.nextMaintenance
      if (maintenance) this.nextMaintenance = Date.now() + 15_000
      if (maintenance) try { this.accounts?.capture() } catch { /* The next pass retries. */ }
      for (const id of this.watches.keys()) void this.poll(id)
      if (maintenance) {
        const ids = new Set([...this.managed.keys(), ...this.accounts?.monitoredSessions() ?? []])
        for (const id of ids) if (!this.watches.has(id)) void this.poll(id)
      }
    }, 750)
    this.timer.unref()
  }
  isReady() { return this.ready }
  onInbound(handler: AcpInboundHandler) { this.listeners.add(handler); return () => { this.listeners.delete(handler) } }
  onUnavailable(handler: AcpUnavailableHandler) { this.unavailable.add(handler); return () => { this.unavailable.delete(handler) } }
  private emit(msg: AcpInboundMessage) { for (const listener of this.listeners) listener(msg) }

  async close() {
    this.ready = false
    this.closed = true
    clearInterval(this.timer)
    for (const watch of this.watches.values()) watch.stop()
    this.watches.clear()
    this.managed.clear()
    this.shutdown.abort()
    await Promise.allSettled(this.creating)
    this.listeners.clear()
    this.modals.clear()
    this.lastState.clear()
    this.revisions.clear()
    this.idleInputTimes.clear()
    this.inputMarks.clear()
    this.unconfirmedOps.clear()
    this.unsafePanes.clear()
    this.unavailable.clear()
  }

  private transcriptWatch(id: string) {
    return observeTranscript(id, () => this.emit({ kind: 'notification', method: 'session/update',
      params: { sessionId: id, update: { sessionUpdate: 'transcript_changed' } } }))
  }

  async observe(sessionId: string) {
    this.checkReady()
    const id = checkedId(sessionId)
    let watch = this.watches.get(id)
    if (!watch) {
      watch = { refs: 0, stop: this.transcriptWatch(id) }
      this.watches.set(id, watch)
    }
    watch.refs++
    let released = false
    const release = () => {
      if (released) return
      released = true
      if (--watch.refs === 0 && this.watches.get(id) === watch) {
        watch.stop()
        this.watches.delete(id)
        this.lastState.delete(id)
        if (!this.managed.has(id)) this.modals.delete(id)
      }
    }
    try {
      const state = await this.readRuntimeState(id, true)
      if (state) this.publish(id, state, true)
      return release
    } catch (error) { release(); throw error }
  }

  private inputIdentity(id: string) {
    return (this.options.readInputIdentity ?? readNativeInputIdentity)(id)
  }

  private turnId(id: string) {
    const mark = this.inputMarks.get(id)
    // Once published, keep the native step identity stable when SQLite catches up.
    // A later user step invalidates a pending cancel, even within the same second.
    if (mark?.identified) return mark.read()
    const time = this.inputIdentity(id)
    if (!time || (this.idleInputTimes.has(id) && (this.idleInputTimes.get(id) === undefined || time === this.idleInputTimes.get(id)))) {
      return mark?.read()
    }
    return `agy:${id}:input:${time}`
  }

  private recordIdle(id: string) {
    // No entry means reattachment to a running pane. An explicit undefined
    // means our idle read failed; a later timestamp alone cannot prove a change.
    this.inputMarks.delete(id)
    const time = this.inputIdentity(id)
    this.idleInputTimes.set(id, time)
    return time
  }

  private runtime(id: string, screen: RuntimeSample, revision: number): ObservedRuntime {
    this.revisions.set(id, revision)
    const state: ObservedRuntime = { ...screen, runtimeEpoch: this.runtimeEpoch, revision }
    const selection = this.catalog && actualSelection(this.catalog, screen)
    if (selection) state.selection = selection
    if (screen.phase === 'idle') this.recordIdle(id)
    if (activeTurn(screen)) {
      const turnId = this.turnId(id)
      if (turnId) state.turnId = turnId
      else state.turnIdentityPending = true
    }
    return state
  }

  private publishMutation(id: string, screen: Runtime) {
    const state = this.runtime(id, screen, ++this.nextRevision)
    this.publish(id, state)
    return state
  }

  private publish(id: string, state: ObservedRuntime, initial = false) {
    if (!this.ready || state.revision !== this.revisions.get(id)) return
    const { runtimeEpoch: _, revision: _revision, ...payload } = state
    const key = JSON.stringify(payload)
    if (!initial && this.lastState.get(id) === key) return
    this.lastState.set(id, key)
    this.emit({ kind: 'notification', method: 'session/update', params: { sessionId: id, update: { sessionUpdate: 'terminal_state', ...state } } })
    if (!state.paneId || state.pid === undefined || !state.modalId || !state.prompt || !state.options.length || !['awaiting_approval','awaiting_question'].includes(state.phase)) {
      this.modals.delete(id)
      return
    }
    const effectiveTurnId = state.turnId ?? `agy:${id}:pane:${state.paneId}:${state.pid}`
    const existing = this.modals.get(id)
    let modal: Modal
    if (existing && existing.id === state.modalId && existing.paneId === state.paneId && existing.pid === state.pid) {
      if (existing.turnId !== effectiveTurnId && existing.turnId.startsWith(`agy:${id}:pane:`)) {
        // SQLite last_user_input_time flushed after the modal was already published;
        // upgrade the turnId in place without replacing the handle or re-emitting.
        existing.turnId = effectiveTurnId
        modal = existing
      } else if (existing.turnId !== effectiveTurnId) {
        modal = { kind: state.phase === 'awaiting_approval' ? 'approval' : 'question', handle: randomUUID(), paneId: state.paneId, pid: state.pid, id: state.modalId, turnId: effectiveTurnId, emitted: false, sent: false }
        this.modals.set(id, modal)
      } else {
        modal = existing
      }
    } else {
      modal = { kind: state.phase === 'awaiting_approval' ? 'approval' : 'question', handle: randomUUID(), paneId: state.paneId, pid: state.pid, id: state.modalId, turnId: effectiveTurnId, emitted: false, sent: false }
      this.modals.set(id, modal)
    }
    if (modal.sent || (!initial && modal.emitted)) return
    const approval = state.phase === 'awaiting_approval'
    const allowOpt = state.options.find(o => permissionKind(o.label) === 'allow_once') ?? (approval ? state.options[0] : undefined)
    const rejectOpt = state.options.find(o => permissionKind(o.label) === 'reject_once') ?? (approval && state.options.length > 1 ? state.options.at(-1) : undefined)
    const options = [
      ...(allowOpt ? [{ optionId: allowOpt.id, name: allowOpt.label, kind: 'allow_once' }] : []),
      ...(rejectOpt && rejectOpt.id !== allowOpt?.id ? [{ optionId: rejectOpt.id, name: rejectOpt.label, kind: 'reject_once' }] : []),
    ]
    if (approval && !options.length) return
    modal.emitted = true
    const method = approval ? 'session/request_permission' : 'elicitation/create'
    const choiceOptions = state.options.filter(o => !o.writeIn)
    const hasWriteIn = state.options.some(o => o.writeIn)
    const questionParams = state.multiSelect
      ? {
          mode: 'form',
          message: state.prompt,
          requestedSchema: {
            type: 'object',
            properties: {
              ...(choiceOptions.length ? {
                answers: {
                  type: 'array',
                  title: state.prompt,
                  items: { type: 'string', enum: choiceOptions.map(o => o.label) },
                },
              } : {}),
              ...(hasWriteIn ? { other: { type: 'string', title: 'Other / Write-in' } } : {}),
            },
            ...(hasWriteIn || !choiceOptions.length ? {} : { required: ['answers'] }),
          },
        }
      : {
          mode: 'form',
          message: state.prompt,
          requestedSchema: {
            type: 'object',
            properties: {
              ...(choiceOptions.length ? {
                answer: {
                  type: 'string',
                  title: state.prompt,
                  enum: choiceOptions.map(o => o.label),
                },
              } : {}),
              ...(hasWriteIn ? { other: { type: 'string', title: 'Other / Write-in' } } : {}),
            },
            ...(hasWriteIn || !choiceOptions.length ? {} : { required: ['answer'] }),
          },
        }
    this.emit({
      kind: 'request',
      id: modal.handle,
      method,
      params: {
        sessionId: id,
        requestHandle: modal.handle,
        upstreamMethod: method,
        ...(approval ? { toolCall: { title: state.prompt }, options } : questionParams),
      },
    })
  }

  private async readPane(pane: PaneInfo, purpose: 'observe' | 'control' = 'control') {
    const capture = await this.driver.capture(pane.id, purpose)
    if (capture.pane.id !== pane.id || capture.pane.windowId !== pane.windowId || capture.pane.pid !== pane.pid) {
      fail('ACP_PANE_CHANGED', 'The terminal pane changed.')
    }
    const display = stripVTControlCharacters(capture.text)
    const compact = display.replace(/\s+/g, '').toLowerCase()
    if (compact.includes('whenyouopenedthisconversationitwasalreadyopeninanothercliinstance')) {
      this.unsafePanes.set(pane.id, { pid: pane.pid, code: 'AGY_CONVERSATION_IN_USE' })
    } else if (/warning:conversation"[\w-]+"notfound/.test(compact)) {
      this.unsafePanes.set(pane.id, { pid: pane.pid, code: 'ACP_SESSION_ID_UNCONFIRMED' })
    }
    return capture
  }

  private async sample(pane: PaneInfo, recovery?: ControlRecovery, purpose: 'observe' | 'control' = 'control'): Promise<{ state: Runtime; pane: PaneInfo }> {
    if (purpose === 'control') this.intent.getStore()?.pin(pane)
    const capture = await this.readPane(pane, purpose)
    const unsafe = this.unsafePanes.get(pane.id)?.pid === pane.pid
    let state: ScreenState = unsafe ? { phase: 'unknown', options: [] } : this.parse(capture)
    if (recovery && !unsafe && state.phase === 'unknown' && !state.inputText && !state.modalId && !state.emptyCompletion &&
        !state.tooSmall && !state.prompt && !state.options.length) {
      if (purpose === 'control') this.intent.getStore()?.observe(state, capture.pane, capture.text)
      const recovered = await recovery.recover(capture, () => this.verifyOwner(recovery.sessionId, pane), async () => {
        const fresh = await this.readPane(pane)
        this.checkWritablePane(pane)
        return fresh
      })
      if (recovered) state = recovered
    }
    if (purpose === 'control') this.intent.getStore()?.observe(state, capture.pane, capture.text)
    const runtime = { ...state, paneId: pane.id, pid: pane.pid }
    if (purpose === 'control' && !unsafe && state.phase === 'unknown' && state.inputText === undefined &&
        !state.modalId && !state.options.length && !state.prompt && !state.emptyCompletion && !state.tooSmall) {
      const notice = terminalNotice(capture)
      if (notice) this.notices.set(runtime, notice)
    }
    return { state: runtime, pane: capture.pane }
  }

  private async capture(pane: PaneInfo, recovery?: ControlRecovery) {
    return (await this.sample(pane, recovery)).state
  }

  private owns(id: string, pane: PaneInfo) {
    return (this.options.ownsConversation ?? ownsNativeConversation)(id, pane)
  }

  private target(id: string, pane: PaneInfo): VerifiedPaneTarget {
    return pane.borrowed
      ? { id: pane.id, windowId: pane.windowId, pid: pane.pid, sessionId: id, borrowed: true }
      : { id: pane.id, windowId: pane.windowId, pid: pane.pid, sessionId: id }
  }

  private async stableSample(pane: PaneInfo, recovery?: ControlRecovery, purpose: 'observe' | 'control' = 'control'): Promise<{ state: Runtime; pane: PaneInfo }> {
    const deadline = Date.now() + (this.options.confirmMs ?? 2500)
    while (true) {
      this.checkReady()
      try {
        return await this.sample(pane, recovery, purpose)
      } catch (error) {
        if (!(error instanceof TerminalFrameError) || !error.recoverable || Date.now() >= deadline) throw error
      }
      await delay(70)
    }
  }

  private async stableCapture(pane: PaneInfo, recovery?: ControlRecovery) {
    return (await this.stableSample(pane, recovery)).state
  }

  private async controlState(id: string, pane: PaneInfo, visible: (state: Runtime, geometry: PaneInfo) => boolean, code: string, allowRunning = false) {
    await this.verifyOwner(id, pane)
    const sample = await this.prepareControl(id, pane, { allowRunning })
    const usable = (s: Runtime, geometry: PaneInfo) => {
      this.checkWritablePane(pane)
      if (s.modalId || s.inputText !== '' || !(s.phase === 'idle' || allowRunning && s.phase === 'running')) return false
      return visible(s, geometry)
    }
    if (usable(sample.state, sample.pane)) return sample.state
    const { width, height } = sample.pane
    if (width < controlWidth || height < controlHeight) {
      this.checkReady()
      await this.verifyOwner(id, pane)
      await this.driver.resize(this.target(id, pane), Math.max(width, controlWidth), Math.max(height, controlHeight))
    }
    return this.until(pane, usable, code)
  }

  async getSessionRuntimeState(sessionId: string): Promise<ObservedRuntime | undefined> {
    return this.readRuntimeState(checkedId(sessionId), false)
  }

  private async readRuntimeState(id: string, observe: boolean): Promise<ObservedRuntime | undefined> {
    // A resolve and a stream attach can both be outstanding when Enter is
    // pressed. Order by when the sample started, never by RPC completion.
    while (this.ready) {
      const writing = this.locked.get(id)
      if (writing) { await writing; continue }
      const revision = ++this.nextRevision
      let screen: RuntimeSample | undefined
      try {
        const pane = await this.driver.find(id)
        screen = pane && (pane.dead || await this.owns(id, pane)
          ? (await this.stableSample(pane, undefined, 'observe')).state
          : { phase: 'unknown', options: [] })
      } catch (error) {
        if (!observe) throw error
        screen = { phase: 'unknown', options: [] }
      }
      this.checkReady()
      if (revision < (this.revisions.get(id) ?? 0)) continue
      if (!screen) { this.revisions.set(id, revision); return undefined }
      return this.runtime(id, screen, revision)
    }
    return fail('ACP_CLOSED', 'The terminal observer is closed.')
  }

  private async poll(id: string) {
    if (this.activePolls.has(id) || this.locked.has(id)) return
    const revision = ++this.nextRevision
    const reading = Symbol()
    this.activePolls.set(id, reading)
    try {
      const pane = await this.driver.find(id)
      if (this.activePolls.get(id) !== reading || revision < (this.revisions.get(id) ?? 0) || !this.ready) return
      let managed = this.managed.get(id)
      if (!pane || managed && (managed.paneId !== pane.id || managed.pid !== pane.pid)) {
        this.managed.delete(id)
        managed = undefined
      }
      if (!pane) {
        if (this.accounts?.plan(id)?.stage === 'restarting') { await this.recoverQuota(id); return }
        this.revisions.set(id, revision)
        if (this.lastState.delete(id)) this.emit({ kind: 'notification', method: 'session/update', params: { sessionId: id, update: { sessionUpdate: 'terminal_state', phase: 'dead', options: [], revision, runtimeEpoch: this.runtimeEpoch } } })
        this.modals.delete(id)
        return
      }
      if (!pane.dead && !await this.owns(id, pane)) {
        if (this.activePolls.get(id) !== reading || revision < (this.revisions.get(id) ?? 0) || !this.ready) return
        this.managed.delete(id)
        this.publish(id, this.runtime(id, { phase: 'unknown', options: [] }, revision))
        return
      }
      const { state } = await this.sample(pane, undefined, 'observe')
      if (this.activePolls.get(id) !== reading || revision < (this.revisions.get(id) ?? 0) || !this.ready) return
      this.publish(id, this.runtime(id, state, revision))
      if (pane.borrowed) { this.managed.delete(id); return }
      const plan = this.accounts?.plan(id)
      if (plan?.stage === 'waiting' && !state.inputIssue && plan.input && this.inputIdentity(id) &&
          this.inputIdentity(id) !== plan.input) {
        this.accounts!.advance(id, plan, { ...plan, stage: 'armed', exhausted: false, input: undefined, retryAt: undefined })
      }
      if (plan && (plan.stage === 'restarting' || (state.inputIssue && ['armed', 'waiting'].includes(plan.stage)))) {
        await this.recoverQuota(id, pane, state)
        return
      }
      if (this.accounts && managed?.account === undefined && state.phase === 'idle' && !pane.attached) {
        const account = this.accounts.paneAccount(id, pane)
        if (account !== undefined) {
          managed = { paneId: pane.id, pid: pane.pid, account }
          this.managed.set(id, managed)
        }
      }
      if (managed && managed === this.managed.get(id) && managed.account !== undefined && this.accounts
        && state.phase === 'idle' && state.inputText === '' && !pane.attached && !this.modals.has(id)) {
        const want = this.accounts.preferred(id)
        if (want && want !== managed.account) {
          const relaunch = this.relaunchForAccount(id, pane)
          this.accountRelaunches.set(id, relaunch)
          try { await relaunch } finally { this.accountRelaunches.delete(id) }
          return
        }
      }
      if (managed && managed === this.managed.get(id)) {
        if (state.phase !== 'idle' || state.inputText !== '' || pane.attached || this.watches.has(id)) managed.idleSince = undefined
        else if (!managed.idleSince) managed.idleSince = Date.now()
        else if (Date.now() - managed.idleSince >= 30 * 60_000) await this.exclusive(id, async () => {
          const current = await this.driver.find(id)
          if (!current || current.borrowed || current.id !== pane.id || current.windowId !== pane.windowId || current.pid !== pane.pid || current.attached) return
          const check = await this.capture(current)
          if (this.ready && !this.watches.has(id) && check.phase === 'idle' && check.inputText === '') {
            await this.verifyOwner(id, current)
            const final = await this.sample(current)
            if (this.ready && !this.watches.has(id) && !final.pane.attached && final.state.phase === 'idle' && final.state.inputText === '') await this.driver.close(this.target(id, current))
          }
        })
      }
    } catch {
      const managed = this.managed.get(id)
      if (managed) managed.idleSince = undefined
      if (this.ready && this.watches.has(id) && this.activePolls.get(id) === reading && revision >= (this.revisions.get(id) ?? 0)) {
        this.publish(id, this.runtime(id, { phase: 'unknown', options: [] }, revision))
      }
    }
    finally { if (this.activePolls.get(id) === reading) this.activePolls.delete(id) }
  }

  /** Runs on source maintenance even when no client is following the conversation. */
  private async recoverQuota(id: string, pane?: PaneInfo, state?: Runtime) {
    const accounts = this.accounts!
    let plan = accounts.plan(id)
    if (!plan || !['armed', 'waiting', 'restarting'].includes(plan.stage)) return false
    if (pane?.borrowed || pane?.inMode || this.modals.has(id) || this.unconfirmedOps.get(id)?.size) return true
    const input = this.inputIdentity(id)
    if (!input) return true
    if (plan.input && plan.input !== input) {
      accounts.advance(id, plan, { ...plan, stage: plan.stage === 'restarting' ? 'blocked' : 'armed', exhausted: false, input: undefined, retryAt: undefined })
      return true
    }
    if (plan.retryAt && plan.retryAt > Date.now()) return true
    const catalog = await this.models()
    if (plan.stage !== 'restarting') {
      if (!pane || !state || state.inputIssue !== 'quota_exhausted' || state.phase !== 'idle' || state.inputText !== '' ||
          state.modalId || accounts.paneAccount(id, pane) !== plan.from || accounts.preferred(id) !== plan.from) return true
      const selection = actualSelection(catalog, state)
      if (!selection || !state.mode) return true
      const quota = async (email: string) => {
        const usage = await (this.options.readUsage ?? readAgyUsage)(this.binary, { force: true, timeoutMs: 30_000, account: { accounts, email } })
        return usage.account === email ? modelQuota(usage, selection.model) : undefined
      }
      // Do not hold the pane lock while the two quota CLIs run.
      const current = await quota(plan.from).catch(() => undefined)
      const recovered = plan.stage === 'waiting' && plan.exhausted && current && current.remainingFraction > 0
      const backup = recovered ? current : current?.remainingFraction === 0 ? await quota(plan.to).catch(() => undefined) : undefined
      if (!this.ready || this.inputIdentity(id) !== input) return true
      if (!backup || backup.remainingFraction <= 0) {
        const reset = Math.min(...[current, backup].map(b => Date.parse(b?.resetTime ?? '')).filter(t => t > Date.now()), Date.now() + 300_000)
        accounts.advance(id, plan, { ...plan, stage: 'waiting', input, exhausted: plan.exhausted || current?.remainingFraction === 0, retryAt: backup ? reset : Date.now() + 60_000 })
        return true
      }
      plan = { ...plan, recovered: !!recovered, input, model: selection.model, effort: selection.reasoningEffort, mode: state.mode }
    }
    const request = plan
    const destination = request.recovered ? request.from : request.to
    await this.exclusive(id, async () => {
      let saved = accounts.plan(id)
      if (!saved || saved.key !== request.key || saved.stage !== request.stage || !request.model ||
          !request.mode || !['auto', 'default', 'plan', 'accept-edits'].includes(request.mode)) return
      const wanted = agySelectionArgs(catalog, request.model, request.effort)
      const same = (s: ScreenState) => {
        const sel = actualSelection(catalog, s)
        return s.phase === 'idle' && s.inputText === '' && !s.modalId && !s.prompt && !s.options.length && !s.tooSmall &&
          s.mode === request.mode && sel?.model === request.model && sel?.reasoningEffort === request.effort
      }
      const guard = () => {
        this.checkReady()
        if (accounts.plan(id)?.key !== request.key || this.inputIdentity(id) !== input || this.modals.has(id) ||
            this.unconfirmedOps.get(id)?.size) busy()
      }
      const cwd = await this.writable(id)
      let live = await this.driver.find(id)
      if (live) {
        if (live.borrowed || live.inMode || live.dead) return
        const email = accounts.paneAccount(id, live)
        if (email === request.from && !(request.recovered && saved.stage === 'restarting' && !state?.inputIssue)) {
          await this.verifyOwner(id, live)
          const final = await this.stableSample(live)
          if (final.pane.inMode || !same(final.state) || final.state.inputIssue !== 'quota_exhausted') return
          guard()
          saved = accounts.advance(id, saved, { ...request, stage: 'restarting', retryAt: undefined })
          // An attached psmux session may be showing a different window. Only
          // close this HHPI-owned pane after verifying PID, owner and editor.
          await this.driver.close(this.target(id, live))
          this.managed.delete(id)
          await this.waitForExit(live.pid)
          live = await this.driver.find(id)
        }
        if (live && (saved.stage !== 'restarting' || accounts.paneAccount(id, live) !== destination)) return
      }
      if (saved.stage !== 'restarting' || accounts.preferred(id) !== destination) return
      guard()
      const launched = await this.launch(id, cwd, [...wanted.args, '--mode', request.mode])
      const target = launched.pane
      if (target.borrowed || accounts.paneAccount(id, target) !== destination) busy()
      await this.verifyOwner(id, target)
      const fresh = await this.until(target, (s, p) => same(s) && !p.inMode, 'ACP_MODEL_UNCONFIRMED', this.options.confirmMs ?? 12000)
      if (fresh.inputIssue) busy()
      guard()
      // Persist before paste. A lost Enter acknowledgement must never replay the request.
      saved = accounts.advance(id, saved, { ...saved, stage: 'unconfirmed' })
      const prompt = '请从额度中断处继续，先核对进度，避免重复操作。'
      await this.submit(id, target, prompt, false, () => {
        guard()
        const mark = (this.options.markInput ?? markNativeInput)(id)
        if (mark) this.inputMarks.set(id, mark)
      }, (s, p) => same(s) && !p.inMode && !s.inputIssue)
      const ack = await this.until(target, s => activeTurn(s) || !!this.inputMarks.get(id)?.read(prompt),
        'ACP_SUBMISSION_UNKNOWN', this.options.confirmMs ?? 15_000)
      this.publishMutation(id, ack)
      // Rearm only after acknowledgement. A fresh key invalidates stale work from this cycle.
      accounts.advance(id, saved, ack.inputIssue ? { ...saved, stage: 'blocked' } : {
        key: randomUUID(), stage: 'armed', from: destination, to: request.recovered ? request.to : request.from,
      })
    })
    return true
  }

  /** Restarts an idle HHPI-owned pane so it signs in with the conversation's chosen account. */
  private async relaunchForAccount(id: string, pane: PaneInfo) {
    await this.exclusive(id, async () => {
      const managed = this.managed.get(id)
      const current = await this.driver.find(id)
      if (managed?.account === undefined || !current || current.borrowed || current.id !== pane.id || current.windowId !== pane.windowId || current.pid !== pane.pid || current.attached) return
      const want = this.accounts?.preferred(id)
      if (!want || want === managed.account) return
      const check = await this.capture(current)
      if (check.phase !== 'idle' || check.inputText !== '' || check.modalId) return
      await this.verifyOwner(id, current)
      const cwd = await this.writable(id)
      const final = await this.sample(current)
      if (final.pane.attached || final.state.phase !== 'idle' || final.state.inputText !== '' || final.state.modalId) return
      await this.driver.close(this.target(id, current))
      this.managed.delete(id)
      await this.waitForExit(current.pid)
      await this.launch(id, cwd)
    })
  }

  /** Gives a closed agy up to 1.5s to release its presence lock before the conversation is reopened. */
  private async waitForExit(pid: number) {
    if (this.options.driver || pid <= 0) return
    const deadline = Date.now() + 1500
    while (Date.now() < deadline) {
      try {
        process.kill(pid, 0)
        await delay(50)
      } catch (error) {
        if ((error as NodeJS.ErrnoException)?.code === 'EPERM') await delay(50)
        else break
      }
    }
  }

  private async exclusive<T>(id: string, work: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    if (!this.ready) fail('ACP_UNAVAILABLE', 'The terminal client is unavailable.')
    const waitDeadline = Date.now() + 8000
    while (this.locked.has(id)) {
      signal?.throwIfAborted()
      const remaining = waitDeadline - Date.now()
      if (remaining <= 0) busy()
      const current = this.locked.get(id)
      if (!current) break
      await Promise.race([
        current.catch(() => undefined),
        delay(Math.min(remaining, 250), undefined, signal ? { signal } : undefined).catch(() => undefined),
      ])
      if (!this.ready) fail('ACP_UNAVAILABLE', 'The terminal client is unavailable.')
    }
    let unlock!: () => void
    this.locked.set(id, new Promise<void>(resolve => { unlock = resolve }))
    this.revisions.set(id, ++this.nextRevision)
    this.activePolls.delete(id)
    const managed = this.managed.get(id)
    if (managed) managed.idleSince = undefined
    try { return await work() } finally { this.locked.delete(id); unlock() }
  }

  private async writable(id: string) {
    const session = await this.resolveSession(id)
    if (session?.source === 'desktop' || resolveAntigravityConversationRootSync(id).kind === 'desktop') fail('READ_ONLY', 'Desktop conversations are read-only.')
    if (!session) fail('ACP_WORKSPACE_UNAVAILABLE', 'The conversation has no native workspace.')
    return directory(session.cwd)
  }

  private async until(pane: PaneInfo, accept: (s: Runtime, geometry: PaneInfo) => boolean, code: string, timeout = this.options.confirmMs ?? 2500, checks?: { beforeRead?: () => Promise<void>; recovery?: ControlRecovery; whitespaceEcho?: () => boolean }) {
    const intent = this.intent.getStore()
    const read = async (ms: number) => {
      const deadline = Date.now() + ms
      do {
        intent?.signal.throwIfAborted()
        if (!this.ready) fail('ACP_CLOSED', 'The terminal observer is closed.')
        // A redraw may straddle any read. Wait within the original deadline
        // for a complete frame. Never repeat the paste, Enter or Escape.
        if (checks?.beforeRead) await checks.beforeRead()
        const sample = await this.sample(pane, checks?.recovery).catch(error => {
          if (error instanceof TerminalFrameError && error.recoverable) return undefined
          throw error
        })
        this.checkWritablePane(pane)
        if (sample && accept(sample.state, sample.pane)) return sample.state
        if (sample?.state.phase === 'dead' || Date.now() >= deadline) break
        await delay(70)
      } while (true)
      return fail(code, 'The native terminal did not confirm the operation.')
    }
    try { return await read(timeout) }
    catch (error) {
      // For ACP_INPUT_UNCONFIRMED, let submit() handle DeepSeek echo recovery directly
      // so decisions like `send_enter` / `clear_input` / `repaste` are actually executed.
      if (!intent || (error instanceof TerminalFrameError && !error.recoverable) || code === 'ACP_INPUT_UNCONFIRMED') throw error
      const step = code === 'ACP_SUBMISSION_UNKNOWN' ? 'delivery'
        : code === 'ACP_MODAL_UNCONFIRMED' ? 'dialog' : 'confirm'
      const decision = await intent.choose(step, error)
      if (decision === 'stop') throw error
      if (step !== 'delivery') {
        await this.executeRecoveryDecision(pane, decision, { signal: checks?.recovery?.signal })
      }
      return read(Math.min(1500, timeout))
    }
  }

  private checkReady() {
    if (!this.ready) fail('ACP_UNAVAILABLE', 'The terminal observer is closed.')
  }

  private checkWritablePane(pane: PaneInfo) {
    const reason = this.unsafePanes.get(pane.id)
    if (reason?.pid === pane.pid) fail(reason.code, 'Antigravity could not exclusively open the requested conversation.')
  }

  private async verifyOwner(id: string, pane: PaneInfo) {
    this.checkReady()
    this.checkWritablePane(pane)
    if (!await this.owns(id, pane)) {
      fail('ACP_PANE_IDENTITY_UNCONFIRMED', 'The native presence lock does not confirm this conversation belongs to the terminal process.')
    }
    this.checkReady()
  }

  private async keys(id: string, pane: PaneInfo, keys: string[], beforeSend: () => Promise<void | false>) {
    await this.verifyOwner(id, pane)
    if (await beforeSend() === false) return
    this.checkWritablePane(pane)
    this.checkReady()
    const intent = this.intent.getStore()
    intent?.writing()
    try { await this.driver.keys(this.target(id, pane), keys) }
    catch (error) {
      // Resume at the caller's postcondition, never repeat an uncertain key.
      if (!intent || await intent.choose('confirm', error) === 'stop') throw error
    }
  }

  private async dismissNotice(id: string, pane: PaneInfo, notice: TerminalNotice) {
    const intent = this.intent.getStore()
    await this.verifyOwner(id, pane)
    let key = notice.knownSkip
    if (!key) {
      const choice = await intent?.choose('dialog', new RpcError('AGENT_BUSY', 'Optional prompt'), notice.kind, notice)
      if (!choice?.startsWith('option-')) return busy()
      key = notice.choices[Number(choice.slice(7))]?.key
      if (!key) return busy()
    }
    await this.keys(id, pane, [key], async () => {
      const fresh = await this.stableCapture(pane)
      if (fresh.phase === 'idle') return false
      if (this.notices.get(fresh)?.signature !== notice.signature) {
        intent?.record('dialog', 'none', 'local', 'stale', notice.kind)
        busy()
      }
      if (notice.knownSkip) intent?.record('dialog', 'none', 'local', 'dismiss', notice.kind)
    })
    // A lost acknowledgement can only trigger observation, never another key.
    const after = await this.until(pane, s => s.phase !== 'unknown' && s.phase !== 'booting', 'ACP_TERMINAL_UNAVAILABLE')
    if (after.phase !== 'idle' || after.inputText !== '' || after.modalId || after.prompt || after.options.length) busy()
    intent?.record('dialog', 'none', 'local', 'verified', notice.kind)
    return after
  }

  private async launch(id: string, cwd: string, requested: readonly string[] = [], recovery?: ControlRecovery) {
    this.checkReady()
    const existing = await this.driver.find(id)
    this.checkReady()
    if (existing) this.intent.getStore()?.pin(existing)
    // agy paints an empty default editor before asynchronous account/model
    // initialization finishes. Its shortcut hint is not launch readiness.
    const initializing = (s: Runtime) => !existing && s.phase === 'idle' && s.mode === 'default' && !s.model && !s.effort
    const launched = (s: Runtime, g: PaneInfo) => s.phase !== 'booting' &&
      (s.phase !== 'unknown' || !!s.tooSmall || s.inputText !== undefined || this.notices.has(s)) &&
      (!initializing(s) || g.width < controlWidth || g.height < controlHeight)
    let pane!: PaneInfo
    let state!: Runtime
    const start = async (account?: string) => {
      if (existing) pane = existing
      else {
        const intent = this.intent.getStore()
        intent?.writing()
        try {
          pane = await this.driver.ensure(id, { binary: this.binary, cwd,
            args: [...launchArgs(this.options.args ?? [], requested), '--conversation', id], env: antigravityMuxEnvOverrides() })
        } catch (error) {
          if (!intent || await intent.choose('confirm', error) === 'stop') throw error
          const found = await this.driver.find(id)
          if (!found || found.borrowed) throw error
          await this.verifyOwner(id, found)
          pane = found
        }
      }
      const managed = this.managed.get(id)
      if (pane.borrowed) this.managed.delete(id)
      else if (!existing || managed?.paneId !== pane.id || managed.pid !== pane.pid) {
        this.managed.set(id, { paneId: pane.id, pid: pane.pid, ...(account ? { account } : {}) })
      }
      if (existing) {
        // Already-running pane: sample immediately instead of blocking in launch()
        // so unfamiliar popups/overlays (`phase === 'unknown'`) go straight to
        // prepareControl() / DeepSeek recovery with the full prepare action set.
        state = await this.stableCapture(pane, recovery)
      } else {
        state = await this.until(pane, launched, 'ACP_TERMINAL_UNAVAILABLE', this.options.confirmMs ?? 12000, { recovery })
      }
      if (!existing && account) this.accounts?.recordLaunch(id, pane, account)
    }
    // agy reads its credential once at start, so the store must hold this
    // conversation's account until the new process has signed in.
    if (existing || !this.accounts) await start()
    else await this.accounts.withAccount(this.accounts.preferred(id), start)
    if (initializing(state)) state = { ...state, tooSmall: true }
    if (state.tooSmall) {
      this.checkReady()
      const sample = await this.stableSample(pane)
      if ((sample.state.tooSmall || initializing(sample.state)) && (sample.pane.width < controlWidth || sample.pane.height < controlHeight)) {
        await this.verifyOwner(id, pane)
        await this.driver.resize(this.target(id, pane), Math.max(sample.pane.width, controlWidth), Math.max(sample.pane.height, controlHeight))
      }
      state = await this.until(pane, s => !s.tooSmall && !initializing(s) && s.phase !== 'booting' && s.phase !== 'unknown', 'ACP_TERMINAL_UNAVAILABLE', this.options.confirmMs ?? 12000)
    }
    const notice = this.notices.get(state)
    if (notice) state = await this.dismissNotice(id, pane, notice)
    // An existing terminal can be parked in an empty completion menu. Only an
    // explicit write may dismiss it, and only while the same empty menu is visible.
    if (state.emptyCompletion) {
      await this.keys(id, pane, ['Escape'], async () => {
        if (!(await this.stableCapture(pane)).emptyCompletion) busy()
      })
      state = await this.until(pane, s => !s.emptyCompletion && s.phase !== 'unknown', 'ACP_TERMINAL_UNAVAILABLE')
    }
    if (state.phase === 'trust_prompt') {
      const rawPath = state.prompt?.split('\n')[1]?.trim()
      const path = rawPath === '~' ? homedir() : rawPath?.startsWith('~/') ? join(homedir(), rawPath.slice(2)) : rawPath
      if (!path || await directory(path) !== cwd || state.options.find(o => o.selected)?.label !== 'Yes, I trust this folder') {
        fail('ACP_TRUST_UNCONFIRMED', 'The native workspace trust prompt does not match the requested workspace.')
      }
      await this.keys(id, pane, ['Enter'], async () => {
        const fresh = await this.stableCapture(pane)
        if (!fresh.modalId || fresh.modalId !== state.modalId || fresh.phase !== 'trust_prompt' ||
            fresh.options.find(o => o.selected)?.label !== 'Yes, I trust this folder') fail('ACP_TRUST_UNCONFIRMED', 'The trust selection changed.')
      })
      await this.until(pane, s => !initializing(s) && ['idle','running','awaiting_approval','awaiting_question'].includes(s.phase), 'ACP_TERMINAL_UNAVAILABLE', this.options.confirmMs ?? 12000)
    }
    return { pane, cold: !existing }
  }

  private async newSession(p: Record<string, unknown>, requestSignal?: AbortSignal) {
    const signal = requestSignal ? AbortSignal.any([this.shutdown.signal, requestSignal]) : this.shutdown.signal
    signal.throwIfAborted()
    const cwd = await directory(p.cwd ?? this.options.cwd)
    const mode = p.mode === 'ask' ? 'default' : p.mode === 'agent' ? undefined : p.mode
    if (mode !== undefined && !['default','accept-edits','plan','auto'].includes(String(mode))) fail('INVALID_MESSAGE', 'Unknown Antigravity mode.')
    this.checkReady()
    const intent = this.intent.getStore()
    intent?.writing()
    const creation = (this.options.bootstrap ?? bootstrapNativeSession)(this.binary, cwd, signal)
    this.creating.add(creation)
    let id: string
    try { id = checkedId(await creation) } finally { this.creating.delete(creation) }
    let deadline = Date.now() + (this.options.confirmMs ?? 2500)
    let extended = false
    do {
      signal.throwIfAborted()
      this.checkReady()
      const row = await this.resolveSession(id)
      if (row) {
        if (row.conversationId !== id || row.source !== 'cli' || await directory(row.cwd) !== cwd) break
        this.checkReady()
        if (mode) await this.call('session/set_mode', { sessionId: id, modeId: mode })
        return { sessionId: id, cwd }
      }
      if (Date.now() >= deadline) {
        if (!intent || extended || await intent.choose('catalog', new RpcError('ACP_SESSION_ID_UNCONFIRMED', 'Catalog pending.')) === 'stop') break
        extended = true
        deadline = Date.now() + (this.options.confirmMs ?? 1500)
        continue
      }
      await delay(70)
    } while (true)
    return fail('ACP_SESSION_ID_UNCONFIRMED', 'The new native conversation was not confirmed in the CLI workspace catalog.')
  }

  // Clear any leftover/unsubmitted draft in a detached HHPI-owned pane so a
  // partial paste or stray editor text never bricks subsequent operations.
  private async clearEditor(id: string, pane: PaneInfo, signal?: AbortSignal): Promise<boolean> {
    if (pane.borrowed) return false
    const deadline = Date.now() + 4500
    for (let n = 0; n < 24 && Date.now() <= deadline; n++) {
      await this.verifyOwner(id, pane)
      const { state, pane: current } = await this.sample(pane)
      if (current.dead || current.inputOff || current.inMode) return false
      if (state.modalId && ['awaiting_approval', 'awaiting_question', 'trust_prompt'].includes(state.phase)) return false
      if (state.inputText === '') return true
      this.checkReady()
      signal?.throwIfAborted()
      if (state.emptyCompletion) {
        await this.driver.keys(this.target(id, pane), ['Escape'])
        await delay(70)
        continue
      }
      const keysToSend = state.inputText?.endsWith('\n') ? ['BSpace'] : ['C-e', 'C-u']
      await this.driver.keys(this.target(id, pane), keysToSend)
      await this.until(pane, (s, p) => {
        if (p.inMode) return true
        return s.inputText === '' || s.inputText !== state.inputText
      }, 'ACP_INPUT_UNCONFIRMED', Math.min(500, Math.max(80, deadline - Date.now()))).catch(() => undefined)
    }
    const final = await this.sample(pane).catch(() => undefined)
    return final?.state.inputText === ''
  }

  // Central executor for every DeepSeek recovery decision so no call site
  // discards an actionable decision.
  private async executeRecoveryDecision(
    pane: PaneInfo,
    decision: Decision,
    opts: { id?: string; text?: string; signal?: AbortSignal } = {},
  ): Promise<{ entered?: boolean; repasted?: boolean; cleared?: boolean }> {
    const id = opts.id
    if (decision === 'clear_input' && id) {
      const cleared = await this.clearEditor(id, pane, opts.signal).catch(() => false)
      return { cleared }
    }
    if (decision === 'send_escape' && id) {
      await this.driver.keys(this.target(id, pane), ['Escape']).catch(() => undefined)
      await delay(100)
      return {}
    }
    if (decision === 'send_enter') {
      return { entered: true }
    }
    if (decision === 'repaste' && id && opts.text) {
      await this.clearEditor(id, pane, opts.signal).catch(() => undefined)
      await delay(80)
      await this.driver.paste(this.target(id, pane), opts.text)
      await delay(120)
      return { repasted: true }
    }
    const safeKey = extractSafeKey(decision)
    if (safeKey && id) {
      await this.driver.keys(this.target(id, pane), [safeKey]).catch(() => undefined)
      await delay(100)
    }
    return {}
  }

  // Bring a pane into a clean controllable state before submit/cancel/control.
  // Automatically clears leftover drafts, dismisses notices/completions,
  // and delegates unfamiliar blockers to DeepSeek intent recovery.
  private async prepareControl(
    id: string,
    pane: PaneInfo,
    opts: { allowRunning?: boolean; requireRunning?: boolean; recovery?: ControlRecovery; signal?: AbortSignal } = {},
  ): Promise<{ state: Runtime; pane: PaneInfo }> {
    const intent = this.intent.getStore()
    const isReady = (s: Runtime) => {
      if (s.modalId || s.prompt || s.options.length || s.tooSmall || s.emptyCompletion) return false
      if (s.inputText !== '') return false
      if (opts.requireRunning) return s.phase === 'running'
      return s.phase === 'idle' || (Boolean(opts.allowRunning) && s.phase === 'running')
    }
    let sample = await this.stableSample(pane, opts.recovery).catch(error =>
      error instanceof RpcError ? Promise.reject(error) : fail('ACP_TERMINAL_UNAVAILABLE', 'The terminal could not be inspected.'))
    this.checkWritablePane(pane)
    for (let attempt = 0; attempt < 5; attempt++) {
      if (isReady(sample.state)) return sample
      const { state, pane: current } = sample
      // Never auto-dismiss explicit human decision modals (approval / question / trust).
      if (state.phase === 'awaiting_approval' || state.phase === 'awaiting_question' || state.phase === 'trust_prompt') {
        return sample
      }
      // 1. Auto-dismiss known terminal notices.
      const notice = this.notices.get(state)
      if (notice) {
        await this.dismissNotice(id, pane, notice).catch(() => undefined)
        sample = await this.stableSample(pane, opts.recovery)
        continue
      }
      // 2. Auto-dismiss empty completion popup.
      if (state.emptyCompletion) {
        intent?.record('prepare', 'AGENT_BUSY', 'local', 'send_escape')
        await this.driver.keys(this.target(id, pane), ['Escape']).catch(() => undefined)
        await delay(80)
        sample = await this.stableSample(pane, opts.recovery)
        continue
      }
      // 3. Auto-clear leftover draft on an HHPI-owned pane.
      if (state.inputText && !pane.borrowed && !current.inMode) {
        intent?.record('prepare', 'AGENT_BUSY', 'local', 'clear_input')
        if (await this.clearEditor(id, pane, opts.signal).catch(() => false)) {
          sample = await this.stableSample(pane, opts.recovery)
          continue
        }
      }
      // 4. Ask DeepSeek AI recovery to unblock the terminal and carry out the user's intent.
      if (!intent) break
      const decision = await intent.choose('prepare', new RpcError('AGENT_BUSY', 'Terminal not ready for control.'))
      if (decision === 'stop') break
      const outcome = await this.executeRecoveryDecision(pane, decision, { id, signal: opts.signal })
      if (outcome.entered) {
        await this.driver.keys(this.target(id, pane), ['Enter']).catch(() => undefined)
        await delay(100)
      }
      sample = await this.stableSample(pane, opts.recovery)
    }
    return sample
  }

  // Only undo an acknowledged paste into an empty, detached editor. Never
  // adopt an existing draft or continue a rollback across operations.
  private async undoPaste(id: string, pane: PaneInfo, draft: string, input: string | null, signal?: AbortSignal) {
    let remaining = draft
    const deadline = Date.now() + 4500
    for (let n = 0; n <= 16 && Date.now() <= deadline; n++) {
      await this.verifyOwner(id, pane)
      const { state, pane: current } = await this.sample(pane)
      if (current.attached || current.dead || current.inputOff || current.inMode ||
          current.width !== pane.width || current.height !== pane.height ||
          state.modalId || state.prompt || state.options.length || state.tooSmall ||
          state.inputText !== remaining || this.inputIdentity(id) !== input) return false
      if (!remaining) return state.phase === 'idle' || state.phase === 'unknown'
      if ((state.phase !== 'unknown' && state.phase !== 'idle') || n === 16) return false
      this.checkReady()
      signal?.throwIfAborted()
      const { cursorX, cursorY, width, height } = current
      const key = remaining.endsWith('\n') ? 'BSpace' : 'C-u'
      await this.driver.keys({ ...this.target(id, pane), rollback: { cursorX, cursorY, width, height } }, [key])
      // Ctrl-U removes a line, Backspace joins an empty line to its predecessor.
      // Wait through stale frames, never repeat a key on an unchanged editor.
      const expected = key === 'BSpace' ? remaining.slice(0, -1) : remaining.slice(0, remaining.lastIndexOf('\n') + 1)
      const after = await this.until(pane, (s, p) => {
        if (p.attached || p.inMode || s.modalId || s.prompt || s.options.length || s.phase === 'running') return true
        return s.inputText !== undefined && s.inputText !== remaining
      }, 'ACP_INPUT_UNCONFIRMED', Math.min(650, Math.max(0, deadline - Date.now())))
      if (after.inputText !== expected || after.modalId || after.prompt || after.options.length) return false
      remaining = expected
    }
    return false
  }

  private async submit(id: string, pane: PaneInfo, text: string, slash: boolean, beforeEnter?: () => void,
    visible?: (state: Runtime, geometry: PaneInfo) => boolean, recovery?: ControlRecovery,
    retry?: { input: string | null; width: number; height: number }): Promise<void> {
    const intent = this.intent.getStore()
    intent?.setGoal(`${slash ? 'run slash command' : 'submit prompt'} (${text.length} chars, ${text.split('\n').length} lines)`)
    await this.verifyOwner(id, pane)
    // An unattended continuation must never run editor cleanup, retry paste
    // or dismiss an intervention that appeared after the last observation.
    const unattended = !slash && !!visible
    const { state, pane: geometry } = unattended ? await this.stableSample(pane) : await this.prepareControl(id, pane, {
      allowRunning: slash,
      recovery,
      signal: recovery?.signal,
    })
    this.checkWritablePane(pane)
    if ((state.phase !== 'idle' && !(slash && state.phase === 'running')) || state.inputText !== '' || state.modalId || state.prompt || state.options.length || state.tooSmall) busy()
    if (visible && !visible(state, geometry)) fail('ACP_MODEL_UNCONFIRMED', 'The native model control is no longer visible.')
    text = sanitizeTerminalInput(text)
    this.checkReady()
    const originalPane = { ...geometry }
    const input = slash || pane.borrowed || geometry.inMode || text.trimStart().startsWith('/')
      ? undefined : this.inputIdentity(id)
    if (retry && retry.input !== input) busy()
    let draft: string | undefined
    let changed = false
    const whitespaceEcho = () => !retry && !changed && input !== undefined && !!draft && draft !== text &&
      draft.replace(/\s/gu, '') === text.replace(/\s/gu, '')
    let enterApprovedByRecovery = false
    try {
      recovery?.signal.throwIfAborted()
      intent?.writing()
      try { await this.driver.paste(this.target(id, pane), text) }
      catch (error) {
        if (unattended) throw error
        // Sample immediately so DeepSeek sees real post-paste editor state.
        const probe = await this.sample(pane, recovery).catch(() => undefined)
        if (probe?.state.inputText === '' && !probe.pane.dead && (input === undefined || this.inputIdentity(id) === input)) {
          await delay(150)
          await this.driver.paste(this.target(id, pane), text)
        } else {
          if (!intent || input === undefined || this.inputIdentity(id) !== input) throw error
          const decision = await intent.choose('echo', error)
          if (decision === 'stop') throw error
          const outcome = await this.executeRecoveryDecision(pane, decision, { id, text, signal: recovery?.signal })
          if (outcome.entered) enterApprovedByRecovery = true
          changed = true
        }
      }
      if (recovery) recovery.pasted = true
      // Long and multiline pastes can be wrapped or represented by a single chip.
      const hasPastedInput = (s: Runtime) => !s.tooSmall && !s.modalId && !s.prompt && !s.options.length
        && (s.phase === 'idle' || s.phase === 'unknown' || (slash && s.phase === 'running'))
        && matchesPaste(s, text)
      if (!enterApprovedByRecovery) {
        await this.until(pane, (sample, current) => {
          if (current.attached || current.inMode || current.width !== originalPane.width || current.height !== originalPane.height ||
              sample.modalId || sample.prompt || sample.options.length || sample.phase === 'running' ||
              (draft !== undefined && draft !== sample.inputText)) changed = true
          if (sample.inputText) draft ??= sample.inputText
          return hasPastedInput(sample)
        }, 'ACP_INPUT_UNCONFIRMED', undefined, { recovery, whitespaceEcho })
      }
      await this.verifyOwner(id, pane)
      this.checkReady()
      this.checkWritablePane(pane)
      if (unattended) {
        const last = await this.sample(pane)
        if (last.pane.inMode || !hasPastedInput(last.state) || this.inputIdentity(id) !== input) busy()
      }
      recovery?.signal.throwIfAborted()
    } catch (cause) {
      if (unattended) throw cause
      if (cause instanceof RpcError && cause.code === 'ACP_INPUT_UNCONFIRMED') {
        // Unified DeepSeek echo-recovery loop: observe -> decide -> actually execute -> verify.
        for (let step = 0; step < 3 && !enterApprovedByRecovery; step++) {
          const latest = await this.sample(pane, recovery).catch(() => undefined)
          const latestDraft = latest?.state.inputText || draft
          if (!latestDraft && !retry && latest?.state.phase === 'idle' && (input === undefined || this.inputIdentity(id) === input)) {
            intent?.resetWrite()
            if (recovery) recovery.pasted = false
            return this.submit(id, pane, text, slash, beforeEnter, visible, recovery,
              { input: input ?? null, width: originalPane.width, height: originalPane.height })
          }
          if (!intent || pane.borrowed) break
          const decision = await intent.choose('echo', cause, latestDraft ? 'partial' : 'none')
          if (decision === 'stop') break
          const outcome = await this.executeRecoveryDecision(pane, decision, { id, text, signal: recovery?.signal })
          if (outcome.entered) {
            enterApprovedByRecovery = true
            break
          }
          if (outcome.repasted) {
            const afterRepaste = await this.sample(pane, recovery).catch(() => undefined)
            if (afterRepaste && matchesPaste(afterRepaste.state, text)) {
              enterApprovedByRecovery = true
              break
            }
          }
          if (outcome.cleared) {
            draft = ''
            intent.resetWrite()
            if (!retry) {
              if (recovery) recovery.pasted = false
              return this.submit(id, pane, text, slash, beforeEnter, visible, recovery,
                { input: input ?? null, width: originalPane.width, height: originalPane.height })
            }
          }
        }
        if (!enterApprovedByRecovery) {
          // Final safety cleanup so a failed submit never leaves a leftover draft bricking the session.
          const latest = await this.sample(pane, recovery).catch(() => undefined)
          const latestDraft = latest?.state.inputText || draft
          let cleaned = false
          if (!changed && draft && input !== undefined) {
            const residual = draft.replace(/\s/gu, '')
            const original = text.replace(/\s/gu, '')
            const attributable = residual && (residual === original ||
              (draft.includes('\n') && original.startsWith(residual) && draft.split('\n')[0] === text.split('\n')[0]))
            if (attributable) {
              cleaned = await this.undoPaste(id, originalPane, draft, input, recovery?.signal).catch(() => false)
            }
          }
          if (!cleaned && latestDraft && !pane.borrowed) {
            cleaned = await this.clearEditor(id, pane, recovery?.signal).catch(() => false)
          }
          if (cleaned) {
            intent?.resetWrite()
            const rolledBack = new RpcError('ACP_PASTE_ROLLED_BACK', 'Paste rolled back before Enter.', undefined, false, { cause })
            if (!retry && intent && whitespaceEcho()) {
              intent.record('rolled_back', rolledBack.code, 'local', 'repaste', 'whitespace')
              if (recovery) recovery.pasted = false
              return this.submit(id, pane, text, slash, beforeEnter, visible, recovery,
                { input: input ?? null, width: originalPane.width, height: originalPane.height })
            }
            throw rolledBack
          }
        }
      }
      if (!enterApprovedByRecovery) {
        throw new RpcError('ACP_INPUT_UNCONFIRMED', 'Enter was not sent. Check for a draft in the native terminal.', undefined, false, { cause })
      }
    }
    intent?.signal.throwIfAborted()
    if (retry && input !== undefined && this.inputIdentity(id) !== retry.input) {
      fail('ACP_INPUT_UNCONFIRMED', 'The editor changed during recovery.')
    }
    beforeEnter?.()
    try { await this.driver.keys(this.target(id, pane), ['Enter']) }
    catch (cause) {
      if (cause instanceof RpcError && cause.code === 'ACP_PANE_CHANGED') {
        throw new RpcError('ACP_INPUT_UNCONFIRMED', 'Enter was not sent. Check for a draft in the native terminal.', undefined, false, { cause })
      }
      if (slash && intent && await intent.choose('confirm', cause) !== 'stop') return
      fail('ACP_SUBMISSION_UNKNOWN', 'The terminal submission could not be confirmed.')
    }
  }

  private withIntent<T>(name: Intent, signal: AbortSignal | undefined, work: () => Promise<T>) {
    if (this.options.driver && !this.options.planner) return work()
    const stop = signal ? AbortSignal.any([signal, this.shutdown.signal]) : this.shutdown.signal
    const intent = new IntentRecovery(name, stop, this.options.planner, this.logger)
    return this.intent.run(intent, () => intent.run(work))
  }

  private controlRecovery(id: string, action: 'submit' | 'interrupt', signal?: AbortSignal) {
    if (this.options.driver && !this.options.advisor) return
    const stop = signal ? AbortSignal.any([signal, this.shutdown.signal]) : this.shutdown.signal
    return new ControlRecovery(id, action, stop, this.options.advisor, this.logger, this.intent.getStore())
  }

  async call(method: string, params: unknown, _timeoutMs?: number, signal?: AbortSignal): Promise<unknown> {
    signal?.throwIfAborted()
    if (!this.ready) fail('ACP_UNAVAILABLE', 'The terminal client is unavailable.')
    if (!['session/new','session/load','session/resume','session/cancel','session/close','session/prompt',
      'dsh/sessionModels','dsh/selectModel','dsh/selectPermission','session/set_mode'].includes(method)) {
      fail('METHOD_NOT_ALLOWED', 'Unsupported terminal method.')
    }
    const p = record(params)
    if (method === 'session/new') return this.withIntent(method, signal, () => this.newSession(p, signal))
    const id = checkedId(p.sessionId)
    if (method === 'dsh/sessionModels') {
      const catalog = await this.models().catch(() => undefined)
      const state = await this.getSessionRuntimeState(id)
      const current = state?.selection ?? await effectiveAgySelection(id, undefined, catalog)
      const session = await this.resolveSession(id)
      const routable = !!catalog && !!session && session.source !== 'desktop' && resolveAntigravityConversationRootSync(id).kind !== 'desktop'
      return { current: current ?? { provider: 'antigravity', model: 'host-settings' }, routable, groups: catalog?.groups ?? [], failures: [] }
    }
    if (method === 'session/load' || method === 'session/resume') {
      return this.withIntent(method, signal, async () => {
        const found = await this.resolveSession(id)
        if (!found) fail('ACP_SESSION_NOT_FOUND', 'Native conversation unavailable.')
        return { sessionId: id, cwd: await directory(found.cwd) }
      })
    }
    if (method === 'session/close') {
      const relaunch = this.accountRelaunches.get(id)
      if (relaunch) await relaunch.catch(() => {})
    }
    let cancelTarget: string | undefined
    const action = method === 'session/prompt' && p.steer === true ? 'session/steer' : method
    return this.exclusive(id, () => this.withIntent(action as Intent, signal, async () => {
      const intent = this.intent.getStore()
      if (method === 'session/close') {
        const pane = await this.driver.find(id)
        if (pane) {
          intent?.pin(pane)
          await this.writable(id)
          const current = await this.driver.find(id)
          if (pane.borrowed || current?.borrowed) fail('AGY_CONVERSATION_IN_USE', 'The foreground terminal belongs to the user.')
          if (current?.id !== pane.id || current.windowId !== pane.windowId || current.pid !== pane.pid) fail('ACP_PANE_CHANGED', 'The conversation pane changed.')
          // Dead panes and panes flagged unsafe during launch (e.g. conversation-in-use)
          // hold no valid presence lock for `id` and must still be closeable. For healthy
          // live panes, verify ownership so we never kill a pane a user switched elsewhere.
          const unsafe = this.unsafePanes.get(pane.id)?.pid === pane.pid
          if (!pane.dead && !unsafe) await this.verifyOwner(id, pane)
          else this.checkReady()
          intent?.writing()
          try { await this.driver.close(this.target(id, pane)) }
          catch (error) {
            if (!intent || await intent.choose('close', error) === 'stop' || await this.driver.find(id)) throw error
          }
          this.unsafePanes.delete(pane.id)
          // Wait briefly for the real agy process to release presence locks and file handles
          // before callers (such as `thread/delete` -> `agy conversations clean`) touch disk.
          await this.waitForExit(pane.pid)
        }
        this.managed.delete(id)
        this.accounts?.forgetPane(id)
        this.modals.delete(id)
        this.unconfirmedOps.delete(id)
        return { closed: true }
      }
      const cwd = await this.writable(id)
      // Keep the live check, optional Escape and submission in one pane transaction.
      const interrupt = async () => {
        const expected = typeof p.expectedTurnId === 'string' && p.expectedTurnId.trim() ? p.expectedTurnId.trim() : undefined
        const pane = await this.driver.find(id)
        if (!pane) return { alreadyEnded: true }
        const before = this.turnId(id)
        // Some control paths pin a Host operation rather than passing a native
        // turn ID. Never let the model's round trip cross a native turn change.
        cancelTarget ??= expected ?? before
        const target = cancelTarget
        const recovery = !target || target === before ? this.controlRecovery(id, 'interrupt', signal) : undefined
        const { state, pane: livePane } = await this.prepareControl(id, pane, { requireRunning: true, recovery, signal })
        this.checkWritablePane(pane)
        if (state.phase === 'idle' || (p.steer === true && this.notices.has(state))) return { alreadyEnded: true }
        const draftBlocked = state.inputText !== '' && Boolean(pane.borrowed)
        if (state.phase !== 'running' || draftBlocked || state.modalId || state.prompt || state.options.length || state.tooSmall) busy()
        if (!p.steer && target && before !== target) {
          fail('CANCEL_TARGET_MISMATCH', 'The running native turn does not match the cancellation target.')
        }
        await this.keys(id, pane, ['Escape'], async () => {
          const { state: current } = await this.stableSample(pane, recovery)
          recovery?.signal.throwIfAborted()
          // It may have finished while verifying ownership. Do not send Escape
          // to the idle editor. The prompt still has to pass all submit checks.
          if (current.phase === 'idle') return false
          const curDraftBlocked = current.inputText !== '' && Boolean(pane.borrowed)
          if (current.phase !== 'running' || curDraftBlocked || current.modalId || current.prompt || current.options.length || current.tooSmall) busy()
          if (!p.steer && this.turnId(id) !== target) fail('CANCEL_TARGET_MISMATCH', 'The native turn changed before cancellation.')
        })
        const settled = await this.until(pane, s => s.phase === 'idle', 'ACP_CANCEL_UNCONFIRMED')
        this.publishMutation(id, settled)
        return { cancelled: true }
      }
      if (method === 'session/cancel') return interrupt()
      if (method === 'session/prompt') {
        const op = typeof p.operationId === 'string' ? p.operationId : randomUUID()
        if (this.unconfirmedOps.get(id)?.has(op)) fail('ACP_SUBMISSION_UNKNOWN', 'This operation may already have been submitted.')
        if (!Array.isArray(p.prompt) || !p.prompt.every(b => record(b).type === 'text' && typeof record(b).text === 'string')) fail('INVALID_MESSAGE', 'The terminal accepts text only.')
        const rawText = p.prompt.map(b => b.text as string).join('\n').replace(/\r\n?/g, '\n')
        const text = sanitizeTerminalInput(rawText)
        if (p.steer === true) {
          await interrupt().catch(error => {
            if (error instanceof RpcError && error.code !== 'ACP_SUBMISSION_UNKNOWN') throw error
            fail('ACP_CANCEL_UNCONFIRMED', 'Interruption could not be confirmed before submission.')
          })
        }
        const recovery = text.trim() && !text.trimStart().startsWith('/') ? this.controlRecovery(id, 'submit', signal) : undefined
        const { pane } = await this.launch(id, cwd, [], recovery).catch(error => {
          if (error instanceof RpcError) throw error
          return fail('ACP_TERMINAL_UNAVAILABLE', 'The terminal could not be opened.')
        })
        let beforeInputIdentity: string | null | undefined
        let lostEnter = false
        let matchedEnter = false
        await this.submit(id, pane, text, false, () => {
          beforeInputIdentity = this.recordIdle(id)
          const mark = (this.options.markInput ?? markNativeInput)(id, undefined, beforeInputIdentity === null)
          if (mark) this.inputMarks.set(id, mark)
          if (typeof p.operationId === 'string') {
            const ops = this.unconfirmedOps.get(id) ?? new Set<string>()
            ops.add(op)
            this.unconfirmedOps.set(id, ops)
          }
        }, undefined, recovery).catch(async error => {
          if (error instanceof RpcError && error.code === 'ACP_INPUT_UNCONFIRMED' && typeof p.operationId === 'string') {
            const pending = this.unconfirmedOps.get(id)
            if (pending?.delete(op) && !pending.size) this.unconfirmedOps.delete(id)
          }
          // A lost send-keys reply must never cause a second Enter. Switch
          // directly to checking the original operation's native evidence.
          if (error instanceof RpcError && error.code === 'ACP_SUBMISSION_UNKNOWN' && intent) {
            lostEnter = true
            // The native append cursor is consumable. Preserve a conclusive
            // match even when the pane has disappeared since Enter.
            if (this.inputMarks.get(id)?.read(text)) {
              matchedEnter = true
              intent.record('delivery', error.code, 'local', 'verify', 'native_match')
              return
            }
            await intent.choose('delivery', error, 'pending')
            if (this.inputMarks.has(id)) return
          }
          throw error
        })
        const unavailable = { phase: 'unknown' as const, options: [], paneId: pane.id, pid: pane.pid }
        const ack = matchedEnter ? await this.capture(pane).catch(() => unavailable) : await this.until(
          pane,
          s => {
            const mark = this.inputMarks.get(id)
            if (lostEnter) return !!mark?.read(text)
            if (activeTurn(s)) return true
            if (s.phase !== 'idle' || s.inputText !== '') return false
            if (mark?.read(text)) return true
            if (mark?.invalidated) fail('ACP_SUBMISSION_UNKNOWN', 'The native input log changed unexpectedly.')
            const now = this.inputIdentity(id)
            return beforeInputIdentity !== undefined && !!now && now !== beforeInputIdentity
          },
          'ACP_SUBMISSION_UNKNOWN',
          this.options.confirmMs ?? (lostEnter ? 1500 : 15_000),
          { recovery },
        ).catch(() => {
          // A native log match remains conclusive even with a missing frame or
          // unavailable advisor. A timestamp change alone cannot identify text.
          const mark = this.inputMarks.get(id)
          if (mark?.read(text)) return unavailable
          return fail('ACP_SUBMISSION_UNKNOWN', 'The terminal did not confirm Enter.')
        })
        const pending = this.unconfirmedOps.get(id)
        if (pending?.delete(op) && !pending.size) this.unconfirmedOps.delete(id)
        const runtimeState = this.publishMutation(id, ack)
        return { accepted: true, phase: ack.phase, operationId: op, runtimeState }
      }
      if (method === 'session/set_mode' || method === 'dsh/selectPermission') {
        const mode = method === 'session/set_mode' ? p.modeId : p.preset === 'danger-full-access' ? 'auto' : p.preset === 'workspace-write' ? 'accept-edits' : undefined
        if (typeof mode !== 'string' || !['auto','default','plan','accept-edits'].includes(mode)) fail('INVALID_MESSAGE', 'Unknown native mode.')
        const { pane, cold } = await this.launch(id, cwd, ['--mode', mode])
        if (!cold) {
          const current = await this.stableCapture(pane)
          if (current.phase === 'awaiting_approval' || current.phase === 'awaiting_question' || current.modalId) {
            return { mode, deferred: true, ...(p.preset ? { preset: p.preset } : {}) }
          }
        }
        const modeVisible = (s: Runtime, geometry: PaneInfo) => !!s.mode && !s.tooSmall && (s.mode !== 'default' || !!s.model || !!s.effort ||
          ((s.phase === 'idle' || s.phase === 'running') && geometry.width >= controlWidth && geometry.height >= controlHeight))
        const modeReady = (s: Runtime) => (s.phase === 'idle' || s.phase === 'running') && s.inputText === '' && !s.modalId
        let state = await this.controlState(id, pane, modeVisible, 'ACP_MODE_UNCONFIRMED', true)
        if (cold && state.mode !== mode) {
          state = await this.until(pane, (s, g) => modeVisible(s, g) && s.mode === mode && modeReady(s), 'ACP_MODE_UNCONFIRMED', this.options.confirmMs ?? 12_000).catch(() => state)
        }
        const seen = new Set<string>()
        while (state.mode !== mode) {
          if (!modeReady(state)) busy()
          if (!state.mode || seen.has(state.mode)) fail('ACP_MODE_UNCONFIRMED', 'The requested mode is unavailable in this pane.')
          const previous = state.mode
          seen.add(previous)
          let refreshed: Runtime | undefined
          await this.keys(id, pane, ['BTab'], async () => {
            const { state: current, pane: geometry } = await this.stableSample(pane)
            if (!modeVisible(current, geometry) || !modeReady(current)) {
              fail('ACP_MODE_UNCONFIRMED', 'The native mode changed before selection.')
            }
            if (current.mode !== previous) { refreshed = current; return false }
          })
          state = refreshed ?? await this.until(pane, (s, g) => modeVisible(s, g) && s.mode !== previous && modeReady(s), 'ACP_MODE_UNCONFIRMED')
        }
        this.publishMutation(id, state)
        return { mode, appliedMode: mode, ...(p.preset ? { preset: p.preset } : {}) }
      }
      if (method === 'dsh/selectModel') {
        const catalog = await this.models()
        const { selection, args } = agySelectionArgs(catalog, String(p.model), typeof p.reasoningEffort === 'string' ? p.reasoningEffort : undefined)
        const { pane, cold } = await this.launch(id, cwd, args)
        if (!cold) {
          const current = await this.stableCapture(pane)
          if (current.phase === 'awaiting_approval' || current.phase === 'awaiting_question' || current.modalId) {
            const applied = actualSelection(catalog, current)
            return { selected: selection, ...(applied ? { applied } : {}), deferred: true }
          }
        }
        const wire = catalog.variants.get(selection.model + '/' + (selection.reasoningEffort ?? ''))!
        const visible = (s: Runtime) => {
          const current = actualSelection(catalog, s)
          return !!current && (!selection.reasoningEffort || !!current.reasoningEffort || catalog.variants.has(current.model + '/'))
        }
        const canSetModel = (s: Runtime, geometry: PaneInfo) => visible(s) ||
          (s.phase === 'idle' && s.mode === 'default' && !s.model && !s.effort && !s.tooSmall &&
            geometry.width >= controlWidth && geometry.height >= controlHeight)
        let state = await this.controlState(id, pane, cold ? visible : canSetModel, 'ACP_MODEL_UNCONFIRMED', true)
        const confirmed = (s: Runtime) => {
          const current = actualSelection(catalog, s)
          return (s.phase === 'idle' || s.phase === 'running') && !s.modalId && s.inputText === '' && current?.model === selection.model &&
            (!selection.reasoningEffort || current.reasoningEffort === selection.reasoningEffort)
        }
        if (cold && !confirmed(state)) {
          state = await this.until(pane, confirmed, 'ACP_MODEL_UNCONFIRMED', this.options.confirmMs ?? 12_000).catch(() => state)
        }
        if (actualSelection(catalog, state)?.model !== selection.model) {
          await this.submit(id, pane, '/model ' + wire, true, undefined, canSetModel)
          state = await this.until(pane, s => s.inputText === '' && visible(s) && actualSelection(catalog, s)?.model === selection.model, 'ACP_MODEL_UNCONFIRMED')
        }
        if (selection.reasoningEffort && actualSelection(catalog, state)?.reasoningEffort !== selection.reasoningEffort) {
          await this.submit(id, pane, '/effort ' + selection.reasoningEffort, true, undefined, visible)
        }
        if (!confirmed(state)) state = await this.until(pane, confirmed, 'ACP_MODEL_UNCONFIRMED')
        const applied = actualSelection(catalog, state)
        this.publishMutation(id, state)
        return { selected: applied, applied }
      }
      return fail('METHOD_NOT_ALLOWED', 'Unsupported terminal method.')
    }), signal)
  }

  async respond(handle: string | number, result: unknown, signal?: AbortSignal) {
    const match = [...this.modals].find(([, modal]) => modal.handle === handle)
    if (!match) fail('ACP_APPROVAL_NOT_FOUND', 'The terminal request has expired.')
    const [id, modal] = match
    await this.exclusive(id, () => this.withIntent(modal.kind, signal, async () => {
      await this.writable(id)
      const pane = await this.driver.find(id)
      const stale = (): never => {
        if (this.modals.get(id) === modal && !modal.sent) this.modals.delete(id)
        return fail('ACP_APPROVAL_NOT_FOUND', 'The terminal request has changed.')
      }
      if (!pane || pane.id !== modal.paneId || pane.pid !== modal.pid || modal.sent) return stale()
      const captureModal = async () => {
        let s = await this.stableCapture(pane)
        const intent = this.intent.getStore()
        if (intent && (s.phase === 'unknown' || s.tooSmall) &&
            await intent.choose('dialog', new RpcError('ACP_MODAL_UNCONFIRMED', 'The menu is not visible.')) !== 'stop') {
          s = await this.stableCapture(pane)
        }
        const currentTurnId = this.turnId(id) ?? `agy:${id}:pane:${pane.id}:${pane.pid}`
        if (modal.turnId !== currentTurnId && !modal.turnId.startsWith(`agy:${id}:pane:`)) return stale()
        if (this.modals.get(id) !== modal || s.modalId !== modal.id || s.tooSmall || !s.prompt ||
          !['awaiting_approval','awaiting_question'].includes(s.phase) || s.options.filter(o => o.selected).length !== 1) return stale()
        return s
      }
      let state = await captureModal()
      const approval = state.phase === 'awaiting_approval'
      const response = record(result)
      if (approval && response.elicitation !== undefined) fail('INVALID_MESSAGE', 'Permission requests require a single-use decision.')
      const reply = record(!approval && response.elicitation !== undefined ? response.elicitation : result)
      const outcome = record(reply.outcome)
      const publishAfterModal = async () => {
        const settled = await this.until(pane, s => s.phase !== 'unknown' && s.phase !== 'dead' && s.modalId !== modal.id,
          'ACP_MODAL_UNCONFIRMED', Math.min(this.options.confirmMs ?? 2500, 2500))
        this.publishMutation(id, settled)
      }
      const moveSelectionTo = async (targetIdx: number) => {
        for (let step = 0; step <= state.options.length; step++) {
          const selected = state.options.findIndex(o => o.selected)
          if (selected === targetIdx) return
          if (selected < 0 || targetIdx < 0 || targetIdx >= state.options.length) return stale()
          await this.keys(id, pane, [targetIdx > selected ? 'Down' : 'Up'], async () => {
            const current = await captureModal()
            if (current.options.findIndex(o => o.selected) !== selected) return stale()
          })
          await this.until(pane, s => s.modalId !== modal.id || s.options.findIndex(o => o.selected) !== selected, 'ACP_MODAL_UNCONFIRMED')
          state = await captureModal()
        }
        fail('ACP_MODAL_UNCONFIRMED', 'The native terminal did not select the requested option.')
      }
      const submitWriteIn = async (customText: string) => {
        const clean = customText.replace(/\r\n?/g, ' ').replace(/\n/g, ' ').trim()
        if (!clean || /[\u0000-\u001f\u007f-\u009f]/u.test(clean)) fail('INVALID_MESSAGE', 'Unsupported terminal answer.')
        const writeInIdx = state.options.findIndex(o => o.writeIn)
        if (writeInIdx < 0) fail('INVALID_MESSAGE', 'Free-text answer is unavailable in the current terminal menu.')
        if (!state.writeInOpen) {
          await moveSelectionTo(writeInIdx)
          await this.keys(id, pane, ['Enter'], async () => {
            const current = await captureModal()
            if (current.options.findIndex(o => o.selected) !== writeInIdx) return stale()
          })
          state = await this.until(pane, s => s.modalId === modal.id && !!s.writeInOpen, 'ACP_MODAL_UNCONFIRMED')
        }
        const editor = await captureModal()
        if (!editor.writeInOpen || editor.writeInText) return stale()
        await this.verifyOwner(id, pane)
        this.intent.getStore()?.writing()
        try { await this.driver.paste(this.target(id, pane), clean) }
        catch (error) {
          const intent = this.intent.getStore()
          if (!intent || await intent.choose('dialog', error) === 'stop') throw error
        }
        await this.until(pane, s => s.modalId === modal.id && !!s.writeInOpen && s.writeInText === clean, 'ACP_MODAL_UNCONFIRMED')
        await this.keys(id, pane, ['Enter'], async () => {
          const current = await captureModal()
          if (!current.writeInOpen || current.writeInText !== clean) return stale()
        })
        modal.sent = true
        await publishAfterModal()
      }

      if (approval) {
        const option = state.options.find(o => {
          const kind = permissionKind(o.label)
          return !!kind && (reply.decision === kind || outcome.outcome === 'selected' && outcome.optionId === o.id)
        })
        const wantsCancel = outcome.outcome === 'cancelled' || reply.action === 'cancel' || (!option && reply.decision === 'reject_once')
        if (wantsCancel) {
          await this.keys(id, pane, ['Escape'], async () => { await captureModal() })
          modal.sent = true
          await publishAfterModal()
          return
        }
        if (!option) fail('INVALID_MESSAGE', 'This answer is unavailable in the current terminal menu.')
        const target = state.options.findIndex(o => o.id === option.id && o.label === option.label)
        if (target === -1) return stale()
        await moveSelectionTo(target)
        await this.keys(id, pane, ['Enter'], async () => {
          const current = await captureModal()
          if (current.options.find(o => o.selected)?.id !== option.id) return stale()
        })
        modal.sent = true
        await publishAfterModal()
        return
      }

      // Interactive `ask_question` modal (single-select, multi-select checkboxes, Write-in free text, or skip)
      if (reply.action === 'decline' || reply.action === 'cancel') {
        if (state.writeInOpen) {
          await this.keys(id, pane, ['Escape'], async () => { await captureModal() })
          state = await this.until(pane, s => s.modalId !== modal.id || !s.writeInOpen, 'ACP_MODAL_UNCONFIRMED')
        }
        if (state.modalId === modal.id) {
          await this.keys(id, pane, ['Escape'], async () => { await captureModal() })
        }
        modal.sent = true
        await publishAfterModal()
        return
      }
      if (reply.action !== 'accept') fail('INVALID_MESSAGE', 'Unsupported question response action.')
      const content = record(reply.content)
      const presetOptions = state.options.filter(o => !o.writeIn)
      const presetLabels = new Set(presetOptions.map(o => o.label))
      let customText = typeof content.other === 'string' && content.other.trim() ? content.other.trim() : undefined
      const rawAnswers = Array.isArray(content.answers)
        ? content.answers.filter((v): v is string => typeof v === 'string' && v.trim().length > 0).map(v => v.trim())
        : typeof content.answer === 'string' && content.answer.trim()
          ? [content.answer.trim()]
          : []
      const selectedLabels: string[] = []
      for (const value of rawAnswers) {
        if (presetLabels.has(value)) selectedLabels.push(value)
        else if (!customText && state.options.some(o => o.writeIn)) customText = value
        else fail('INVALID_MESSAGE', 'This answer is unavailable in the current terminal menu.')
      }
      if (!selectedLabels.length && !customText) fail('INVALID_MESSAGE', 'An answer is required for the current terminal menu.')

      if (state.multiSelect) {
        if (state.writeInOpen) {
          await this.keys(id, pane, ['Escape'], async () => { await captureModal() })
          state = await this.until(pane, s => s.modalId === modal.id && !s.writeInOpen, 'ACP_MODAL_UNCONFIRMED')
        }
        const desired = new Set(selectedLabels)
        for (let idx = 0; idx < state.options.length; idx++) {
          const opt = state.options[idx]!
          if (opt.writeIn) continue
          const wantChecked = desired.has(opt.label)
          if (Boolean(opt.checked) !== wantChecked) {
            await moveSelectionTo(idx)
            await this.keys(id, pane, ['Space'], async () => {
              const current = await captureModal()
              if (current.options.findIndex(o => o.selected) !== idx) return stale()
            })
            state = await this.until(
              pane,
              s => s.modalId === modal.id && Boolean(s.options[idx]?.checked) === wantChecked,
              'ACP_MODAL_UNCONFIRMED',
            )
          }
        }
        if (customText) {
          await submitWriteIn(customText)
          return
        }
        // Ensure cursor is on a checkbox item (not `Write-in...`) so Enter triggers `enter Submit`.
        const currentSelected = state.options.findIndex(o => o.selected)
        if (currentSelected < 0 || state.options[currentSelected]?.writeIn) {
          const firstPreset = state.options.findIndex(o => !o.writeIn)
          if (firstPreset < 0) return stale()
          await moveSelectionTo(firstPreset)
        }
        await this.keys(id, pane, ['Enter'], async () => {
          const current = await captureModal()
          const curIdx = current.options.findIndex(o => o.selected)
          if (curIdx < 0 || current.options[curIdx]?.writeIn) return stale()
        })
        modal.sent = true
        await publishAfterModal()
        return
      }

      // Single-select question
      if (customText) {
        await submitWriteIn(customText)
        return
      }
      const target = state.options.findIndex(o => !o.writeIn && o.label === selectedLabels[0])
      if (target < 0) fail('INVALID_MESSAGE', 'This answer is unavailable in the current terminal menu.')
      if (state.writeInOpen) {
        await this.keys(id, pane, ['Escape'], async () => { await captureModal() })
        state = await this.until(pane, s => s.modalId === modal.id && !s.writeInOpen, 'ACP_MODAL_UNCONFIRMED')
      }
      await moveSelectionTo(target)
      await this.keys(id, pane, ['Enter'], async () => {
        const current = await captureModal()
        if (current.options.findIndex(o => o.selected) !== target) return stale()
      })
      modal.sent = true
      await publishAfterModal()
    }), signal)
  }

  async respondError(_handle: string | number, _code: number, _message: string) {
    // A failed RPC carries no user decision. The native modal stays open.
  }
}
