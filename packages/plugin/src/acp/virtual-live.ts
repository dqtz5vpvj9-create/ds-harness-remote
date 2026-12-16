import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { acpImageLimits } from './image-content.js'
import { decodeAcpToolResult, normalizeAcpLiveToolUpdate, normalizeAcpToolResult } from './tool-normalizer.js'
import { recordP0SessionInterruption } from './p0-interruption-trace.js'
import type { AcpCatalogBackend, AcpModelSelection } from './virtual-catalog.js'
import { acpBackendLabel } from './virtual-catalog.js'
import type {
  AcpClientLike,
  AcpPermissionPreset,
  AcpSessionState,
  FollowState,
  JsonRecord,
  NativeEvent,
  PendingApproval,
  PiTurnOutcome,
} from './virtual-contract.js'
import {
  array,
  AsyncValueQueue,
  classifyTurnEndEvent,
  extractPromptText,
  extractSessionId,
  extractText,
  extractSearchableEventText,
  freezeAcpEvent,
  isRecord,
  isSurfaceEvent,
  LIVE_WIRE_EVENT_TIME,
  optionalPositiveInteger,
  piPromptOutcome,
  piStreamOutcome,
  record,
  string,
  summarizeQuestions,
} from './virtual-contract.js'

/** Collaborates with one AcpVirtualHarness; never creates a second session or connection state. */
export interface AcpLiveProjectionContext {
  readonly ensureSessionRegistered: (sessionId: string) => AcpSessionState | undefined
  readonly sessions: Map<string, AcpSessionState>
  readonly drainQueuedPrompt: (session: AcpSessionState, follow: FollowState) => boolean
  readonly onLiveTurnProgress?: (session: AcpSessionState) => void
  readonly onLiveTurnSettled?: (
    session: AcpSessionState,
    follow: FollowState,
    info: {
      completed: boolean
      cancelledByUser: boolean
      isCancelledStop: boolean
      preAdmissionFailure: boolean
      shouldDrainPendingSteer: boolean
      hadTurnInterruptedBg: boolean
      diskTurnNotCompleted: boolean
      errorCode?: string
      errorMessage?: string
    },
  ) => boolean
  readonly enqueueGoalContinuation?: (session: AcpSessionState, text: string, itemId: string) => boolean
  readonly hasQueuedItems?: (session: AcpSessionState) => boolean
  readonly hydrateSession: (session: AcpSessionState) => Promise<void>
  readonly historyPage: (
    session: AcpSessionState,
    options?: { beforeSeq?: number; throughSeq?: number; limit?: number },
    preloadedEvents?: AcpSessionState['events'],
  ) => Promise<{ assistantStream: { revision: number }; activeTurnId?: string | undefined; header: { version: number; id: string; createdAt: number; cwd: string; isSeeded: boolean }; cursor: number; nextTurn: number; records: { type: 'event'; event: NativeEvent }[]; hasMore: boolean }> | { assistantStream: { revision: number }; activeTurnId?: string | undefined; header: { version: number; id: string; createdAt: number; cwd: string; isSeeded: boolean }; cursor: number; nextTurn: number; records: { type: 'event'; event: NativeEvent }[]; hasMore: boolean }
  readonly follows: Set<FollowState>
  readonly backend: AcpCatalogBackend
  readonly modelSelectionProjection: (sessionId: string) => { lastUsed: AcpModelSelection; next: AcpModelSelection; }
  readonly client: AcpClientLike
  readonly emitRemoteEvent: (event: string, args: unknown[]) => void
  readonly selectedModels: Map<string, AcpModelSelection>
  readonly publishProjection: (sessionId: string, key: string, value: unknown, seq?: number) => void
  readonly nextProjectionSeq: () => number
  readonly refreshSessionTitle: (session: AcpSessionState) => Promise<void>
  readonly applySessionTitle: (session: AcpSessionState, title: string) => void
  readonly publishWorkspaceBaseline: () => void
  readonly pendingApprovals: Map<string, PendingApproval>
  readonly emitApproval: (input: { eventId: string; agentId: string; request: JsonRecord; }) => void
  readonly modelSelection: (sessionId: string) => AcpModelSelection
  readonly permissionsProjection: (sessionId: string) => unknown
  readonly permissionSelection: (sessionId: string) => AcpPermissionPreset | undefined
  readonly getApprovalMode?: (sessionId: string) => 'auto' | 'read-only' | 'on-request'
  readonly rememberOpenedSession?: (sessionId: string) => void
  readonly persistDurableState: () => void
  readonly syncSessionCache?: (session: AcpSessionState) => void
  readonly markSessionCacheStale?: (sessionId: string) => void
  readonly acceptUpstreamModelUpdate?: (
    sessionId: string,
    candidate: AcpModelSelection,
  ) => boolean
  readonly clearPendingModel?: (sessionId: string) => void
  readonly flushPendingModelUpstream?: (sessionId: string, acpSessionId: string) => Promise<void>
  readonly onTerminalState?: (sessionId: string, state: JsonRecord) => void
  readonly onEngineLifecycleUpdate?: (
    sessionId: string,
    kind: 'engine_identity' | 'engine_exited' | 'broker_in_flight' | 'broker_prompt_settled' | 'broker_executor_event',
    update: JsonRecord,
  ) => void
  readonly recordBackgroundToolResult?: (
    session: AcpSessionState,
    turn: number,
    toolName: string,
    args: JsonRecord,
    resultText: string,
    isError?: boolean,
  ) => void
  readonly clearBackgroundWaitOnTurnEnd?: (session: AcpSessionState, outcome: PiTurnOutcome, turn?: number) => boolean | void
  readonly recordInterruptedTurn?: (session: AcpSessionState, turn: number) => void
  readonly recordTurnOutcome?: (session: AcpSessionState, turn: number, reason: JsonRecord) => void
  readonly recordTurnReceipt?: (session: AcpSessionState, turn: number, outcome: PiTurnOutcome, completed: boolean) => void
  readonly refreshOutOfTurnSession?: (session: AcpSessionState) => void
}

export class AcpLiveProjection {
  private readonly openingFollows = new Map<string, Promise<FollowState>>()

  constructor(private readonly context: AcpLiveProjectionContext) {}

  async sessionFollow(request: JsonRecord, signal: AbortSignal): Promise<AsyncIterable<unknown>> {
    const sessionId = extractSessionId(request)
    const session = this.context.ensureSessionRegistered(sessionId) ?? this.context.sessions.get(sessionId)
    if (session === undefined) throw new Error('The Session was not found.')
    await this.context.hydrateSession(session)
    this.context.rememberOpenedSession?.(session.sessionId)
    const follow = await this.ensureFollow(session, false)
    const history = await this.context.historyPage(session, {
      limit: optionalPositiveInteger(request.maxMessages) ?? 50,
    })
    const queue = new AsyncValueQueue(signal)
    follow.subscribers.add(queue)
    queue.push({
      type: 'snapshot',
      header: history.header,
      cursor: history.cursor,
      records: history.records,
      hasMore: history.hasMore,
      projections: {
        asOfSeq: history.cursor,
        values: {
          title: session.title ?? acpBackendLabel(this.context.backend),
          sessionListMetadata: { blank: session.blank && session.events.length === 0 && (session.committedDiskCount ?? 0) === 0, lastPromptAt: null },
          modelSelection: this.context.modelSelectionProjection(sessionId),
          permissions: this.context.permissionsProjection(sessionId),
          imageLimits: acpImageLimits(this.context.backend),
        },
      },
      assistantStream: {
        revision: follow.assistantStreamRevision,
        ...(follow.assistantAttempt && { activeAttempt: { ...follow.assistantAttempt, turn: follow.turn,
          step: follow.step ?? 1, stream: [...follow.assistantAttempt.stream] } }),
      },
    })
    if (!this.context.follows.has(follow)) queue.close()
    const detach = () => {
      signal.removeEventListener('abort', detach)
      follow.subscribers.delete(queue)
      if (!session.running) this.releaseUnobserved(follow)
    }
    signal.addEventListener('abort', detach, { once: true })
    if (signal.aborted) detach()
    return queue.iterate(detach)
  }

  publishSnapshot(session: AcpSessionState, preloadedEvents?: AcpSessionState['events']): void {
    let hasFollow = false
    for (const f of this.context.follows) {
      if (f.sessionId === session.sessionId && f.subscribers.size > 0) {
        hasFollow = true
        break
      }
    }
    if (!hasFollow) return
    const totalLen = preloadedEvents !== undefined
      ? preloadedEvents.length
      : (session.committedDiskCount ?? 0) + session.events.length
    const emitSnapshot = (history: {
      header: { version: number; id: string; createdAt: number; cwd: string; isSeeded: boolean }
      cursor: number
      records: { type: 'event'; event: NativeEvent }[]
      hasMore: boolean
    }) => {
      const lastSeq = preloadedEvents?.at(-1)?.event.seq ?? session.events.at(-1)?.event.seq ?? session.committedSeqMax
      const nextLiveSeq = Math.max(totalLen, typeof lastSeq === 'number' ? lastSeq + 1 : 0)
      for (const follow of this.context.follows) {
        if (follow.sessionId !== session.sessionId) continue
        follow.nextSeq = Math.max(follow.nextSeq, nextLiveSeq)
        const frame = {
          type: 'snapshot' as const,
          header: history.header,
          cursor: history.cursor,
          records: history.records,
          hasMore: history.hasMore,
          projections: {
            asOfSeq: history.cursor,
            values: {
              title: session.title ?? acpBackendLabel(this.context.backend),
              sessionListMetadata: { blank: session.blank && session.events.length === 0 && (session.committedDiskCount ?? 0) === 0, lastPromptAt: null },
              modelSelection: this.context.modelSelectionProjection(session.sessionId),
              permissions: this.context.permissionsProjection(session.sessionId),
              imageLimits: acpImageLimits(this.context.backend),
            },
          },
          assistantStream: {
            revision: follow.assistantStreamRevision,
            ...(follow.assistantAttempt && { activeAttempt: { ...follow.assistantAttempt, turn: follow.turn,
              step: follow.step ?? 1, stream: [...follow.assistantAttempt.stream] } }),
          },
        }
        for (const sub of follow.subscribers) sub.push(frame)
      }
    }
    const maybePage = this.context.historyPage(session, { limit: Math.max(50, totalLen) }, preloadedEvents)
    if (maybePage && typeof (maybePage as Promise<unknown>).then === 'function') {
      void (maybePage as Promise<Parameters<typeof emitSnapshot>[0]>).then(emitSnapshot).catch(() => undefined)
    } else {
      emitSnapshot(maybePage as Parameters<typeof emitSnapshot>[0])
    }
  }

  private releaseUnobserved(follow: FollowState): void {
    if (!follow.retainForPrompts && !follow.subscribers.size && this.context.follows.delete(follow)) {
      void follow.close?.().catch(() => undefined)
    }
  }

  async ensureFollow(session: AcpSessionState, retainForPrompts = true): Promise<FollowState> {
    const existing = [...this.context.follows].find(follow => follow.sessionId === session.sessionId)
    if (existing && retainForPrompts) existing.retainForPrompts = true
    const opening = this.openingFollows.get(session.sessionId)
    if (opening) {
      const follow = await opening
      if (retainForPrompts) follow.retainForPrompts = true
      return follow
    }
    if (existing) return existing
    const pending = this.openPromptFollow(session, retainForPrompts)
    this.openingFollows.set(session.sessionId, pending)
    try { return await pending } finally { this.openingFollows.delete(session.sessionId) }
  }

  private async openPromptFollow(session: AcpSessionState, retainForPrompts: boolean): Promise<FollowState> {
    // Native UI opens session/follow; prompts before follow still work via Host stream open on demand.
    let maxSeq = session.committedSeqMax ?? ((session.committedDiskCount ?? 0) - 1)
    let maxTurn = session.committedTurnMax ?? 0
    for (const { event } of session.events) {
      if (event.seq > maxSeq) maxSeq = event.seq
      if (isRecord(event.data) && typeof event.data.turn === 'number' && event.data.turn > maxTurn) {
        maxTurn = event.data.turn
      }
    }
    const follow: FollowState = {
      sessionId: session.sessionId,
      acpSessionId: session.acpSessionId,
      subscribers: new Set(),
      retainForPrompts,
      nextSeq: maxSeq + 1,
      turn: maxTurn,
      stepOpen: false,
      streamActive: false,
      assistantStreamRevision: 0,
      accumulatedText: '',
      activeToolCalls: new Map(),
      piToolOutputs: new Map(),
      piToolCalls: new Map(),
    }
    this.context.follows.add(follow)
    try {
      if (typeof this.context.client.syncKnownRuns === 'function') {
        const knownRuns: Array<{ sourceSessionId?: string; runId?: string; operationId?: string }> = []
        for (const sess of this.context.sessions.values()) {
          if (sess.brokerWaitingBackground || sess.activeOperationId || sess.activeExecutorRunId) {
            knownRuns.push({
              sourceSessionId: sess.acpSessionId,
              ...(sess.activeOperationId ? { operationId: sess.activeOperationId } : {}),
              ...(sess.activeExecutorRunId ? { runId: sess.activeExecutorRunId } : {}),
            })
          }
        }
        if (knownRuns.length > 0) {
          await this.context.client.syncKnownRuns(this.context.backend, knownRuns).catch(() => undefined)
        }
      }
      const stream = await this.context.client.openStream(
        session.acpSessionId,
        frame => this.acceptAcpFrame(follow, frame),
        closed => {
          if (!this.context.follows.has(follow)) return
          const waitingOnBackground = Boolean(session.backgroundWait?.tasks.length)
            || Boolean(session.brokerWaitingBackground)
          const wasActive = Boolean(session.running || follow.stepOpen || follow.streamActive || follow.turnHasLiveContent)
          if (!waitingOnBackground && wasActive) {
            session.running = false
            delete session.activeTurnId
            this.context.emitRemoteEvent('api-session/status', [session.sessionId, false])
            this.closeFollowAfterRemoteStreamClosed(follow, piStreamOutcome(closed.reason, acpBackendLabel(this.context.backend)))
          }
          this.context.follows.delete(follow)
          for (const subscriber of follow.subscribers) subscriber.close()
          void follow.close?.().catch(() => undefined)
        },
      )
      follow.close = () => stream.close()
      if (!this.context.follows.has(follow)) await follow.close()
      return follow
    } catch (error) {
      this.context.follows.delete(follow)
      throw error
    }
  }

  acceptAcpFrame(follow: FollowState, frame: AgentAcpFrameData): void {
    if (!this.context.follows.has(follow)) return
    if (!isRecord(frame) || !isRecord(frame.frame)) return
    const method = frame.frame.method
    const params = record(frame.frame.params)
    if (method === 'session/update') {
      this.acceptSessionUpdate(follow, params)
      return
    }
    if (method === 'session/request_permission' || method === 'elicitation/create') {
      this.acceptApproval(follow, params, method)
    }
  }

  private confirmInFlightQueuedItem(session: AcpSessionState | undefined): void {
    if (!session) return
    this.context.onLiveTurnProgress?.(session)
  }

  acceptSessionUpdate(follow: FollowState, params: JsonRecord): void {
    const update = isRecord(params.update) ? params.update : params
    const isReplaying = update.replaying === true || update.fromLoad === true
    const kind = string(update.sessionUpdate) ?? string(update.type)
    const session = this.context.sessions.get(follow.sessionId)
    if (kind === 'terminal_state') {
      this.context.onTerminalState?.(follow.sessionId, update)
      return
    }
    if (kind === 'transcript_changed') {
      if (session) {
        session.staleHistory = true
        this.context.markSessionCacheStale?.(session.sessionId)
        this.context.refreshOutOfTurnSession?.(session)
      }
      return
    }
    if (kind === 'session_info_update') {
      if (session && params.sessionId === follow.acpSessionId && typeof update.title === 'string' && update.title.trim()) {
        this.context.applySessionTitle(session, update.title)
        session.updatedAt = Date.now()
        this.context.persistDurableState()
      }
      return
    }
    if (kind === 'usage_update') {
      const used = typeof update.used === 'number' && Number.isFinite(update.used) ? Math.max(0, Math.round(update.used)) : undefined
      const size = typeof update.size === 'number' && Number.isFinite(update.size) && update.size > 0 ? Math.round(update.size) : undefined
      if (used !== undefined || size !== undefined) {
        const isCompacted = used !== undefined && update.compacted === true
        const prevUsed = session?.contextPressure?.pressureTokens
        const prevSize = session?.contextPressure?.contextWindow
        const nextUsed = used !== undefined
          ? (isCompacted || prevUsed === undefined ? used : Math.max(prevUsed, used))
          : prevUsed
        const nextSize = size ?? prevSize
        if (isCompacted && session) {
          session.compactedInCurrentTurn = true
          session.lastTranscriptPressure = undefined
          session.lastTranscriptPressureSeq = undefined
        }
        if (nextUsed === prevUsed && nextSize === prevSize && !isCompacted) {
          return
        }
        const nextPressure = {
          ...(nextUsed !== undefined ? { pressureTokens: nextUsed } : {}),
          ...(nextSize !== undefined ? { contextWindow: nextSize } : {}),
        }
        if (session) {
          session.contextPressure = nextPressure
          session.updatedAt = Date.now()
          this.context.persistDurableState()
        }
        this.context.publishProjection(
          follow.sessionId,
          'contextPressure',
          nextPressure,
          this.context.nextProjectionSeq(),
        )
      }
      return
    }
    if (kind === 'current_mode_update') {
      const modeId = typeof update.currentModeId === 'string' ? update.currentModeId.trim() : ''
      if (session && modeId) {
        session.acpMode = modeId
        session.collaborationMode = { mode: modeId === 'plan' ? 'plan' : 'default' }
        delete session.pendingAcpMode
        delete session.pendingCollaborationMode
        session.updatedAt = Date.now()
        this.context.persistDurableState()
      }
      return
    }
    if (kind === 'deferred_config_failed' || kind === 'model_selection_failed') {
      const failureKind = kind === 'model_selection_failed' ? 'model' : (string(update.kind) ?? 'unknown')
      if (session && failureKind === 'mode') {
        delete session.pendingAcpMode
        delete session.pendingCollaborationMode
      }
      if (failureKind === 'model') {
        if (session) delete session.pendingModel
        this.context.clearPendingModel?.(follow.sessionId)
      }
      this.context.emitRemoteEvent('hhpi/deferredConfigFailed', [{
        sessionId: follow.sessionId,
        kind: failureKind,
        requested: update.requested,
        ...(update.applied !== undefined ? { applied: update.applied } : {}),
        message: string(update.message) ?? 'Deferred configuration change failed upstream.',
      }])
      return
    }
    if (kind === 'config_option_update' && Array.isArray(update.configOptions)) {
      let modelId: string | undefined
      let thoughtLevel: string | undefined
      if (session) {
        for (const rawOpt of update.configOptions) {
          if (!isRecord(rawOpt)) continue
          const val = typeof rawOpt.currentValue === 'string' ? rawOpt.currentValue.trim() : ''
          if (!val) continue
          if (rawOpt.id === 'mode') {
            session.acpMode = val
            session.collaborationMode = { mode: val === 'plan' ? 'plan' : 'default' }
          } else if (rawOpt.id === 'model') {
            modelId = val
          } else if (rawOpt.id === 'thought_level') {
            thoughtLevel = val
          }
        }
        session.updatedAt = Date.now()
        this.context.persistDurableState()
      }
      if (modelId || thoughtLevel) {
        const existing = this.context.selectedModels.get(follow.sessionId)
        const targetModel = modelId ?? existing?.model
        if (targetModel && targetModel !== 'host-settings') {
          const candidate: AcpModelSelection = {
            provider: this.context.backend,
            model: targetModel,
            ...(thoughtLevel ? { reasoningEffort: thoughtLevel } : existing?.reasoningEffort ? { reasoningEffort: existing.reasoningEffort } : {}),
          }
          const accepted = this.context.acceptUpstreamModelUpdate
            ? this.context.acceptUpstreamModelUpdate(follow.sessionId, candidate)
            : (this.context.selectedModels.set(follow.sessionId, candidate), true)
          if (accepted) {
            this.context.publishProjection(follow.sessionId, 'modelSelection', this.context.modelSelectionProjection(follow.sessionId), this.context.nextProjectionSeq())
          }
        }
      }
      return
    }
    if (kind === 'current_model_update') {
      const modelId = string(update.currentModelId) ?? string(update.modelId)
      if (modelId && modelId !== 'host-settings') {
        const existing = this.context.selectedModels.get(follow.sessionId)
        const candidate: AcpModelSelection = {
          provider: this.context.backend,
          model: modelId,
          ...(existing?.reasoningEffort ? { reasoningEffort: existing.reasoningEffort } : {}),
        }
        const accepted = this.context.acceptUpstreamModelUpdate
          ? this.context.acceptUpstreamModelUpdate(follow.sessionId, candidate)
          : (this.context.selectedModels.set(follow.sessionId, candidate), true)
        if (accepted) {
          this.context.publishProjection(follow.sessionId, 'modelSelection', this.context.modelSelectionProjection(follow.sessionId), this.context.nextProjectionSeq())
        }
      }
      return
    }
    if (kind === 'plan' && Array.isArray(update.entries)) {
      if (!isReplaying) this.confirmInFlightQueuedItem(session)
      const todos = update.entries.flatMap((rawEntry, index) => {
        if (!isRecord(rawEntry)) return []
        const content = string(rawEntry.content)?.trim()
        if (!content) return []
        const rawStatus = string(rawEntry.status) ?? 'pending'
        const status = rawStatus === 'completed' || rawStatus === 'done'
          ? 'completed'
          : rawStatus === 'in_progress' || rawStatus === 'active'
            ? 'in_progress'
            : 'pending'
        const priority = string(rawEntry.priority)
        return [{ id: string(rawEntry.id) ?? `plan:${index}`, content, status, ...(priority ? { priority } : {}) }]
      })
      if (todos.length > 0) {
        this.pushEvent(follow, 'todo/write', { todos })
        if (session !== undefined) session.updatedAt = Date.now()
      }
      return
    }
    if (
      kind === 'engine_identity'
      || kind === 'engine_exited'
      || kind === 'broker_in_flight'
      || kind === 'broker_prompt_settled'
      || kind === 'broker_executor_event'
    ) {
      this.context.onEngineLifecycleUpdate?.(follow.sessionId, kind, update)
      return
    }
    if (kind === 'out_of_turn_activity') {
      if (session !== undefined) {
        session.staleHistory = true
        session.updatedAt = Date.now()
        this.context.markSessionCacheStale?.(follow.sessionId)
        this.context.syncSessionCache?.(session)
        this.context.refreshOutOfTurnSession?.(session)
      }
      return
    }
    if (kind === 'available_commands_update' && Array.isArray(update.availableCommands)) {
      if (session) {
        const commands = update.availableCommands.flatMap(rawCmd => {
          if (!isRecord(rawCmd) || typeof rawCmd.name !== 'string' || !rawCmd.name.trim()) return []
          const name = rawCmd.name.trim().slice(0, 256)
          const description = typeof rawCmd.description === 'string' && rawCmd.description.trim()
            ? rawCmd.description.trim().slice(0, 2048)
            : undefined
          return [{ name, ...(description ? { description } : {}) }]
        }).slice(0, 256)
        session.availableCommands = commands
        session.updatedAt = Date.now()
        this.context.persistDurableState()
      }
      return
    }
    if (kind === 'model_selection' && isRecord(update.selected)
      && update.selected.provider === this.context.backend && typeof update.selected.model === 'string') {
      const candidate = update.selected as unknown as AcpModelSelection
      if (this.context.acceptUpstreamModelUpdate) {
        if (!this.context.acceptUpstreamModelUpdate(follow.sessionId, candidate)) {
          return
        }
      } else {
        this.context.selectedModels.set(follow.sessionId, candidate)
      }
      this.context.publishProjection(follow.sessionId, 'modelSelection', this.context.modelSelectionProjection(follow.sessionId), this.context.nextProjectionSeq())
      return
    }
    if (kind === 'agent_message_chunk' || kind === 'agent_message') {
      const text = extractText(update)
      if (text === undefined || text.length === 0) return
      if (!isReplaying) this.confirmInFlightQueuedItem(session)
      this.appendAssistantDelta(follow, text)
      return
    }
    if (kind === 'tool_call' || kind === 'tool_call_update') {
      if (!isReplaying && update.outOfTurn !== true) this.confirmInFlightQueuedItem(session)
      const toolName = string(update.title) ?? string(update.toolName) ?? string(update.name) ?? 'tool'
      const status = string(update.status)
      const callId = string(update.toolCallId) ?? string(update.callId) ?? toolName
      const terminal = status === 'completed' || status === 'failed'
      const nonTerminalValue = !terminal && kind === 'tool_call_update'
        ? (update.output ?? update.rawOutput ?? update.content)
        : undefined
      const nonTerminalHandoff = nonTerminalValue != null && (() => {
        const probe = decodeAcpToolResult({
          status: 'completed',
          content: Array.isArray(nonTerminalValue) ? nonTerminalValue : undefined,
          rawOutput: Array.isArray(nonTerminalValue) ? { content: nonTerminalValue } : nonTerminalValue,
        })
        const text = probe.content.length
          ? probe.content.map(part => part.text).join('\n')
          : typeof nonTerminalValue === 'string'
            ? nonTerminalValue
            : JSON.stringify(nonTerminalValue)
        return /(?:^|\n)Tool is running as a background task with task id:/i.test(text)
      })()
      if (kind === 'tool_call_update' && !terminal && !nonTerminalHandoff) return
      const settled = terminal || nonTerminalHandoff
      if (!settled && kind === 'tool_call' && follow.activeToolCalls.has(callId)) return
      const existingStep = follow.activeToolCalls.get(callId)
      const priorCall = existingStep === undefined
        ? (follow.recentToolCalls?.get(callId) ?? this.findExistingToolCallInSession(session, callId))
        : undefined
      const normalized = normalizeAcpLiveToolUpdate(update)
      const storedMeta = follow.activeToolMeta?.get(callId)
      const effectiveName = storedMeta?.name ?? priorCall?.name ?? normalized.name
      const baseArgs = storedMeta?.args ?? priorCall?.args
      const effectiveArgs = baseArgs
        ? { ...baseArgs, ...normalized.args }
        : normalized.args
      if (existingStep === undefined && priorCall === undefined) {
        follow.turnHasLiveContent = true
        this.ensureStep(follow, false)
        this.finishAssistant(follow)
        follow.afterTools = true
        const currentStep = follow.step ?? 1
        this.pushEvent(follow, 'tool/call', {
          turn: follow.turn, step: currentStep,
          callId,
          name: effectiveName,
          arguments: JSON.stringify(effectiveArgs),
          toolCallId: callId,
          toolName: effectiveName,
          status: status === 'completed' || nonTerminalHandoff ? 'finished' : status === 'failed' ? 'failed' : 'running',
        })
        const recent = (follow.recentToolCalls ??= new Map())
        recent.set(callId, { turn: follow.turn, step: currentStep, name: effectiveName, args: effectiveArgs })
        if (recent.size > 512) {
          const oldest = recent.keys().next().value
          if (oldest !== undefined) recent.delete(oldest)
        }
        if (effectiveName === 'todo_write' && Array.isArray(effectiveArgs.todos) && effectiveArgs.todos.length > 0) {
          this.pushEvent(follow, 'todo/write', { todos: effectiveArgs.todos })
        }
        if (!settled) {
          follow.activeToolCalls.set(callId, currentStep)
          ;(follow.activeToolMeta ??= new Map()).set(callId, { name: effectiveName, args: effectiveArgs })
        }
      }
      if (settled) {
        const targetTurn = priorCall?.turn ?? follow.turn
        const targetStep = existingStep ?? priorCall?.step ?? follow.step ?? 1
        const value = update.output ?? update.rawOutput ?? update.content
        const output = decodeAcpToolResult({
          status: nonTerminalHandoff ? 'completed' : status,
          content: Array.isArray(value) ? value : undefined,
          rawOutput: Array.isArray(value) ? { content: value } : value,
        })
        if (!output.content.length && value != null && !(Array.isArray(value) && value.length === 0)) {
          output.content.push({ type: 'text', text: typeof value === 'string' ? value : JSON.stringify(value) })
        }
        const rawText = output.content.map(part => part.text).join('\n')
        const normalizedResult = normalizeAcpToolResult(effectiveName, effectiveArgs, rawText, nonTerminalHandoff ? false : output.isError)
        this.pushEvent(follow, 'tool/result', {
          turn: targetTurn, step: targetStep, message: {
            id: `${callId}:result`, role: 'user', content: [{
              type: 'tool-result', toolCallId: callId,
              content: [{ type: 'text', text: normalizedResult.text }],
              ...(normalizedResult.isError ? { isError: true } : {}),
            }], source: { kind: 'tool', callId },
          },
          ...(normalizedResult.meta ? { meta: normalizedResult.meta } : {}),
        })
        follow.activeToolCalls.delete(callId)
        follow.activeToolMeta?.delete(callId)
        if (session !== undefined) {
          this.context.recordBackgroundToolResult?.(session, targetTurn, effectiveName, effectiveArgs, rawText, normalizedResult.isError)
        }
      }
      if (session !== undefined) session.updatedAt = Date.now()
      return
    }
    if (kind === 'agent_thought_chunk' || kind === 'agent_thought') {
      const text = extractText(update)
      if (text === undefined || text.length === 0) return
      if (!isReplaying) this.confirmInFlightQueuedItem(session)
      this.appendReasoningDelta(follow, text)
      return
    }
    if (kind === 'prompt_redirected_to_queue') {
      const updateOpId = string(update.operationId)
      if (session !== undefined && updateOpId && session.activeOperationId && updateOpId !== session.activeOperationId) {
        return
      }
      if (session !== undefined) {
        const baseLen = session.promptBaseLength
        if (!follow.turnHasLiveContent && !follow.streamActive && typeof baseLen === 'number' && baseLen >= 0 && session.events.length >= baseLen) {
          session.events.length = baseLen
          if (typeof session.turnCounter === 'number' && session.turnCounter > 0) {
            session.turnCounter = Math.max(0, session.turnCounter - 1)
          }
          follow.turn = session.turnCounter ?? 0
          follow.stepOpen = false
          this.context.markSessionCacheStale?.(session.sessionId)
        }
        const conflictCode = string(update.conflictCode)
        const incomingRev = typeof update.revision === 'number' && Number.isFinite(update.revision) ? update.revision : undefined
        if (incomingRev !== undefined) {
          session.lastExecutorRevision = Math.max(session.lastExecutorRevision ?? 0, incomingRev)
        }
        session.running = false
        delete session.activeTurnId
        delete session.activeRunId
        delete session.activeRequestId
        delete session.activeOperationId
        delete follow.activeRunId
        if (conflictCode === 'SESSION_OWNED_BY_EXECUTOR') {
          session.brokerInFlight = true
        }
        session.updatedAt = Date.now()
        this.context.syncSessionCache?.(session)
        this.context.emitRemoteEvent('api-session/status', [follow.sessionId, Boolean(session.brokerInFlight)])
        this.context.publishWorkspaceBaseline()
      }
      return
    }
    if (kind === 'prompt_completed' || kind === 'prompt_failed') {
      const updateTurn = typeof update.turn === 'number' && Number.isFinite(update.turn) ? update.turn : undefined
      const isCancelledStopEarly = update.stopReason === 'cancelled' || update.stopReason === 'canceled'
      if (updateTurn !== undefined) {
        if (updateTurn < follow.turn) {
          // Turn-tagged late completion/cancellation/error from an older turn (e.g. T196) MUST NEVER touch active turn T197!
          if (isCancelledStopEarly && session?.canceledTurnTargets?.length) {
            const matched = session.canceledTurnTargets.find(t => t.turn === updateTurn)
            if (matched) matched.receiptPending = false
          }
          return
        }
        if (updateTurn > follow.turn) {
          const hasStartForUpdateTurn = session !== undefined && this.hasTurnStartForTurn(session.events, updateTurn)
          if (!hasStartForUpdateTurn) {
            // Receipt arrived BEFORE T2 turn/start exists on disk or memory: NEVER emit an out-of-order
            // "end before start" or touch T1! Buffer it until T2 turn/start appears, then settle in order.
            if (session !== undefined) {
              const isCancelledEarly = update.stopReason === 'cancelled' || update.stopReason === 'canceled'
              const completedEarly = kind === 'prompt_completed' && update.stopReason !== 'error' && !isCancelledEarly
              const earlyOutcome = piPromptOutcome(kind, update, acpBackendLabel(this.context.backend))
              const existingOverride = session.turnOutcomes?.[updateTurn]
              // Monotonic receipt lattice: error/aborted strictly dominates completed!
              // Never let a later end_turn overwrite an earlier buffered failure/abort or authoritative override.
              if (completedEarly && existingOverride && !existingOverride.completed) {
                return
              }
              this.context.recordTurnReceipt?.(session, updateTurn, earlyOutcome, completedEarly)
              if (!completedEarly) session.autoDrainPaused = true
              // Persist BOTH completed and non-completed early receipts so Host restarts NEVER drop buffered turn settlement!
              this.context.persistDurableState()
            }
            return
          }
          // Disk already has T2 turn/start while live follow.turn was behind: advance follow.turn so settlement
          // targets T2 and NEVER corrupts already-completed T1!
          follow.turn = updateTurn
          if (session !== undefined) {
            session.turnCounter = Math.max(session.turnCounter ?? 0, updateTurn)
            if (!this.findTurnEndForTurn(session.events, updateTurn)) {
              follow.stepOpen = true
            }
          }
        }
        // Explicitly tagged for current turn -> consume any matching cancel target for this turn;
        // if this turn was ALREADY closed as aborted (e.g. duplicate cancel receipt), drop duplicate cleanly!
        if (isCancelledStopEarly && session?.canceledTurnTargets?.length) {
          const sameTurnTarget = session.canceledTurnTargets.find(t => t.turn === updateTurn)
          if (sameTurnTarget) {
            sameTurnTarget.receiptPending = false
            const alreadyEnded = this.findTurnEndForTurn(session.events, updateTurn)
            if (alreadyEnded?.kind === 'aborted' && !session.running) {
              return
            }
          }
        }
      } else if (kind === 'prompt_completed' && isCancelledStopEarly && session?.canceledTurnTargets?.length) {
        // Untagged cancelled receipt:
        // 1) If an older turn (< follow.turn) was canceled (pending OR duplicate late receipt while current turn is active),
        //    the untagged receipt is attributable to that older canceled turn / ambiguous — NEVER end or pause follow.turn!
        const olderPending = [...session.canceledTurnTargets].reverse().find(t => t.turn < follow.turn && t.receiptPending)
        if (olderPending) {
          olderPending.receiptPending = false
          return
        }
        const sameTurnTarget = session.canceledTurnTargets.find(t => t.turn === follow.turn)
        if (sameTurnTarget) {
          const alreadyEnded = this.findTurnEndForTurn(session.events, follow.turn)
          sameTurnTarget.receiptPending = false
          if (alreadyEnded?.kind === 'aborted' && !session.running) {
            return
          }
        } else {
          // Ambiguous duplicate untagged cancel receipt from an earlier canceled turn while current turn was NOT canceled!
          const anyOlderCanceled = session.canceledTurnTargets.some(t => t.turn < follow.turn)
          if (anyOlderCanceled) {
            return
          }
        }
      }
      // P0-5: Check operation identity BEFORE ANY catchUp, follow, or queue/inFlightQueuedItem mutation!
      // A late `prompt_completed(A)` / `prompt_failed(A)` MUST NEVER corrupt or delete newer active run B's queue slot!
      const updateOpId = string(update.operationId)
      if (session !== undefined && updateOpId && session.activeOperationId && updateOpId !== session.activeOperationId) {
        return
      }

      const hasLiveContent = Boolean(follow.turnHasLiveContent || follow.streamActive)
      if (!hasLiveContent && Array.isArray(update.catchUp)) {
        for (const item of update.catchUp) {
          if (!isRecord(item) || typeof item.method !== 'string') continue
          const params = isRecord(item.params) ? item.params : {}
          if (item.method === 'session/update') this.acceptSessionUpdate(follow, params)
        }
      }
      const preAdmissionFailure = Boolean(
        kind === 'prompt_failed'
        && update.preAdmissionFailure === true
        && !follow.turnHasLiveContent
        && !follow.streamActive,
      )
      const isCancelledStop = update.stopReason === 'cancelled' || update.stopReason === 'canceled'
      const completed = kind === 'prompt_completed' && update.stopReason !== 'error' && !isCancelledStop
      const pendingSteer = session?.pendingSteerAfterCancel
      const shouldDrainPendingSteer = Boolean(
        isCancelledStop
        && pendingSteer
        && (!pendingSteer.expectedOperationId || !updateOpId || pendingSteer.expectedOperationId === updateOpId),
      )
      const completedByBroker = Boolean(
        completed
        && session?.brokerCompletedOperationId
        && (!updateOpId || session.brokerCompletedOperationId === updateOpId),
      )
      if (completedByBroker && session) delete session.brokerCompletedOperationId
      const cancelledByUser = isCancelledStop || (!session?.running && !completedByBroker) || Boolean(session?.autoDrainPaused)
      let continued = false
      const turnOutcome = piPromptOutcome(kind, update, acpBackendLabel(this.context.backend))
      let stillWaitingOnBackground = false
      const turnAtEntry = follow.turn
      try {
        if (session !== undefined) {
          const alreadyClosedTurn = this.context.clearBackgroundWaitOnTurnEnd?.(session, turnOutcome, turnAtEntry) === true
          // If clearBackgroundWaitOnTurnEnd -> pruneSettledBackgroundWaitFromEvents -> finishDeferredBackgroundEndTurn
          // ALREADY finalized this turn (released running/activeTurnId AND either drained Q1 or paused auto-drain),
          // return immediately so we NEVER double-emit turn/end or double-drain Q2!
          // NOTE: Do NOT early-return merely because disk hydration already inserted a turn/end for turnAtEntry —
          // we MUST still reconcile the turn/end reason, release running/activeTurnId, and drain or pause queued prompts!
          if (
            alreadyClosedTurn
            || follow.turn !== turnAtEntry
            || (session.turnCounter !== undefined && session.turnCounter > turnAtEntry)
          ) {
            continued = true
            return
          }
          stillWaitingOnBackground = completed && (
            Boolean(session.backgroundWait?.tasks.length)
            || Boolean(session.brokerWaitingBackground)
            || Boolean(session.pendingEndTurnOnBackgroundDrain)
            || (update.stopReasonMissing === true && Boolean(session.dbNotFullyIdle))
          )
        }
        if (stillWaitingOnBackground && session !== undefined) {
          // Do NOT write contradictory turn/end: completed or clear running/activeTurnId while
          // unsettled autoWakeup background tasks remain active in this turn!
          session.pendingEndTurnOnBackgroundDrain = true
          session.updatedAt = Date.now()
          this.context.persistDurableState()
          this.context.syncSessionCache?.(session)
          this.context.publishWorkspaceBaseline()
          return
        }
        const existingTurnEnd = session !== undefined ? this.findTurnEndForTurn(session.events, follow.turn) : undefined
        const diskTurnNotCompleted = existingTurnEnd !== undefined && existingTurnEnd.isNonCompleted
        const hadTurnInterruptedBg = Boolean(
          completed
          && session?.interruptedBackground
          && !session.interruptedBackground.dismissed
          && session.interruptedBackground.tasks.length > 0
          && session.interruptedBackground.turn === follow.turn,
        )
        if (hadTurnInterruptedBg && session !== undefined) {
          // The turn's background work was explicitly interrupted/canceled — emit turn/end: interrupted (or upgrade in-place if disk already wrote turn/end)!
          recordP0SessionInterruption({
            backend: this.context.backend,
            sessionId: session.sessionId,
            nativeId: session.acpSessionId,
            turn: follow.turn,
            site: 'live_prompt_completed_interrupted_bg',
            reasonKind: 'interrupted',
            cause: session.interruptedBackground?.cause ?? 'task_canceled',
            detail: `prompt_completed(end_turn) flipped to interrupted because interruptedBackground was active on turn ${follow.turn}`,
            context: {
              running: session.running,
              brokerInFlight: session.brokerInFlight,
              dbNotFullyIdle: session.dbNotFullyIdle,
              pendingEndTurnOnBackgroundDrain: session.pendingEndTurnOnBackgroundDrain,
              lastEventSeq: session.events.at(-1)?.event.seq,
              lastEventType: session.events.at(-1)?.event.type,
              lastEventTime: session.events.at(-1)?.event.time,
              activeTasks: (session.interruptedBackground?.tasks ?? []).slice(0, 8).map(t => ({
                processId: t.processId,
                kind: t.kind,
                reason: t.reason,
                turn: t.turn,
              })),
            },
          })
          this.context.recordInterruptedTurn?.(session, follow.turn)
          this.finishAssistant(follow)
          if (!existingTurnEnd) {
            if (follow.stepOpen) {
              this.pushEvent(follow, 'step/end', { turn: follow.turn, step: follow.step ?? 1 })
              follow.stepOpen = false
            }
            this.pushEvent(follow, 'turn/end', { turn: follow.turn, reason: { kind: 'interrupted' } })
            this.context.recordTurnReceipt?.(session, follow.turn, { kind: 'interrupted' } as unknown as PiTurnOutcome, false)
          } else {
            follow.stepOpen = false
            this.upgradeTurnEndInPlace(follow, session, existingTurnEnd.index, { kind: 'interrupted' })
          }
          follow.step = undefined
          follow.turnHasLiveContent = false
        } else {
          if (session && existingTurnEnd && completed) {
            this.context.recordTurnReceipt?.(session, follow.turn, turnOutcome, true)
          }
          this.closeFollowAfterRemoteStreamClosed(follow, turnOutcome)
        }
        if (session !== undefined) {
          delete session.pendingEndTurnOnBackgroundDrain
          delete session.brokerWaitingBackground
          if (shouldDrainPendingSteer) {
            delete session.pendingSteerAfterCancel
          }
          if (existingTurnEnd?.kind === 'interrupted') {
            this.context.recordInterruptedTurn?.(session, follow.turn)
          }
          // Do NOT overwrite session.contextPressure from prompt_completed update.usage:
          // turn-level result.usage is cumulative across steps (or uncached delta) and causes
          // non-monotonic jumps at turn end. Keep update.usage.totalTokens below for goal budget.
          const effectiveTurnNotCompleted = !completed || hadTurnInterruptedBg || diskTurnNotCompleted
          if (effectiveTurnNotCompleted && !shouldDrainPendingSteer) {
            session.autoDrainPaused = true
            this.context.persistDurableState()
          }
          if (session.goal && session.goal.status === 'active') {
            const now = Date.now()
            const goalFloorSeq = session.goal.usageAfterSeq ?? -1
            session.goal.timeUsedSeconds += Math.max(0, Math.floor((now - session.goal.startedAt) / 1000))
            session.goal.startedAt = now
            if (completed) {
              const reportedTotal = isRecord(update.usage) && typeof update.usage.totalTokens === 'number' && update.usage.totalTokens > 0
                ? Math.round(update.usage.totalTokens)
                : undefined
              if (reportedTotal !== undefined) {
                session.goal.tokensUsed += reportedTotal
                if (session.goal.tokensEstimated === undefined) session.goal.tokensEstimated = false
              } else {
                let characters = 0
                for (let i = session.events.length - 1; i >= 0; i--) {
                  const event = session.events[i]!.event
                  if (event.seq <= goalFloorSeq || event.type === 'turn/start') break
                  characters += extractSearchableEventText(event).length
                }
                session.goal.tokensUsed += Math.ceil(characters / 4)
                session.goal.tokensEstimated = true
              }
              session.goal.usageAfterSeq = session.events.at(-1)?.event.seq ?? session.committedSeqMax ?? -1
            }
            const lastAssistant = [...session.events].reverse().find(e => e.event.type === 'assistant/message' && e.event.seq > goalFloorSeq)
            const lastText = JSON.stringify(lastAssistant?.event.data ?? '')
            if (lastText.includes('GOAL_COMPLETE')) {
              session.goal.status = 'complete'
            } else if (lastText.includes('GOAL_CANCELLED')) {
              session.goal = null
              session.goalClearedAtSeq = session.events.at(-1)?.event.seq ?? session.committedSeqMax ?? -1
              session.goalClearedAt = now
            } else if (cancelledByUser || !completed) {
              session.goal.status = 'paused'
            } else if (session.goal.tokenBudget !== null && session.goal.tokensUsed >= session.goal.tokenBudget) {
              session.goal.status = 'budgetLimited'
            } else if (this.context.backend !== 'antigravity' && !(this.context.hasQueuedItems?.(session))) {
              // Non-native backends without built-in goal stop-hooks use local continuation.
              // Antigravity drives `/goal` natively inside `agy` (`goal_stop_hook.go`), so never inject duplicate local continuations.
              // maxGoalRounds === 0 means unlimited (no artificial 25-round cap); positive integer caps rounds cleanly.
              const configuredMax = session.goal.maxGoalRounds
              const unlimited = configuredMax === 0
              const maxRounds = typeof configuredMax === 'number' && configuredMax > 0 ? configuredMax : 25
              if (unlimited || (session.goal.roundsStarted ?? 0) < maxRounds) {
                session.goal.roundsStarted = (session.goal.roundsStarted ?? 0) + 1
                const contText = `Continue working toward the active goal: ${session.goal.objective}\n\nAudit what remains unfinished and include <!-- GOAL_COMPLETE --> in your response only when the goal is genuinely complete.`
                this.context.enqueueGoalContinuation?.(session, contText, `goal-continue:${now}`)
              } else {
                session.goal.status = 'budgetLimited'
              }
            }
            this.context.persistDurableState()
          }
          if (this.context.onLiveTurnSettled) {
            continued = this.context.onLiveTurnSettled(session, follow, {
              completed,
              cancelledByUser,
              isCancelledStop,
              preAdmissionFailure,
              shouldDrainPendingSteer,
              hadTurnInterruptedBg,
              diskTurnNotCompleted,
              errorCode: string(update.code),
              errorMessage: string(update.message),
            })
          } else {
            continued = (
              shouldDrainPendingSteer
              || (completed && !cancelledByUser && !hadTurnInterruptedBg && !diskTurnNotCompleted)
            ) && this.context.drainQueuedPrompt(session, follow)
          }
          if (update.willAutoDrainNext === true) {
            continued = true
          }
        }
      } finally {
        const stillSameOperation = session !== undefined
          && (!updateOpId || !session.activeOperationId || updateOpId === session.activeOperationId)
          && (!follow.activeRunId || !session.activeRunId || follow.activeRunId === session.activeRunId)
        if (session !== undefined && stillSameOperation && !continued && !stillWaitingOnBackground) {
          session.running = false
          session.brokerInFlight = false
          delete session.activeTurnId
          delete session.activeRunId
          delete session.activeExecutorRunId
          delete session.activeRequestId
          delete session.activeOperationId
          delete session.pendingSteerAfterCancel
          delete follow.activeRunId
          if (completed && session.canceledTurnTargets?.length) {
            // Once a newer turn settles cleanly, older canceled targets (< turnAtEntry) can no longer race it.
            session.canceledTurnTargets = session.canceledTurnTargets.filter(t => t.turn >= turnAtEntry)
            if (session.canceledTurnTargets.length === 0) delete session.canceledTurnTargets
          }
          session.updatedAt = Date.now()
          this.context.syncSessionCache?.(session)
          this.context.emitRemoteEvent('api-session/status', [follow.sessionId, false])
          this.context.publishWorkspaceBaseline()
          void this.context.flushPendingModelUpstream?.(session.sessionId, session.acpSessionId)
          if (follow.close) this.releaseUnobserved(follow)
        }
        if (session !== undefined && completed) void this.context.refreshSessionTitle(session)
      }
    }
  }

  acceptApproval(follow: FollowState, params: JsonRecord, method: string): void {
    const requestHandle = string(params.requestHandle)
    if (requestHandle === undefined) return
    this.confirmInFlightQueuedItem(this.context.sessions.get(follow.sessionId))
    const currentPermission = this.context.permissionSelection(follow.sessionId)
    const approvalMode = this.context.getApprovalMode?.(follow.sessionId)
    if (approvalMode === 'read-only' && method === 'session/request_permission') {
      void this.context.client.respond(requestHandle, 'reject-once').catch(() => undefined)
      return
    }
    if (currentPermission === 'danger-full-access' && approvalMode !== 'on-request' && method === 'session/request_permission') {
      void this.context.client.respond(requestHandle, 'allow-once').catch(() => undefined)
      return
    }
    this.context.pendingApprovals.set(requestHandle, { requestHandle, sessionId: follow.sessionId, method, params })
    const toolName = method === 'elicitation/create'
      ? (string(params.title) ?? 'ask_question')
      : (string(params.toolName) ?? string(record(params.toolCall).title) ?? 'permission')
    const reason = method === 'elicitation/create'
      ? string(params.message) ?? string(params.description)
      : string(params.reason) ?? string(record(record(params.toolCall).rawInput).message) ?? summarizeQuestions(params)
    this.context.emitApproval({
      eventId: requestHandle,
      agentId: follow.sessionId,
      request: {
        toolName,
        ...(reason === undefined ? {} : { reason }),
      },
    })
  }

  pushAssistantChunk(follow: FollowState, chunk: JsonRecord): void {
    let attempt = follow.assistantAttempt
    if (attempt === undefined) {
      attempt = {
        attemptId: `agy-attempt:${follow.turn}:${follow.nextSeq}`,
        startedAfterSeq: follow.nextSeq - 1,
        nextIndex: 0,
        stream: [],
      }
      follow.assistantAttempt = attempt
      follow.assistantStreamRevision += 1
      this.broadcast(follow, {
        type: 'assistant-stream',
        frame: {
          type: 'start',
          attemptId: attempt.attemptId,
          revision: follow.assistantStreamRevision,
          startedAfterSeq: attempt.startedAfterSeq,
          turn: follow.turn,
          step: follow.step ?? 1,
        },
      })
    }
    const time = Date.now()
    const index = attempt.nextIndex++
    // Durable streams use AssistantStreamRecord, unlike the timed chunks in
    // the live feed. Without this discriminator the native reader treats a
    // raw chunk as a packed run and throws while settling the conversation.
    attempt.stream.push({ type: 'chunk', time, chunk })
    follow.assistantStreamRevision += 1
    this.broadcast(follow, {
      type: 'assistant-stream',
      frame: {
        type: 'chunk',
        attemptId: attempt.attemptId,
        revision: follow.assistantStreamRevision,
        index,
        time,
        chunk,
      },
    })
  }

  endAssistantAttempt(
    follow: FollowState,
    outcome: { kind: 'abandoned' } | { kind: 'committed'; eventType: 'assistant/message'; seq: number },
  ): void {
    const attempt = follow.assistantAttempt
    if (attempt === undefined) return
    follow.assistantAttempt = undefined
    follow.assistantStreamRevision += 1
    this.broadcast(follow, {
      type: 'assistant-stream',
      frame: {
        type: 'end',
        attemptId: attempt.attemptId,
        revision: follow.assistantStreamRevision,
        index: attempt.nextIndex,
        outcome,
      },
    })
  }

  appendAssistantDelta(follow: FollowState, delta: string): void {
    follow.turnHasLiveContent = true
    this.ensureStep(follow, true)
    if (follow.blockIndex === undefined) {
      follow.blockIndex = (follow.reasoningBlockIndex ?? -1) + 1
      follow.streamActive = true
      this.pushAssistantChunk(follow, { type: 'block-start', index: follow.blockIndex, blockType: 'text' })
    }
    follow.accumulatedText += delta
    this.pushAssistantChunk(follow, { type: 'text-delta', index: follow.blockIndex, text: delta })
  }

  appendReasoningDelta(follow: FollowState, delta: string): void {
    follow.turnHasLiveContent = true
    this.ensureStep(follow, true)
    follow.reasoning = (follow.reasoning ?? '') + delta
    if (follow.reasoningBlockIndex === undefined) {
      follow.reasoningBlockIndex = (follow.blockIndex ?? -1) + 1
      follow.streamActive = true
      this.pushAssistantChunk(follow, { type: 'block-start', index: follow.reasoningBlockIndex, blockType: 'reasoning' })
    }
    this.pushAssistantChunk(follow, { type: 'reasoning-delta', index: follow.reasoningBlockIndex, text: delta })
  }

  /**
   * Before closing a step that is cleanly advancing (or completing), settle any
   * still-open tool calls (e.g., backgrounded `run_command` / `schedule` / `workflow`
   * whose upstream status stays `in_progress` while the model continues) so DSH UI
   * does not synthesize an `error.code = "interrupted"` ("已停止") badge on them.
   */
  private settleOpenStepTools(follow: FollowState, stepNum: number): void {
    if (follow.activeToolCalls.size === 0) return
    const bgTools = new Set(['bash', 'pwsh', 'run_command', 'schedule', 'workflow', 'run_workflow', 'subagent', 'invoke_subagent'])
    for (const [callId, toolStep] of [...follow.activeToolCalls.entries()]) {
      if (toolStep !== stepNum) continue
      const meta = follow.activeToolMeta?.get(callId) ?? follow.recentToolCalls?.get(callId)
      const toolName = (meta?.name ?? '').toLowerCase()
      const text = bgTools.has(toolName) ? 'Tool is running in the background.' : ''
      this.pushEvent(follow, 'tool/result', {
        turn: follow.turn,
        step: stepNum,
        message: {
          id: `${callId}:result`,
          role: 'user',
          content: [{
            type: 'tool-result',
            toolCallId: callId,
            content: text ? [{ type: 'text', text }] : [],
          }],
          source: { kind: 'tool', callId },
        },
      })
      follow.activeToolCalls.delete(callId)
      follow.activeToolMeta?.delete(callId)
    }
  }

  /** Model steps settle before tools; a tool round does not end the turn. */
  ensureStep(follow: FollowState, advanceAfterTools: boolean): void {
    if (!follow.stepOpen) {
      const session = this.context.sessions.get(follow.sessionId)
      if (session && !session.running) {
        session.running = true
        session.updatedAt = Date.now()
        this.context.emitRemoteEvent('api-session/status', [session.sessionId, true])
        this.context.publishWorkspaceBaseline()
      }
      follow.turn++
      follow.step = 1
      follow.stepOpen = true
      if (session) {
        session.turnCounter = Math.max((session.turnCounter ?? 0) + 1, follow.turn)
        session.activeTurnId = `turn:${session.turnCounter}`
      }
      this.pushEvent(follow, 'turn/start', { turn: follow.turn })
      this.pushEvent(follow, 'step/start', { turn: follow.turn, step: 1 })
    } else if (advanceAfterTools && follow.afterTools) {
      const closingStep = follow.step ?? 1
      this.settleOpenStepTools(follow, closingStep)
      this.pushEvent(follow, 'step/end', { turn: follow.turn, step: closingStep })
      follow.step = closingStep + 1
      this.pushEvent(follow, 'step/start', { turn: follow.turn, step: follow.step })
    }
    if (advanceAfterTools) follow.afterTools = false
  }

  finishAssistant(follow: FollowState, outcome: PiTurnOutcome = { kind: 'completed' }): void {
    if (!follow.streamActive) return
    const blocks = [
      { index: follow.reasoningBlockIndex, type: 'reasoning', text: follow.reasoning ?? '' },
      { index: follow.blockIndex, type: 'text', text: follow.accumulatedText },
    ].filter((block): block is { index: number; type: string; text: string } => block.index !== undefined)
      .sort((a, b) => a.index - b.index)
    for (const { index, type, text } of blocks) this.pushAssistantChunk(follow, { type: 'block-end', index, block: { type, text } })
    const reason = outcome.kind === 'error' ? { kind: 'error', failure: outcome.error }
      : outcome.kind === 'aborted' ? { kind: 'aborted', failure: { code: 'ABORTED', message: `${acpBackendLabel(this.context.backend)} reply interrupted.` } }
        : { kind: outcome.kind === 'max-tokens' ? 'max-tokens' : 'stop' }
    this.pushAssistantChunk(follow, { type: 'finish', reason })
    const selection = this.context.modelSelection(follow.sessionId)
    const seq = this.pushEvent(follow, 'assistant/message', {
      turn: follow.turn, step: follow.step ?? 1,
      message: {
        id: `${follow.sessionId}:${follow.turn}:${follow.step ?? 1}`,
        role: 'assistant', content: blocks.map(({ type, text }) => ({ type, text })),
        source: { kind: 'model', provider: selection.provider, model: selection.model },
      },
      stream: follow.assistantAttempt?.stream ?? [],
    })
    this.endAssistantAttempt(follow, { kind: 'committed', eventType: 'assistant/message', seq })
    follow.streamActive = false
    follow.blockIndex = undefined
    follow.reasoningBlockIndex = undefined
    follow.accumulatedText = ''
    follow.reasoning = ''
  }

  private findExistingToolCallInSession(
    session: AcpSessionState | undefined,
    callId: string,
  ): { turn: number; step: number; name: string; args: JsonRecord } | undefined {
    if (!session || !callId) return undefined
    for (let i = session.events.length - 1; i >= 0; i--) {
      const ev = session.events[i]!.event
      if (ev.type !== 'tool/call') continue
      const d = record(ev.data)
      const cid = string(d.callId) ?? string(d.toolCallId) ?? string(d.id)
      if (cid !== callId) continue
      const turn = typeof d.turn === 'number' ? d.turn : 1
      const step = typeof d.step === 'number' ? d.step : 1
      const name = string(d.name) ?? string(d.toolName) ?? ''
      let args: JsonRecord = {}
      if (isRecord(d.arguments)) args = d.arguments
      else if (isRecord(d.args)) args = d.args
      else if (typeof d.arguments === 'string' && d.arguments.trim().startsWith('{')) {
        try {
          const parsed = JSON.parse(d.arguments)
          if (isRecord(parsed)) args = parsed
        } catch { /* ignore */ }
      }
      return { turn, step, name, args }
    }
    return undefined
  }

  private hasTurnStartForTurn(events: AcpSessionState['events'], targetTurn: number): boolean {
    for (let i = events.length - 1; i >= 0; i--) {
      const ev = events[i]!.event
      if (ev.type === 'turn/start' && record(ev.data).turn === targetTurn) return true
    }
    return false
  }

  private findTurnEndForTurn(events: AcpSessionState['events'], targetTurn: number): { index: number; kind: string; isNonCompleted: boolean } | undefined {
    for (let i = events.length - 1; i >= 0; i--) {
      const ev = events[i]!.event
      if (ev.type === 'turn/end' && record(ev.data).turn === targetTurn) {
        const classified = classifyTurnEndEvent(record(ev.data))
        return { index: i, kind: classified.kind, isNonCompleted: classified.isNonCompleted }
      }
      if (ev.type === 'turn/start' && record(ev.data).turn === targetTurn) return undefined
    }
    return undefined
  }

  private upgradeTurnEndInPlace(
    follow: FollowState,
    session: AcpSessionState,
    index: number,
    nextReason: JsonRecord,
  ): void {
    const existing = session.events[index]
    if (!existing || existing.event.type !== 'turn/end') return
    const existingData = record(existing.event.data)
    const nextKind = String(nextReason.kind ?? '')
    const turnVal = existingData.turn
    // Always record authoritative non-completed wire override even when disk already agrees
    // so a subsequent stale completed/interrupted/aborted/old-error snapshot cannot regress this turn's terminal outcome!
    if (typeof turnVal === 'number' && nextKind !== 'completed' && nextKind !== 'max-tokens') {
      if (nextKind === 'interrupted') {
        this.context.recordInterruptedTurn?.(session, turnVal)
      } else {
        this.context.recordTurnOutcome?.(session, turnVal, nextReason)
      }
    }
    if (JSON.stringify(existingData.reason) === JSON.stringify(nextReason) && existingData.stopReason === undefined) return
    const { stopReason: _dropStopReason, ...restData } = existingData
    const upgradedEvent: NativeEvent = freezeAcpEvent({
      ...existing.event,
      data: { ...restData, reason: nextReason },
      [LIVE_WIRE_EVENT_TIME]: Date.now(),
    })
    const upgraded = { type: 'event' as const, event: upgradedEvent }
    session.events = [...session.events.slice(0, index), upgraded, ...session.events.slice(index + 1)]
    if (typeof session.committedDiskCount === 'number' && index < session.committedDiskCount) {
      session.committedRevision = (session.committedRevision ?? 0) + 1
      if (index === session.committedDiskCount - 1) session.committedDiskAnchor = upgradedEvent
    }
    session.historyRevision = (session.historyRevision ?? 0) + 1
    this.broadcast(follow, upgraded)
  }

  closeFollowAfterRemoteStreamClosed(
    follow: FollowState,
    outcome: PiTurnOutcome = { kind: 'completed' },
    recordNativeOutcome = true,
  ): void {
    const session = this.context.sessions.get(follow.sessionId)
    const wasTurnActive = Boolean(follow.stepOpen || session?.running || follow.streamActive || follow.turnHasLiveContent)
    this.finishAssistant(follow, outcome)
    const isAuthoritativeFailure = outcome.kind !== 'completed' && outcome.kind !== 'max-tokens'
    const isUserAbort = outcome.kind === 'aborted' && outcome.reason?.kind === 'user'
    if (session !== undefined && wasTurnActive && isAuthoritativeFailure && !isUserAbort) {
      const cause = outcome.kind === 'error'
        ? (outcome.error?.code ?? 'provider_error')
        : (outcome.reason?.kind ?? 'aborted')
      const detail = outcome.kind === 'error'
        ? (outcome.error?.message ?? `Live turn closed with error (${cause})`)
        : `Live turn closed with unexpected outcome ${outcome.kind}:${cause}`
      recordP0SessionInterruption({
        backend: this.context.backend,
        sessionId: session.sessionId,
        nativeId: session.acpSessionId,
        turn: follow.turn,
        site: 'live_close_unexpected_outcome',
        reasonKind: outcome.kind,
        cause,
        detail,
        context: {
          running: session.running,
          brokerInFlight: session.brokerInFlight,
          dbNotFullyIdle: session.dbNotFullyIdle,
          pendingEndTurnOnBackgroundDrain: session.pendingEndTurnOnBackgroundDrain,
          lastEventSeq: session.events.at(-1)?.event.seq,
          lastEventType: session.events.at(-1)?.event.type,
          lastEventTime: session.events.at(-1)?.event.time,
          activeTasks: (session.backgroundWait?.tasks ?? []).slice(0, 8).map(t => ({
            processId: t.processId,
            kind: t.kind,
            turn: t.turn,
          })),
        },
      })
    }
    if (follow.stepOpen) {
      const existingTurnEnd = session !== undefined ? this.findTurnEndForTurn(session.events, follow.turn) : undefined
      if (!existingTurnEnd) {
        if (!isAuthoritativeFailure) {
          this.settleOpenStepTools(follow, follow.step ?? 1)
        }
        this.pushEvent(follow, 'step/end', { turn: follow.turn, step: follow.step ?? 1 })
        this.pushEvent(follow, 'turn/end', { turn: follow.turn, reason: outcome })
        if (session !== undefined && recordNativeOutcome) {
          this.context.recordTurnReceipt?.(session, follow.turn, outcome, !isAuthoritativeFailure)
        }
      } else if (session !== undefined && recordNativeOutcome && isAuthoritativeFailure) {
        // Always upgrade & persist authoritative override (handles completed, interrupted, stale aborted, old error code, or stopReason-only!)
        this.upgradeTurnEndInPlace(follow, session, existingTurnEnd.index, outcome as unknown as JsonRecord)
      }
    } else if (session !== undefined && recordNativeOutcome && wasTurnActive && follow.turn >= 1 && isAuthoritativeFailure) {
      // Only touch an existing turn/end when a turn was genuinely active (NEVER on an idle session/follow peer-disconnected!)
      const existingTurnEnd = this.findTurnEndForTurn(session.events, follow.turn)
      if (existingTurnEnd) {
        this.upgradeTurnEndInPlace(follow, session, existingTurnEnd.index, outcome as unknown as JsonRecord)
      }
    }
    follow.stepOpen = false
    follow.turnHasLiveContent = false
    follow.step = 1
    follow.afterTools = false
    follow.piToolOutputs.clear()
    follow.piToolCalls.clear()
    follow.activeToolCalls.clear()
    follow.activeToolMeta?.clear()
    if (session !== undefined) {
      const baseLength = session.promptBaseLength
      if (outcome.kind === 'error' && baseLength !== undefined && session.events.length > baseLength) {
        session.failedTail = { baseLength: (session.committedDiskCount ?? 0) + baseLength, entries: structuredClone(session.events.slice(baseLength)) }
      }
      if (outcome.kind === 'error') {
        const sliceStart = baseLength !== undefined && baseLength < session.events.length ? baseLength : 0
        let lastUserEvent: NativeEvent | undefined
        for (let i = session.events.length - 1; i >= sliceStart; i--) {
          const ev = session.events[i]!.event
          if (ev.type === 'user/message') { lastUserEvent = ev; break }
          if (ev.type === 'turn/start') break
        }
        const promptText = lastUserEvent
          ? extractPromptText(array(record(lastUserEvent.data).content))?.replace(/\r\n?/g, '\n').trim()
          : undefined
        const rpcId = lastUserEvent ? string(record(record(lastUserEvent.data).source).rpcId) : undefined
        const now = Date.now()
        session.lastTurnError = {
          ...(promptText ? { promptText: promptText.slice(0, 512) } : {}),
          ...(rpcId ? { rpcId } : {}),
          startedAt: typeof lastUserEvent?.time === 'number' ? lastUserEvent.time : now,
          failedAt: now,
          code: outcome.error.code,
          message: outcome.error.message.slice(0, 1024),
        }
        this.context.persistDurableState()
      } else if (outcome.kind === 'completed' && session.lastTurnError) {
        delete session.lastTurnError
        this.context.persistDurableState()
      }
      delete session.promptBaseLength
      this.context.syncSessionCache?.(session)
    }
  }

  private broadcast(follow: FollowState, value: unknown): void {
    for (const subscriber of follow.subscribers) subscriber.push(value)
  }

  pushEvent(follow: FollowState, type: string, data: unknown): number {
    const session = this.context.sessions.get(follow.sessionId)
    const lastSeq = session?.events.at(-1)?.event.seq ?? session?.committedSeqMax
    const seq = session !== undefined
      ? Math.max(typeof lastSeq === 'number' ? lastSeq + 1 : 0, follow.nextSeq)
      : follow.nextSeq++
    const now = Date.now()
    const event: NativeEvent = freezeAcpEvent({
      type,
      seq,
      time: now,
      data,
      ...(isSurfaceEvent(type) ? { surfaceOp: 'append' as const } : {}),
      [LIVE_WIRE_EVENT_TIME]: now,
    })
    if (session !== undefined) {
      if (type === 'turn/start' && session.turnOutcomes?.[0]) {
        const turn = record(data).turn
        if (typeof turn === 'number' && turn > 0) {
          const pending = session.turnOutcomes[0]
          delete session.turnOutcomes[0]
          this.context.recordTurnOutcome?.(session, turn, pending.reason)
        }
      }
      session.events.push({ type: 'event', event })
      session.liveWireUpdatedAt = event.time
      if (session.running) {
        this.context.markSessionCacheStale?.(session.sessionId)
      } else {
        this.context.syncSessionCache?.(session)
      }
    }
    follow.nextSeq = seq + 1
    this.broadcast(follow, { type: 'event', event })
    return seq
  }
}
