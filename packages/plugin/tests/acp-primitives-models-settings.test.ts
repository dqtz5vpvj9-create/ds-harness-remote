import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, it } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function createModelsFixture(offline = false) {
  const selectedCalls: Array<{ sessionId: string; model: string; reasoningEffort?: string }> = []
  const permissionCalls: Array<{ sessionId: string; preset: string }> = []
  const signal = new AbortController().signal

  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'conv-model' }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'conv-model', title: 'Model Test', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [],
    openStream: async () => ({ close: async () => {} }),
    prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
    cancel: async () => ({ cancelled: true }),
    listDirectory: async () => ({}),
    respond: async () => ({}),
    sessionModels: async () => {
      if (offline) throw new Error('CLI unavailable')
      return {
        current: selectedCalls.at(-1)
          ? { provider: 'antigravity', model: selectedCalls.at(-1)!.model, ...(selectedCalls.at(-1)!.reasoningEffort ? { reasoningEffort: selectedCalls.at(-1)!.reasoningEffort } : {}) }
          : { provider: 'antigravity', model: 'host-settings' },
        routable: true,
        groups: [{
          id: 'antigravity',
          name: 'Antigravity',
          models: [
            {
              id: 'gemini-4-carbon',
              name: 'Gemini 4 Carbon',
              reasoning: {
                defaultEffort: 'medium',
                efforts: [{ id: 'low', name: 'Low' }, { id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }],
              },
            },
            {
              id: 'claude-opus-4-6',
              name: 'Claude Opus 4.6',
              reasoning: {
                defaultEffort: 'high',
                efforts: [{ id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }],
              },
            },
          ],
        }],
        failures: [],
      }
    },
    selectModel: async (sessionId, _backend, selection) => {
      selectedCalls.push({ sessionId, model: selection.model, reasoningEffort: selection.reasoningEffort })
      return selection
    },
    selectPermission: async (sessionId, _backend, preset) => {
      permissionCalls.push({ sessionId, preset })
      return { preset }
    },
  }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

  return { harness, selectedCalls, permissionCalls, signal }
}

describe('ACP Primitives — Domain 2: Models, Permissions & Runtime Settings (9 primitives)', () => {
  it('returns the Antigravity read-only fallback catalog while its CLI is unavailable', async () => {
    const { harness, signal } = createModelsFixture(true)
    try {
      await harness.sourceCatalog()
      expect(await harness.sourceCall('conv-model', 'session/models', {}, signal)).toEqual({
        current: { provider: 'antigravity', model: 'host-settings' }, routable: false, failures: [],
        groups: [{ id: 'antigravity', name: 'Antigravity', models: [] }],
      })
    } finally { await harness.close() }
  })

  it('supports session/models and session/selectModel both while idle and while a turn is running', async () => {
    const { harness, selectedCalls, signal } = createModelsFixture()
    try {
      await harness.sourceCatalog()

      const models = await harness.sourceCall('conv-model', 'session/models', {}, signal) as {
        current: { model: string }
        defaultModel?: string
        routable: boolean
      }
      expect(models.routable).toBe(true)
      expect(models.defaultModel).toBe('gemini-4-carbon')

      // Switch model while idle
      const idleSelect = await harness.sourceCall('conv-model', 'session/selectModel', {
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'high',
      }, signal)
      expect(idleSelect).toEqual({
        selected: { provider: 'antigravity', model: 'gemini-4-carbon', reasoningEffort: 'high' },
        configRevision: 1,
      })

      // Start a turn so session is running, then switch model mid-turn
      await harness.sourceCall('conv-model', 'session/prompt', {
        requestId: 'run-1',
        content: [{ type: 'text', text: 'Running turn' }],
      }, signal)
      expect((await harness.sourceMetadata('conv-model'))?.running).toBe(true)

      const runningSelect = await harness.sourceCall('conv-model', 'session/selectModel', {
        provider: 'antigravity',
        model: 'claude-opus-4-6',
        reasoningEffort: 'high',
      }, signal)
      expect(runningSelect).toEqual({
        selected: { provider: 'antigravity', model: 'claude-opus-4-6', reasoningEffort: 'high' },
        configRevision: 2,
      })
      expect(selectedCalls).toHaveLength(2)
      expect((await harness.sourceMetadata('conv-model'))?.selection).toEqual({
        provider: 'antigravity',
        model: 'claude-opus-4-6',
        reasoningEffort: 'high',
      })
    } finally {
      await harness.close()
    }
  })

  it('supports model/list, modelProvider/capabilities/read, permissionProfile/list, collaborationMode/list, thread/settings/update, config/read, and config/value/write', async () => {
    const { harness, selectedCalls, permissionCalls, signal } = createModelsFixture()
    try {
      await harness.sourceCatalog()

      const modelList = await harness.sourceCall('conv-model', 'model/list', {}, signal) as {
        data: Array<{ model: string; displayName: string; supportedReasoningEfforts: unknown[] }>
      }
      expect(modelList.data.map(m => m.model)).toEqual(['gemini-4-carbon', 'claude-opus-4-6'])

      const providerCaps = await harness.sourceCall('conv-model', 'modelProvider/capabilities/read', {}, signal) as {
        provider: string
        supportsModelSwitchWhileRunning: boolean
      }
      expect(providerCaps.provider).toBe('antigravity')
      expect(providerCaps.supportsModelSwitchWhileRunning).toBe(true)

      const perms = await harness.sourceCall('conv-model', 'permissionProfile/list', {}, signal) as {
        data: Array<{ id: string; allowed: boolean }>
      }
      expect(perms.data.map(p => p.id)).toEqual(['read-only', 'workspace-write', 'danger-full-access'])

      const modes = await harness.sourceCall('conv-model', 'collaborationMode/list', {}, signal) as {
        data: Array<{ mode: string }>
      }
      expect(modes.data.map(m => m.mode)).toEqual(['default', 'plan', 'accept-edits', 'auto'])

      const updatedSettings = await harness.sourceCall('conv-model', 'thread/settings/update', {
        model: 'claude-opus-4-6',
        effort: 'medium',
        permissions: 'danger-full-access',
        collaborationMode: { mode: 'plan' },
      }, signal) as { thread: { threadSettings: { collaborationMode: { mode: string }; approvalPolicy: string } } }
      expect(selectedCalls.at(-1)).toEqual({
        sessionId: 'conv-model',
        model: 'claude-opus-4-6',
        reasoningEffort: 'medium',
      })
      expect(permissionCalls.at(-1)).toEqual({
        sessionId: 'conv-model',
        preset: 'danger-full-access',
      })
      expect(updatedSettings.thread.threadSettings.collaborationMode.mode).toBe('plan')
      expect(updatedSettings.thread.threadSettings.approvalPolicy).toBe('never')

      await expect(harness.sourceCall('conv-model', 'config/value/write', {
        key: 'ui.theme',
        value: 'dark',
      }, signal)).rejects.toMatchObject({ code: 'method-unavailable' })
      await expect(harness.sourceCall('conv-model', 'config/read', { key: 'ui.theme' }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
      })
    } finally {
      await harness.close()
    }
  })

  it('prevents silent gemini-4-neon revert across Host restarts and records state-drift anomalies (INV-EXPLICIT-CONFIG-STICKY)', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'acp-sticky-model-'))
    const stateFile = join(dir, 'acp-durable.json')
    const signal = new AbortController().signal
    let streamEmit: ((frame: Record<string, unknown>) => void) | undefined
    const healedCalls: Array<{ sessionId: string; model: string; reasoningEffort?: string }> = []

    const makeHarness = (defaultCurrentModel: string) => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-sticky' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{
        conversationId: 'conv-sticky',
        title: 'Sticky Session',
        createdAt: 1000,
        updatedAt: 2000,
        selection: { provider: 'antigravity', model: 'gemini-4-neon', reasoningEffort: 'high' },
      }],
      loadSessionHistory: async () => [],
      openStream: async (_backend, onFrame) => {
        streamEmit = onFrame as unknown as (frame: Record<string, unknown>) => void
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'end_turn' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
      sessionModels: async () => ({
        current: { provider: 'antigravity', model: defaultCurrentModel, reasoningEffort: 'high' },
        routable: true,
        groups: [{
          id: 'antigravity',
          name: 'Antigravity',
          models: [
            { id: 'gemini-4-carbon', name: 'Gemini 4 Carbon', reasoning: { defaultEffort: 'high', efforts: [{ id: 'high', name: 'High' }] } },
            { id: 'gemini-4-neon', name: 'Gemini 4 Neon', reasoning: { defaultEffort: 'high', efforts: [{ id: 'high', name: 'High' }] } },
          ],
        }],
        failures: [],
      }),
      selectModel: async (sessionId, _backend, selection) => {
        healedCalls.push({ sessionId, model: selection.model, reasoningEffort: selection.reasoningEffort })
        return selection
      },
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    const h1 = makeHarness('gemini-4-neon')
    try {
      await h1.sourceCatalog()
      await h1.sourceCall('conv-sticky', 'session/selectModel', {
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'high',
      }, signal)
      expect((await h1.sourceMetadata('conv-sticky'))?.selection).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'high',
      })
    } finally {
      await h1.close()
    }

    healedCalls.length = 0
    // Simulate Host restart where respawned `agy acp` defaults back to `gemini-4-neon`!
    const h2 = makeHarness('gemini-4-neon')
    try {
      await h2.sourceCatalog()
      const modelsResp = await h2.sourceCall('conv-sticky', 'session/models', {}, signal) as {
        current: { provider: string; model: string; reasoningEffort?: string }
      }
      // Must NOT revert to gemini-4-neon and MUST NOT fire reverse drift-heal selectModel RPCs!
      expect(modelsResp.current).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'high',
      })
      expect(healedCalls).toEqual([])

      // Also simulate prompt + upstream `session/load` replay emitting `model_selection: gemini-4-neon`
      await h2.sourceCall('conv-sticky', 'session/prompt', {
        requestId: 'r1',
        content: [{ type: 'text', text: 'hi' }],
      }, signal)
      streamEmit?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-sticky',
            update: {
              sessionUpdate: 'model_selection',
              selected: { provider: 'antigravity', model: 'gemini-4-neon', reasoningEffort: 'high' },
            },
          },
        },
      })
      expect((await h2.sourceMetadata('conv-sticky'))?.selection).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'high',
      })
      expect(healedCalls).toEqual([])
    } finally {
      await h2.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it('enables Antigravity approval capability, preserves pending handle on failed upstream reply for retry, and fails visibly on upstream permission/mode rejection', async () => {
    const signal = new AbortController().signal
    let onFrame: ((frame: Record<string, unknown>) => void) | undefined
    let respondAttempts = 0
    let failPermission = true
    let failSetMode = true

    const approvalHarness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-c1' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'conv-c1', title: 'AGY Approval', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => [],
      openStream: async (_id, handler) => {
        onFrame = handler as unknown as (frame: Record<string, unknown>) => void
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => {
        respondAttempts++
        if (respondAttempts === 1) throw new Error('transient upstream failure')
        return { ok: true }
      },
      selectPermission: async () => {
        if (failPermission) throw new Error('permission downgrade rejected upstream')
        return { ok: true }
      },
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

    const agy = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-a1' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'conv-a1', title: 'AGY Mode', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
      call: async method => {
        if (method === 'session/set_mode' && failSetMode) {
          throw new Error('upstream set_mode rejected')
        }
        return { ok: true }
      },
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

    try {
      await approvalHarness.sourceCatalog()
      // 1. Antigravity advertises approveSupported: true and interactive-bridge trait
      expect((await approvalHarness.sourceMetadata('conv-c1'))?.approveSupported).toBe(true)
      expect(approvalHarness.sourceCapabilities().traits.approval).toBe('interactive-bridge')

      const agyModes = await approvalHarness.sourceCall('conv-c1', 'collaborationMode/list', {}, signal) as { data: Array<{ mode: string }> }
      expect(agyModes.data.map(m => m.mode)).toEqual(['default', 'plan', 'accept-edits', 'auto'])

      // 2. Failed approval reply preserves pending handle so retry succeeds
      await approvalHarness.sourceCall('conv-c1', 'session/prompt', { content: [{ type: 'text', text: 'run' }] }, signal)
      onFrame?.({
        frame: {
          method: 'session/request_permission',
          params: { sessionId: 'conv-c1', requestHandle: 'req-retry-1', toolName: 'bash' },
        },
      })
      expect((await approvalHarness.sourceMetadata('conv-c1'))?.pendingRequests.map(r => r.id)).toEqual(['req-retry-1'])
      await expect(approvalHarness.sourceApprove('conv-c1', 'req-retry-1', 'accept', signal)).rejects.toThrow(/transient upstream failure/)
      // Handle MUST still be present after failed reply
      expect((await approvalHarness.sourceMetadata('conv-c1'))?.pendingRequests.map(r => r.id)).toEqual(['req-retry-1'])
      // Retry succeeds and clears handle
      await expect(approvalHarness.sourceApprove('conv-c1', 'req-retry-1', 'accept', signal)).resolves.toBeUndefined()
      expect((await approvalHarness.sourceMetadata('conv-c1'))?.pendingRequests).toEqual([])
      expect(respondAttempts).toBe(2)

      // 3. Permission change awaits upstream and surfaces errors without committing locally
      await expect(approvalHarness.sourceCall('conv-c1', 'thread/settings/update', { permissions: 'danger-full-access' }, signal))
        .rejects.toThrow(/permission downgrade rejected upstream/)
      const threadAfterPermFail = await approvalHarness.sourceCall('conv-c1', 'thread/read', {}, signal) as {
        thread: { threadSettings: { activePermissionProfile: { id: string } } }
      }
      expect(threadAfterPermFail.thread.threadSettings.activePermissionProfile.id).not.toBe('danger-full-access')
      failPermission = false
      await expect(approvalHarness.sourceCall('conv-c1', 'thread/settings/update', { permissions: 'danger-full-access' }, signal))
        .resolves.toMatchObject({ thread: { threadSettings: { activePermissionProfile: { id: 'danger-full-access' } } } })

      // 4. Antigravity setSessionMode awaits upstream and fails visibly without committing local mode
      await agy.sourceCatalog()
      await expect(agy.sourceCall('conv-a1', 'thread/settings/update', { collaborationMode: { mode: 'plan' } }, signal))
        .rejects.toThrow(/upstream set_mode rejected/)
      const agyAfterFail = await agy.sourceMetadata('conv-a1')
      expect(agyAfterFail?.mode).toBeUndefined()
      failSetMode = false
      await expect(agy.sourceCall('conv-a1', 'thread/settings/update', { collaborationMode: { mode: 'plan' } }, signal))
        .resolves.toMatchObject({ thread: { threadSettings: { collaborationMode: { mode: 'plan' } } } })
      expect((await agy.sourceMetadata('conv-a1'))?.mode).toBe('plan')
    } finally {
      await approvalHarness.close()
      await agy.close()
    }
  })

  it('keeps previous applied model as current and records pendingModel when upstream returns deferred: true until applied upstream', async () => {
    const signal = new AbortController().signal
    let onFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined
    const prevModel = { provider: 'antigravity', model: 'gemini-4-argon-high', reasoningEffort: 'high' }
    const nextModel = { provider: 'antigravity', model: 'gemini-4-carbon-high', reasoningEffort: 'medium' }
    let appliedUpstream = prevModel

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-def' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'conv-def', title: 'Deferred Model', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, frameHandler) => {
        onFrame = frameHandler as never
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
      sessionModels: async () => ({
        current: appliedUpstream,
        routable: true,
        groups: [{
          id: 'antigravity',
          name: 'Antigravity',
          models: [
            { id: 'gemini-4-argon-high', name: 'Argon', reasoning: { efforts: [{ id: 'high', name: 'High' }], defaultEffort: 'high' } },
            { id: 'gemini-4-carbon-high', name: 'Carbon', reasoning: { efforts: [{ id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }], defaultEffort: 'high' } },
          ],
        }],
        failures: [],
      }),
      selectModel: async (_id, _b, selection) => ({
        ...selection,
        applied: appliedUpstream,
        deferred: true,
      }),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-def', 'session/prompt', { content: [{ type: 'text', text: 'working' }] }, signal)

      const res = await harness.sourceCall('conv-def', 'session/selectModel', {
        provider: 'antigravity',
        model: 'gemini-4-carbon-high',
        reasoningEffort: 'medium',
      }, signal) as { selected: typeof prevModel; deferred?: boolean; pendingModel?: typeof nextModel }

      expect(res.deferred).toBe(true)
      expect(res.selected).toEqual(prevModel)
      expect(res.pendingModel).toEqual(nextModel)

      // Host models & metadata must keep previous applied model as current while exposing pendingModel
      const models = await harness.sourceCall('conv-def', 'session/models', {}, signal) as {
        current: typeof prevModel
        pendingModel?: typeof nextModel
      }
      expect(models.current).toEqual(prevModel)
      expect(models.pendingModel).toEqual(nextModel)

      const metaBefore = await harness.sourceMetadata('conv-def')
      expect(metaBefore?.selection).toEqual(prevModel)
      expect((metaBefore as { pendingModel?: typeof nextModel })?.pendingModel).toEqual(nextModel)

      // Once upstream commits the deferred model and emits model_selection, current updates and pendingModel clears!
      appliedUpstream = nextModel
      onFrame?.({
        frame: {
          method: 'session/update',
          params: { sessionId: 'conv-def', update: { sessionUpdate: 'model_selection', selected: nextModel } },
        },
      })
      const metaAfter = await harness.sourceMetadata('conv-def')
      expect(metaAfter?.selection).toEqual(nextModel)
      expect((metaAfter as { pendingModel?: typeof nextModel })?.pendingModel).toBeUndefined()

      // When a deferred model selection FAILS upstream (deferred_config_failed or model_selection_failed),
      // pendingModel MUST be cleared so the failed request is never displayed as the next model!
      const failedModel = { provider: 'antigravity', model: 'gemini-4-argon-high', reasoningEffort: 'high' }
      const deferredAgain = await harness.sourceCall('conv-def', 'session/selectModel', {
        provider: 'antigravity',
        model: 'gemini-4-argon-high',
        reasoningEffort: 'high',
      }, signal) as { selected: typeof nextModel; deferred?: boolean; pendingModel?: typeof failedModel }
      expect(deferredAgain.deferred).toBe(true)
      expect(deferredAgain.pendingModel).toEqual(failedModel)
      expect((await harness.sourceMetadata('conv-def') as { pendingModel?: typeof failedModel })?.pendingModel).toEqual(failedModel)

      onFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-def',
            update: {
              sessionUpdate: 'deferred_config_failed',
              kind: 'model',
              requested: failedModel,
              applied: nextModel,
              message: 'upstream set_model rejected',
            },
          },
        },
      })

      const metaAfterFail = await harness.sourceMetadata('conv-def')
      expect(metaAfterFail?.selection).toEqual(nextModel)
      expect((metaAfterFail as { pendingModel?: typeof failedModel })?.pendingModel).toBeUndefined()
      const modelsAfterFail = await harness.sourceCall('conv-def', 'session/models', {}, signal) as {
        current: typeof nextModel
        pendingModel?: typeof failedModel
      }
      expect(modelsAfterFail.current).toEqual(nextModel)
      expect(modelsAfterFail.pendingModel).toBeUndefined()
    } finally {
      await harness.close()
    }
  })

  it('never self-reverts an explicit selectModel when FollowState is open and upstream emits mid-RPC model_selection / config_option_update', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'acp-live-switch-'))
    const stateFile = join(dir, 'virtual-state.sqlite')
    const signal = new AbortController().signal
    let onFrame: ((frame: Record<string, unknown>) => void) | undefined
    let upstreamModel = { provider: 'antigravity', model: 'gemini-4-neon', reasoningEffort: 'high' }
    const selectCalls: Array<{ model: string; reasoningEffort?: string }> = []

    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: '57d986e5-a035-4342-8595-cafcebb3d09b' }),
      listWorkspaces: async () => [{ path: '/thesis' }],
      listSessions: async () => [{
        conversationId: '57d986e5-a035-4342-8595-cafcebb3d09b',
        title: 'Thesis Abstract',
        createdAt: 1000,
        updatedAt: 2000,
        selection: upstreamModel,
      }],
      loadSessionHistory: async () => [],
      openStream: async (_id, handler) => {
        onFrame = handler as unknown as (frame: Record<string, unknown>) => void
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'end_turn' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
      call: async method => {
        if (method === 'dsh/sessionResolve') {
          await new Promise(resolve => setTimeout(resolve, 25))
          return { mode: 'default' }
        }
        return {}
      },
      sessionModels: async () => ({
        current: upstreamModel,
        routable: true,
        groups: [{
          id: 'antigravity',
          name: 'Antigravity',
          models: [
            { id: 'gemini-4-neon', name: 'Gemini 4 Neon', reasoning: { defaultEffort: 'high', efforts: [{ id: 'high', name: 'High' }] } },
            { id: 'gemini-4-carbon', name: 'Gemini 4 Carbon', reasoning: { defaultEffort: 'medium', efforts: [{ id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }] } },
          ],
        }],
        failures: [],
      }),
      selectModel: async (_sessionId, _backend, selection) => {
        selectCalls.push({ model: selection.model, reasoningEffort: selection.reasoningEffort })
        await new Promise(resolve => setTimeout(resolve, 5))
        upstreamModel = { ...selection }
        // Real AntigravityAcpClient.applySelectionInProcess emits session/update BEFORE dsh/selectModel resolves!
        onFrame?.({
          frame: {
            method: 'session/update',
            params: {
              sessionId: '57d986e5-a035-4342-8595-cafcebb3d09b',
              update: {
                sessionUpdate: 'config_option_update',
                configOptions: [
                  { id: 'model', currentValue: selection.model },
                  ...(selection.reasoningEffort ? [{ id: 'thought_level', currentValue: selection.reasoningEffort }] : []),
                ],
              },
            },
          },
        })
        onFrame?.({
          frame: {
            method: 'session/update',
            params: {
              sessionId: '57d986e5-a035-4342-8595-cafcebb3d09b',
              update: { sessionUpdate: 'model_selection', selected: upstreamModel },
            },
          },
        })
        return upstreamModel
      },
    }, { deviceId: 'win-host', name: 'Windows' }, 'antigravity', undefined, undefined, stateFile)

    const harness = makeHarness()
    try {
      await harness.sourceCatalog()
      // 1. Seed explicit durable selection `gemini-4-neon` (high) AND open live FollowState stream (like an open chat tab)
      await harness.sourceCall('57d986e5-a035-4342-8595-cafcebb3d09b', 'session/selectModel', {
        provider: 'antigravity',
        model: 'gemini-4-neon',
        reasoningEffort: 'high',
      }, signal)
      await harness.sourceCall('57d986e5-a035-4342-8595-cafcebb3d09b', 'session/prompt', {
        requestId: 'open-follow',
        content: [{ type: 'text', text: 'seed follow' }],
      }, signal)
      expect(onFrame).toBeTypeOf('function')

      selectCalls.length = 0

      // 2. Switch model from gemini-4-neon (high) -> gemini-4-carbon (medium) while FollowState is live!
      const switched = await harness.sourceCall('57d986e5-a035-4342-8595-cafcebb3d09b', 'session/selectModel', {
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'medium',
      }, signal) as { selected: { provider: string; model: string; reasoningEffort?: string } }

      expect(switched.selected).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'medium',
      })
      // Must NOT fire a competing drift-heal selectModel back to gemini-4-neon!
      expect(selectCalls).toEqual([{ model: 'gemini-4-carbon', reasoningEffort: 'medium' }])

      // 3. Immediate refresh (`session/models`) and post-settle refresh must both stay on gemini-4-carbon!
      const immediateModels = await harness.sourceCall('57d986e5-a035-4342-8595-cafcebb3d09b', 'session/models', {}, signal) as {
        current: { provider: string; model: string; reasoningEffort?: string }
      }
      expect(immediateModels.current).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'medium',
      })
      await new Promise(resolve => setTimeout(resolve, 40))
      const settledModels = await harness.sourceCall('57d986e5-a035-4342-8595-cafcebb3d09b', 'session/models', {}, signal) as {
        current: { provider: string; model: string; reasoningEffort?: string }
      }
      expect(settledModels.current).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'medium',
      })
      expect(selectCalls).toEqual([{ model: 'gemini-4-carbon', reasoningEffort: 'medium' }])
    } finally {
      await harness.close()
    }

    // 4. Reload from SQLite durable state and verify gemini-4-carbon was persisted cleanly!
    const reloaded = makeHarness()
    try {
      await reloaded.sourceCatalog()
      expect((await reloaded.sourceMetadata('57d986e5-a035-4342-8595-cafcebb3d09b'))?.selection).toEqual({
        provider: 'antigravity',
        model: 'gemini-4-carbon',
        reasoningEffort: 'medium',
      })
    } finally {
      await reloaded.close()
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
