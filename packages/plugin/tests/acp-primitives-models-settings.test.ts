import { describe, expect, it } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function createModelsFixture() {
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
    sessionModels: async () => ({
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
    }),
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
      expect(perms.data.map(p => p.id)).toEqual(['workspace-write', 'danger-full-access'])

      const modes = await harness.sourceCall('conv-model', 'collaborationMode/list', {}, signal) as {
        data: Array<{ mode: string }>
      }
      expect(modes.data.map(m => m.mode)).toEqual(['default', 'plan'])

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

      await harness.sourceCall('conv-model', 'config/value/write', {
        key: 'ui.theme',
        value: 'dark',
      }, signal)
      const cfg = await harness.sourceCall('conv-model', 'config/read', { key: 'ui.theme' }, signal)
      expect(cfg).toEqual({ key: 'ui.theme', value: 'dark' })
    } finally {
      await harness.close()
    }
  })
})
