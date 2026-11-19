import { describe, expect, it } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function createServicesFixture() {
  const signal = new AbortController().signal
  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'conv-svc' }),
    listWorkspaces: async () => [{ path: '/mnt/cache/src' }],
    listSessions: async () => [{ conversationId: 'conv-svc', title: 'Services Test', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [
      { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 1, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1000, data: { id: 'item-u1', role: 'user', content: [{ type: 'text', text: 'Searchable Needle Prompt' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1001, data: { turn: 1, step: 1, message: { id: 'item-a1', role: 'assistant', content: [{ type: 'text', text: 'Found the needle in haystack' }], source: { kind: 'model', provider: 'antigravity', model: 'gemini' } } } } },
      { type: 'event', event: { seq: 4, type: 'step/end', time: 1002, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 5, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } },
    ],
    openStream: async () => ({ close: async () => {} }),
    prompt: async () => ({ accepted: true }),
    cancel: async () => ({ cancelled: true }),
    listDirectory: async () => ({}),
    respond: async () => ({}),
  }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

  return { harness, signal }
}

describe('ACP Primitives — Domain 4: Goals, History Inspection, Skills, Memory & Services (19 primitives)', () => {
  it('supports thread/goal/get, thread/goal/set (active, paused, complete), and thread/goal/clear', async () => {
    const { harness, signal } = createServicesFixture()
    try {
      await harness.sourceCatalog()

      const initial = await harness.sourceCall('conv-svc', 'thread/goal/get', {}, signal)
      expect(initial).toEqual({ goal: null })

      const setGoal = await harness.sourceCall('conv-svc', 'thread/goal/set', {
        objective: 'Finish all 58 AHP primitives and pass domain tests',
        tokenBudget: 50000,
      }, signal) as { goal: { threadId: string; objective: string; status: string; tokenBudget: number } }
      expect(setGoal.goal).toMatchObject({
        threadId: 'conv-svc',
        objective: 'Finish all 58 AHP primitives and pass domain tests',
        status: 'active',
        tokenBudget: 50000,
      })

      const paused = await harness.sourceCall('conv-svc', 'thread/goal/set', {
        objective: 'Finish all 58 AHP primitives and pass domain tests',
        tokenBudget: 50000,
        status: 'paused',
      }, signal) as { goal: { status: string } }
      expect(paused.goal.status).toBe('paused')

      const cleared = await harness.sourceCall('conv-svc', 'thread/goal/clear', {}, signal)
      expect(cleared).toEqual({ goal: null })
    } finally {
      await harness.close()
    }
  })

  it('supports thread/turns/list, thread/items/list, thread/items/read, thread/timeline/list, thread/search, and thread/searchOccurrences', async () => {
    const { harness, signal } = createServicesFixture()
    try {
      await harness.sourceCatalog()

      const turns = await harness.sourceCall('conv-svc', 'thread/turns/list', {}, signal) as { data: Array<{ id: string; items: unknown[] }> }
      expect(turns.data).toHaveLength(1)
      expect(turns.data[0]?.id).toBe('turn:1')

      const items = await harness.sourceCall('conv-svc', 'thread/items/list', { turnId: 'turn:1' }, signal) as { data: Array<{ id: string }> }
      expect(items.data.map(i => i.id)).toEqual(['item-u1', 'item-a1'])

      const readItem = await harness.sourceCall('conv-svc', 'thread/items/read', { itemId: 'item-a1' }, signal) as { item: { id: string } }
      expect(readItem.item.id).toBe('item-a1')

      const timeline = await harness.sourceCall('conv-svc', 'thread/timeline/list', {}, signal) as { data: Array<{ turnId: string; itemCount: number }> }
      expect(timeline.data).toEqual([expect.objectContaining({ turnId: 'turn:1', itemCount: 2 })])

      const search = await harness.sourceCall('conv-svc', 'thread/search', { query: 'needle' }, signal) as { data: Array<{ thread: { id: string } }> }
      expect(search.data).toHaveLength(1)
      expect(search.data[0]?.thread.id).toBe('conv-svc')

      const occurrences = await harness.sourceCall('conv-svc', 'thread/searchOccurrences', { query: 'needle' }, signal) as { data: Array<{ seq: number }> }
      expect(occurrences.data.map(o => o.seq)).toEqual([2, 3])
    } finally {
      await harness.close()
    }
  })

  it('supports skills/list, plugin/installed, hooks/list, thread/memory/read, thread/memoryMode/set, memory/status, mcpServerStatus/list, and thread/backgroundTerminals/*', async () => {
    const { harness, signal } = createServicesFixture()
    try {
      await harness.sourceCatalog()

      const skills = await harness.sourceCall('conv-svc', 'skills/list', { cwds: ['/mnt/cache/src'] }, signal) as {
        data: Array<{ cwd: string; skills: Array<{ name: string }> }>
      }
      expect(skills.data[0]?.cwd).toBe('/mnt/cache/src')
      expect(Array.isArray(skills.data[0]?.skills)).toBe(true)

      const plugins = await harness.sourceCall('conv-svc', 'plugin/installed', {}, signal) as { marketplaces: unknown[] }
      expect(plugins.marketplaces).toEqual([])

      const hooks = await harness.sourceCall('conv-svc', 'hooks/list', {}, signal) as { data: unknown[] }
      expect(hooks.data).toEqual([])

      await harness.sourceCall('conv-svc', 'thread/memoryMode/set', { mode: 'readonly' }, signal)
      const memRead = await harness.sourceCall('conv-svc', 'thread/memory/read', {}, signal) as { mode: string }
      expect(memRead.mode).toBe('readonly')
      const memStatus = await harness.sourceCall('conv-svc', 'memory/status', {}, signal) as { mode: string; enabled: boolean }
      expect(memStatus).toMatchObject({ mode: 'readonly', enabled: true })

      const mcp = await harness.sourceCall('conv-svc', 'mcpServerStatus/list', {}, signal) as { data: unknown[] }
      expect(mcp.data).toEqual([])

      const bgList = await harness.sourceCall('conv-svc', 'thread/backgroundTerminals/list', {}, signal) as { data: unknown[] }
      expect(Array.isArray(bgList.data)).toBe(true)

      const bgTerm = await harness.sourceCall('conv-svc', 'thread/backgroundTerminals/terminate', { processId: 'task-1' }, signal)
      expect(bgTerm).toEqual({ terminated: true, processId: 'task-1' })

      const bgClean = await harness.sourceCall('conv-svc', 'thread/backgroundTerminals/clean', {}, signal)
      expect(bgClean).toEqual({ cleaned: 0 })
    } finally {
      await harness.close()
    }
  })
})
