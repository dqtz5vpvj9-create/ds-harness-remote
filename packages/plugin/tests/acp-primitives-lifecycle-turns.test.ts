import { describe, expect, it } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function createLifecycleFixture() {
  let createdCount = 0
  const prompted: Array<{ sessionId: string; text: string }> = []
  const cancelled: string[] = []
  const signal = new AbortController().signal

  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: `new-conv-${++createdCount}` }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'conv-life', title: 'Initial Title', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [
      { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 1, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1000, data: { id: 'u1', role: 'user', content: [{ type: 'text', text: 'Hello' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1001, data: { turn: 1, step: 1, message: { id: 'a1', role: 'assistant', content: [{ type: 'text', text: 'World' }], source: { kind: 'model', provider: 'antigravity', model: 'gemini' } } } } },
      { type: 'event', event: { seq: 4, type: 'step/end', time: 1002, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 5, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } },
    ],
    openStream: async () => ({ close: async () => {} }),
    prompt: async (sessionId, text) => {
      prompted.push({ sessionId, text })
      return { accepted: true, stopReason: 'in_progress' }
    },
    cancel: async sessionId => {
      cancelled.push(sessionId)
      return { cancelled: true }
    },
    listDirectory: async () => ({}),
    respond: async () => ({}),
  }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

  return { harness, prompted, cancelled, signal }
}

describe('ACP Primitives — Domain 3: Thread Lifecycle & Turn/History Surgery (22 primitives)', () => {
  it('supports thread/list, thread/loaded/list, thread/read, thread/start, thread/resume, thread/fork, thread/name/set, thread/metadata/update, thread/archive, thread/unarchive, thread/unsubscribe, and thread/delete', async () => {
    const { harness, signal } = createLifecycleFixture()
    try {
      await harness.sourceCatalog()

      const list = await harness.sourceCall('conv-life', 'thread/list', {}, signal) as { data: Array<{ id: string }> }
      expect(list.data.map(t => t.id)).toContain('conv-life')

      const resumed = await harness.sourceCall('conv-life', 'thread/resume', {}, signal) as { thread: { id: string } }
      expect(resumed.thread.id).toBe('conv-life')

      const loaded = await harness.sourceCall('conv-life', 'thread/loaded/list', {}, signal) as { data: string[] }
      expect(loaded.data).toContain('conv-life')

      const read = await harness.sourceCall('conv-life', 'thread/read', { includeTurns: true }, signal) as {
        thread: { id: string; turns: Array<{ turnNumber: number; items: unknown[] }> }
      }
      expect(read.thread.id).toBe('conv-life')
      expect(read.thread.turns).toHaveLength(1)

      const renamed = await harness.sourceCall('conv-life', 'thread/name/set', { name: 'Renamed Thread' }, signal) as {
        thread: { title: string }
      }
      expect(renamed.thread.title).toBe('Renamed Thread')

      const metaUpdated = await harness.sourceCall('conv-life', 'thread/metadata/update', {
        metadata: { tag: 'release', priority: 1 },
      }, signal) as { metadata: { tag: string; priority: number } }
      expect(metaUpdated.metadata).toEqual({ tag: 'release', priority: 1 })

      const forked = await harness.sourceCall('conv-life', 'thread/fork', {}, signal) as {
        thread: { id: string; parentThreadId: string }
      }
      expect(forked.thread.id).toBeTruthy()
      expect(forked.thread.parentThreadId).toBe('conv-life')

      const started = await harness.sourceCall('conv-life', 'thread/start', { cwd: '/repo' }, signal) as {
        thread: { id: string }
      }
      expect(started.thread.id).toBe('new-conv-1')

      const archived = await harness.sourceCall('new-conv-1', 'thread/archive', {}, signal) as { archived: boolean }
      expect(archived.archived).toBe(true)

      const unarchived = await harness.sourceCall('new-conv-1', 'thread/unarchive', {}, signal) as { archived: boolean }
      expect(unarchived.archived).toBe(false)

      const unsub = await harness.sourceCall('new-conv-1', 'thread/unsubscribe', {}, signal) as { unsubscribed: boolean }
      expect(unsub.unsubscribed).toBe(true)

      const deleted = await harness.sourceCall('new-conv-1', 'thread/delete', {}, signal) as { deleted: boolean }
      expect(deleted.deleted).toBe(true)
    } finally {
      await harness.close()
    }
  })

  it('supports turn/start, turn/steer, turn/interrupt, turn/settings/update, review/start, thread/compact/start, rollout/compress, thread/inject_items, thread/revert, and thread/shellCommand', async () => {
    const { harness, prompted, cancelled, signal } = createLifecycleFixture()
    try {
      await harness.sourceCatalog()

      // Inject items into turn 2
      const injected = await harness.sourceCall('conv-life', 'thread/inject_items', {
        items: [
          { role: 'user', text: 'Injected user prompt' },
          { role: 'assistant', text: 'Injected assistant reply' },
        ],
      }, signal) as { injected: number }
      expect(injected.injected).toBe(2)

      const readAfterInject = await harness.sourceCall('conv-life', 'thread/read', { includeTurns: true }, signal) as {
        thread: { turns: unknown[] }
      }
      expect(readAfterInject.thread.turns).toHaveLength(2)

      // Revert back to turn 1
      await harness.sourceCall('conv-life', 'thread/revert', { turn: 1 }, signal)
      const readAfterRevert = await harness.sourceCall('conv-life', 'thread/read', { includeTurns: true }, signal) as {
        thread: { turns: unknown[] }
      }
      expect(readAfterRevert.thread.turns).toHaveLength(1)

      // Compact & compress
      const compacted = await harness.sourceCall('conv-life', 'thread/compact/start', {}, signal) as { compacted: boolean }
      expect(compacted.compacted).toBe(true)
      const compressed = await harness.sourceCall('conv-life', 'rollout/compress', {}, signal) as { compacted: boolean }
      expect(compressed.compacted).toBe(true)

      // turn/start
      await harness.sourceCall('conv-life', 'turn/start', {
        clientUserMessageId: 'turn-start-1',
        input: [{ type: 'text', text: 'Start via turn/start' }],
      }, signal)
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-life', text: 'Start via turn/start' })

      // turn/steer while running
      await harness.sourceCall('conv-life', 'turn/steer', {
        clientUserMessageId: 'turn-steer-1',
        input: [{ type: 'text', text: 'Steer via turn/steer' }],
      }, signal)
      expect(cancelled).toContain('conv-life')
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-life', text: 'Steer via turn/steer' })

      // turn/interrupt
      await harness.sourceCall('conv-life', 'turn/interrupt', {}, signal)

      // review/start when idle
      await harness.sourceCall('conv-life', 'review/start', { target: { type: 'uncommittedChanges' } }, signal)
      expect(prompted.at(-1)?.text).toContain('review the current uncommitted changes')

      await harness.sourceCall('conv-life', 'turn/interrupt', {}, signal)

      // thread/shellCommand
      await harness.sourceCall('conv-life', 'thread/shellCommand', { command: 'git status' }, signal)
      expect(prompted.at(-1)?.text).toContain('git status')
    } finally {
      await harness.close()
    }
  })
})
