import { describe, expect, it, vi } from 'vitest'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function createHarnessFixture() {
  let streamHandler: ((frame: AgentAcpFrameData) => void) | undefined
  const prompted: Array<{ sessionId: string; text: string }> = []
  const cancelled: string[] = []
  const signal = new AbortController().signal

  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'conv-1' }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'conv-1', title: 'Queue Test', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [],
    openStream: async (_id, onFrame) => {
      streamHandler = onFrame
      return { close: async () => {} }
    },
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

  const emitUpdate = (update: Record<string, unknown>) => {
    streamHandler?.({
      frame: {
        method: 'session/update',
        params: { sessionId: 'conv-1', update },
      },
    } as AgentAcpFrameData)
  }

  return { harness, prompted, cancelled, emitUpdate, signal }
}

describe('ACP Primitives — Domain 1: Input Queue & Steer (8 primitives + auto-drain)', () => {
  it('supports thread/queue/add, thread/queue/list, hhpi/queue/list, thread/queue/update, thread/queue/reorder, and thread/queue/delete', async () => {
    const { harness, signal } = createHarnessFixture()
    try {
      await harness.sourceCatalog()

      const add1 = await harness.sourceCall('conv-1', 'thread/queue/add', {
        clientUserMessageId: 'msg-1',
        input: [{ type: 'text', text: 'First queued item' }],
      }, signal) as { queuedSubmission: { id: string; clientUserMessageId: string } }
      expect(add1.queuedSubmission.clientUserMessageId).toBe('msg-1')
      expect(add1.queuedSubmission.id).not.toBe('msg-1')

      // Idempotent duplicate add with same clientUserMessageId
      const add1Dup = await harness.sourceCall('conv-1', 'thread/queue/add', {
        clientUserMessageId: 'msg-1',
        input: [{ type: 'text', text: 'First queued item' }],
      }, signal) as { queuedSubmission: { id: string } }
      expect(add1Dup.queuedSubmission.id).toBe(add1.queuedSubmission.id)

      const add2 = await harness.sourceCall('conv-1', 'thread/queue/add', {
        clientUserMessageId: 'msg-2',
        input: [{ type: 'text', text: 'Second queued item' }],
      }, signal) as { queuedSubmission: { id: string; clientUserMessageId: string } }

      const list1 = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; input: Array<{ text: string }> }> }
      expect(list1.data.map(item => item.id)).toEqual([add1.queuedSubmission.id, add2.queuedSubmission.id])

      const hhpiList = await harness.sourceCall('conv-1', 'hhpi/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(hhpiList.data.map(item => item.id)).toEqual([add1.queuedSubmission.id, add2.queuedSubmission.id])

      // Update item 1 text
      const updated = await harness.sourceCall('conv-1', 'thread/queue/update', {
        queuedSubmissionId: add1.queuedSubmission.id,
        input: [{ type: 'text', text: 'First queued item (edited)' }],
      }, signal)
      expect(updated).toEqual({ updated: true })

      // Reorder: move item 2 before item 1
      const reordered = await harness.sourceCall('conv-1', 'thread/queue/reorder', {
        queuedSubmissionIds: [add2.queuedSubmission.id, add1.queuedSubmission.id],
      }, signal)
      expect(reordered).toEqual({ reordered: true })

      const listAfterReorder = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; input: Array<{ text: string }> }> }
      expect(listAfterReorder.data.map(item => item.id)).toEqual([add2.queuedSubmission.id, add1.queuedSubmission.id])
      expect(listAfterReorder.data[1]?.input[0]?.text).toBe('First queued item (edited)')

      // Delete item 2
      const deleted = await harness.sourceCall('conv-1', 'thread/queue/delete', {
        queuedSubmissionId: add2.queuedSubmission.id,
      }, signal)
      expect(deleted).toEqual({ deleted: true })

      const listFinal = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(listFinal.data.map(item => item.id)).toEqual([add1.queuedSubmission.id])
    } finally {
      await harness.close()
    }
  })

  it('auto-drains queued messages on turn completion and preserves queue across prompt_failed or cancel', async () => {
    const { harness, prompted, emitUpdate, signal } = createHarnessFixture()
    try {
      await harness.sourceCatalog()

      // Start first turn
      const first = await harness.sourceCall('conv-1', 'session/prompt', {
        requestId: 'turn-1',
        content: [{ type: 'text', text: 'Turn 1 prompt' }],
      }, signal)
      expect(first).toEqual({ accepted: true })
      expect(prompted).toEqual([{ sessionId: 'conv-1', text: 'Turn 1 prompt' }])

      // Enqueue second & third messages while turn 1 is running
      const q1 = await harness.sourceCall('conv-1', 'session/prompt', {
        requestId: 'turn-2',
        content: [{ type: 'text', text: 'Turn 2 queued' }],
      }, signal)
      expect(q1).toEqual({ accepted: true, queued: true })

      const q2 = await harness.sourceCall('conv-1', 'session/prompt', {
        requestId: 'turn-3',
        content: [{ type: 'text', text: 'Turn 3 queued' }],
      }, signal)
      expect(q2).toEqual({ accepted: true, queued: true })

      // Even if turn 1 reports prompt_failed (e.g. historical trajectory error), queue MUST NOT be wiped and MUST auto-drain turn 2!
      emitUpdate({ sessionUpdate: 'agent_message_chunk', text: 'Turn 1 reply' })
      emitUpdate({ sessionUpdate: 'prompt_failed', code: 'ANTIGRAVITY_TURN_FAILED', message: 'Turn 1 had non-zero status' })

      await vi.waitFor(() => {
        expect(prompted).toEqual([
          { sessionId: 'conv-1', text: 'Turn 1 prompt' },
          { sessionId: 'conv-1', text: 'Turn 2 queued' },
        ])
      })

      // Remaining queue still holds turn 3
      const remaining = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
      expect(remaining.data.map(r => r.clientUserMessageId)).toEqual(['turn-3'])

      // If user cancels turn 2, turn 3 is still preserved in the queue (not deleted!) so user can start or edit it
      await harness.sourceCall('conv-1', 'session/cancel', {}, signal)
      const afterCancel = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; clientUserMessageId: string }> }
      expect(afterCancel.data.map(r => r.clientUserMessageId)).toEqual(['turn-3'])

      // Start turn 3 explicitly via thread/queue/start when idle
      const started = await harness.sourceCall('conv-1', 'thread/queue/start', {
        queuedSubmissionId: afterCancel.data[0]!.id,
      }, signal)
      expect(started).toEqual({ started: true })
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-1', text: 'Turn 3 queued' })
    } finally {
      await harness.close()
    }
  })

  it('interrupts active turn and immediately drains target item on hhpi/queue/steer', async () => {
    const { harness, prompted, cancelled, signal } = createHarnessFixture()
    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-1', 'session/prompt', {
        requestId: 'active-turn',
        content: [{ type: 'text', text: 'Long running turn' }],
      }, signal)
      await harness.sourceCall('conv-1', 'session/prompt', {
        requestId: 'queued-a',
        content: [{ type: 'text', text: 'Queued A' }],
      }, signal)
      await harness.sourceCall('conv-1', 'session/prompt', {
        requestId: 'queued-b',
        content: [{ type: 'text', text: 'Queued B (steer me)' }],
      }, signal)

      const list = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; clientUserMessageId: string }> }
      const itemB = list.data.find(r => r.clientUserMessageId === 'queued-b')!

      const steered = await harness.sourceCall('conv-1', 'hhpi/queue/steer', {
        queuedSubmissionId: itemB.id,
      }, signal)
      expect(steered).toEqual({ steered: true })
      expect(cancelled).toContain('conv-1')
      await vi.waitFor(() => {
        expect(prompted.at(-1)).toEqual({ sessionId: 'conv-1', text: 'Queued B (steer me)' })
      })

      // Queued A remains in the queue
      const afterSteer = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
      expect(afterSteer.data.map(r => r.clientUserMessageId)).toEqual(['queued-a'])
    } finally {
      await harness.close()
    }
  })
})
