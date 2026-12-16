import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, it, vi } from 'vitest'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import {
  AcpVirtualHarness,
} from '../src/acp/virtual-harness.js'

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
  }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined)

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

      // Normal turn 1 completion auto-drains turn 2 from the head of the queue (INV-SCHEDULER-ORDER)
      emitUpdate({ sessionUpdate: 'agent_message_chunk', text: 'Turn 1 reply' })
      emitUpdate({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })

      await vi.waitFor(() => {
        expect(prompted).toEqual([
          { sessionId: 'conv-1', text: 'Turn 1 prompt' },
          { sessionId: 'conv-1', text: 'Turn 2 queued' },
        ])
      })

      // Remaining queue still holds turn 3
      const remaining = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
      expect(remaining.data.map(r => r.clientUserMessageId)).toEqual(['turn-3'])

      // Fatal prompt_failed on turn 2 preserves turn 3 in the queue (INV-DURABILITY) and pauses auto-drain
      emitUpdate({ sessionUpdate: 'prompt_failed', code: 'UNAUTHENTICATED', message: 'Fatal auth failure' })
      const afterFailed = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; clientUserMessageId: string }> }
      expect(afterFailed.data.map(r => r.clientUserMessageId)).toEqual(['turn-3'])
      expect(prompted).toHaveLength(2)

      // Start turn 3 explicitly via thread/queue/start when idle, then verify session/cancel also preserves newly queued items
      const q4 = await harness.sourceCall('conv-1', 'thread/queue/add', {
        clientUserMessageId: 'turn-4',
        input: [{ type: 'text', text: 'Turn 4 queued', text_elements: [] }],
      }, signal)
      expect(q4).toMatchObject({ queuedSubmission: { clientUserMessageId: 'turn-4' } })

      const started = await harness.sourceCall('conv-1', 'thread/queue/start', {
        queuedSubmissionId: afterFailed.data[0]!.id,
      }, signal)
      expect(started).toEqual({ started: true })
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-1', text: 'Turn 3 queued' })

      await harness.sourceCall('conv-1', 'session/cancel', {}, signal)
      const afterCancel = await harness.sourceCall('conv-1', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; clientUserMessageId: string }> }
      expect(afterCancel.data.map(r => r.clientUserMessageId)).toEqual(['turn-4'])
      expect(prompted).toHaveLength(3)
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

  it('restores dequeued item to head and persists durable state when thread/queue/start dispatch fails, and preserves structured queue references', async () => {
    let failPrompt = true
    const prompted: string[] = []
    const signal = new AbortController().signal
    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-rb' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'conv-rb', title: 'Rollback Test', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async (_id, text) => {
        if (failPrompt) throw new Error('upstream prompt rejected')
        prompted.push(text)
        return { accepted: true, stopReason: 'in_progress' }
      },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined)
    try {
      await harness.sourceCatalog()
      const added = await harness.sourceCall('conv-rb', 'thread/queue/add', {
        clientUserMessageId: 'struct-1',
        input: [
          { type: 'skill', name: 'review-pr', path: '/repo/.agents/skills/review-pr/SKILL.md' },
          { type: 'text', text: 'check main.ts' },
        ],
      }, signal) as { queuedSubmission: { id: string } }
      // Structured skill reference is preserved in listQueue
      const listed = await harness.sourceCall('conv-rb', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; input: Array<Record<string, unknown>> }> }
      expect(listed.data[0]?.input).toEqual([
        { type: 'skill', name: 'review-pr', path: '/repo/.agents/skills/review-pr/SKILL.md' },
        { type: 'text', text: 'check main.ts' },
      ])

      // Editing with structured reference keeps it intact
      await harness.sourceCall('conv-rb', 'thread/queue/update', {
        queuedSubmissionId: added.queuedSubmission.id,
        input: [
          { type: 'skill', name: 'review-pr', path: '/repo/.agents/skills/review-pr/SKILL.md' },
          { type: 'text', text: 'check app.ts' },
        ],
      }, signal)
      const listedAfterEdit = await harness.sourceCall('conv-rb', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; input: Array<Record<string, unknown>> }> }
      expect(listedAfterEdit.data[0]?.input).toEqual([
        { type: 'skill', name: 'review-pr', path: '/repo/.agents/skills/review-pr/SKILL.md' },
        { type: 'text', text: 'check app.ts' },
      ])

      // Failing thread/queue/start must restore item to head of queue
      await expect(harness.sourceCall('conv-rb', 'thread/queue/start', {
        queuedSubmissionId: added.queuedSubmission.id,
      }, signal)).rejects.toThrow(/upstream prompt rejected/)
      const afterFail = await harness.sourceCall('conv-rb', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(afterFail.data.map(item => item.id)).toEqual([added.queuedSubmission.id])

      // Retry succeeds and sends rendered prompt with /review-pr
      failPrompt = false
      await expect(harness.sourceCall('conv-rb', 'thread/queue/start', {
        queuedSubmissionId: added.queuedSubmission.id,
      }, signal)).resolves.toEqual({ started: true })
      expect(prompted).toEqual(['/review-pr check app.ts'])
    } finally {
      await harness.close()
    }
  })

  it('clears autoDrainPaused and drains steered queue item even after an earlier session/cancel', async () => {
    const prompted: Array<{ sessionId: string; text: string }> = []
    const cancelled: string[] = []
    const signal = new AbortController().signal
    const now = Date.now()
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-steer-after-cancel' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'conv-steer-after-cancel', title: 'Steer After Cancel', createdAt: now - 5_000, updatedAt: now }],
      loadSessionHistory: async () => [] as never,
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async (sessionId, text) => {
        prompted.push({ sessionId, text })
        return { accepted: true, stopReason: 'in_progress' }
      },
      cancel: async sessionId => {
        cancelled.push(sessionId)
        // Simulate upstream turn completing with end_turn right as cancel arrives.
        if (cancelled.length === 2) {
          emitFrame?.({ frame: { method: 'session/update', params: { update: { sessionUpdate: 'prompt_completed', stopReason: 'end_turn' } } } })
        }
        return { cancelled: true }
      },
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined)

    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-steer-after-cancel', 'session/prompt', {
        requestId: 'req-1',
        content: [{ type: 'text', text: 'Turn 1' }],
      }, signal)
      // Queue Turn 2 while Turn 1 is running
      const q = await harness.sourceCall('conv-steer-after-cancel', 'session/prompt', {
        requestId: 'req-2',
        content: [{ type: 'text', text: 'Turn 2 queued' }],
      }, signal)
      expect(q).toEqual({ accepted: true, queued: true })

      // Cancel Turn 1 -> sets autoDrainPaused = true, Turn 2 stays safely in queue
      await harness.sourceCall('conv-steer-after-cancel', 'session/cancel', {}, signal)
      const listAfterCancel = await harness.sourceCall('conv-steer-after-cancel', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(listAfterCancel.data).toHaveLength(1)

      // Start Turn 2 via hhpi/queue/steer even when idle + autoDrainPaused -> must clear pause and start immediately!
      const steered = await harness.sourceCall('conv-steer-after-cancel', 'hhpi/queue/steer', {
        queuedSubmissionId: listAfterCancel.data[0]!.id,
      }, signal)
      expect(steered).toEqual({ steered: true })
      await vi.waitFor(() => {
        expect(prompted).toEqual([
          { sessionId: 'conv-steer-after-cancel', text: 'Turn 1' },
          { sessionId: 'conv-steer-after-cancel', text: 'Turn 2 queued' },
        ])
      })

      // Now steer Turn 3 while Turn 2 is running, where cancel races with end_turn -> Turn 3 must STILL drain!
      await harness.sourceCall('conv-steer-after-cancel', 'session/prompt', {
        requestId: 'req-3',
        steer: true,
        content: [{ type: 'text', text: 'Turn 3 steer race' }],
      }, signal)
      await vi.waitFor(() => {
        expect(prompted.at(-1)).toEqual({ sessionId: 'conv-steer-after-cancel', text: 'Turn 3 steer race' })
      })
    } finally {
      await harness.close()
    }
  })

  it('rejects stale expectedTurnId on hhpi/queue/steer and turn/steer (including async parse TOCTOU) without mutating queue order', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-steer-guard-'))
    const imgPath = join(dir, 'slow.png')
    await writeFile(imgPath, Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==', 'base64'))
    const prompted: string[] = []
    const cancelled: string[] = []
    const signal = new AbortController().signal
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-guard' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-guard', title: 'Guard', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async (_sid, text) => {
        prompted.push(text)
        return { accepted: true, stopReason: 'in_progress' }
      },
      cancel: async sid => {
        cancelled.push(sid)
        return { cancelled: true }
      },
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined)

    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-guard', 'session/prompt', { requestId: 'r1', content: [{ type: 'text', text: 'Turn 1' }] }, signal)
      const meta1 = await harness.sourceMetadata('conv-guard')
      const turn1Id = meta1!.activeTurnId!
      expect(turn1Id).toMatch(/^turn:\d+$/)

      // Queue two items in order: Q1, Q2
      await harness.sourceCall('conv-guard', 'session/prompt', { requestId: 'q1', content: [{ type: 'text', text: 'Q1' }] }, signal)
      await harness.sourceCall('conv-guard', 'session/prompt', { requestId: 'q2', content: [{ type: 'text', text: 'Q2' }] }, signal)
      const before = await harness.sourceCall('conv-guard', 'thread/queue/list', {}, signal) as { data: Array<{ id: string; clientUserMessageId: string }> }
      expect(before.data.map(q => q.clientUserMessageId)).toEqual(['q1', 'q2'])

      // Stale expectedTurnId on hhpi/queue/steer must reject with turn-mismatch and preserve queue order + running turn
      await expect(harness.sourceCall('conv-guard', 'hhpi/queue/steer', {
        queuedSubmissionId: before.data[1]!.id,
        expectedTurnId: 'turn:999',
      }, signal)).rejects.toMatchObject({ code: 'turn-mismatch' })
      expect(cancelled).toEqual([])
      const afterMismatch = await harness.sourceCall('conv-guard', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
      expect(afterMismatch.data.map(q => q.clientUserMessageId)).toEqual(['q1', 'q2'])

      // TOCTOU: start turn/steer with localImage (async readFile in parseInputToContent) targeting turn1Id,
      // and complete turn 1 while parseInputToContent is in-flight so turn advances to Q1 (turn 2)!
      const steerPromise = harness.sourceCall('conv-guard', 'turn/steer', {
        expectedTurnId: turn1Id,
        input: [{ type: 'localImage', path: imgPath }, { type: 'text', text: 'late async steer' }],
      }, signal)
      emitFrame?.({ frame: { method: 'session/update', params: { update: { sessionUpdate: 'prompt_completed', stopReason: 'end_turn' } } } })
      await expect(steerPromise).rejects.toMatchObject({ code: expect.stringMatching(/^turn-(?:mismatch|not-active)$/) })
      expect(cancelled).toEqual([])

      // Idle session: hhpi/queue/steer with expectedTurnId rejects with turn-not-active
      await harness.sourceCall('conv-guard', 'session/cancel', {}, signal)
      const remaining = await harness.sourceCall('conv-guard', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(remaining.data.length).toBeGreaterThanOrEqual(1)
      await expect(harness.sourceCall('conv-guard', 'hhpi/queue/steer', {
        queuedSubmissionId: remaining.data[0]!.id,
        expectedTurnId: turn1Id,
      }, signal)).rejects.toMatchObject({ code: 'turn-not-active' })
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('retains queued item at index 0 in durable queue when automatic drainQueuedPrompt fails before engine acceptance', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-drain-retain-'))
    const stateFile = join(dir, 'state.json')
    const signal = new AbortController().signal
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined
    let promptCount = 0

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-drain' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-drain', title: 'Drain Retain', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async () => {
        promptCount++
        if (promptCount === 2) throw new Error('engine stdin EPIPE')
        return { accepted: true, stopReason: 'in_progress' }
      },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-drain', 'session/prompt', { requestId: 'd1', content: [{ type: 'text', text: 'First' }] }, signal)
      await harness.sourceCall('conv-drain', 'session/prompt', { requestId: 'd2', content: [{ type: 'text', text: 'Second queued' }] }, signal)
      await harness.sourceCall('conv-drain', 'session/prompt', { requestId: 'd3', content: [{ type: 'text', text: 'Third queued' }] }, signal)

      // Complete turn 1 -> triggers drainQueuedPrompt for 'd2', which fails with EPIPE!
      emitFrame?.({ frame: { method: 'session/update', params: { update: { sessionUpdate: 'prompt_completed', stopReason: 'end_turn' } } } })
      await vi.waitFor(() => expect(promptCount).toBe(2))
      await new Promise(resolve => setTimeout(resolve, 20))

      // 'd2' MUST remain at index 0 followed by 'd3', both in memory and across cold reopen on durable stateFile!
      const list = await harness.sourceCall('conv-drain', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
      expect(list.data.map(q => q.clientUserMessageId)).toEqual(['d2', 'd3'])
      const reopened = new AcpVirtualHarness({
        createSession: async () => ({ sessionId: 'conv-drain' }),
        listWorkspaces: async () => [{ path: dir }],
        listSessions: async () => [{ conversationId: 'conv-drain', title: 'Drain Recover', createdAt: 1, updatedAt: 2 }],
        loadSessionHistory: async () => [],
        openStream: async () => ({ close: async () => {} }),
        prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
        cancel: async () => ({ cancelled: true }),
        listDirectory: async () => ({}),
        respond: async () => ({}),
      }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)
      try {
        await reopened.sourceCatalog()
        const reopenedList = await reopened.sourceCall('conv-drain', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
        expect(reopenedList.data.map(q => q.clientUserMessageId)).toEqual(['d2', 'd3'])
      } finally {
        await reopened.close()
      }
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('rejects steer with turn-mismatch without interrupting replacement turn or mutating queue when turn changes during ensureFollow', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-steer-follow-race-'))
    const signal = new AbortController().signal
    const cancelled: string[] = []
    let releaseOpenStream: (() => void) | undefined
    let openStreamCount = 0

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-race' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-race', title: 'Follow Race', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async () => {
        openStreamCount++
        await new Promise<void>(resolve => { releaseOpenStream = resolve })
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async sid => {
        cancelled.push(sid)
        return { cancelled: true }
      },
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined)

    try {
      await harness.sourceCatalog()
      const addQa = await harness.sourceCall('conv-race', 'thread/queue/add', {
        clientUserMessageId: 'q-a',
        input: [{ type: 'text', text: 'First queued', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const addQb = await harness.sourceCall('conv-race', 'thread/queue/add', {
        clientUserMessageId: 'q-b',
        input: [{ type: 'text', text: 'Second queued', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const sessions = (harness as unknown as { sessions: Map<string, { running: boolean; activeTurnId?: string }> }).sessions
      const sess = sessions.get('claude:conv-race')!
      sess.running = true
      sess.activeTurnId = 'turn:1'

      // 1. Queued steer (`hhpi/queue/steer`) starts while turn:1 is active, blocks in `ensureFollow`
      const queuedSteerPromise = harness.sourceCall('conv-race', 'hhpi/queue/steer', {
        queuedSubmissionId: addQb.queuedSubmission.id,
        expectedTurnId: 'turn:1',
      }, signal)
      await vi.waitFor(() => expect(openStreamCount).toBe(1))
      // Turn changes to turn:2 while ensureFollow is pending!
      sess.activeTurnId = 'turn:2'
      releaseOpenStream!()
      await expect(queuedSteerPromise).rejects.toMatchObject({ code: 'turn-mismatch' })
      expect(cancelled).toEqual([])
      expect(sess.activeTurnId).toBe('turn:2')
      const queueAfterQueuedSteer = await harness.sourceCall('conv-race', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(queueAfterQueuedSteer.data.map(item => item.id)).toEqual([addQa.queuedSubmission.id, addQb.queuedSubmission.id])

      // Clear follows so direct steer (`turn/steer` -> `admitPrompt`) also blocks in `ensureFollow`
      ;(harness as unknown as { follows: Set<unknown> }).follows.clear()
      const directSteerPromise = harness.sourceCall('conv-race', 'turn/steer', {
        expectedTurnId: 'turn:2',
        input: [{ type: 'text', text: 'Direct steer during follow race' }],
      }, signal)
      await vi.waitFor(() => expect(openStreamCount).toBe(2))
      // Turn changes to turn:3 while ensureFollow is pending!
      sess.activeTurnId = 'turn:3'
      releaseOpenStream!()
      await expect(directSteerPromise).rejects.toMatchObject({ code: 'turn-mismatch' })
      expect(cancelled).toEqual([])
      expect(sess.activeTurnId).toBe('turn:3')
      const queueAfterDirectSteer = await harness.sourceCall('conv-race', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
      expect(queueAfterDirectSteer.data.map(item => item.id)).toEqual([addQa.queuedSubmission.id, addQb.queuedSubmission.id])
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('restores exact queued ID, content, and index on delayed pre-admission failure past microtasks and across cold crash reopen', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-preadmit-recover-'))
    const stateFile = join(dir, 'state.json')
    const signal = new AbortController().signal
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined

    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-preadmit' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-preadmit', title: 'PreAdmit', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    const h1 = makeHarness()
    try {
      await h1.sourceCatalog()
      const addA = await h1.sourceCall('conv-preadmit', 'thread/queue/add', {
        clientUserMessageId: 'msg-a',
        input: [{ type: 'text', text: 'Queued A', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const addB = await h1.sourceCall('conv-preadmit', 'thread/queue/add', {
        clientUserMessageId: 'msg-b',
        input: [{ type: 'text', text: 'Queued B', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const addC = await h1.sourceCall('conv-preadmit', 'thread/queue/add', {
        clientUserMessageId: 'msg-c',
        input: [{ type: 'text', text: 'Queued C', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const targetId = addB.queuedSubmission.id

      // Start middle item B (index 1); gateway returns accepted immediately while engine is still pending
      await expect(h1.sourceCall('conv-preadmit', 'thread/queue/start', {
        queuedSubmissionId: targetId,
      }, signal)).resolves.toEqual({ started: true })

      // While engine has NOT emitted any output yet, B is durably held in `inFlightQueuedItem` at index 1.
      // Simulate SIGKILL / cold reopen BEFORE engine emits or fails: B MUST reappear at index 1 with exact ID!
      const hCrashReopen = makeHarness()
      try {
        await hCrashReopen.sourceCatalog()
        const crashQueue = await hCrashReopen.sourceCall('conv-preadmit', 'thread/queue/list', {}, signal) as {
          data: Array<{ id: string; clientUserMessageId: string; input: Array<{ text?: string }> }>
        }
        expect(crashQueue.data.map(item => item.id)).toEqual([addA.queuedSubmission.id, targetId, addC.queuedSubmission.id])
        expect(crashQueue.data[1]?.clientUserMessageId).toBe('msg-b')
        expect(crashQueue.data[1]?.input[0]?.text).toBe('Queued B')
      } finally {
        await hCrashReopen.close()
      }

      // Now back on h1: simulate delayed pre-admission failure arriving 30ms later (past microtask race)
      await new Promise(resolve => setTimeout(resolve, 30))
      emitFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-preadmit',
            update: {
              sessionUpdate: 'prompt_failed',
              preAdmissionFailure: true,
              code: 'ACP_PRE_ADMISSION_REJECTED',
              message: 'engine rejected before admitting turn',
            },
          },
        },
      })

      // Exact ID, content, and index 1 MUST be restored both live and across cold reopen!
      const restoredLive = await h1.sourceCall('conv-preadmit', 'thread/queue/list', {}, signal) as {
        data: Array<{ id: string; clientUserMessageId: string; input: Array<{ text?: string }> }>
      }
      expect(restoredLive.data.map(item => item.id)).toEqual([addA.queuedSubmission.id, targetId, addC.queuedSubmission.id])
      expect(restoredLive.data[1]?.input[0]?.text).toBe('Queued B')
      await h1.close()

      const h2 = makeHarness()
      try {
        await h2.sourceCatalog()
        const restoredReopen = await h2.sourceCall('conv-preadmit', 'thread/queue/list', {}, signal) as {
          data: Array<{ id: string; clientUserMessageId: string; input: Array<{ text?: string }> }>
        }
        expect(restoredReopen.data.map(item => item.id)).toEqual([addA.queuedSubmission.id, targetId, addC.queuedSubmission.id])
        expect(restoredReopen.data[1]?.clientUserMessageId).toBe('msg-b')
        expect(restoredReopen.data[1]?.input[0]?.text).toBe('Queued B')

        // Retry starting B, emit first engine chunk -> clears `inFlightQueuedItem` so a later failure/reopen does NOT re-queue B
        await h2.sourceCall('conv-preadmit', 'thread/queue/start', { queuedSubmissionId: targetId }, signal)
        emitFrame?.({
          frame: {
            method: 'session/update',
            params: { sessionId: 'conv-preadmit', update: { sessionUpdate: 'agent_message_chunk', text: 'Engine admitted!' } },
          },
        })
        emitFrame?.({
          frame: {
            method: 'session/update',
            params: { sessionId: 'conv-preadmit', update: { sessionUpdate: 'prompt_failed', code: 'MID_TURN_ERR', message: 'mid-turn failure' } },
          },
        })
        const afterMidTurnFail = await h2.sourceCall('conv-preadmit', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
        expect(afterMidTurnFail.data.map(item => item.id)).toEqual([addA.queuedSubmission.id, addC.queuedSubmission.id])
      } finally {
        await h2.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('rejects steer with expectedTurnId on a waiting session with no activeTurnId using turn-mismatch and preserves queue order', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-wait-steer-'))
    const signal = new AbortController().signal
    const cancelled: string[] = []
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-wait' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-wait', title: 'Wait Steer', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async sid => {
        cancelled.push(sid)
        return { cancelled: true }
      },
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude')

    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-wait', 'thread/queue/add', {
        clientUserMessageId: 'q1',
        input: [{ type: 'text', text: 'First queued', text_elements: [] }],
      }, signal)
      await harness.sourceCall('conv-wait', 'thread/queue/add', {
        clientUserMessageId: 'q2',
        input: [{ type: 'text', text: 'Second queued', text_elements: [] }],
      }, signal)
      const before = await harness.sourceCall('conv-wait', 'thread/queue/list', {}, signal) as {
        data: Array<{ id: string; clientUserMessageId: string }>
      }
      expect(before.data.map(q => q.clientUserMessageId)).toEqual(['q1', 'q2'])

      // Put the session into waiting state (pending approval) with NO activeTurnId known
      const internals = harness as unknown as {
        sessions: Map<string, { sessionId: string; running: boolean; activeTurnId?: string }>
        pendingApprovals: Map<string, { requestHandle: string; sessionId: string; params: Record<string, unknown> }>
      }
      const sess = internals.sessions.get('claude:conv-wait')!
      sess.running = false
      delete sess.activeTurnId
      internals.pendingApprovals.set('req-wait-1', { requestHandle: 'req-wait-1', sessionId: sess.sessionId, params: { requestHandle: 'req-wait-1' } })

      // 1) steerQueueItem with expectedTurnId MUST reject with turn-mismatch and preserve exact queue order
      await expect(harness.sourceCall('conv-wait', 'hhpi/queue/steer', {
        queuedSubmissionId: before.data[1]!.id,
        expectedTurnId: 'turn-old',
      }, signal)).rejects.toMatchObject({ code: 'turn-mismatch' })

      const afterQueueSteer = await harness.sourceCall('conv-wait', 'thread/queue/list', {}, signal) as {
        data: Array<{ clientUserMessageId: string }>
      }
      expect(afterQueueSteer.data.map(q => q.clientUserMessageId)).toEqual(['q1', 'q2'])
      expect(cancelled).toEqual([])

      // 2) admitPrompt with steer: true and expectedTurnId MUST also reject with turn-mismatch and preserve queue order
      await expect(harness.sourceCall('conv-wait', 'session/prompt', {
        steer: true,
        expectedTurnId: 'turn-old',
        content: [{ type: 'text', text: 'Direct steer during wait' }],
      }, signal)).rejects.toMatchObject({ code: 'turn-mismatch' })

      const afterDirectSteer = await harness.sourceCall('conv-wait', 'thread/queue/list', {}, signal) as {
        data: Array<{ clientUserMessageId: string }>
      }
      expect(afterDirectSteer.data.map(q => q.clientUserMessageId)).toEqual(['q1', 'q2'])
      expect(cancelled).toEqual([])
      expect(emitFrame).toBeUndefined()
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('ignores load-time replaying plan updates so pre-admission failure still restores inFlightQueuedItem', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-replay-plan-'))
    const stateFile = join(dir, 'state.json')
    const signal = new AbortController().signal
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-replay-plan' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-replay-plan', title: 'Replay Plan', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    try {
      await harness.sourceCatalog()
      const addA = await harness.sourceCall('conv-replay-plan', 'thread/queue/add', {
        clientUserMessageId: 'msg-a',
        input: [{ type: 'text', text: 'Queued A', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const addB = await harness.sourceCall('conv-replay-plan', 'thread/queue/add', {
        clientUserMessageId: 'msg-b',
        input: [{ type: 'text', text: 'Queued B', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }

      await expect(harness.sourceCall('conv-replay-plan', 'thread/queue/start', {
        queuedSubmissionId: addB.queuedSubmission.id,
      }, signal)).resolves.toEqual({ started: true })

      // Replayed plan emitted during session/load MUST NOT clear inFlightQueuedItem
      emitFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-replay-plan',
            update: {
              sessionUpdate: 'plan',
              replaying: true,
              fromLoad: true,
              entries: [{ id: 'old', content: 'Prior turn plan', status: 'completed' }],
            },
          },
        },
      })

      // Subsequent pre-admission failure MUST restore item B at exact index 1 with exact ID and content
      emitFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-replay-plan',
            update: {
              sessionUpdate: 'prompt_failed',
              preAdmissionFailure: true,
              code: 'ANTIGRAVITY_UPSTREAM_ERROR',
              message: 'rejected before prompt admission',
            },
          },
        },
      })

      const restored = await harness.sourceCall('conv-replay-plan', 'thread/queue/list', {}, signal) as {
        data: Array<{ id: string; clientUserMessageId: string; input: Array<{ text?: string }> }>
      }
      expect(restored.data.map(item => item.id)).toEqual([addA.queuedSubmission.id, addB.queuedSubmission.id])
      expect(restored.data[1]?.clientUserMessageId).toBe('msg-b')
      expect(restored.data[1]?.input[0]?.text).toBe('Queued B')
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('does not confirm inFlightQueuedItem on untagged usage_update so pre-admission failure restores exact item and index', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-usage-preadmit-'))
    const stateFile = join(dir, 'state.json')
    const signal = new AbortController().signal
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-usage-preadmit' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-usage-preadmit', title: 'Usage Preadmit', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as never
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    try {
      await harness.sourceCatalog()
      const addA = await harness.sourceCall('conv-usage-preadmit', 'thread/queue/add', {
        clientUserMessageId: 'u-a',
        input: [{ type: 'text', text: 'Queued A', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const addB = await harness.sourceCall('conv-usage-preadmit', 'thread/queue/add', {
        clientUserMessageId: 'u-b',
        input: [{ type: 'text', text: 'Queued B', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }
      const addC = await harness.sourceCall('conv-usage-preadmit', 'thread/queue/add', {
        clientUserMessageId: 'u-c',
        input: [{ type: 'text', text: 'Queued C', text_elements: [] }],
      }, signal) as { queuedSubmission: { id: string } }

      await expect(harness.sourceCall('conv-usage-preadmit', 'thread/queue/start', {
        queuedSubmissionId: addB.queuedSubmission.id,
      }, signal)).resolves.toEqual({ started: true })

      // Even an UNTAGGED changed usage_update MUST NOT clear inFlightQueuedItem
      emitFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-usage-preadmit',
            update: { sessionUpdate: 'usage_update', used: 12_345, size: 200_000 },
          },
        },
      })

      // Subsequent pre-admission failure MUST restore item B at exact index 1 with exact ID and content
      emitFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-usage-preadmit',
            update: {
              sessionUpdate: 'prompt_failed',
              preAdmissionFailure: true,
              code: 'ANTIGRAVITY_UPSTREAM_ERROR',
              message: 'rejected before prompt admission',
            },
          },
        },
      })

      const restored = await harness.sourceCall('conv-usage-preadmit', 'thread/queue/list', {}, signal) as {
        data: Array<{ id: string; clientUserMessageId: string; input: Array<{ text?: string }> }>
      }
      expect(restored.data.map(item => item.id)).toEqual([
        addA.queuedSubmission.id,
        addB.queuedSubmission.id,
        addC.queuedSubmission.id,
      ])
      expect(restored.data[1]?.clientUserMessageId).toBe('u-b')
      expect(restored.data[1]?.input[0]?.text).toBe('Queued B')
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('rolls back optimistic local turn cleanly on prompt_redirected_to_queue without emitting red turn/end error', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-broker-redirect-'))
    const signal = new AbortController().signal
    let emitFrame: ((frame: { frame: { method: string; params: Record<string, unknown> } }) => void) | undefined
    const now = Date.now()

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-redirect-1' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [{ conversationId: 'conv-redirect-1', title: 'Redirect Test', createdAt: now - 5_000, updatedAt: now }],
      loadSessionHistory: async () => [],
      openStream: async (_sid, onFrame) => {
        emitFrame = onFrame as typeof emitFrame
        return { close: async () => {} }
      },
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      call: async method => (method.startsWith('dsh/executor') ? { ok: false, brokerAvailable: false } : {}),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude')

    try {
      await harness.sourceCatalog()
      const res = await harness.sourceCall('conv-redirect-1', 'session/prompt', {
        requestId: 'req-toctou-1',
        content: [{ type: 'text', text: 'TOCTOU race prompt' }],
      }, signal) as { accepted?: boolean }
      expect(res.accepted).toBe(true)

      const internals = harness as unknown as {
        sessions: Map<string, { running: boolean; brokerInFlight?: boolean; events: Array<{ event: { type: string } }> }>
      }
      const sess = internals.sessions.get('claude:conv-redirect-1')!
      expect(sess.events.length).toBeGreaterThan(0)
      expect(sess.running).toBe(true)

      emitFrame?.({
        frame: {
          method: 'session/update',
          params: {
            sessionId: 'conv-redirect-1',
            update: {
              sessionUpdate: 'prompt_redirected_to_queue',
              turn: 1,
              operationId: 'req-toctou-1',
              conflictCode: 'SESSION_OWNED_BY_EXECUTOR',
              revision: 99,
            },
          },
        },
      })

      expect(sess.events).toHaveLength(0)
      expect(sess.running).toBe(false)
      expect(sess.brokerInFlight).toBe(true)
    } finally {
      await harness.close()
      await rm(dir, { recursive: true, force: true })
    }
  })


})
