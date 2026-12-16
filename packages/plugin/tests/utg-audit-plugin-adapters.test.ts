import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { describe, expect, it, vi } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import * as transcriptSurgery from '../src/acp/adapters/transcript-surgery.js'

const TINY_PNG_BASE64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII='

function createAcpFixture() {
  let onFrame: ((frame: AgentAcpFrameData) => void) | undefined
  let streamCloses = 0
  const promptCalls: Array<{ sessionId: string; text: string; images?: unknown[] }> = []
  const cancelCalls: string[] = []
  const respondCalls: Array<{ requestHandle: string; decision: string }> = []
  const permissionCalls: Array<{ sessionId: string; preset: string }> = []
  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'conv-audit' }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'conv-audit', title: 'Audit Session', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [],
    openStream: async (_id, handler) => {
      onFrame = handler
      return {
        close: async () => {
          streamCloses += 1
        },
      }
    },
    prompt: async (sessionId, text, _signal, images) => {
      promptCalls.push({ sessionId, text, images })
      return { accepted: true }
    },
    cancel: async sessionId => {
      cancelCalls.push(sessionId)
      return { cancelled: true }
    },
    listDirectory: async () => ({}),
    respond: async (requestHandle, decision) => {
      respondCalls.push({ requestHandle, decision })
      return {}
    },
    selectPermission: async (sessionId, _backend, preset) => {
      permissionCalls.push({ sessionId, preset })
      return { preset }
    },
  }, { deviceId: 'host-1', name: 'Host' }, 'claude')

  const signal = new AbortController().signal
  const emit = (method: string, params: Record<string, unknown>) => {
    onFrame?.({ frame: { method, params } } as AgentAcpFrameData)
  }
  const emitUpdate = (update: Record<string, unknown>) => {
    emit('session/update', { sessionId: 'conv-audit', update })
  }
  return {
    harness,
    signal,
    promptCalls,
    cancelCalls,
    respondCalls,
    permissionCalls,
    getStreamCloses: () => streamCloses,
    emit,
    emitUpdate,
  }
}

describe('UTG adversarial audit — plugin ACP adapters & Codex virtual layer', () => {
  // Bug 1: thread/goal/set auto-kickoff passes `prompt` instead of `content` to ctx.prompt()
  it('Bug 1: thread/goal/set auto-kickoff dispatches kickoff prompt to idle ACP session', async () => {
    const { harness, signal, promptCalls } = createAcpFixture()
    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-audit', 'thread/goal/set', {
        objective: 'Ship reliable goal kickoff',
      }, signal)
      await vi.waitFor(() => {
        expect(promptCalls).toHaveLength(1)
      })
      expect(promptCalls[0]?.text).toContain('[Persistent Goal]\nShip reliable goal kickoff')
    } finally {
      await harness.close()
    }
  })

  // Bug 2: Permission approval bypass when downgrading danger-full-access -> read-only
  it('Bug 2: switching from danger-full-access to read-only revokes auto-approval and blocks permission requests', async () => {
    const { harness, signal, respondCalls, permissionCalls, emit } = createAcpFixture()
    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-audit', 'thread/settings/update', {
        permissions: 'danger-full-access',
      }, signal)
      await harness.sourceCall('conv-audit', 'thread/settings/update', {
        permissions: 'read-only',
      }, signal)
      // Must downgrade upstream permission preset off danger-full-access
      expect(permissionCalls.at(-1)).toEqual({ sessionId: 'conv-audit', preset: 'workspace-write' })

      await harness.sourceCall('conv-audit', 'session/prompt', {
        content: [{ type: 'text', text: 'inspect repo' }],
      }, signal)
      emit('session/request_permission', {
        sessionId: 'conv-audit',
        requestHandle: 'req-ro-1',
        toolName: 'bash',
        reason: 'rm -rf /tmp/foo',
      })
      await Promise.resolve()
      // Must NEVER auto-allow in read-only mode
      expect(respondCalls).toEqual([{ requestHandle: 'req-ro-1', decision: 'reject-once' }])
    } finally {
      await harness.close()
    }
  })

  // Bug 3: steer prompt on full queue (32 items) silently drops user message and cancels running turn
  it('Bug 3: turn/steer rejects with rate-limited without cancelling active turn when queue is full', async () => {
    const { harness, signal, cancelCalls, promptCalls } = createAcpFixture()
    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-audit', 'session/prompt', {
        content: [{ type: 'text', text: 'active turn' }],
      }, signal)
      for (let i = 0; i < 32; i++) {
        await harness.sourceCall('conv-audit', 'thread/queue/add', {
          input: [{ type: 'text', text: `queued-${i}` }],
        }, signal)
      }
      await expect(harness.sourceCall('conv-audit', 'turn/steer', {
        input: [{ type: 'text', text: 'urgent steer message' }],
      }, signal)).rejects.toMatchObject({ code: 'rate-limited' })
      // Must NOT cancel the active turn or drop the steer message silently
      expect(cancelCalls).toHaveLength(0)
      expect(promptCalls).toHaveLength(1)
    } finally {
      await harness.close()
    }
  })

  it('rejects queued images for Claude', async () => {
    const claude = createAcpFixture()
    try {
      await claude.harness.sourceCatalog()
      await expect(claude.harness.sourceCall('conv-audit', 'thread/queue/add', {
        input: [{ type: 'image', mimeType: 'image/png', data: TINY_PNG_BASE64 }],
      }, claude.signal)).rejects.toMatchObject({ code: 'attachment-error' })
    } finally {
      await claude.harness.close()
    }
  })

  // Bug 5: AcpLiveProjection.ensureFollow leaves retainForPrompts=false when UI subscriber is attached
  it('Bug 5: closing UI session/follow stream does not tear down follow stream retained by prompt execution', async () => {
    const { harness, signal, getStreamCloses, emitUpdate } = createAcpFixture()
    try {
      await harness.sourceCatalog()
      const uiAbort = new AbortController()
      const iter = await harness.open('session/follow', {
        args: { request: { sessionId: 'claude:conv-audit' } },
      }, uiAbort.signal)
      const reader = iter[Symbol.asyncIterator]()
      await reader.next() // consume initial snapshot

      // Prompt starts while UI subscriber is attached -> must upgrade retainForPrompts=true
      await harness.sourceCall('conv-audit', 'session/prompt', {
        content: [{ type: 'text', text: 'first prompt' }],
      }, signal)
      // Complete turn so session.running becomes false
      emitUpdate({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })

      // UI unsubscribes -> stream MUST stay retained for prompts (not closed!)
      uiAbort.abort()
      await reader.return?.()
      expect(getStreamCloses()).toBe(0)
    } finally {
      await harness.close()
    }
  })

  // Bug 12: Stale GOAL_COMPLETE marker from an earlier goal prematurely completes a new goal on tool-only turn
  it('Bug 12: new persistent goal does not auto-complete from a prior goal GOAL_COMPLETE assistant message', async () => {
    const { harness, signal, emitUpdate } = createAcpFixture()
    try {
      await harness.sourceCatalog()
      // Goal 1 completes with GOAL_COMPLETE
      await harness.sourceCall('conv-audit', 'thread/goal/set', {
        objective: 'Goal 1',
        autoDispatch: false,
      }, signal)
      await harness.sourceCall('conv-audit', 'session/prompt', {
        content: [{ type: 'text', text: 'do goal 1' }],
      }, signal)
      emitUpdate({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'Done! <!-- GOAL_COMPLETE -->' } })
      emitUpdate({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })
      expect(await harness.sourceCall('conv-audit', 'thread/goal/get', {}, signal)).toMatchObject({
        goal: { objective: 'Goal 1', status: 'complete' },
      })

      // Now set Goal 2 on the same thread; turn 1 runs a tool without emitting assistant text
      await harness.sourceCall('conv-audit', 'thread/goal/set', {
        objective: 'Goal 2',
        autoDispatch: false,
      }, signal)
      await harness.sourceCall('conv-audit', 'session/prompt', {
        content: [{ type: 'text', text: 'start goal 2' }],
      }, signal)
      emitUpdate({ sessionUpdate: 'tool_call', toolCallId: 'tc-1', title: 'bash', status: 'completed', rawOutput: 'ok' })
      emitUpdate({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })

      // Goal 2 must NOT be marked complete from Goal 1's stale assistant/message!
      const goal2 = await harness.sourceCall('conv-audit', 'thread/goal/get', {}, signal) as {
        goal: { objective: string; status: string }
      }
      expect(goal2.goal.objective).toBe('Goal 2')
      expect(goal2.goal.status).toBe('active')
    } finally {
      await harness.close()
    }
  })

  // Bug 13: dispatchPrimitive blocked thread/queue/add with acp-session-busy during transcriptMutations
  it('Bug 13: thread/queue/add succeeds while a history mutation holds the session and drains once mutation ends', async () => {
    const started = Promise.withResolvers<void>()
    const gate = Promise.withResolvers<void>()
    const { harness, signal, promptCalls } = createAcpFixture()
    const deletion = vi.spyOn(transcriptSurgery, 'deleteTranscriptOnDisk').mockImplementationOnce(async () => {
      started.resolve()
      await gate.promise
      throw new Error('delete aborted')
    })
    try {
      await harness.sourceCatalog()
      const deleteP = harness.sourceCall('conv-audit', 'thread/delete', {}, signal)
      await started.promise
      const added = await harness.sourceCall('conv-audit', 'thread/queue/add', {
        input: [{ type: 'text', text: 'queued during delete' }],
      }, signal)
      expect(added).toMatchObject({ queuedSubmission: { id: expect.any(String) } })
      expect(promptCalls).toHaveLength(0)
      gate.resolve()
      await expect(deleteP).rejects.toThrow('delete aborted')
      await vi.waitFor(() => expect(promptCalls).toHaveLength(1))
      expect(promptCalls[0]?.text).toBe('queued during delete')
    } finally {
      deletion.mockRestore()
      gate.resolve()
      await harness.close()
    }
  })
})
