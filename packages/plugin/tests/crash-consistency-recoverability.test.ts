import { describe, expect, it, vi } from 'vitest'
import { mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import { AcpDurableStateStore } from '../src/acp/virtual-state-machine.js'
import type { AcpClientLike } from '../src/acp/virtual-contract.js'

describe('Crash Consistency & Recoverability (Spec C1 & C2)', () => {
  it('C1: auxiliary projection crash in reconcileAntigravityNativeGoal is isolated without bricking session reads and self-heals on next healthy read', async () => {
    const historyRows = [
      { type: 'event', event: { seq: 1, type: 'user/message', time: 1000, data: { content: [{ type: 'text', text: '/goal Verify crash isolation' }] } } },
      { type: 'event', event: { seq: 2, type: 'assistant/message', time: 2000, data: { message: { content: [{ type: 'text', text: 'Working <!-- GOAL_COMPLETE -->' }] } } } },
    ]
    const fakeClient: AcpClientLike = {
      call: vi.fn(async () => ({})),
      createSession: vi.fn(async (cwd) => ({ sessionId: 'agy-c1-1', cwd })),
      prompt: vi.fn(async () => ({ accepted: true })),
      cancel: vi.fn(async () => ({ cancelled: true })),
      listDirectory: vi.fn(async () => ({ path: '/repo', entries: [] })),
      loadSessionHistory: vi.fn(async () => historyRows),
      openStream: vi.fn(async () => ({ close: async () => undefined })),
      respond: vi.fn(async () => ({ resolved: true })),
    }

    const harness = new AcpVirtualHarness(fakeClient, { deviceId: 'host-1', name: 'host' }, 'antigravity')
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => undefined)
    try {
      const created = await harness.sourceCreate('/repo', new AbortController().signal)
      const original = (harness as unknown as { reconcileAntigravityNativeGoal: (s: unknown) => void }).reconcileAntigravityNativeGoal
      let shouldCrash = true
      ;(harness as unknown as { reconcileAntigravityNativeGoal: (s: unknown) => void }).reconcileAntigravityNativeGoal = function (session: unknown) {
        if (shouldCrash) throw new ReferenceError('simulated auxiliary goal crash')
        return original.call(this, session)
      }

      // Fault phase: auxiliary projection throws ReferenceError, yet core snapshot MUST succeed consistently.
      const snapDuringFault = await harness.sourceSnapshot(created.nativeId)
      expect(snapDuringFault.entries?.length).toBe(2)
      expect(warnSpy).toHaveBeenCalled()
      const internalSession = [...(harness as unknown as { sessions: Map<string, { auxiliaryFaults?: Record<string, { errorName: string }> }> })
        .sessions.values()][0]
      expect(internalSession?.auxiliaryFaults?.reconcileAntigravityNativeGoal?.errorName).toBe('ReferenceError')

      // Recovery phase: next healthy pass clears recorded fault and reconciles native goal cleanly.
      shouldCrash = false
      const snapRecovered = await harness.sourceSnapshot(created.nativeId)
      expect(snapRecovered.entries?.length).toBe(2)
      expect(internalSession?.auxiliaryFaults).toBeUndefined()
      const goal = await harness.sourceCall(created.nativeId, 'thread/goal/get', {}, new AbortController().signal)
      expect(goal).toMatchObject({ goal: { objective: 'Verify crash isolation', status: 'complete' } })
    } finally {
      warnSpy.mockRestore()
      await harness.close()
    }
  })

  it('C2: AcpDurableStateStore quarantines corrupt persisted JSON on load and self-heals on subsequent atomic save', () => {
    const dir = mkdtempSync(join(tmpdir(), 'c2-durable-'))
    try {
      const filePath = join(dir, 'acp-state.json')
      writeFileSync(filePath, '{"version":1,"sessions":{"broken":', 'utf8')
      const store = new AcpDurableStateStore(filePath)

      expect(store.load()).toBeUndefined()
      const filesAfterQuarantine = readdirSync(dir)
      expect(filesAfterQuarantine.some(f => f.startsWith('acp-state.json.corrupt-'))).toBe(true)

      store.save({
        version: 1,
        archivedSessionIds: ['s-1'],
        sessions: { 's-1': { cwd: '/repo', customTitle: 'Recovered Title' } },
      })
      const reloaded = new AcpDurableStateStore(filePath).load()
      expect(reloaded?.archivedSessionIds).toEqual(['s-1'])
      expect(reloaded?.sessions['s-1']?.customTitle).toBe('Recovered Title')
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it('C7: upstream prompt_failed error survives disk USER_INPUT hydration and host restart without degrading into silent system-aborted 0s turn', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'c7-turn-error-'))
    const durablePath = join(dir, 'acp-durable-state.json')
    try {
      let onFrameRef: ((frame: { streamId: string; frame: unknown }) => void) | undefined
      const baseTime = Date.now()
      let catalogUpdatedAt = baseTime
      let diskRows: Array<{ type: 'event'; event: Record<string, unknown> }> = [
        { type: 'event', event: { seq: 0, type: 'turn/start', time: baseTime - 10_000, data: { turn: 1 } } },
        { type: 'event', event: { seq: 1, type: 'step/start', time: baseTime - 10_000, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 2, type: 'user/message', time: baseTime - 10_000, data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'first prompt' }] } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: baseTime - 9_000, data: { message: { content: [{ type: 'text', text: 'first reply' }] } } } },
        { type: 'event', event: { seq: 4, type: 'step/end', time: baseTime - 9_000, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 5, type: 'turn/end', time: baseTime - 9_000, data: { turn: 1, reason: { kind: 'completed' } } } },
      ]
      const makeClient = (): AcpClientLike => ({
        createSession: vi.fn(async (cwd) => ({ sessionId: 'claude-c7-1', cwd })),
        listWorkspaces: vi.fn(async () => [{ path: '/repo', title: 'Repo', sessionCount: 1 }]),
        listSessions: vi.fn(async () => [{ conversationId: 'claude-c7-1', cwd: '/repo', title: 'C7 Test', createdAt: baseTime - 10_000, updatedAt: catalogUpdatedAt }]),
        prompt: vi.fn(async () => ({ accepted: true })),
        cancel: vi.fn(async () => ({ cancelled: true })),
        listDirectory: vi.fn(async () => ({ path: '/repo', entries: [] })),
        loadSessionHistory: vi.fn(async () => diskRows as never),
        openStream: vi.fn(async (_sid, onFrame) => {
          onFrameRef = onFrame as never
          return { close: async () => undefined }
        }),
        respond: vi.fn(async () => ({ resolved: true })),
      })

      const quotaMsg = 'RESOURCE_EXHAUSTED (code 429): Third-party quota reached. Please switch to Gemini models.'
      const harness1 = new AcpVirtualHarness(makeClient(), { deviceId: 'host-1', name: 'host' }, 'claude', undefined, undefined, durablePath)
      try {
        await harness1.sourceCatalog()
        await harness1.sourceSnapshot('claude-c7-1')
        await harness1.sourceCall('claude-c7-1', 'turn/start', { input: [{ type: 'text', text: 'continue' }] }, new AbortController().signal)

        // Simulate upstream 429 failure after USER_INPUT already landed on disk without an ERROR step.
        onFrameRef?.({
          streamId: 's1',
          frame: {
            method: 'session/update',
            params: {
              sessionId: 'claude-c7-1',
              update: { sessionUpdate: 'prompt_failed', code: 'CLAUDE_UPSTREAM_ERROR', message: quotaMsg },
            },
          },
        })
        const promptTime = Date.now()
        diskRows = [
          ...diskRows,
          { type: 'event', event: { seq: 6, type: 'turn/start', time: promptTime, data: { turn: 2 } } },
          { type: 'event', event: { seq: 7, type: 'step/start', time: promptTime, data: { turn: 2, step: 1 } } },
          { type: 'event', event: { seq: 8, type: 'user/message', time: promptTime, data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'continue' }] } } },
          { type: 'event', event: { seq: 9, type: 'step/end', time: promptTime, data: { turn: 2, step: 1 } } },
          { type: 'event', event: { seq: 10, type: 'turn/end', time: promptTime, data: { turn: 2, reason: { kind: 'aborted', reason: { kind: 'system' } } } } },
        ]

        // Same process snapshot after disk USER_INPUT growth MUST preserve real 429 error (not silent aborted/system).
        const snap1 = await harness1.sourceSnapshot('claude-c7-1')
        expect(snap1.entries?.at(-1)?.event).toMatchObject({
          type: 'turn/end',
          data: { reason: { kind: 'error', error: { code: 'CLAUDE_UPSTREAM_ERROR', message: quotaMsg } } },
        })
      } finally {
        await harness1.close()
      }

      // Simulate full Host/Runner restart reading the same durable state file + disk transcript.
      const harness2 = new AcpVirtualHarness(makeClient(), { deviceId: 'host-1', name: 'host' }, 'claude', undefined, undefined, durablePath)
      try {
        await harness2.sourceCatalog()
        const snapAfterRestart = await harness2.sourceSnapshot('claude-c7-1')
        expect(snapAfterRestart.entries?.at(-1)?.event).toMatchObject({
          type: 'turn/end',
          data: { reason: { kind: 'error', error: { code: 'CLAUDE_UPSTREAM_ERROR', message: quotaMsg } } },
        })

        // Recovery: once a subsequent turn produces an assistant reply, durable lastTurnError clears cleanly.
        const recoveryTime = Date.now() + 10_000
        catalogUpdatedAt = recoveryTime + 1_000
        diskRows = [
          ...diskRows,
          { type: 'event', event: { seq: 11, type: 'turn/start', time: recoveryTime, data: { turn: 3 } } },
          { type: 'event', event: { seq: 12, type: 'step/start', time: recoveryTime, data: { turn: 3, step: 1 } } },
          { type: 'event', event: { seq: 13, type: 'user/message', time: recoveryTime, data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'switched to gemini' }] } } },
          { type: 'event', event: { seq: 14, type: 'assistant/message', time: catalogUpdatedAt, data: { message: { content: [{ type: 'text', text: 'Back online!' }] } } } },
          { type: 'event', event: { seq: 15, type: 'step/end', time: catalogUpdatedAt, data: { turn: 3, step: 1 } } },
          { type: 'event', event: { seq: 16, type: 'turn/end', time: catalogUpdatedAt, data: { turn: 3, reason: { kind: 'completed' } } } },
        ]
        await harness2.sourceCatalog()
        const snapRecovered = await harness2.sourceSnapshot('claude-c7-1')
        expect(snapRecovered.entries?.at(-1)?.event).toMatchObject({
          type: 'turn/end',
          data: { reason: { kind: 'completed' } },
        })
      } finally {
        await harness2.close()
      }
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })
})
