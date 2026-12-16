import * as store from '../src/acp/adapters/antigravity/accounts.js'
import { describe, expect, it, vi } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import type { AcpClientLike } from '../src/acp/virtual-contract.js'

describe('AGY virtual harness', () => {
  it('bootstraps with the explicit login and binds that native ID without setting a new default', async () => {
    const select = vi.fn()
    let runningAs: string | undefined
    const accounts = {
      supported: () => true, accounts: () => ['a@example.com', 'b@example.com'],
      preferred: () => 'a@example.com', capture: () => runningAs, select,
      withAccount: async (email: string, run: (email: string) => Promise<unknown>) => {
        runningAs = email
        try { return await run(email) } finally { runningAs = undefined }
      },
    }
    const spy = vi.spyOn(store, 'sharedAgyAccounts').mockReturnValue(accounts as unknown as store.AgyAccounts)
    const createSession = vi.fn(async () => {
      expect(runningAs).toBe('b@example.com')
      return { sessionId: 'agy-fresh' }
    })
    const harness = new AcpVirtualHarness({ createSession } as unknown as AcpClientLike, { deviceId: 'host', name: 'host' }, 'antigravity')
    try {
      const signal = new AbortController().signal
      await expect(harness.sourceCreate('/repo', signal, 'missing@example.com')).rejects.toMatchObject({ code: 'invalid-params' })
      expect(createSession).not.toHaveBeenCalled()
      await harness.sourceCreate('/repo', signal, 'b@example.com')
      expect(select.mock.calls).toEqual([['b@example.com', 'agy-fresh']])
    } finally {
      spy.mockRestore()
      await harness.close()
    }
  })

  it('reconciles completed and cancelled native goals from transcript history', async () => {
    let historyRows: unknown[] = []

    const fakeClient: AcpClientLike = {
      createSession: vi.fn(async (cwd) => ({ sessionId: 'agy-goal-1', cwd })),
      prompt: vi.fn(),
      cancel: vi.fn(async () => ({ cancelled: true })),
      listDirectory: vi.fn(async () => ({ path: '/repo', entries: [] })),
      loadSessionHistory: vi.fn(async () => historyRows),
      openStream: vi.fn(async () => ({ close: async () => undefined })),
      respond: vi.fn(async () => ({ resolved: true })),
    }

    const harness = new AcpVirtualHarness(fakeClient, { deviceId: 'host-1', name: 'host' }, 'antigravity')
    try {
      const created = await harness.sourceCreate('/repo', new AbortController().signal)
      const signal = new AbortController().signal

      // Hydrating from native transcript with `/goal From CLI` reconciles local cache to native transcript SSOT
      historyRows = [
        { type: 'event', event: { seq: 1, type: 'user/message', time: 1000, data: { content: [{ type: 'text', text: '/goal From CLI' }] } } },
        { type: 'event', event: { seq: 2, type: 'assistant/message', time: 2000, data: { message: { content: [{ type: 'text', text: 'All done <!-- GOAL_COMPLETE -->' }] } } } },
      ]
      await harness.sourceSnapshot(created.nativeId)
      expect(await harness.sourceCall(created.nativeId, 'thread/goal/get', {}, signal)).toMatchObject({
        goal: { objective: 'From CLI', status: 'complete' },
      })

      // Hydrating from native transcript with GOAL_CANCELLED clears local cache
      historyRows = [
        ...historyRows,
        { type: 'event', event: { seq: 3, type: 'user/message', time: 3000, data: { content: [{ type: 'text', text: '/goal Aborted' }] } } },
        { type: 'event', event: { seq: 4, type: 'assistant/message', time: 4000, data: { message: { content: [{ type: 'text', text: 'Cancelled <!-- GOAL_CANCELLED -->' }] } } } },
      ]
      await harness.sourceSnapshot(created.nativeId)
      expect(await harness.sourceCall(created.nativeId, 'thread/goal/get', {}, signal)).toEqual({ goal: null })
    } finally {
      await harness.close()
    }
  })
})
