import { describe, it, expect, vi } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'

function fixture() {
  let receive: ((frame: AgentAcpFrameData) => void) | undefined
  const history = vi.fn(async (): Promise<unknown[]> => [])
  const cancel = vi.fn(async () => ({ cancelled: true }))
  const call = vi.fn(async (method: string, _params: unknown): Promise<Record<string, unknown>> => {
    if (method === 'session/prompt') return { accepted: true, runtimeState: { phase: 'running', turnId: 'native-step-1' } }
    if (method === 'session/cancel') return { cancelled: true }
    if (method === 'dsh/sessionHistory') return { events: await history() }
    if (method === 'dsh/sessionResolve') return { found: true, cwd: '/repo', runtimeState: { phase: 'idle' } }
    throw new Error('Unexpected backend method: ' + method)
  })
  const harness = new AcpVirtualHarness({
    isDirectHostClient: true,
    createSession: async () => ({ sessionId: 'terminal-test' }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'terminal-test', title: 'Terminal', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: history,
    openStream: async (_id, onFrame) => { receive = onFrame; return { close: async () => {} } },
    prompt: async () => { throw new Error('Old prompt path reached') }, cancel,
    listDirectory: async () => ({}), respond: async () => ({}), call,
  }, { deviceId: 'test-host', name: 'Test' }, 'antigravity')
  const state = (phase: string) => receive?.({ frame: { method: 'session/update', params: {
    sessionId: 'terminal-test', update: { sessionUpdate: 'terminal_state', phase },
  } } } as AgentAcpFrameData)
  const changed = () => receive?.({ frame: { method: 'session/update', params: {
    sessionId: 'terminal-test', update: { sessionUpdate: 'transcript_changed' },
  } } } as AgentAcpFrameData)
  return { harness, call, history, cancel, state, changed, signal: new AbortController().signal }
}

describe('terminal-owned Antigravity control', () => {
  it('submits once without reading history or entering a backend queue', async () => {
    const f = fixture()
    try {
      const [session] = await f.harness.sourceCatalog()
      expect(session).toMatchObject({ queueOwner: 'client', imageDelivery: 'remote-path', readonly: false })
      const result = await f.harness.sourceCall('terminal-test', 'session/prompt', {
        content: [{ type: 'text', text: 'hello' }], requestId: 'one',
      }, f.signal)
      expect(result).toMatchObject({ accepted: true, queued: false })
      expect(f.history).not.toHaveBeenCalled()
      expect(f.call.mock.calls.filter(([m]) => m === 'session/prompt')).toHaveLength(1)
      expect(f.call.mock.calls.some(([m]) => m.startsWith('dsh/executor'))).toBe(false)
      expect((await f.harness.sourceCatalog())[0].running).toBe(true)
      f.state('idle')
      expect((await f.harness.sourceCatalog())[0].running).toBe(false)
    } finally { await f.harness.close() }
  })

  it('reads the native first-turn snapshot after Enter, including the interval before the first event is written', async () => {
    const f = fixture()
    try {
      await f.harness.sourceCatalog()
      await f.harness.sourceCall('terminal-test', 'session/prompt', { content: [{ type: 'text', text: 'hello' }] }, f.signal)
      const running = { phase: 'running', turnId: 'native-step-1' }
      let notifyDuringResolve = false
      f.call.mockImplementation(async method => {
        if (method === 'dsh/sessionHistory') return { events: await f.history() }
        if (method === 'dsh/sessionResolve') {
          if (notifyDuringResolve) { notifyDuringResolve = false; f.changed() }
          return { found: true, cwd: '/repo', runtimeState: running }
        }
        throw new Error('Unexpected backend method: ' + method)
      })
      const unavailable = Object.assign(new Error('Native history unavailable'), { code: 'HISTORY_UNAVAILABLE' })
      f.history.mockRejectedValueOnce(unavailable)
      await expect(f.harness.sourceSnapshot('terminal-test')).rejects.toBe(unavailable)
      f.call.mockResolvedValueOnce({ found: false })
      await expect(f.harness.sourceSnapshot('terminal-test')).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
      notifyDuringResolve = true
      const blank = await f.harness.sourceSnapshot('terminal-test')
      expect(blank).toMatchObject({ running: true, entries: [] })
      const user = { type: 'event', event: { type: 'user/message', seq: 1, time: Date.now(), surfaceOp: 'append',
        data: { role: 'user', id: 'first', content: [{ type: 'text', text: 'hello' }] } } }
      let finishHistory!: (rows: unknown[]) => void
      const pendingHistory = new Promise<unknown[]>(resolve => { finishHistory = resolve })
      f.history.mockReturnValueOnce(pendingHistory)
      const pendingRead = f.harness.sourceSnapshot('terminal-test')
      expect(await f.harness.sourceSnapshot('terminal-test')).toMatchObject({ entries: [] })
      finishHistory([user])
      const first = await pendingRead
      expect(first.entries).toEqual(expect.arrayContaining([expect.objectContaining({ event: expect.objectContaining({ type: 'user/message' }) })]))
    } finally { await f.harness.close() }
  })

  it('refuses retired queue calls without manufacturing an empty source queue', async () => {
    const f = fixture()
    try {
      await f.harness.sourceCatalog()
      for (const method of ['thread/queue/list','thread/queue/add','hhpi/queue/steer']) {
        await expect(f.harness.sourceCall('terminal-test', method, {}, f.signal)).rejects.toMatchObject({ code: 'METHOD_NOT_SUPPORTED' })
      }
      expect(f.call.mock.calls.some(([m]) => m.startsWith('dsh/executor'))).toBe(false)
    } finally { await f.harness.close() }
  })

  it('does not guess idle from an unreadable screen and forwards cancel once', async () => {
    const f = fixture()
    try {
      await f.harness.sourceCatalog()
      await f.harness.sourceCall('terminal-test', 'session/prompt', { content: [{ type: 'text', text: 'hello' }] }, f.signal)
      f.state('unknown')
      expect((await f.harness.sourceCatalog())[0].running).toBe(true)
      await f.harness.sourceCall('terminal-test', 'session/cancel', { turnId: 'native-step-1' }, f.signal)
      expect(f.call).toHaveBeenCalledWith('session/cancel', { sessionId: 'terminal-test', expectedTurnId: 'native-step-1' }, f.signal)
      expect(f.cancel).not.toHaveBeenCalled()
      expect(f.call.mock.calls.some(([m]) => m.startsWith('dsh/executor'))).toBe(false)
    } finally { await f.harness.close() }
  })

  it('keeps steer and cancel enabled while an Antigravity turn awaits its SQLite turnId', async () => {
    const f = fixture()
    try {
      await f.harness.sourceCatalog()
      f.call.mockResolvedValueOnce({ accepted: true, runtimeState: { phase: 'running', turnIdentityPending: true } })
      await f.harness.sourceCall('terminal-test', 'session/prompt', { content: [{ type: 'text', text: 'hello' }] }, f.signal)
      const [running] = await f.harness.sourceCatalog()
      expect(running.running).toBe(true)
      expect(running.activeTurnId).toBeNull()
      expect(running.steerSupported).toBe(true)
      await f.harness.sourceCall('terminal-test', 'session/cancel', {}, f.signal)
      expect(f.call).toHaveBeenCalledWith('session/cancel', { sessionId: 'terminal-test' }, f.signal)
    } finally { await f.harness.close() }
  })

  it('closes live tmux pane before deleting transcript on thread/delete and avoids double mode switch on settings update', async () => {
    const f = fixture()
    try {
      await f.harness.sourceCatalog()
      f.call.mockImplementation(async (method: string) => {
        if (method === 'dsh/sessionHistory') return { events: await f.history() }
        if (method === 'session/set_mode') return { mode: 'plan', appliedMode: 'plan' }
        if (method === 'session/close') return { closed: true }
        return { accepted: true }
      })
      await f.harness.sourceCall('terminal-test', 'thread/settings/update', {
        threadId: 'terminal-test', permissions: 'read-only',
      }, f.signal)
      expect(f.call.mock.calls.filter(([m]) => m === 'session/set_mode')).toHaveLength(1)
      expect(f.call.mock.calls.filter(([m]) => m === 'dsh/selectPermission')).toHaveLength(0)

      await f.harness.sourceCall('terminal-test', 'thread/delete', { threadId: 'terminal-test' }, f.signal)
      expect(f.call.mock.calls.some(([m]) => m === 'session/close')).toBe(true)
    } finally { await f.harness.close() }
  })
})
