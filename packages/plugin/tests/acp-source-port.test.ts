import { expect, it, vi } from 'vitest'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

it('source discovery is read-only, source controls retain identity, and history errors remain errors', async () => {
  const createSession = vi.fn(async (cwd: string) => ({ sessionId: 'new-session', cwd }))
  const loadSessionHistory = vi.fn(async () => [{ type: 'event', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } }])
  const sessionModels = vi.fn(async () => ({ current: { provider: 'antigravity', model: 'flash' }, routable: true,
    groups: [{ id: 'antigravity', name: 'Antigravity', models: [{ id: 'flash', name: 'Flash' }] }], failures: [] }))
  const client = { createSession, loadSessionHistory, sessionModels,
    listWorkspaces: async () => [{ path: '/repo' }, { path: '/empty' }],
    listSessions: async (cwd: string) => cwd === '/repo' ? [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }] : [],
    prompt: async () => ({ accepted: true }), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }
  const facade = new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try {
    expect(await facade.sourceCatalog()).toMatchObject([{ nativeId: 'original', cwd: '/repo' }])
    expect(createSession).not.toHaveBeenCalled()
    expect(await facade.sourceCall('original', 'session/models', {}, new AbortController().signal)).toMatchObject({ current: { model: 'flash' } })
    expect(sessionModels).toHaveBeenCalledWith('original', 'antigravity')
    expect(loadSessionHistory).not.toHaveBeenCalled()
    expect((await facade.sourceCreate('/empty', new AbortController().signal)).nativeId).toBe('new-session')
    expect(createSession).toHaveBeenCalledTimes(1)
    await expect(facade.sourceSnapshot('not-owned')).rejects.toThrow('not found')
  } finally { await facade.close() }
  loadSessionHistory.mockRejectedValue(new Error('HISTORY_UNAVAILABLE'))
  const failed = new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try { await expect(failed.sourceSnapshot('original')).rejects.toThrow('HISTORY_UNAVAILABLE') }
  finally { await failed.close() }
})

it('model calls do not hydrate history or expose an unknown host selection', async () => {
  const loadSessionHistory = vi.fn(async () => { throw new Error('history should not be loaded') })
  const sessionModels = vi.fn(async () => ({ current: { provider: 'antigravity', model: 'host-settings' }, routable: true,
    groups: [{ id: 'antigravity', name: 'Antigravity', models: [{ id: 'flash', name: 'Flash' }] }], failures: [] }))
  const selectModel = vi.fn(async (_id: string, _backend: string, selection: { provider: string; model: string }) => selection)
  const facade = new AcpVirtualHarness({ loadSessionHistory, sessionModels, selectModel, createSession: async (cwd: string) => ({ sessionId: 'new', cwd }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }],
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  const clone = vi.spyOn(globalThis, 'structuredClone')
  try {
    await facade.sourceCall('original', 'session/models', {}, new AbortController().signal)
    expect(loadSessionHistory).not.toHaveBeenCalled()
    expect(clone).not.toHaveBeenCalled()
    expect((await facade.sourceCatalog())[0]?.selection).toBeUndefined()
    await facade.sourceCall('original', 'session/selectModel', { provider: 'antigravity', model: 'flash' }, new AbortController().signal)
    expect(loadSessionHistory).not.toHaveBeenCalled()
    expect((await facade.sourceCatalog())[0]?.selection).toMatchObject({ model: 'flash' })
    await expect(facade.sourceCall('missing', 'session/models', {}, new AbortController().signal)).rejects.toThrow('not found')
  } finally { clone.mockRestore(); await facade.close() }
})

it('caps large catalogs and discovers workspaces with bounded concurrency', async () => {
  let active = 0, maximum = 0
  const facade = new AcpVirtualHarness({
    createSession: async (cwd: string) => ({ sessionId: 'new', cwd }),
    listWorkspaces: async () => Array.from({ length: 6 }, (_, i) => ({ path: `/repo${i}` })),
    listSessions: async (cwd: string) => {
      active++; maximum = Math.max(maximum, active)
      await new Promise(resolve => setTimeout(resolve, 5))
      active--
      return cwd === '/repo0' ? Array.from({ length: 10001 }, (_, i) => ({ conversationId: `id${i}`, title: `Session ${i}`, createdAt: i, updatedAt: i })) : []
    },
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try {
    const sessions = await facade.sourceCatalog()
    expect(sessions).toHaveLength(10000)
    expect(maximum).toBe(4)
  } finally { await facade.close() }
}, 30000)

it.each(['drain', 'cancel', 'failed', 'dispatch rejection', 'close'] as const)(
  'keeps source prompt receipts on their own turns on %s', async scenario => {
    let opens = 0
    let receive!: (frame: AgentAcpFrameData) => void
    const loadSessionHistory = vi.fn(async () => [])
    const prompt = vi.fn(async (_id: string, text: string) => {
      if (scenario === 'dispatch rejection' && text === 'two') throw new Error('RPC closed')
      return { accepted: true }
    })
    const facade = new AcpVirtualHarness({
      prompt, loadSessionHistory,
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }],
      createSession: async (cwd: string) => ({ sessionId: 'original', cwd }),
      cancel: async () => ({}), respond: async () => ({}), listDirectory: async () => ({}),
      openStream: async (_id, handler) => { opens++; receive = handler; return { close: async () => undefined } },
    }, { deviceId: 'host', name: 'Host' }, 'antigravity')
    const signal = new AbortController().signal
    const snapshot = () => facade.sourceSnapshot('original')
    const update = (value: Record<string, unknown>) => receive({
      streamId: 'test', frame: { method: 'session/update', params: { sessionId: 'original', update: value } },
    })
    const eventStream = await facade.open('$events', {}, signal)
    const statuses = (async () => {
      const values: boolean[] = []
      for await (const frame of eventStream) {
        const event = frame as { event?: string; args?: [string, boolean] }
        if (event.event === 'api-session/status' && event.args) values.push(event.args[1])
      }
      return values
    })()
    const send = (text: string, requestId: string) => facade.sourceCall('original', 'session/prompt',
      { requestId, content: [{ type: 'text', text }] }, signal)
    const finish = () => update({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })
    const order = (entries: Awaited<ReturnType<typeof snapshot>>['entries']) => entries.map(({ event }) => {
      const data = event.data as { turn?: number; source?: { rpcId?: string } }
      return [event.type, data.source?.rpcId ?? data.turn]
    })
    try {
      expect(await send('one', 'req-1')).toEqual({ accepted: true })
      const request = { address: { kind: 'session', sessionId: 'acp:original' } }
      const views = await Promise.all([1, 2].map(() => facade.open('session/follow', { args: { request } }, signal)))
      expect(opens).toBe(1)
      const readers = views.map(view => view[Symbol.asyncIterator]())
      for (const reader of readers) expect((await reader.next()).value).toMatchObject({ type: 'snapshot' })
      update({ sessionUpdate: 'agent_thought_chunk', text: 'planning' })
      for (const reader of readers) expect((await reader.next()).value).toMatchObject({ type: 'assistant-stream', frame: { type: 'start' } })
      update({ sessionUpdate: 'agent_message_chunk', text: 'reply one' })
      loadSessionHistory.mockClear()
      expect(await send('two', 'req-2')).toEqual({ accepted: true, queued: true })
      expect(await send('three', 'req-3')).toEqual({ accepted: true, queued: true })
      update({ sessionUpdate: 'tool_call', toolCallId: 'call', status: 'in_progress' })
      const first = await snapshot()
      expect(order(first.entries)).toEqual([['turn/start', 1], ['step/start', 1], ['user/message', 'req-1'], ['assistant/message', 1], ['tool/call', 1]])
      expect(first.entries.find(row => row.event.type === 'assistant/message')?.event.data).toMatchObject({
        message: { content: [{ type: 'reasoning', text: 'planning' }, { type: 'text', text: 'reply one' }] },
      })
      expect(first.running).toBe(true)
      expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one'])

      if (scenario === 'cancel') await facade.sourceCall('original', 'session/cancel', {}, signal)
      if (scenario === 'close') await facade.close()
      if (scenario === 'failed') update({ sessionUpdate: 'prompt_failed' })
      else finish()

      if (scenario === 'drain') {
        const second = await snapshot()
        expect(second.running).toBe(true)
        expect(order(second.entries.slice(first.entries.length))).toEqual([
          ['step/end', 1], ['turn/end', 1], ['turn/start', 2], ['step/start', 2], ['user/message', 'req-2'],
        ])
        expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one', 'two'])
        finish()
        const third = await snapshot()
        expect(third.running).toBe(true)
        expect(order(third.entries.slice(second.entries.length))).toEqual([
          ['step/end', 2], ['turn/end', 2], ['turn/start', 3], ['step/start', 3], ['user/message', 'req-3'],
        ])
        expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one', 'two', 'three'])
        finish()
      } else if (scenario === 'dispatch rejection') {
        await vi.waitFor(async () => expect((await facade.sourceMetadata('original'))?.running).toBe(false))
        expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one', 'two'])
      } else {
        expect(prompt).toHaveBeenCalledTimes(1)
      }
      expect(loadSessionHistory).not.toHaveBeenCalled()
      if (scenario !== 'close') expect((await facade.sourceMetadata('original'))?.running).toBe(false)
    } finally { await facade.close() }
    if (scenario === 'drain' || scenario === 'dispatch rejection') expect(await statuses).toEqual([true, false])
  },
)

it.each(['success', 'prompt_failed', 'rejected dispatch'] as const)(
  'retains source prompt identities across repeated disk reads after %s', async scenario => {
    let receive!: (frame: AgentAcpFrameData) => void
    const diskUser = (seq: number, text: string) => Object.freeze({ type: 'event' as const, event: Object.freeze({
      seq, type: 'user/message', time: 99, data: Object.freeze({ role: 'user', content: [{ type: 'text', text }], source: Object.freeze({ kind: 'user' }) }),
    }) })
    const rows = [diskUser(0, 'same')]
    const facade = new AcpVirtualHarness({
      loadSessionHistory: async () => rows.slice(), createSession: async () => ({ sessionId: 's' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 's', title: 'Test', createdAt: 1, updatedAt: 2 }],
      prompt: async () => { if (scenario === 'rejected dispatch') throw new Error('dispatch failed'); return {} },
      cancel: async () => ({}), respond: async () => ({}), listDirectory: async () => ({}),
      openStream: async (_id, handler) => { receive = handler; return { close: async () => {} } },
    }, { deviceId: 'host', name: 'Host' }, 'antigravity')
    const snapshot = () => facade.sourceSnapshot('s')
    const ids = (entries: Awaited<ReturnType<typeof snapshot>>['entries']) => entries.filter(row => row.event.type === 'user/message')
      .map(row => (row.event.data as { source: { rpcId?: string } }).source.rpcId)
    const send = (requestId: string) => facade.sourceCall('s', 'session/prompt',
      { requestId, content: [{ type: 'text', text: ' same ' }] }, new AbortController().signal)
    const end = (sessionUpdate: string) => receive({ streamId: 'test', frame: { method: 'session/update',
      params: { sessionId: 's', update: { sessionUpdate, message: 'failed upstream' } } } })
    try {
      await snapshot()
      if (scenario === 'rejected dispatch') await expect(send('first')).rejects.toThrow('dispatch failed')
      else { await send('first'); end(scenario === 'success' ? 'prompt_completed' : 'prompt_failed') }
      if (scenario === 'success') {
        expect(ids((await snapshot()).entries)).toEqual([undefined])
        await send('second')
        end('prompt_completed')
        rows.push(diskUser(1, 'same'), diskUser(2, 'same'))
        for (let i = 0; i < 2; i++) expect(ids((await snapshot()).entries)).toEqual([undefined, 'first', 'second'])
        expect(rows[1]!.event.data.source).toEqual({ kind: 'user' })
      } else {
        for (let i = 0; i < 2; i++) {
          const result = await snapshot()
          expect(result.running).toBe(false)
          expect(ids(result.entries)).toEqual([undefined, 'first'])
          expect(result.entries.at(-1)?.event).toMatchObject({ type: 'turn/end', data: { reason: { kind: 'error' } } })
          expect(result.entries.map(row => row.event.seq)).toEqual(result.entries.map((_, index) => index))
        }
        rows.push(diskUser(1, 'same'))
        expect((await snapshot()).entries.map(row => row.event.type)).toEqual(['user/message', 'user/message'])
        expect(ids((await snapshot()).entries)).toEqual([undefined, 'first'])
      }
    } finally { await facade.close() }
  })
