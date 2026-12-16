import { createRpcRequest, type AgentAcpFrameData } from '@dsh-remote/protocol'
import { describe, expect, it, vi } from 'vitest'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import type { AcpClientLike } from '../src/acp/virtual-contract.js'
import { resolveConfig } from '../src/config.js'
import type { ControlResult } from '../src/control-result.js'
import { PluginControlRuntime } from '../src/control-runtime.js'
import { RpcRouter } from '../src/rpc-router.js'

const signal = new AbortController().signal

function sessionFixture(client: Partial<AcpClientLike> = {}) {
  let onFrame!: (frame: AgentAcpFrameData) => void
  const prompt = vi.fn(async () => ({ accepted: true }))
  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'saved' }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'saved', title: 'Session', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [],
    openStream: async (_id, handler) => {
      onFrame = handler
      return { close: async () => {} }
    },
    prompt,
    cancel: async () => { throw new Error('cancel failed') },
    respond: async () => ({}),
    listDirectory: async () => ({}),
    ...client,
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  const call = (method: string, args = {}) => harness.sourceCall('saved', method, args, signal)
  return { harness, call, prompt, emit: (frame: unknown) => onFrame(frame as AgentAcpFrameData) }
}

describe('plugin lifecycle regressions', () => {
  it('releases a running turn when cancellation fails and accepts the next prompt', async () => {
    const { harness, call, prompt } = sessionFixture()
    try {
      const input = { content: [{ type: 'text', text: 'hello' }] }
      await call('session/prompt', input)
      expect((await harness.sourceSnapshot('saved')).running).toBe(true)
      await expect(call('session/cancel')).rejects.toThrow('cancel failed')
      expect((await harness.sourceSnapshot('saved')).running).toBe(false)
      await call('session/prompt', input)
      expect(prompt).toHaveBeenCalledTimes(2)
    } finally { await harness.close() }
  })

  it('ignores malformed frames delivered to a live follow', async () => {
    const { harness, call, emit } = sessionFixture()
    try {
      await call('session/prompt', { content: [{ type: 'text', text: 'hello' }] })
      for (const frame of [null, {}, { frame: null }]) expect(() => emit(frame)).not.toThrow()
      expect((await harness.sourceSnapshot('saved')).running).toBe(true)
    } finally { await harness.close() }
  })

  it('rejects blank titles and reports the image count before parsing image data', async () => {
    const { harness, call, prompt } = sessionFixture()
    try {
      await expect(call('session/rename', { title: '   ' })).rejects.toThrow('A Session title is required.')
      await expect(call('session/prompt', { content: Array(11).fill({ type: 'image' }) }))
        .rejects.toThrow('At most 10 image attachments are supported per prompt.')
      expect(prompt).not.toHaveBeenCalled()
    } finally { await harness.close() }
  })

  it('evicts the oldest history image when the attachment cache fills', async () => {
    const content = Array.from({ length: 65 }, (_, i) => ({
      type: 'image', attachment: { attachmentId: `agy-image:${i}` }, data: 'aA==',
    }))
    const { call, harness } = sessionFixture({
      loadSessionHistory: async () => [{ type: 'event', event: { seq: 0, time: 1000, type: 'user/message', data: { content } } }],
    })
    try {
      await expect(call('session/attachment', { attachmentId: 'agy-image:0' })).rejects.toThrow('expired')
      await expect(call('session/attachment', { attachmentId: 'agy-image:1' })).resolves.toMatchObject({ data: 'aA==' })
    } finally { await harness.close() }
  })

  it('drains a queued prompt after a failed history mutation releases the session', async () => {
    const started = Promise.withResolvers<void>()
    const diskRead = Promise.withResolvers<void>()
    const { call, harness, prompt } = sessionFixture()
    try {
      await harness.sourceCatalog()
      vi.spyOn(harness as unknown as { hydrateSession(): Promise<void> }, 'hydrateSession')
        .mockImplementationOnce(() => {
          started.resolve()
          return diskRead.promise
        })
      const deleting = call('thread/delete')
      const failed = expect(deleting).rejects.toThrow('history read failed')
      await started.promise
      await call('thread/queue/add', { input: [{ type: 'text', text: 'queued' }] })
      expect(prompt).not.toHaveBeenCalled()
      diskRead.reject(new Error('history read failed'))
      await failed
      await vi.waitFor(() => expect(prompt).toHaveBeenCalledOnce())
    } finally {
      diskRead.reject(new Error('history read failed'))
      await harness.close()
    }
  })

  it('creates a fresh Web source after closing peer streams', async () => {
    const first = { call: vi.fn(async () => 1), close: vi.fn() }
    const second = { call: vi.fn(async () => 2), close: vi.fn() }
    const factory = vi.fn().mockReturnValueOnce(first).mockReturnValueOnce(second)
    const router = new RpcRouter(undefined, undefined, undefined, undefined, factory)
    const request = () => createRpcRequest('harness.web.call', { op: 'read', id: 'browser' })
    expect(await router.handle(request())).toMatchObject({ payload: { result: 1 } })
    await router.closePeerStreams()
    expect(first.close).toHaveBeenCalledOnce()
    expect(await router.handle(request())).toMatchObject({ payload: { result: 2 } })
    await router.closePeerStreams()
  })

  it('answers a status request that arrived during a failing server switch', async () => {
    const gate = Promise.withResolvers<never>()
    const settings = { get: () => ({}), replace: async () => {} }
    const runtime = new PluginControlRuntime(resolveConfig({}), '.', settings, undefined, undefined, () => gate.promise)
    let handle!: (endpoint: string, payload: unknown, signal: AbortSignal) => Promise<ControlResult<unknown>>
    const dispose = runtime.register({ rpc: { handle: (_channel, handler) => {
      handle = handler
      return async () => {}
    } } })
    try {
      const switching = handle('settings.server.set', { serverUrl: 'https://example.org' }, signal)
      const status = handle('status', {}, signal)
      gate.reject(new Error('switch failed'))
      expect(await switching).toMatchObject({ ok: false })
      expect(await status).toMatchObject({ ok: true, value: { available: false, startupError: expect.any(Object) } })
    } finally { await dispose() }
  })
})
