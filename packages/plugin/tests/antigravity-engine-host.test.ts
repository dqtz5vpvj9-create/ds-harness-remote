import { afterEach, expect, it, vi } from 'vitest'
import { AntigravityEngineHost, type AntigravityClientFactory } from '../src/acp/antigravity-engine-host.js'
import type { AcpInboundHandler } from '../src/acp/adapters/acp-json-lines.js'
import * as transcript from '../src/acp/adapters/antigravity/transcript-loader.js'
import type { SafeLogger } from '../src/logging.js'

const hosts: AntigravityEngineHost[] = []
afterEach(async () => { for (const host of hosts.splice(0)) await host.close(); vi.restoreAllMocks() })
async function setup() {
  const handlers = new Set<AcpInboundHandler>()
  const release = vi.fn()
  const client = {
    start: vi.fn(async () => {}), close: vi.fn(async () => {}), isReady: () => true,
    call: vi.fn(async (_method: string, _params: unknown) => ({ accepted: true })),
    getSessionRuntimeState: vi.fn(async () => ({ phase: 'running' as const, runtimeEpoch: 'epoch', revision: 7, turnId: 'agy:sid:input:12', selection: { provider: 'antigravity' as const, model: 'carbon', reasoningEffort: 'high' }, options: [], pid: 11, paneId: '%1' })),
    observe: vi.fn(async () => release), respond: vi.fn(async () => {}),
    onInbound: (f: AcpInboundHandler) => { handlers.add(f); return () => { handlers.delete(f) } },
  } satisfies ReturnType<AntigravityClientFactory>
  const host = new AntigravityEngineHost({ enabled: true, backends: [{ id: 'antigravity', enabled: true, args: [], command: 'agy' }] },
    {} as SafeLogger, () => client)
  hosts.push(host)
  await host.start()
  return { host, client, handlers, release, direct: host.createDirectClient() }
}
it('preserves steer identity through the strict terminal schema', async () => {
  const { client, direct } = await setup()
  const request = { steer: true, expectedTurnId: 'agy:sid:input:1', operationId: 'op', prompt: [{ type: 'text', text: 'hello' }] }
  await direct.call!('session/prompt', { sessionId: 'acp:sid', ...request })
  expect(client.call.mock.calls).toEqual([['session/prompt', { sessionId: 'sid', ...request }, undefined, undefined]])
})

it('routes a prompt with native ID and operation identity, ignores supplied cwd, and propagates uncertain delivery once', async () => {
  const { client, direct } = await setup()
  client.call.mockRejectedValue(new Error('unconfirmed'))
  const prompt = [{ type: 'text', text: 'hello' }]
  await expect(direct.call!('session/prompt', { sessionId: 'acp:sid', cwd: '/other', prompt, operationId: 'op' })).rejects.toThrow('unconfirmed')
  expect(client.call.mock.calls).toEqual([['session/prompt', { sessionId: 'sid', prompt, operationId: 'op' }, undefined, undefined]])
})
it('resolves native metadata and reads paged Desktop history without opening a pane', async () => {
  const { client, direct } = await setup()
  const row = { conversationId: 'sid', source: 'desktop' as const, cwd: process.cwd(), title: 'Session', createdAt: 1, updatedAt: 2 }
  vi.spyOn(transcript, 'resolveAntigravityBlankSession').mockResolvedValue(row)
  vi.spyOn(transcript, 'isUninitializedAntigravityTranscript').mockResolvedValue(false)
  const read = vi.spyOn(transcript, 'loadTranscriptEventsSlice').mockResolvedValue({
    entries: [], baseOffset: 2, paged: true, hasMore: true, totalLength: 5, settledCount: 4, inFlight: false,
  } as Awaited<ReturnType<typeof transcript.loadTranscriptEventsSlice>>)
  await expect(direct.call!('dsh/sessionResolve', { sessionId: 'acp:sid' })).resolves.toMatchObject({ found: true, ...row, readOnly: true, inputControl: 'terminal', blank: false })
  const options = { beforeSeq: 4, throughSeq: 3, limit: 2, knownSettledCount: 2, operationBindings: { user: 'op' } }
  await expect(direct.call!('dsh/sessionHistory', { sessionId: 'acp:sid', ...options })).resolves.toMatchObject({ baseOffset: 2, hasMore: true, paged: true })
  expect(read).toHaveBeenCalledWith('sid', 'acp:sid', undefined, { ...options, immutableEntries: true, omitImageData: true })
  expect(client.getSessionRuntimeState).not.toHaveBeenCalled()
  expect(client.call).not.toHaveBeenCalled()
  vi.mocked(transcript.resolveAntigravityBlankSession).mockResolvedValue({ ...row, source: 'cli' })
  await expect(direct.call!('dsh/sessionResolve', { sessionId: 'sid' })).resolves.toMatchObject({ readOnly: false, runtimeState: { phase: 'running', runtimeEpoch: 'epoch', revision: 7, turnId: 'agy:sid:input:12', selection: { provider: 'antigravity', model: 'carbon', reasoningEffort: 'high' }, pid: 11, paneId: '%1' } })
})
it('detaches streams and closes the host without sending a session close', async () => {
  const { host, client, handlers, direct, release } = await setup()
  const frame = vi.fn(), closed = vi.fn()
  await direct.openStream('acp:sid', frame, closed)
  for (const f of handlers) {
    f({ kind: 'notification', method: 'session/update', params: { sessionId: 'other' } })
    f({ kind: 'notification', method: 'session/update', params: { sessionId: 'sid', update: { sessionUpdate: 'terminal_state', phase: 'running' } } })
  }
  expect(frame).toHaveBeenCalledTimes(1)
  await host.close()
  await direct.closeAll()
  expect(release).toHaveBeenCalledTimes(1)
  expect(closed).toHaveBeenCalledWith(expect.objectContaining({ reason: 'peer-disconnected' }))
  expect(client.call).not.toHaveBeenCalled()
  expect(host.isAvailable()).toBe(false)
})

it('forwards explicit turn identity and also supports direct interruption without turnId', async () => {
  const { direct, client } = await setup()
  await direct.call!('session/cancel', { sessionId: 'acp:sid', expectedTurnId: 'agy:sid:input:12' })
  await direct.call!('session/cancel', { sessionId: 'acp:sid' })
  await expect(direct.call!('session/cancel', { sessionId: 'acp:sid', extra: 1 })).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
  expect(client.call.mock.calls).toEqual([
    ['session/cancel', { sessionId: 'sid', expectedTurnId: 'agy:sid:input:12' }, undefined, undefined],
    ['session/cancel', { sessionId: 'sid' }, undefined, undefined],
  ])
})

it('keeps disk metadata readable when the terminal cannot be inspected', async () => {
  const { direct, client } = await setup()
  vi.spyOn(transcript, 'resolveAntigravityBlankSession').mockResolvedValue({ conversationId: 'sid', source: 'cli', cwd: process.cwd() } as never)
  vi.spyOn(transcript, 'isUninitializedAntigravityTranscript').mockResolvedValue(true)
  client.getSessionRuntimeState.mockRejectedValue(new Error('Mux server unavailable'))
  await expect(direct.call!('dsh/sessionResolve', { sessionId: 'sid' })).resolves.toMatchObject({ found: true, blank: true, runtimeState: { phase: 'unknown' } })
  expect(client.call).not.toHaveBeenCalled()
})

it('recovers a failed startup without another host restart and cancels recovery on close', async () => {
  vi.useFakeTimers()
  try {
    const { host: template, client } = await setup()
    const factory = vi.fn(() => client)
    client.start.mockRejectedValueOnce(Object.assign(new Error('probe failed'), { code: 'ENOENT' }))
    const host = new AntigravityEngineHost(template.config, {} as SafeLogger, factory)
    hosts.push(host)
    await Promise.all([host.start(), host.start()])
    expect(host.status()).toMatchObject({ enabled: true, available: false, state: 'unavailable' })
    await vi.advanceTimersByTimeAsync(5000)
    expect(host.status()).toMatchObject({ available: true, state: 'ready' })
    expect(factory).toHaveBeenCalledTimes(2)
    await host.close()
    client.start.mockRejectedValueOnce(new Error('down'))
    const closing = new AntigravityEngineHost(template.config, {} as SafeLogger, factory)
    await closing.start()
    await closing.close()
    await vi.advanceTimersByTimeAsync(60000)
    expect(factory).toHaveBeenCalledTimes(3)
  } finally { vi.useRealTimers() }
})

it('forwards the caller abort signal to terminal operations during a fallback decision', async () => {
  const { direct, client } = await setup()
  const { signal } = new AbortController()
  await direct.prompt('sid', 'hello', signal)
  await direct.cancel('sid', signal)
  expect(client.call).toHaveBeenNthCalledWith(1, 'session/prompt', expect.objectContaining({ sessionId: 'sid' }), undefined, signal)
  expect(client.call).toHaveBeenNthCalledWith(2, 'session/cancel', expect.objectContaining({ sessionId: 'sid' }), undefined, signal)
})
