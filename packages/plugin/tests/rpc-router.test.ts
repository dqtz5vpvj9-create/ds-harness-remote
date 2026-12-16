import { runScenarios } from '../../../scripts/test-scenarios.mjs'
import { createRpcRequest, type RemoteMessage } from '@dsh-remote/protocol'
import { describe, expect, it, vi } from 'vitest'
import type { SafeLogger } from '../src/logging.js'
import { HOST_CAPABILITIES, RpcError, RpcRouter } from '../src/rpc-router.js'
import { TRANSPORT_UPGRADE_CAPABILITY, type TransportUpgradeHost } from '../src/transport-upgrade.js'

describe('RpcRouter', () => {
  it('allows Web frames only with a registered local source and closes it with the encrypted peer', async () => {
    const request = createRpcRequest('harness.web.call', { op: 'read', id: 'browser' })
    const denied = await new RpcRouter().handle(request)
    expect(denied).toMatchObject({ type: 'rpc.error', payload: { code: 'FEATURE_NOT_SUPPORTED' } })
    const call = vi.fn(async () => ({ sequence: 1, data: '', final: true })), close = vi.fn()
    const factory = vi.fn(() => ({ call, close }))
    const router = new RpcRouter(undefined, undefined, undefined, undefined, factory)
    expect(await router.handle(request)).toMatchObject({ type: 'rpc.response', payload: { result: { sequence: 1 } } })
    expect(call).toHaveBeenCalledWith({ op: 'read', id: 'browser' })
    expect(factory).toHaveBeenCalledOnce()
    await router.closePeerStreams()
    expect(close).toHaveBeenCalledOnce()
  })

  it('rejects every retired ApiProxy, Typert, Codex, ACP, FileViewer, and PluginRoute entry point with METHOD_NOT_FOUND', async () => {
    const webCall = vi.fn()
    const router = new RpcRouter(undefined, undefined, undefined, undefined, () => ({ call: webCall, close: () => {} }))
    const retiredMethods = [
      'harness.api.call',
      'harness.api.respond',
      'harness.api.stream.open',
      'harness.api.stream.close',
      'harness.api.transfer.open',
      'harness.api.transfer.chunk',
      'harness.api.transfer.commit',
      'harness.api.transfer.read',
      'harness.api.transfer.close',
      'harness.remote.call',
      'harness.remote.transfer.open',
      'harness.remote.transfer.chunk',
      'fileviewer.call',
      'codex.app.call',
      'agent.acp.call',
      'plugin.route.call',
      'sessions.list',
      'shell.exec',
    ]
    await runScenarios(retiredMethods.map(method => ({
      name: method,
      run: async () => {
        const result = await router.handle(createRpcRequest(method as Parameters<typeof createRpcRequest>[0], {}))
        expect(result).toMatchObject({ type: 'rpc.error', payload: { code: 'METHOD_NOT_FOUND' } })
      },
    })))
    expect(webCall).not.toHaveBeenCalled()
    const description = await router.handle(createRpcRequest('harness.transport.describe', {}))
    expect((description.payload as { result: { capabilities: string[] } }).result.capabilities).toEqual([...HOST_CAPABILITIES])
  })

  it('describes only the Host transports available on this encrypted connection and rejects malformed messages', async () => {
    const router = new RpcRouter(undefined, undefined, () => ['transport.relay', ...HOST_CAPABILITIES])
    const response = await router.handle(createRpcRequest('harness.transport.describe', {}))
    expect(response).toMatchObject({
      type: 'rpc.response',
      payload: { result: { capabilities: ['transport.relay', 'harness.web.v1'] } },
    })

    const result = (response.payload as { result: Record<string, unknown> }).result
    expect(Object.keys(result)).toEqual(['capabilities'])

    const invalidParams = await router.handle(createRpcRequest('harness.transport.describe', { extra: true }))
    expect(invalidParams).toMatchObject({ type: 'rpc.error', payload: { code: 'INVALID_MESSAGE' } })

    const nonRequest = await router.handle({
      v: 1,
      id: 'non-req-1',
      type: 'rpc.response',
      timestamp: Date.now(),
      payload: { result: {} },
    } as unknown as RemoteMessage)
    expect(nonRequest).toMatchObject({ type: 'rpc.error', payload: { code: 'INVALID_MESSAGE' } })
  })

  it('routes in-band WebRTC transport upgrade methods when available and closes them with peer streams', async () => {
    const disabled = new RpcRouter()
    const unavailable = await disabled.handle(createRpcRequest('remote.transport.upgrade.offer', {}))
    expect(unavailable).toMatchObject({ type: 'rpc.error', payload: { code: 'CAPABILITY_NOT_SUPPORTED' } })

    const upgrade = {
      offer: vi.fn(async () => ({ answer: 'sdp' })),
      addIce: vi.fn(async () => ({ added: true })),
      activate: vi.fn(async () => ({ active: true })),
      drain: vi.fn(async () => ({ drained: true })),
      abort: vi.fn(async () => ({ aborted: true })),
      closeAll: vi.fn(async () => undefined),
    } as unknown as TransportUpgradeHost

    const router = new RpcRouter(undefined, undefined, () => HOST_CAPABILITIES, upgrade)
    const described = await router.handle(createRpcRequest('harness.transport.describe', {}))
    expect(described).toMatchObject({
      type: 'rpc.response',
      payload: { result: { capabilities: ['harness.web.v1', TRANSPORT_UPGRADE_CAPABILITY] } },
    })
    expect(await router.handle(createRpcRequest('remote.transport.upgrade.offer', { sdp: 'o' }))).toMatchObject({
      type: 'rpc.response',
      payload: { result: { answer: 'sdp' } },
    })
    expect(await router.handle(createRpcRequest('remote.transport.upgrade.ice', { candidate: 'c' }))).toMatchObject({
      type: 'rpc.response',
      payload: { result: { added: true } },
    })
    expect(await router.handle(createRpcRequest('remote.transport.upgrade.activate', {}))).toMatchObject({
      type: 'rpc.response',
      payload: { result: { active: true } },
    })
    expect(await router.handle(createRpcRequest('remote.transport.upgrade.drain', {}))).toMatchObject({
      type: 'rpc.response',
      payload: { result: { drained: true } },
    })
    expect(await router.handle(createRpcRequest('remote.transport.upgrade.abort', {}))).toMatchObject({
      type: 'rpc.response',
      payload: { result: { aborted: true } },
    })
    await router.closePeerStreams()
    expect(upgrade.closeAll).toHaveBeenCalledOnce()
  })

  it('enforces maxPending rate limiting and does not log secret error messages returned by Web sources', async () => {
    const secret = 'prompt=/home/user/private.ts token=sk-secret'
    const logger = {
      debug: vi.fn(),
      info: vi.fn(),
      warn: vi.fn(),
      error: vi.fn(),
    } as unknown as SafeLogger
    let releaseGate!: () => void
    const gate = new Promise<void>(resolve => { releaseGate = resolve })
    let holdNext = false
    const router = new RpcRouter(1, logger, undefined, undefined, () => ({
      call: async () => {
        if (holdNext) {
          holdNext = false
          await gate
          return { ok: true }
        }
        throw new Error(secret)
      },
      close: () => {},
    }))

    const response = await router.handle(createRpcRequest('harness.web.call', {
      method: 'session.list',
    }))
    expect(response).toMatchObject({ type: 'rpc.error', payload: { code: 'INTERNAL_ERROR' } })
    expect(logger.warn).toHaveBeenCalledWith('host rpc failed', expect.objectContaining({
      method: 'harness.web.call',
      code: 'INTERNAL_ERROR',
    }))
    expect(JSON.stringify(vi.mocked(logger.warn).mock.calls)).not.toContain(secret)

    // Verify RpcError preserves structured code & retryable while enforcing maxPending=1
    holdNext = true
    const pending = router.handle(createRpcRequest('harness.web.call', { method: 'hold' }))
    const rateLimited = await router.handle(createRpcRequest('harness.web.call', { method: 'overflow' }))
    expect(rateLimited).toMatchObject({
      type: 'rpc.error',
      payload: { code: 'RATE_LIMITED', retryable: true },
    })
    releaseGate()
    await expect(pending).resolves.toMatchObject({ type: 'rpc.response', payload: { result: { ok: true } } })

    const domainErrRouter = new RpcRouter(undefined, undefined, undefined, undefined, () => ({
      call: async () => { throw new RpcError('TARGET_UNAVAILABLE', 'Source offline', undefined, true) },
      close: () => {},
    }))
    await expect(domainErrRouter.handle(createRpcRequest('harness.web.call', {}))).resolves.toMatchObject({
      type: 'rpc.error',
      payload: { code: 'TARGET_UNAVAILABLE', message: 'Source offline', retryable: true },
    })
  })
})
