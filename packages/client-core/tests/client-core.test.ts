import { runScenarios } from '../../../scripts/test-scenarios.mjs'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { createRpcResponse, encodeMessage } from '@dsh-remote/protocol'
import { BaseTransport } from '@dsh-remote/webrtc'
import {
  RemoteClientCore,
  RemoteClientError,
} from '../src/index.js'

class LoopbackTransport extends BaseTransport {
  sent: Uint8Array[] = []
  sendGate?: Promise<void>
  closeError?: Error

  async connect() {}

  async send(data: Uint8Array) {
    this.sent.push(data)
    await this.sendGate
  }

  async close() {
    if (this.closeError !== undefined) throw this.closeError
  }

  getStats() { return { mode: 'Relay' as const, connected: true } }
  push(data: Uint8Array) { this.emit(data) }
  drop(error?: Error) { this.emitClose(error) }
}

const cleanupContract1 = () => {
  vi.useRealTimers()
  vi.restoreAllMocks()
}
afterEach(cleanupContract1)

describe('RemoteClientCore', () => {
  it('preserves terminal close reasons for recovery and notifies only once', async () => {
    const transport = new LoopbackTransport()
    const client = new RemoteClientCore(transport)
    await client.connect()
    const closed = vi.fn()
    client.onClose(closed)
    const error = Object.assign(new Error('replaced'), { code: 'CONNECTION_REPLACED' })
    transport.drop(error)
    await client.close()
    expect(closed).toHaveBeenCalledOnce()
    expect(closed).toHaveBeenCalledWith(error)
  })

  it('matches responses to pending RPC calls', async () => {
    const transport = new LoopbackTransport()
    const client = new RemoteClientCore(transport)
    await client.connect()
    const call = client.rpc('harness.web.call', {})
    const request = JSON.parse(new TextDecoder().decode(transport.sent[0]!))
    transport.push(encodeMessage(createRpcResponse(request.id, { ok: true })))
    await expect(call).resolves.toEqual({ ok: true })
  })

  it('terminates pending RPCs with the correct close reason', async () => {
    await runScenarios(
      [
        {
          name: 'uses TRANSPORT_CLOSED when the transport terminates a pending RPC',
          run: async () => {
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport)
            await client.connect()
            let closed = false
            client.onClose(() => {
              closed = true
            })
            const call = client.rpc('harness.web.call', {})

            transport.drop()

            await expect(call).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'TRANSPORT_CLOSED',
            })
            expect(closed).toBe(true)
            await expect(client.rpc('harness.web.call', {})).rejects.toMatchObject({ code: 'TRANSPORT_CLOSED' })
            await client.close()
            await expect(client.rpc('harness.web.call', {})).rejects.toMatchObject({ code: 'TRANSPORT_CLOSED' })
            expect(transport.sent).toHaveLength(1)
          },
        },
        {
          name: 'uses CLIENT_CLOSED when close terminates a pending RPC',
          run: async () => {
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport)
            await client.connect()
            const call = client.rpc('harness.web.call', {})

            await client.close()

            await expect(call).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'CLIENT_CLOSED',
            })
            await expect(client.rpc('harness.web.call', {})).rejects.toMatchObject({ code: 'CLIENT_CLOSED' })
            expect(transport.sent).toHaveLength(1)
          },
        },
        {
          name: 'rejects pending RPCs before a failing transport close completes',
          run: async () => {
            const transport = new LoopbackTransport()
            transport.closeError = new Error('transport close failed')
            const client = new RemoteClientCore(transport)
            await client.connect()
            const closed = vi.fn()
            client.onClose(closed)
            const call = client.rpc('harness.web.call', {})
            const termination = expect(call).rejects.toMatchObject({ code: 'CLIENT_CLOSED' })

            const closing = client.close()
            expect(closed).toHaveBeenCalledOnce()
            await expect(closing).rejects.toThrow('transport close failed')
            await termination
          },
        },
      ],
      async () => {
        await cleanupContract1()
      },
    )
  }, 15000)

  it('enforces RPC deadlines even while send is pending', async () => {
    await runScenarios(
      [
        {
          name: 'uses RPC_TIMEOUT when a pending RPC reaches its deadline',
          run: async () => {
            vi.useFakeTimers()
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport, 1_000)
            await client.connect()
            const call = client.rpc('harness.web.call', {})
            const termination = expect(call).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'RPC_TIMEOUT',
            })

            await vi.advanceTimersByTimeAsync(1_000)

            await termination
          },
        },
        {
          name: 'allows a per-call timeout longer than the client default',
          run: async () => {
            vi.useFakeTimers()
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport, 1_000)
            await client.connect()
            const call = client.rpc(
              'harness.web.call',
              { op: 'prompt' },
              undefined,
              5_000,
            )
            const pending = expect(call).rejects.toMatchObject({ code: 'RPC_TIMEOUT' })

            await vi.advanceTimersByTimeAsync(1_000)
            await Promise.resolve()
            await vi.advanceTimersByTimeAsync(4_000)

            await pending
          },
        },
        {
          name: 'times out even when transport.send never settles',
          run: async () => {
            vi.useFakeTimers()
            const transport = new LoopbackTransport()
            transport.sendGate = new Promise<void>(() => undefined)
            const client = new RemoteClientCore(transport, 1_000)
            await client.connect()
            const call = client.rpc('harness.web.call', {})
            const termination = expect(call).rejects.toMatchObject({ code: 'RPC_TIMEOUT' })

            await vi.advanceTimersByTimeAsync(1_000)

            await termination
          },
        },
        {
          name: 'applies a per-call deadline while ordinary calls keep the client-wide one',
          run: async () => {
            vi.useFakeTimers()
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport, 1_000)
            await client.connect()
            const ordinary = client.rpc('harness.web.call', {})
            const ordinaryTermination = expect(ordinary).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'RPC_TIMEOUT',
              message: 'RPC harness.web.call timed out after 1000ms',
            })
            const extended = client.rpc('harness.web.call', {}, undefined, { timeoutMs: 5_000 })
            const extendedTermination = expect(extended).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'RPC_TIMEOUT',
              message: 'RPC harness.web.call timed out after 5000ms',
            })

            await vi.advanceTimersByTimeAsync(1_000)
            await ordinaryTermination
            await vi.advanceTimersByTimeAsync(4_000)

            await extendedTermination
          },
        },
      ],
      async () => {
        await cleanupContract1()
      },
    )
  }, 20000)

  it('aborts pending RPCs and preserves the abort reason', async () => {
    await runScenarios(
      [
        {
          name: 'uses RPC_ABORTED and preserves the abort reason as the cause',
          run: async () => {
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport)
            const controller = new AbortController()
            await client.connect()
            const call = client.rpc('harness.web.call', {}, controller.signal)
            const reason = new Error('cancelled by caller')

            controller.abort(reason)

            await expect(call).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'RPC_ABORTED',
              cause: reason,
            })
          },
        },
        {
          name: 'aborts even when transport.send never settles',
          run: async () => {
            const transport = new LoopbackTransport()
            transport.sendGate = new Promise<void>(() => undefined)
            const client = new RemoteClientCore(transport)
            const controller = new AbortController()
            await client.connect()
            const call = client.rpc('harness.web.call', {}, controller.signal)

            controller.abort()

            await expect(call).rejects.toMatchObject({ code: 'RPC_ABORTED' })
          },
        },
        {
          name: 'uses RPC_ABORTED for an already-aborted signal',
          run: async () => {
            const transport = new LoopbackTransport()
            const client = new RemoteClientCore(transport)
            const controller = new AbortController()
            controller.abort('cancelled before dispatch')
            await client.connect()

            await expect(client.rpc('harness.web.call', {}, controller.signal)).rejects.toMatchObject({
              name: 'RemoteClientError',
              code: 'RPC_ABORTED',
              cause: 'cancelled before dispatch',
            })
            expect(transport.sent).toHaveLength(0)
          },
        },
      ],
      async () => {
        await cleanupContract1()
      },
    )
  }, 15000)

  it('keeps the first termination reason when send fails after transport close', async () => {
    let rejectSend!: (error: Error) => void
    const transport = new LoopbackTransport()
    transport.sendGate = new Promise<void>((_, reject) => { rejectSend = reject })
    const client = new RemoteClientCore(transport)
    await client.connect()
    const call = client.rpc('harness.web.call', {})
    const termination = expect(call).rejects.toMatchObject({ code: 'TRANSPORT_CLOSED' })

    transport.drop()
    rejectSend(new Error('socket write failed'))

    await termination
  })

  it('ignores late responses after a call has already terminated', async () => {
    const transport = new LoopbackTransport()
    const client = new RemoteClientCore(transport)
    const controller = new AbortController()
    await client.connect()
    const call = client.rpc('harness.web.call', {}, controller.signal)
    const request = JSON.parse(new TextDecoder().decode(transport.sent[0]!))
    controller.abort()
    await expect(call).rejects.toBeInstanceOf(RemoteClientError)

    transport.push(encodeMessage(createRpcResponse(request.id, { late: true })))
  })
})
