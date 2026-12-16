import {
  createRpcError,
  createRpcResponse,
  type RemoteMessage,
  type RpcErrorPayload,
  type RpcRequestPayload,
} from '@dsh-remote/protocol'
import { z } from 'zod'
import type { SafeLogger } from './logging.js'
import { RpcError, safeErrorCode } from './safe-error.js'
import { TRANSPORT_UPGRADE_CAPABILITY, type TransportUpgradeHost } from './transport-upgrade.js'
import type { RemoteWebSource } from './web-carrier-contract.js'

export { RpcError } from './safe-error.js'

const wireRequestSchema = z.object({ method: z.string().min(1), params: z.unknown() }).strict()
const emptyParamsSchema = z.object({}).strict()

const apiMethods = new Set([
  'harness.transport.describe',
  'harness.web.call',
  'remote.transport.upgrade.offer',
  'remote.transport.upgrade.ice',
  'remote.transport.upgrade.activate',
  'remote.transport.upgrade.drain',
  'remote.transport.upgrade.abort',
])

export const HOST_CAPABILITIES = ['harness.web.v1'] as const

export class RpcRouter {
  private active = 0
  private webSource?: RemoteWebSource

  constructor(
    private readonly maxPending = 128,
    private readonly logger?: SafeLogger,
    private readonly capabilities: () => readonly string[] | Promise<readonly string[]> = () => HOST_CAPABILITIES,
    private readonly transportUpgrade?: TransportUpgradeHost,
    private readonly webSourceFactory?: () => RemoteWebSource | undefined,
  ) {}

  async closePeerStreams(): Promise<void> {
    this.webSource?.close()
    this.webSource = undefined
    await this.transportUpgrade?.closeAll()
  }

  async handle(message: RemoteMessage): Promise<RemoteMessage> {
    if (message.type !== 'rpc.request') {
      return createRpcError(message.id, 'INVALID_MESSAGE', 'Only RPC requests are accepted on the Host business channel.')
    }
    const parsedPayload = wireRequestSchema.safeParse(message.payload)
    if (!parsedPayload.success) return createRpcError(message.id, 'INVALID_MESSAGE', 'The RPC request payload is invalid.')
    if (!apiMethods.has(parsedPayload.data.method)) {
      return createRpcError(message.id, 'METHOD_NOT_FOUND', 'The requested method does not exist.')
    }
    const request = message as RemoteMessage<RpcRequestPayload>
    if (this.active >= this.maxPending) {
      return createRpcError(request.id, 'RATE_LIMITED', 'Too many Host requests are already pending.', undefined, true)
    }
    this.active += 1
    const startedAt = performance.now()
    try {
      const result = await this.invoke(request.payload.method, request.payload.params)
      const subMethod = typeof (request.payload.params as Record<string, unknown> | undefined)?.method === 'string'
        ? String((request.payload.params as Record<string, unknown>).method)
        : undefined
      const durationMs = Math.round(performance.now() - startedAt)
      const logFields = {
        method: request.payload.method,
        ...(subMethod ? { subMethod } : {}),
        durationMs,
      }
      if (request.payload.method === 'harness.web.call' && durationMs < 2_000) this.logger?.debug('host rpc ok', logFields)
      else this.logger?.info('host rpc ok', logFields)
      return createRpcResponse(request.id, result)
    } catch (error: unknown) {
      const response = errorResponse(request.id, error)
      this.logger?.warn('host rpc failed', {
        method: request.payload.method,
        durationMs: Math.round(performance.now() - startedAt),
        code: response.payload.code,
        retryable: response.payload.retryable,
      })
      return response
    } finally {
      this.active -= 1
    }
  }

  private async invoke(method: string, params: unknown): Promise<unknown> {
    switch (method) {
      case 'harness.transport.describe': {
        emptyParamsSchema.parse(params)
        const hostCapabilities = await this.capabilities()
        const capabilities = [...new Set([
          ...hostCapabilities,
          ...(this.transportUpgrade === undefined ? [] : [TRANSPORT_UPGRADE_CAPABILITY]),
        ])]
        return { capabilities }
      }
      case 'harness.web.call': {
        this.webSource ??= this.webSourceFactory?.()
        if (!this.webSource) throw new RpcError('FEATURE_NOT_SUPPORTED', 'This Host has no Web source carrier.')
        return this.webSource.call(params)
      }
      case 'remote.transport.upgrade.offer': return this.requireTransportUpgrade().offer(params)
      case 'remote.transport.upgrade.ice': return this.requireTransportUpgrade().addIce(params)
      case 'remote.transport.upgrade.activate': return this.requireTransportUpgrade().activate(params)
      case 'remote.transport.upgrade.drain': return this.requireTransportUpgrade().drain(params)
      case 'remote.transport.upgrade.abort': return this.requireTransportUpgrade().abort(params)
      default: throw new RpcError('METHOD_NOT_FOUND', 'The requested method does not exist.')
    }
  }

  private requireTransportUpgrade(): TransportUpgradeHost {
    if (this.transportUpgrade === undefined) {
      throw new RpcError('CAPABILITY_NOT_SUPPORTED', 'In-band transport upgrade is unavailable on this Host.')
    }
    return this.transportUpgrade
  }
}

function errorResponse(requestId: string, error: unknown): RemoteMessage<RpcErrorPayload> {
  const code = safeErrorCode(error)
  if (error instanceof RpcError) return createRpcError(requestId, code, error.message, error.details, error.retryable)
  return createRpcError(
    requestId,
    code,
    code === 'INVALID_MESSAGE' ? 'The RPC parameters are invalid.' : 'The Host could not complete the request.',
  )
}
