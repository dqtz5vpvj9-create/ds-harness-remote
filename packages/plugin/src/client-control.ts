import type {
  HostAuthorizationControl,
  RemoteDeviceView,
} from './client-runtime-contract.js'
import { ClientModeError, fail, ok, record } from './client-runtime-contract.js'
import type { ControlResult } from './control-result.js'
import type { OAuthProvider } from './server-api.js'
import { ClientServerApi } from './server-api.js'

const REMOVED_LEGACY_ENDPOINTS = new Set([
  'preview.open',
  'directory.list',
  'workspaces.list',
  'workspace.open',
  'workspace.selection.consume',
  'fileviewer.stat',
  'fileviewer.readRange',
  'fileviewer.list',
  'plugin.route',
  'codex.workspaces.list',
  'codex.workspace.open',
  'codex.workspace.create',
  'codex.call',
  'codex.probe',
  'codex.respond',
  'codex.stream.open',
  'codex.stream.next',
  'codex.stream.close',
  'cursor.workspaces.list',
  'cursor.workspace.open',
  'cursor.workspace.create',
  'antigravity.workspaces.list',
  'antigravity.workspace.open',
  'antigravity.workspace.create',
  'pi.workspaces.list',
  'pi.workspace.open',
  'pi.workspace.create',
  'opencode.workspaces.list',
  'opencode.workspace.open',
  'opencode.workspace.create',
  'claude.workspaces.list',
  'claude.workspace.open',
  'claude.workspace.create',
  'hermes.workspaces.list',
  'hermes.workspace.open',
  'hermes.workspace.create',
])

/** Collaborates with one ClientModeRuntime; never creates a second session or connection state. */
export interface ClientControlContext {
  readonly detailedStatus: () => Promise<Record<string, unknown>>
  readonly devices: (signal?: AbortSignal) => Promise<RemoteDeviceView[]>
  readonly server: ClientServerApi
  readonly authorizeClientWithAccount: (email: string, password: string) => Promise<unknown>
  readonly startClientOAuthQrLogin: (provider: OAuthProvider) => Promise<unknown>
  readonly pollClientOAuthQrLogin: (qrId: string) => Promise<unknown>
  readonly host: HostAuthorizationControl | undefined
  readonly setHostAuthorization: (enabled: boolean) => Promise<unknown>
}

export class ClientControl {
  constructor(private readonly context: ClientControlContext) {}

  async handleControl(endpoint: string, payload: unknown, signal: AbortSignal): Promise<ControlResult<unknown>> {
    try {
      if (endpoint === 'status') return ok(await this.context.detailedStatus())
      if (endpoint === 'client.authorization.status') {
        return ok({ hasCredentials: await this.context.server.hasStoredAuthorization() })
      }
      if (endpoint === 'devices') return ok(await this.context.devices(signal))
      if (endpoint === 'client.account.providers') return ok(await this.context.server.oauthProviders())
      if (endpoint === 'client.account.login') {
        const value = record(payload)
        if (typeof value.email !== 'string' || typeof value.password !== 'string') {
          throw new ClientModeError('INVALID_MESSAGE', 'Email and password are required.')
        }
        return ok(await this.context.authorizeClientWithAccount(value.email, value.password))
      }
      if (endpoint === 'client.account.qr.start') {
        const value = record(payload)
        const provider = value.provider ?? 'zhihu'
        if (typeof provider !== 'string' || !/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$/.test(provider)) {
          throw new ClientModeError('INVALID_MESSAGE', 'An OAuth provider ID is required.')
        }
        return ok(await this.context.startClientOAuthQrLogin(provider))
      }
      if (endpoint === 'client.account.qr.poll') {
        const value = record(payload)
        if (typeof value.qrId !== 'string' || value.qrId.length < 20) {
          throw new ClientModeError('INVALID_MESSAGE', 'A QR login session is required.')
        }
        return ok(await this.context.pollClientOAuthQrLogin(value.qrId))
      }
      if (endpoint === 'host.account.login') {
        if (this.context.host === undefined) throw new ClientModeError('METHOD_NOT_ALLOWED', 'This plugin is not running as a Host.')
        const value = record(payload)
        if (typeof value.email !== 'string' || typeof value.password !== 'string') {
          throw new ClientModeError('INVALID_MESSAGE', 'Email and password are required.')
        }
        return ok(await this.context.host.authorizeHostWithAccount(value.email, value.password))
      }
      if (endpoint === 'host.authorization.set') {
        const value = record(payload)
        if (typeof value.enabled !== 'boolean') {
          throw new ClientModeError('INVALID_MESSAGE', 'Host authorization state is required.')
        }
        return ok(await this.context.setHostAuthorization(value.enabled))
      }
      if (endpoint === 'host.registration-code.submit') {
        if (this.context.host === undefined) throw new ClientModeError('METHOD_NOT_ALLOWED', 'This plugin is not running as a Host.')
        const value = record(payload)
        if (typeof value.code !== 'string' || value.code.trim() === '') {
          throw new ClientModeError('INVALID_MESSAGE', 'A Host registration code is required.')
        }
        return ok(await this.context.host.authorizeHostWithCode(value.code))
      }
      if (endpoint === 'mode.set') {
        const value = record(payload)
        if (value.mode === 'local') return ok(await this.context.detailedStatus())
        throw new ClientModeError('METHOD_NOT_ALLOWED', 'Legacy remote workspace switching is no longer supported.')
      }
      if (REMOVED_LEGACY_ENDPOINTS.has(endpoint)) {
        throw new ClientModeError('METHOD_NOT_ALLOWED', `Endpoint ${endpoint} is no longer supported.`)
      }
      throw new ClientModeError('METHOD_NOT_FOUND', 'The remote-mode control method does not exist.')
    } catch (error) {
      return fail(error)
    }
  }
}
