import { platform } from 'node:os'
import type { RtcPeerConnectionFactory } from '@dsh-remote/webrtc'
import { remoteHostFeatures } from './client-capabilities.js'
import { ClientConnection } from './client-connection.js'
import { ClientControl } from './client-control.js'
import { ClientHosts } from './client-hosts.js'
import type {
  ConnectionProgressState,
  HostAuthorizationControl,
  HostConnectionHandle,
  RemoteDeviceView,
} from './client-runtime-contract.js'
import { ClientModeError, HOST_AUTHORIZATION_ERRORS, shortId } from './client-runtime-contract.js'
import type { ResolvedConfig } from './config.js'
import type { ControlResult } from './control-result.js'
import type { HostWebServerLike } from './control-route.js'
import { registerControlRoute } from './control-route.js'
import type { HostIdentity, IdentityStore } from './identity-store.js'
import type { SafeLogger } from './logging.js'
import { safeErrorCode } from './safe-error.js'
import type { OAuthProvider } from './server-api.js'
import { ClientServerApi, ServerApiError } from './server-api.js'
import { PLUGIN_VERSION } from './version.js'
import type { RemoteWebLink } from './web-carrier-contract.js'
import type { WeriftFactoryOptions } from './werift-rtc.js'
import { loadNodeRtcFactory } from './werift-rtc.js'

export class ClientModeRuntime {
  private readonly connection: ClientConnection
  private readonly hostConnections?: ClientHosts
  private readonly control: ClientControl

  private identity?: HostIdentity
  private connectionProgress?: ConnectionProgressState
  private connectionProgressRun = 0
  private closed = false
  private remoteLifetime = new AbortController()
  private recoveryGeneration = 0
  private clientAuthRequired = false
  private ownerEnrollment?: Promise<void>

  constructor(
    private readonly config: ResolvedConfig,
    private readonly identities: IdentityStore,
    private readonly server: ClientServerApi,
    private readonly logger: SafeLogger,
    private readonly host?: HostAuthorizationControl,
    private readonly rtcFactoryProvider: (options?: WeriftFactoryOptions) => Promise<RtcPeerConnectionFactory | undefined> = loadNodeRtcFactory,
  ) {
    const owner = this
    this.connection = new ClientConnection({
      get connectionProgressRun() { return owner.connectionProgressRun },
      set connectionProgressRun(value) { owner.connectionProgressRun = value },
      get connectionProgress() { return owner.connectionProgress },
      set connectionProgress(value) { owner.connectionProgress = value },
      requireIdentity: (...args) => owner.requireIdentity(...args),
      get server() { return owner.server },
      get config() { return owner.config },
      get rtcFactoryProvider() { return owner.rtcFactoryProvider },
      get logger() { return owner.logger },
      get identities() { return owner.identities },
    })
    if (config.multiHost) {
      this.hostConnections = new ClientHosts(async (hostId, signal) => {
        const remote = await this.connection.connect(hostId, signal, { background: true })
        remote.client.onClose(error => {
          this.noteClientAuthFailure(error)
          this.logger.warn('remote Harness transport closed', { targetDeviceId: shortId(remote.target.deviceId) })
        })
        return remote
      }, config.reconnect, () => {
        if (!this.closed) {
          this.recoveryGeneration++
        }
      })
    }
    this.control = new ClientControl({
      detailedStatus: () => owner.detailedStatus(),
      devices: (...args) => owner.devices(...args),
      get server() { return owner.server },
      authorizeClientWithAccount: (...args) => owner.authorizeClientWithAccount(...args),
      startClientOAuthQrLogin: (...args) => owner.startClientOAuthQrLogin(...args),
      pollClientOAuthQrLogin: (...args) => owner.pollClientOAuthQrLogin(...args),
      get host() { return owner.host },
      setHostAuthorization: (...args) => owner.setHostAuthorization(...args),
    })
  }

  handleControl(endpoint: string, payload: unknown, signal: AbortSignal): Promise<ControlResult<unknown>> {
    return this.control.handleControl(endpoint, payload, signal)
  }

  private noteClientAuthFailure(error: unknown): void {
    if (error instanceof Error && 'code' in error && typeof error.code === 'string'
      && (error.code === 'AUTH_REQUIRED' || HOST_AUTHORIZATION_ERRORS.has(error.code))) {
      this.clientAuthRequired = true
    }
  }

  async start(): Promise<void> {
    if (this.closed) throw new Error('client remote-mode runtime is closed')
    if (this.host?.hostStatus().pairingHostOnly) return
    this.identity = await this.identities.loadOrCreate(this.config.deviceName)
    this.server.bindIdentity(this.identity)
    this.logger.info('client remote-mode identity ready', {
      deviceId: shortId(this.identity.deviceId),
      fingerprint: this.identity.fingerprint,
    })
    if (this.config.hostControl?.enabled !== false
      && this.host !== undefined
      && this.server.hasStoredAuthorization !== undefined) {
      try {
        if (await this.server.hasStoredAuthorization()
          && (this.host.hasStoredAuthorization === undefined || !await this.host.hasStoredAuthorization())) {
          await this.authorizeHostByDefault()
        }
      } catch (error) {
        this.logger.warn('automatic Host authorization failed', { code: safeErrorCode(error) })
      }
    }
  }

  async authorizeHostByDefault(): Promise<void> {
    try {
      if (this.host === undefined) return
      if (this.config.hostControl?.enabled === false) return
      const status = this.host.hostStatus()
      if (!status.accountRequired) {
        if (status.authorized) return
        if (this.host.hasStoredAuthorization !== undefined && await this.host.hasStoredAuthorization()) return
      }
      const credentials = await this.server.authenticate(this.requireIdentity())
      try {
        await this.host.authorizeHostAsOwned(credentials.accessToken, credentials.account)
      } catch (error) {
        if (!(error instanceof ServerApiError) || error.status !== 401
          || (error.code !== 'AUTH_INVALID' && error.code !== 'TOKEN_EXPIRED')) throw error
        const refreshed = await this.server.refreshCredentials(credentials.accessToken)
        await this.host.authorizeHostAsOwned(refreshed.accessToken, refreshed.account)
      }
    } catch (error) {
      this.logger.warn('automatic Host authorization failed', { code: safeErrorCode(error) })
    }
  }

  registerControl(connection: HostConnectionHandle, webServer?: HostWebServerLike): () => Promise<void> {
    return registerControlRoute(connection, (endpoint, payload, signal) => this.control.handleControl(endpoint, payload, signal), webServer)
  }

  status(): Record<string, unknown> {
    return {
      mode: 'local',
      available: this.config.serverUrl !== undefined,
      identityReady: this.identity !== undefined,
      deviceId: this.identity?.deviceId,
      deviceName: this.identity?.name,
      serverUrl: this.config.serverUrl,
      connected: false,
      recoveryGeneration: this.recoveryGeneration,
      ...(this.clientAuthRequired ? { clientAuthRequired: true } : {}),
      transport: 'Disconnected',
      preferredTransports: this.config.forceRelay ? ['relay'] : ['lan', 'p2p', 'turn', 'relay'],
      ...(this.connectionProgress === undefined ? {} : {
        connectionProgress: {
          targetDeviceId: this.connectionProgress.targetDeviceId,
          phase: this.connectionProgress.phase,
          ...(this.connectionProgress.activeTransports === undefined
            ? {}
            : { activeTransports: [...this.connectionProgress.activeTransports] }),
        },
      }),
      remoteFeatures: remoteHostFeatures(),
      hostAuthorizationAvailable: this.host !== undefined,
      ...(this.host === undefined ? {} : { host: this.host.hostStatus() }),
    }
  }

  private async detailedStatus(): Promise<Record<string, unknown>> {
    return this.status()
  }

  async devices(signal?: AbortSignal): Promise<RemoteDeviceView[]> {
    signal = signal === undefined ? this.remoteLifetime.signal : AbortSignal.any([signal, this.remoteLifetime.signal])
    signal?.throwIfAborted()
    if (this.closed) throw new ClientModeError('CANCELLED', 'The Remote runtime is closed.')
    this.assertHostAuthorizationForDeviceDiscovery()
    this.requireIdentity()
    const devices: RemoteDeviceView[] = []
    for await (const page of this.server.devicePages(signal)) {
      const remoteDevices = page.filter(device => device.deviceId !== this.host?.hostStatus().deviceId)
      const resolved: RemoteDeviceView[] = new Array(remoteDevices.length)
      let next = 0
      let failed = false
      const workers = await Promise.allSettled(Array.from({ length: Math.min(8, remoteDevices.length) }, async () => {
        try {
          while (!failed && next < remoteDevices.length) {
            signal.throwIfAborted()
            this.assertHostAuthorizationForDeviceDiscovery()
            const index = next++
            const device = remoteDevices[index]!
            await this.connection.authorizeHostPeer(device, signal)
            const presence = await this.server.presenceFor(device.deviceId, signal).catch(() => ({ online: false }))
            signal.throwIfAborted()
            this.assertHostAuthorizationForDeviceDiscovery()
            resolved[index] = { ...device, ...presence }
          }
        } catch (error) { failed = true; throw error }
      }))
      signal.throwIfAborted()
      this.assertHostAuthorizationForDeviceDiscovery()
      const failure = workers.find(result => result.status === 'rejected')
      if (failure?.status === 'rejected') throw failure.reason
      devices.push(...resolved)
    }
    signal.throwIfAborted()
    this.assertHostAuthorizationForDeviceDiscovery()
    return devices
  }

  private assertHostAuthorizationForDeviceDiscovery(): void {
    const status = this.host?.hostStatus()
    if (status?.pairingHostOnly) throw new ClientModeError('DEVICE_SCOPE_REQUIRED', 'This Host only accepts incoming Remote connections.')
    if (status === undefined || status.error === undefined || !HOST_AUTHORIZATION_ERRORS.has(status.error)) return
    const message = status.error === 'DEVICE_REVOKED'
      ? 'The local Host was revoked on the Server. Sign out and authorize this Host again.'
      : 'The local Host authorization is no longer valid. Sign out and authorize this Host again.'
    throw new ClientModeError(status.error, message)
  }

  async authorizeClientWithAccount(email: string, password: string): Promise<unknown> {
    let authorization
    try {
      authorization = await this.server.authorizeWithAccount(this.requireIdentity(), email, password)
    } catch (error) {
      if (!(error instanceof ServerApiError) || error.code !== 'DEVICE_REVOKED') throw error
      this.identity = await this.identities.reset(this.config.deviceName)
      this.server.bindIdentity(this.identity)
      authorization = await this.server.authorizeWithAccount(this.identity, email, password)
    }
    await this.authorizeHostByDefault()
    this.clientAuthRequired = false
    this.logger.info('Client account authorized')
    return authorization
  }

  /** Called by an authenticated embedding owner, not by a remote peer. */
  async authorizeThroughHost(): Promise<void> {
    this.assertHostAuthorizationForDeviceDiscovery()
    if (this.closed) throw new ClientModeError('CANCELLED', 'The Remote runtime is closed.')
    if (await this.server.hasStoredAuthorization()) return
    const identity = this.requireIdentity()
    this.ownerEnrollment ??= (async () => {
      const register = this.host?.registerOwnedClient?.bind(this.host)
      if (!register) throw new ClientModeError('ACCOUNT_AUTH_REQUIRED', 'An account-owned Host is required.')
      const enrollment = await register({ deviceId: identity.deviceId, name: identity.name,
        role: 'client', platform: platform(), identityKey: identity.publicKey, clientVersion: PLUGIN_VERSION })
      if (this.closed || this.requireIdentity() !== identity) throw new ClientModeError('CANCELLED', 'Client identity changed during enrollment.')
      await this.server.adoptOwnedClient(identity, enrollment)
      this.clientAuthRequired = false
    })()
    return this.ownerEnrollment
  }

  async startClientOAuthQrLogin(provider: OAuthProvider): Promise<unknown> {
    return this.server.startOAuthQrLogin(provider)
  }

  async pollClientOAuthQrLogin(qrId: string): Promise<unknown> {
    const result = await this.server.pollOAuthQrLogin(this.requireIdentity(), qrId, async () => {
      this.identity = await this.identities.reset(this.config.deviceName)
      this.server.bindIdentity(this.identity)
      this.logger.info('Rotated revoked Client identity before QR authorization retry')
      return this.identity
    })
    if (result.status === 'complete') this.logger.info('Client account authorized with QR login')
    if (result.status === 'complete') {
      this.clientAuthRequired = false
      await this.authorizeHostByDefault()
    }
    return result
  }

  async clearClientAuthorization(): Promise<void> {
    const cleanup = this.releaseConnections()
    if (this.identity === undefined) { await Promise.all([cleanup, this.server.clearAuthorization()]); return }
    const results = await Promise.allSettled([cleanup, this.server.revokeCurrentDevice()])
    if (this.host?.hostStatus().pairingHostOnly) this.identity = undefined
    else { this.identity = await this.identities.reset(this.config.deviceName); this.server.bindIdentity(this.identity) }
    const failure = results.find(result => result.status === 'rejected')
    if (failure?.status === 'rejected') throw failure.reason
  }

  async setHostAuthorization(enabled: boolean): Promise<unknown> {
    if (this.host === undefined) throw new ClientModeError('METHOD_NOT_ALLOWED', 'This plugin is not running as a Host.')
    if (!enabled) {
      await this.host.clearHostAuthorization()
      return this.status()
    }
    const credentials = await this.server.authenticate(this.requireIdentity())
    try {
      await this.host.authorizeHostAsOwned(credentials.accessToken, credentials.account)
    } catch (error) {
      if (!(error instanceof ServerApiError) || error.status !== 401
        || (error.code !== 'AUTH_INVALID' && error.code !== 'TOKEN_EXPIRED')) throw error
      const refreshed = await this.server.refreshCredentials(credentials.accessToken)
      await this.host.authorizeHostAsOwned(refreshed.accessToken, refreshed.account)
    }
    return this.status()
  }

  async disconnectHost(hostId: string): Promise<void> {
    if (!this.hostConnections) throw new ClientModeError('FEATURE_NOT_SUPPORTED', 'Multi-host mode is not enabled.')
    await this.hostConnections.release(hostId)
  }

  /** Retain the authenticated physical link. A replacement link requires a new
   * Web channel; pending writes on the old one are never retried. */
  async webForHost(hostId: string, identityKey: string, signal?: AbortSignal): Promise<RemoteWebLink> {
    if (!this.hostConnections || this.closed) throw new ClientModeError('CANCELLED', 'Multi-host runtime unavailable.')
    this.assertHostAuthorizationForDeviceDiscovery()
    const remote = await this.hostConnections.get(hostId, signal)
    this.assertHostAuthorizationForDeviceDiscovery()
    if (remote.target.publicKey !== identityKey) throw new ClientModeError('PEER_IDENTITY_MISMATCH', 'Host identity changed.')
    return {
      call: (input, signal) => remote.client.rpc('harness.web.call', input, signal),
      onClose: listener => remote.client.onClose(listener),
    }
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.server.close?.()
    await this.releaseConnections()
  }

  private async releaseConnections(): Promise<void> {
    this.clientAuthRequired = false
    this.remoteLifetime.abort(new ClientModeError('CANCELLED', 'The Remote connection was closed.'))
    this.remoteLifetime = new AbortController()
    this.connectionProgress = undefined
    try {
      await this.hostConnections?.close()
    } finally {
      this.connection.closeAccountControl()
    }
  }

  private requireIdentity(): HostIdentity {
    if (this.host?.hostStatus().pairingHostOnly) throw new ClientModeError('DEVICE_SCOPE_REQUIRED', 'This Host only accepts incoming Remote connections.')
    if (this.identity === undefined) throw new ClientModeError('IDENTITY_INVALID', 'The client identity is not ready.')
    return this.identity
  }
}

export { probeRemoteHostFeatures, remoteHostFeatures } from './client-capabilities.js'
export { ClientModeError } from './client-runtime-contract.js'
export type {
  HostAuthorizationControl,
  HostConnectionHandle,
  HostConnectionRpc,
  RemoteDeviceView,
  RemoteHostFeatures,
} from './client-runtime-contract.js'
