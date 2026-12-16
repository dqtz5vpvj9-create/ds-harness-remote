import { clientDeviceDescriptorSchema } from '@dsh-remote/protocol'
import { AntigravityEngineHost, type AntigravityEngineStatus } from './acp/antigravity-engine-host.js'
import { createAcpSourcePort } from './acp/source-port.js'
import type { ResolvedConfig } from './config.js'
import { ConnectionController } from './connection-controller.js'
import { readHarnessDistributionVersion } from './harness-version.js'
import { HostPairing } from './host-pairing.js'
import type { HostIdentity, IdentityStore } from './identity-store.js'
import type { SafeLogger } from './logging.js'
import type { HostPairingView } from './pairing-contract.js'
import { HOST_CAPABILITIES, RpcRouter } from './rpc-router.js'
import { RpcError } from './safe-error.js'
import {
  HostServerApi,
  ServerApiError,
  type DeviceAuthorization,
  type OAuthProvider,
  type OAuthProviderInfo,
  type OAuthQrPollResult,
  type OAuthQrSession,
} from './server-api.js'
import { HostServerConnection } from './server-connection.js'
import { ServerCredentialStore } from './server-credentials.js'
import type { AuthenticatedPeerChannel } from './types.js'
import type { RemoteWebSource } from './web-carrier-contract.js'
import { loadNodeRtcFactory } from './werift-rtc.js'

export interface HostConnectedClient {
  deviceId: string
  name: string
  platform?: string
  mode?: 'LAN' | 'P2P' | 'TURN' | 'Relay'
}

export interface HostRemoteStatus {
  deviceId?: string
  configured: boolean
  online: boolean
  reconnecting: boolean
  recoveryExpiresAt?: number
  lastActiveAt?: number
  error?: string
  account?: string
  authorized: boolean
  accountRequired: boolean
  pairingHostOnly?: boolean
  connectedClients: HostConnectedClient[]
}

export class HostPluginRuntime {
  readonly connections: ConnectionController
  private identity?: HostIdentity
  private readonly serverApi?: HostServerApi
  private serverConnection?: HostServerConnection
  private harnessVersion?: string
  private pairing?: HostPairing
  private closed = false
  private readonly antigravity: AntigravityEngineHost
  private backendUpdate: Promise<void> = Promise.resolve()
  private webSourceFactory?: () => RemoteWebSource

  constructor(
    private readonly config: ResolvedConfig,
    private readonly identities: IdentityStore,
    private readonly logger: SafeLogger,
  ) {
    this.antigravity = new AntigravityEngineHost(config.acp, logger, undefined, () => this.identities?.directory)
    this.connections = new ConnectionController(this.identities, (context, send) => new RpcRouter(
      undefined,
      this.logger,
      () => this.hostCapabilities(),
      context.createTransportUpgradeHost?.(send),
      () => this.webSourceFactory?.(),
    ), this.logger)
    if (config.serverUrl !== undefined) {
      this.serverApi = new HostServerApi(config.serverUrl, new ServerCredentialStore(identities.directory), fetch, 'host', config.httpServerAllowlist)
    }
  }

  setAgentBackends(config: ResolvedConfig): Promise<void> {
    const update = this.backendUpdate.catch(() => undefined).then(async () => {
      if (this.closed) throw new Error('remote runtime is closed')
      await this.antigravity.reconfigure(config.acp)
      this.config.acp = config.acp
    })
    this.backendUpdate = update
    return update
  }

  async start(): Promise<void> {
    if (this.closed) throw new Error('remote runtime is closed')
    this.identity = await this.identities.loadOrCreate(this.config.deviceName)
    this.logger.info('host identity ready', {
      deviceId: shortId(this.identity.deviceId),
      fingerprint: this.identity.fingerprint,
      server: this.config.serverUrl ?? 'not configured',
    })
    void this.antigravity.start().catch(() => {
      this.logger.warn('ACP background initialization failed', { code: 'ACP_START_FAILED' })
    })
    if (this.serverApi !== undefined) {
      this.harnessVersion = await this.readHarnessVersion()
      this.serverApi.setHarnessVersion(this.harnessVersion)
      this.serverApi.bindIdentity(this.identity)
      await this.serverApi.loadStoredPolicy()
      this.initializePairing()
      this.serverConnection = this.createServerConnection(this.identity)
      if (this.config.hostControl?.enabled !== false) this.serverConnection.start()
    }
  }

  currentIdentity(): HostIdentity {
    if (this.identity === undefined) throw new Error('remote runtime has not started')
    return this.identity
  }

  acceptAuthenticatedPeer(channel: AuthenticatedPeerChannel): Promise<void> {
    this.currentIdentity()
    return this.connections.accept(channel)
  }

  hostStatus(): HostRemoteStatus {
    const error = this.serverConnection?.lastError()
    const authorization = this.serverApi?.currentAuthorization()
    return {
      ...(this.identity === undefined ? {} : { deviceId: this.identity.deviceId }),
      configured: this.serverApi !== undefined,
      online: this.serverConnection?.isOnline() ?? false,
      reconnecting: this.serverConnection?.isReconnecting() ?? false,
      recoveryExpiresAt: this.serverConnection?.recoveryExpiresAt(),
      ...(this.serverConnection?.lastActivity() === undefined
        ? {}
        : { lastActiveAt: this.serverConnection.lastActivity() }),
      ...(error === undefined ? {} : { error }),
      ...(authorization?.account === undefined ? {} : { account: authorization.account }),
      authorized: authorization !== undefined,
      pairingHostOnly: this.serverApi?.pairingHostOnly() ?? false,
      accountRequired: error === 'ACCOUNT_AUTH_REQUIRED' || error === 'AUTH_REQUIRED' || error === 'AUTH_INVALID' || error === 'TOKEN_EXPIRED' || error === 'DEVICE_REVOKED' || error === 'DEVICE_OWNERSHIP_REQUIRED',
      connectedClients: this.listConnectedClients(),
    }
  }

  private initializePairing(): void {
    this.pairing?.close()
    if (!this.serverApi || !this.identity || !this.config.serverUrl) { this.pairing = undefined; return }
    this.pairing = new HostPairing(this.config.serverUrl!, this.identities.directory, this.identity, {
      deviceId: this.identity.deviceId, name: this.identity.name, role: 'host', platform: process.platform,
      identityKey: this.identity.publicKey,
      ...(this.harnessVersion === undefined ? {} : { harnessVersion: this.harnessVersion }),
    }, async result => { await this.serverApi!.adoptPairing(result); if (!this.closed) this.serverConnection?.reconnect() }, fetch, this.config.httpServerAllowlist)
  }

  async pairingControl(action: 'start' | 'status' | 'confirm' | 'cancel', input: { sessionId?: string; verificationCode?: string }): Promise<HostPairingView | undefined> {
    if (this.pairing === undefined || this.closed) throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Configure and save the Server URL before pairing.', false)
    if (action === 'start') return this.pairing.start()
    if (action === 'status') return this.pairing.status()
    if (typeof input.sessionId !== 'string') throw new ServerApiError('INVALID_MESSAGE', 'A specific pairing session is required.', false)
    return action === 'confirm' ? this.pairing.confirm(input.sessionId, input.verificationCode) : this.pairing.cancel(input.sessionId)
  }

  async hasStoredAuthorization(): Promise<boolean> {
    return this.serverApi?.hasStoredAuthorization() ?? false
  }

  private listConnectedClients(): HostConnectedClient[] {
    return this.connections.connectedPeers().map(peer => {
      const trusted = this.identities.trustedPeer(peer.deviceId)
      return {
        deviceId: peer.deviceId,
        name: trusted?.name.trim() ?? '',
        ...(trusted === undefined ? {} : { platform: trusted.platform }),
        ...(peer.mode === undefined ? {} : { mode: peer.mode }),
      }
    })
  }

  localHarnessVersion(): string | undefined {
    return this.harnessVersion
  }

  reconnectHost(): void {
    if (this.closed) throw new Error('remote runtime is closed')
    if (this.serverConnection === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Configure serverUrl before reconnecting.', false)
    }
    this.serverConnection.reconnect()
  }

  async hostOAuthProviders(): Promise<OAuthProviderInfo[]> {
    if (this.serverApi === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Remote Host Server is unavailable.', false)
    }
    return this.serverApi.oauthProviders()
  }

  async startHostOAuthQrLogin(provider: OAuthProvider): Promise<OAuthQrSession> {
    if (this.serverApi === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Remote Host Server is unavailable.', false)
    }
    return this.serverApi.startOAuthQrLogin(provider)
  }

  async pollHostOAuthQrLogin(qrId: string): Promise<OAuthQrPollResult> {
    if (this.serverApi === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Remote Host Server is unavailable.', false)
    }
    const result = await this.serverApi.pollOAuthQrLogin(this.currentIdentity(), qrId, async () => {
      await this.serverConnection?.stop()
      await this.pairing?.discard()
      this.pairing = undefined
      this.identity = await this.identities.reset(this.config.deviceName)
      this.serverApi!.bindIdentity(this.identity)
      this.serverConnection = this.createServerConnection(this.identity)
      this.initializePairing()
      return this.identity
    })
    if (result.status === 'complete') {
      this.serverConnection?.reconnect()
      this.logger.info('Host account authorized through OAuth QR login')
    }
    return result
  }

  async clearHostAuthorization(): Promise<void> {
    await this.pairing?.discard()
    this.pairing = undefined
    await this.serverConnection?.stop()
    let revokeFailure: unknown
    try {
      await this.serverApi?.revokeCurrentDevice()
    } catch (error) {
      revokeFailure = error
    }
    this.identity = await this.identities.reset(this.config.deviceName)
    this.serverApi?.bindIdentity(this.identity)
    if (this.serverApi !== undefined) this.serverConnection = this.createServerConnection(this.identity)
    this.initializePairing()
    this.logger.info('Host authorization cleared')
    if (revokeFailure !== undefined) throw revokeFailure
  }

  async authorizeHostAsOwned(accessToken: string, account?: string): Promise<DeviceAuthorization> {
    if (this.serverApi === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Configure serverUrl before enabling Host access.', false)
    }
    let result
    try {
      result = await this.serverApi.authorizeOwnedRole(this.currentIdentity(), accessToken, account)
    } catch (error) {
      if (!(error instanceof ServerApiError) || error.code !== 'DEVICE_REVOKED') throw error
      await this.serverConnection?.stop()
      await this.pairing?.discard()
      this.pairing = undefined
      this.identity = await this.identities.reset(this.config.deviceName)
      this.serverApi.bindIdentity(this.identity)
      this.serverConnection = this.createServerConnection(this.identity)
      this.initializePairing()
      result = await this.serverApi.authorizeOwnedRole(this.identity, accessToken, account)
      this.logger.info('Rotated revoked Host identity before owned-device authorization')
    }
    this.serverConnection?.resume()
    this.logger.info('Host authorized as an owned device')
    return result
  }

  /** Authenticated local owner integration, never a remote peer endpoint. */
  async registerOwnedClient(descriptor: unknown) {
    const api = this.serverApi
    if (this.closed || api === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'An active account Host is required to enroll a Client.', false)
    }
    const device = clientDeviceDescriptorSchema.parse(descriptor)
    const { account } = await api.authenticate()
    if (!account) throw new ServerApiError('ACCOUNT_AUTH_REQUIRED', 'An account-owned Host is required to enroll a Client.', false)
    const tokens = await api.registerOwnedClient(device)
    return {
      serverUrl: api.baseUrl,
      deviceId: device.deviceId,
      identityKey: device.identityKey,
      tokens,
      account,
    }
  }

  /** Register the official source listener through its authenticated local owner. */
  registerWebSource(factory: () => RemoteWebSource): () => void {
    if (this.webSourceFactory) throw new Error('A Web source is already registered')
    const active = new Set<RemoteWebSource>()
    const create = () => {
      const source = factory()
      const wrapped: RemoteWebSource = { call: input => source.call(input), close: () => { active.delete(wrapped); source.close() } }
      active.add(wrapped)
      return wrapped
    }
    this.webSourceFactory = create
    return () => {
      if (this.webSourceFactory === create) this.webSourceFactory = undefined
      for (const source of active) source.close()
    }
  }

  async authorizeHostWithAccount(email: string, password: string): Promise<DeviceAuthorization> {
    if (this.serverApi === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Configure serverUrl before signing in.', false)
    }
    const result = await this.serverApi.authorizeWithAccount(this.currentIdentity(), email, password, async () => {
      await this.serverConnection?.stop()
      await this.pairing?.discard()
      this.pairing = undefined
      this.identity = await this.identities.reset(this.config.deviceName)
      this.serverApi!.bindIdentity(this.identity)
      this.serverConnection = this.createServerConnection(this.identity)
      this.initializePairing()
      this.logger.info('Rotated revoked Host identity before account authorization')
      return this.identity
    })
    this.serverConnection?.resume()
    this.logger.info('Host account authorized')
    return result
  }

  async authorizeHostWithCode(code: string): Promise<DeviceAuthorization> {
    if (this.serverApi === undefined) {
      throw new ServerApiError('SERVER_NOT_CONFIGURED', 'Configure serverUrl before entering a Host registration code.', false)
    }
    const result = await this.serverApi.authorizeHostWithCode(this.currentIdentity(), code)
    this.serverConnection?.resume()
    this.logger.info('Host registration code authorized')
    return result
  }

  async revokePeer(deviceId: string): Promise<boolean> {
    const revoked = await this.identities.revokePeer(deviceId)
    if (revoked) await this.connections.revoke(deviceId)
    return revoked
  }

  acpStatus(): AntigravityEngineStatus {
    return this.antigravity.status()
  }

  createAcpSourcePort(backend: string, storageDir?: string): unknown {
    if (backend !== 'antigravity') {
      throw new RpcError('ACP_UNAVAILABLE', `Unsupported ACP backend: ${String(backend)}`)
    }
    const identity = this.currentIdentity()
    return createAcpSourcePort(
      this.antigravity,
      { deviceId: identity.deviceId, name: this.config.deviceName },
      'antigravity',
      storageDir,
      () => this.antigravity.isAvailable(),
    )
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    this.pairing?.close()
    this.serverApi?.close()
    await this.serverConnection?.stop()
    await this.connections.close()
    const shutdown = await Promise.allSettled([this.antigravity.close()])
    if (shutdown.some(result => result.status === 'rejected')) {
      throw new RpcError('HOST_SHUTDOWN_FAILED', 'Some Host backend processes could not be stopped.')
    }
    this.logger.info('host runtime stopped')
  }

  diagnostics() {
    return {
      loaded: this.identity !== undefined,
      deviceId: this.identity === undefined ? undefined : shortId(this.identity.deviceId),
      identityValid: this.identity !== undefined,
      serverConfigured: this.config.serverUrl !== undefined,
      serverOnline: this.serverConnection?.isOnline() ?? false,
      serverError: this.serverConnection?.lastError(),
      online: this.connections.isOnline(),
      activeConnections: this.connections.connectionCount(),
      peerDeviceId: this.connections.peerDeviceId() === undefined ? undefined : shortId(this.connections.peerDeviceId()!),
      peerDeviceIds: this.connections.peerDeviceIds().map(shortId),
      trustedPeers: this.identities.listTrustedPeers().length,
      capabilities: this.hostCapabilities(),
      acp: this.antigravity.status(),
    }
  }

  private createServerConnection(identity: HostIdentity): HostServerConnection {
    return new HostServerConnection(
      this.config,
      identity,
      this.identities,
      this.serverApi!,
      this.connections,
      this.logger,
      undefined,
      this.config.forceRelay
        ? undefined
        : () => loadNodeRtcFactory({ routeTargets: this.config.serverUrl === undefined ? [] : [this.config.serverUrl] }),
      () => this.hostCapabilities(),
      this.harnessVersion,
    )
  }

  private async readHarnessVersion(): Promise<string | undefined> {
    const version = await readHarnessDistributionVersion()
    if (version === undefined) this.logger.warn('Harness version is unavailable')
    return version
  }

  private hostCapabilities(): string[] {
    return this.webSourceFactory ? [...HOST_CAPABILITIES] : []
  }
}

function shortId(value: string): string { return value.length <= 12 ? value : `${value.slice(0, 8)}…${value.slice(-4)}` }
