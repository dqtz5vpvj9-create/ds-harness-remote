import { runScenarios, scenarioName } from '../../../scripts/test-scenarios.mjs'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { ControlResult } from '../src/control-result.js'
import { unwrapControlResult } from '../src/client/control-result.js'
import { generateKeyPair, NoiseIkSession, createNoisePrologue, fromBase64Url, toBase64Url } from '@dsh-remote/crypto'
import { createControlFrame } from '@dsh-remote/protocol'
import { RemoteClientCore } from '@dsh-remote/client-core'
import type { RtcPeerConnectionFactory } from '@dsh-remote/webrtc'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  ClientModeRuntime,
  probeRemoteHostFeatures,
  remoteHostFeatures,
  type HostAuthorizationControl,
  type HostConnectionHandle,
} from '../src/client-runtime.js'
import type { ResolvedConfig } from '../src/config.js'
import { CONTROL_RPC_PREFIX } from '../src/control-route.js'
import { IdentityStore } from '../src/identity-store.js'
import type { SafeLogger } from '../src/logging.js'
import type { ClientServerApi } from '../src/server-api.js'

const directories: string[] = []

const cleanupScenario1 = async () => {
  await Promise.all(directories.splice(0).map((directory) => rm(directory, { recursive: true, force: true })))
}
afterEach(cleanupScenario1)

describe('ClientModeRuntime Host account control', () => {
  it('does not create or authorize a Client on a paired Host, including logout', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'remote-host-only-'))
    directories.push(directory)
    const identities = new IdentityStore({ directory })
    const create = vi.spyOn(identities, 'loadOrCreate')
    const server = { bindIdentity: vi.fn(), authenticate: vi.fn(), clearAuthorization: vi.fn(async () => {}) } as unknown as ClientServerApi
    const host = { hostStatus: () => ({ pairingHostOnly: true }) } as HostAuthorizationControl
    const runtime = new ClientModeRuntime(config(), identities, server, logger(), host)
    await runtime.start()
    try {
      expect(create).not.toHaveBeenCalled()
      await expect(runtime.devices()).rejects.toMatchObject({ code: 'DEVICE_SCOPE_REQUIRED' })
      await expect(runtime.authorizeClientWithAccount('test@example.test', 'password')).rejects.toMatchObject({ code: 'DEVICE_SCOPE_REQUIRED' })
      await runtime.clearClientAuthorization()
      expect(create).not.toHaveBeenCalled()
      expect(server.authenticate).not.toHaveBeenCalled()
    } finally { await runtime.close() }
  })

  it('reuses the prepared Host link across webForHost calls and enforces multiHost requirements', async () => {
    const singleDir = await mkdtemp(join(tmpdir(), 'dsh-client-single-'))
    const multiDir = await mkdtemp(join(tmpdir(), 'dsh-client-shared-'))
    directories.push(singleDir, multiDir)

    const singleRuntime = new ClientModeRuntime(config(), new IdentityStore({ directory: singleDir }),
      { bindIdentity: vi.fn() } as unknown as ClientServerApi, logger())
    await singleRuntime.start()
    await expect(singleRuntime.disconnectHost('host-1')).rejects.toMatchObject({ code: 'FEATURE_NOT_SUPPORTED' })
    await expect(singleRuntime.webForHost('host-1', 'pub-1')).rejects.toMatchObject({ code: 'CANCELLED' })
    await singleRuntime.close()

    const runtime = new ClientModeRuntime({ ...config(), multiHost: true }, new IdentityStore({ directory: multiDir }),
      { bindIdentity: vi.fn() } as unknown as ClientServerApi, logger())
    await runtime.start()
    const state = runtime as any
    const close = vi.fn(async () => undefined)
    const rpc = vi.fn(async (_method: string, input: unknown) => ({ echoed: input }))
    const remote = {
      target: { deviceId: 'host-1', publicKey: 'pub-host-1' },
      client: { close, rpc, onClose: vi.fn(() => () => undefined) },
    }
    const connect = vi.spyOn(state.connection, 'connect').mockResolvedValue(remote)
    try {
      const link1 = await runtime.webForHost('host-1', 'pub-host-1')
      const link2 = await runtime.webForHost('host-1', 'pub-host-1')
      expect(await link1.call({ op: 'ping' })).toEqual({ echoed: { op: 'ping' } })
      expect(await link2.call({ op: 'pong' })).toEqual({ echoed: { op: 'pong' } })
      expect(connect).toHaveBeenCalledOnce()
      expect(close).not.toHaveBeenCalled()
      await runtime.disconnectHost('host-1')
      expect(close).toHaveBeenCalledOnce()
    } finally {
      await runtime.close()
    }
  })

  it('retires pending connections on explicit disconnectHost, account sign-out and runtime shutdown', async () => {
    await runScenarios((['disconnect', 'sign-out', 'shutdown'] as const).map(action => ({
      name: action,
      run: async () => {
        const directory = await mkdtemp(join(tmpdir(), 'dsh-client-exit-'))
        directories.push(directory)
        const runtime = new ClientModeRuntime({ ...config(), multiHost: true }, new IdentityStore({ directory }),
          { bindIdentity: vi.fn(), revokeCurrentDevice: vi.fn(async () => undefined) } as unknown as ClientServerApi,
          logger())
        await runtime.start()
        let resolve!: (remote: unknown) => void
        const state = runtime as unknown as { connection: { connect: (id: string) => Promise<unknown> } }
        vi.spyOn(state.connection, 'connect').mockImplementation(() => new Promise(yes => { resolve = yes }))
        const client = {
          close: vi.fn(async () => undefined),
          onClose: vi.fn(() => () => undefined),
          getStats: () => ({ mode: 'Relay', connected: true }),
        }
        const pending = runtime.webForHost('host-1', 'pub-host-1')
        const rejected = expect(pending).rejects.toMatchObject({ code: 'CANCELLED' })
        let teardown: Promise<void>
        if (action === 'disconnect') teardown = runtime.disconnectHost('host-1')
        else if (action === 'sign-out') teardown = runtime.clearClientAuthorization()
        else teardown = runtime.close()
        resolve({ client, target: { deviceId: 'host-1', name: 'Host', publicKey: 'pub-host-1' }, features: { web: true, capabilities: ['harness.web.v1'] }, progressRunId: -1 })
        await teardown
        await rejected
        expect(client.close).toHaveBeenCalledOnce()
        expect(runtime.status()).toMatchObject({ mode: 'local', connected: false })
        await runtime.close()
      },
    })), cleanupScenario1)
  })

  it('completes carrier teardown and local sign-out when an independent cleanup fails', async () => {
    await runScenarios((['carrier', 'revocation'] as const).map(failure => ({ name: failure, run: async () => {
      const directory = await mkdtemp(join(tmpdir(), 'dsh-client-exit-failure-'))
      directories.push(directory)
      const revoke = vi.fn(async () => { if (failure === 'revocation') throw new Error('revocation failed') })
      const runtime = new ClientModeRuntime({ ...config(), multiHost: true }, new IdentityStore({ directory }),
        { bindIdentity: vi.fn(), revokeCurrentDevice: revoke } as unknown as ClientServerApi,
        logger())
      await runtime.start()
      const previousIdentity = runtime.status().deviceId
      const close = vi.fn(async () => { if (failure === 'carrier') throw new Error('carrier failed') })
      const client = { close, onClose: vi.fn(() => () => undefined), getStats: () => ({ mode: 'Relay', connected: true }) }
      const state = runtime as unknown as { connection: { connect: () => Promise<unknown> } }
      vi.spyOn(state.connection, 'connect').mockResolvedValue({
        client,
        target: { deviceId: 'host-1', name: 'Host', publicKey: 'pub-host-1' },
        features: { web: true, capabilities: ['harness.web.v1'] },
        progressRunId: -1,
      })
      await runtime.webForHost('host-1', 'pub-host-1')
      await expect(runtime.clearClientAuthorization()).rejects.toThrow(`${failure} failed`)
      expect(close).toHaveBeenCalledOnce()
      expect(revoke).toHaveBeenCalledOnce()
      expect(runtime.status()).toMatchObject({ mode: 'local', connected: false })
      expect(runtime.status().deviceId).not.toBe(previousIdentity)
      await runtime.close()
    } })), cleanupScenario1)
  })

  it('completes direct then TURN then Relay startup with a twenty-second Server budget', async () => {
    vi.useFakeTimers()
    const clientKeys = generateKeyPair(new Uint8Array(32).fill(41))
    const hostKeys = generateKeyPair(new Uint8Array(32).fill(42))
    const identity = { schemaVersion: 1, deviceId: 'client-1', name: 'Client', fingerprint: 'CLIENT', ...clientKeys }
    const host = { deviceId: 'host-1', name: 'Host', role: 'host', platform: 'linux', membershipId: 'member', identityKey: hostKeys.publicKey }
    const sockets: Socket[] = []
    class Socket {
      static OPEN = 1
      readyState = 0
      binaryType = ''
      sent: { type: string; payload: Record<string, unknown> }[] = []
      onopen?: () => void
      onmessage?: (event: { data: string }) => void
      onclose?: (event: { code: number; reason: string }) => void
      readonly id = `connection-${sockets.length + 1}`
      constructor() { sockets.push(this); queueMicrotask(() => { this.readyState = 1; this.onopen?.() }) }
      receive(type: Parameters<typeof createControlFrame>[0], payload: unknown) {
        queueMicrotask(() => this.onmessage?.({ data: JSON.stringify(createControlFrame(type, payload)) }))
      }
      send(raw: string) {
        const frame = JSON.parse(raw)
        this.sent.push(frame)
        if (frame.type === 'hello') this.receive('hello.ack', {
          protocol: 1, serverVersion: 'test', connectionSessionId: this.id, heartbeatIntervalMs: 25000,
          maxControlFrameBytes: 65536, maxRelayFrameBytes: 1048576,
          capabilities: ['transport.lan', 'transport.p2p', 'transport.turn', 'transport.relay'], webrtcFallbackTimeoutMs: 20000,
        })
        if (frame.type === 'connect.request') this.receive('connect.accepted', { connectionId: this.id })
        if (frame.type === 'secure.handshake') {
          const noise = new NoiseIkSession({ role: 'responder', localPrivateKey: hostKeys.privateKey,
            localPublicKey: hostKeys.publicKey, remotePublicKey: clientKeys.publicKey,
            prologue: createNoisePrologue(this.id, 'host-1', 'client-1') })
          noise.readHandshake(fromBase64Url(frame.payload.data))
          this.receive('secure.handshake', { connectionId: this.id, targetDeviceId: 'client-1', step: 2, data: toBase64Url(noise.writeHandshake()) })
          noise.destroy()
        }
      }
      close() { this.readyState = 3; this.onclose?.({ code: 1000, reason: '' }) }
    }
    vi.stubGlobal('WebSocket', Socket)
    const create = vi.fn(() => ({
      connectionState: 'new', iceConnectionState: 'new', iceGatheringState: 'new',
      createDataChannel: () => ({ label: 'dsh', ordered: true, readyState: 'connecting', bufferedAmount: 0, close() {} }),
      createOffer: async () => ({ type: 'offer', sdp: 'offer' }), setLocalDescription: async () => {},
      getStats: async () => [], close() {},
    }))
    const identities = {
      loadOrCreate: async () => identity, trustedPeer: () => undefined,
      trustPeer: async (input: unknown) => ({ ...input as object, trustedAt: 1, fingerprint: 'HOST' }),
    } as unknown as IdentityStore
    const server = { baseUrl: 'https://remote.test', bindIdentity() {}, listDevices: async () => [host],
      deviceFor: async () => host, presenceFor: async () => ({ online: true }),
      authenticate: async () => ({ accessToken: 'test-token' }), turnCredentials: async () => [],
    } as unknown as ClientServerApi
    vi.spyOn(RemoteClientCore.prototype, 'rpc').mockResolvedValue({ capabilities: ['harness.web.v1'] })
    const runtime = new ClientModeRuntime(config(), identities, server, logger(), undefined,
      async () => ({ create }) as unknown as RtcPeerConnectionFactory)
    let connected: { client: RemoteClientCore } | undefined
    try {
      await runtime.start()
      const state = runtime as unknown as {
        connection: import('../src/client-connection.js').ClientConnection
        connectionProgress: unknown
        connectionProgressRun: number
      }
      const connecting = state.connection.connect('host-1')
      await vi.advanceTimersByTimeAsync(41000)
      connected = await connecting
      expect(sockets).toHaveLength(3)
      expect(sockets.map(socket => socket.sent.find(frame => frame.type === 'connect.request')?.payload.preferredTransports)).toEqual([
        ['lan', 'p2p', 'relay'], ['turn', 'relay'], ['relay'],
      ])
      expect(create).toHaveBeenCalledTimes(2)
      expect(sockets.slice(0, 2).every(socket => socket.readyState === 3)).toBe(true)
      expect(connected.client.getStats().mode).toBe('Relay')
      // Background connection discovery uses the same real handshake/fallback path
      // without replacing the foreground connectionProgress state.
      const progress = state.connectionProgress
      const run = state.connectionProgressRun
      const background = state.connection.connect('host-1', undefined, { background: true })
      await vi.advanceTimersByTimeAsync(41000)
      const candidate = await background
      expect(state.connectionProgress).toBe(progress)
      expect(state.connectionProgressRun).toBe(run)
      await candidate.client.close()
      expect(connected.client.getStats().mode).toBe('Relay')
    } finally {
      await connected?.client.close()
      await runtime.close()
      vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals()
    }
  })

  it('discovers Host Web carrier capabilities conservatively and rejects malformed responses', async () => {
    expect(remoteHostFeatures()).toEqual({
      web: false,
      capabilities: [],
    })

    const webClient = {
      rpc: vi.fn(async () => ({
        capabilities: ['transport.relay', 'harness.web.v1', 'harness.web.v1'],
      })),
    }
    await expect(probeRemoteHostFeatures(webClient as never)).resolves.toEqual({
      web: true,
      capabilities: ['transport.relay', 'harness.web.v1'],
    })

    webClient.rpc.mockResolvedValueOnce({
      capabilities: ['transport.relay'],
    })
    await expect(probeRemoteHostFeatures(webClient as never)).resolves.toEqual({
      web: false,
      capabilities: ['transport.relay'],
    })

    const legacyClient = {
      rpc: vi.fn(async () => {
        throw Object.assign(new Error('unknown method'), { code: 'METHOD_NOT_FOUND' })
      }),
    }
    await expect(probeRemoteHostFeatures(legacyClient as never)).rejects.toMatchObject({ code: 'FEATURE_NOT_SUPPORTED' })

    const malformedClient = {
      rpc: vi.fn(async () => ({ capabilities: [123] })),
    }
    await expect(probeRemoteHostFeatures(malformedClient as never)).rejects.toMatchObject({ code: 'INVALID_MESSAGE' })
  })

  it('forwards opaque QR provider IDs and rejects malformed control input', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-client-qr-provider-'))
    directories.push(directory)
    const startOAuthQrLogin = vi.fn(async (provider: string) => ({
      qrId: `${provider}-qr-session-1234567890`,
      scanUrl: `https://dsh.r2049.cn/api/v1/auth/q/${provider}-qr-session-1234567890`,
      expiresIn: 600,
    }))
    const runtime = new ClientModeRuntime(
      config(),
      new IdentityStore({ directory }),
      { bindIdentity: vi.fn(), startOAuthQrLogin } as unknown as ClientServerApi,
      logger(),
    )
    await runtime.start()
    const signal = new AbortController().signal

    await expect(runtime.handleControl(
      'client.account.qr.start',
      { provider: 'github' },
      signal,
    )).resolves.toMatchObject({ ok: true, value: { expiresIn: 600 } })
    expect(startOAuthQrLogin).toHaveBeenCalledWith('github')

    await expect(runtime.handleControl(
      'client.account.qr.start',
      { provider: 'future-provider' },
      signal,
    )).resolves.toMatchObject({ ok: true })
    expect(startOAuthQrLogin).toHaveBeenCalledWith('future-provider')
    await expect(runtime.handleControl(
      'client.account.qr.start',
      { provider: { id: 'github' } },
      signal,
    )).resolves.toMatchObject({
      ok: false,
      error: { code: 'internal', details: { remoteCode: 'INVALID_MESSAGE' } },
    })
    expect(startOAuthQrLogin).toHaveBeenCalledTimes(2)
    await runtime.close()
  })

  it('rejects retired legacy workspace, Codex, ACP workspace, FileViewer, and plugin.route control endpoints with METHOD_NOT_ALLOWED', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-client-retired-endpoints-'))
    directories.push(directory)
    const runtime = new ClientModeRuntime(
      config(),
      new IdentityStore({ directory }),
      { bindIdentity: vi.fn() } as unknown as ClientServerApi,
      logger(),
    )
    await runtime.start()
    const signal = new AbortController().signal

    await expect(runtime.handleControl('mode.set', { mode: 'local' }, signal)).resolves.toMatchObject({
      ok: true,
      value: { mode: 'local' },
    })
    await expect(runtime.handleControl('mode.set', { mode: 'remote', targetDeviceId: 'host-1' }, signal)).resolves.toMatchObject({
      ok: false,
      error: { code: 'internal', details: { remoteCode: 'METHOD_NOT_ALLOWED' } },
    })

    const retiredEndpoints = [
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
      'antigravity.workspaces.list',
      'antigravity.workspace.open',
      'antigravity.workspace.create',
      'cursor.workspace.open',
      'claude.workspace.open',
      'pi.workspace.open',
      'opencode.workspace.open',
      'hermes.workspace.open',
    ]
    for (const endpoint of retiredEndpoints) {
      await expect(runtime.handleControl(endpoint, {}, signal)).resolves.toMatchObject({
        ok: false,
        error: { code: 'internal', details: { remoteCode: 'METHOD_NOT_ALLOWED' } },
      })
    }

    await expect(runtime.handleControl('unknown.endpoint', {}, signal)).resolves.toMatchObject({
      ok: false,
      error: { code: 'internal', details: { remoteCode: 'METHOD_NOT_FOUND' } },
    })
    await runtime.close()
  })

  it('exposes Host authorization status and forwards login only through loopback control', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-client-runtime-'))
    directories.push(directory)
    const host = {
      hostStatus: vi.fn(() => ({
        configured: true,
        online: false,
        reconnecting: false,
        error: 'ACCOUNT_AUTH_REQUIRED',
        authorized: false,
        accountRequired: true,
      })),
      reconnectHost: vi.fn(),
      clearHostAuthorization: vi.fn(),
      authorizeHostAsOwned: vi.fn(),
      authorizeHostWithAccount: vi.fn(async (email: string) => ({ account: email, expiresAt: Date.now() + 60_000, isAdmin: false })),
      authorizeHostWithCode: vi.fn(async () => ({ method: 'host_registration_code' })),
    } satisfies HostAuthorizationControl
    const hasStoredAuthorization = vi.fn(async () => false)
    const authenticate = vi.fn(async () => ({ accessToken: 'client-access-token', account: 'owner@example.com' }))
    const runtime = new ClientModeRuntime(
      config(),
      new IdentityStore({ directory }),
      {
        bindIdentity: vi.fn(),
        hasStoredAuthorization,
        authenticate,
      } as unknown as ClientServerApi,
      logger(),
      host,
    )
    await runtime.start()

    let handler: ((endpoint: string, payload: unknown, signal: AbortSignal) => Promise<ControlResult<unknown>>) | undefined
    const connection = {
      rpc: {
        handle: vi.fn((_channel, next) => {
          handler = next
          return async () => undefined
        }),
      },
    } as unknown as HostConnectionHandle
    const dispose = runtime.registerControl(connection)
    expect(connection.rpc.handle).toHaveBeenCalledWith(CONTROL_RPC_PREFIX, expect.any(Function), {
      authority: 'loopback',
    })
    const signal = new AbortController().signal

    authenticate.mockClear()
    await expect(handler?.('client.authorization.status', {}, signal)).resolves.toMatchObject({
      ok: true, value: { hasCredentials: false },
    })
    hasStoredAuthorization.mockResolvedValueOnce(true)
    await expect(handler?.('client.authorization.status', {}, signal)).resolves.toMatchObject({
      ok: true, value: { hasCredentials: true },
    })
    hasStoredAuthorization.mockRejectedValueOnce(new Error('credential store unavailable'))
    await expect(handler?.('client.authorization.status', {}, signal)).resolves.toMatchObject({ ok: false })
    expect(authenticate).not.toHaveBeenCalled()

    await expect(handler?.('status', {}, signal)).resolves.toMatchObject({
      ok: true,
      value: { host: { accountRequired: true, error: 'ACCOUNT_AUTH_REQUIRED' } },
    })
    await expect(handler?.('host.account.login', {
      email: 'host@example.com', password: 'correct horse battery staple',
    }, signal)).resolves.toMatchObject({ ok: true, value: { account: 'host@example.com' } })
    expect(host.authorizeHostWithAccount).toHaveBeenCalledWith('host@example.com', 'correct horse battery staple')
    await expect(handler?.('host.authorization.set', { enabled: true }, signal)).resolves.toMatchObject({ ok: true })
    expect(host.authorizeHostAsOwned).toHaveBeenCalledWith('client-access-token', 'owner@example.com')
    await expect(handler?.('host.authorization.set', { enabled: false }, signal)).resolves.toMatchObject({ ok: true })
    expect(host.clearHostAuthorization).toHaveBeenCalledOnce()

    await dispose()
    await runtime.close()
  })

  it('re-authorizes a Host whose stored credential the Server no longer accepts', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-client-host-repair-'))
    directories.push(directory)
    // The Server revoked the token family, but this process still holds the
    // credential in memory and the file is still on disk, so both local checks
    // keep claiming the Host is authorized while every credential_refresh fails
    // with AUTH_INVALID. Signing in again must repair the Host instead of
    // silently skipping it until the process restarts.
    const host = {
      hostStatus: vi.fn(() => ({
        configured: true,
        online: false,
        reconnecting: false,
        error: 'AUTH_INVALID',
        authorized: true,
        accountRequired: true,
      })),
      hasStoredAuthorization: vi.fn(async () => true),
      reconnectHost: vi.fn(),
      clearHostAuthorization: vi.fn(),
      authorizeHostAsOwned: vi.fn(),
      authorizeHostWithAccount: vi.fn(),
      authorizeHostWithCode: vi.fn(),
    } satisfies HostAuthorizationControl
    const authenticate = vi.fn(async () => ({ accessToken: 'fresh-access-token', account: 'owner@example.com' }))
    const runtime = new ClientModeRuntime(
      config(),
      new IdentityStore({ directory }),
      {
        bindIdentity: vi.fn(),
        hasStoredAuthorization: vi.fn(async () => true),
        authenticate,
        pollOAuthQrLogin: vi.fn(async () => ({ status: 'complete' })),
      } as unknown as ClientServerApi,
      logger(),
      host,
    )
    await runtime.start()
    expect(host.authorizeHostAsOwned).not.toHaveBeenCalled()

    await runtime.pollClientOAuthQrLogin('qr-session-identifier-0001')

    expect(authenticate).toHaveBeenCalledOnce()
    expect(host.authorizeHostAsOwned).toHaveBeenCalledWith('fresh-access-token', 'owner@example.com')
    await runtime.close()
  })

  it('leaves a working Host authorization untouched after signing in', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-client-host-keep-'))
    directories.push(directory)
    const host = {
      hostStatus: vi.fn(() => ({
        configured: true,
        online: true,
        reconnecting: false,
        authorized: true,
        accountRequired: false,
      })),
      hasStoredAuthorization: vi.fn(async () => true),
      reconnectHost: vi.fn(),
      clearHostAuthorization: vi.fn(),
      authorizeHostAsOwned: vi.fn(),
      authorizeHostWithAccount: vi.fn(),
      authorizeHostWithCode: vi.fn(),
    } satisfies HostAuthorizationControl
    const authenticate = vi.fn(async () => ({ accessToken: 'fresh-access-token', account: 'owner@example.com' }))
    const runtime = new ClientModeRuntime(
      config(),
      new IdentityStore({ directory }),
      {
        bindIdentity: vi.fn(),
        hasStoredAuthorization: vi.fn(async () => true),
        authenticate,
        pollOAuthQrLogin: vi.fn(async () => ({ status: 'complete' })),
      } as unknown as ClientServerApi,
      logger(),
      host,
    )
    await runtime.start()

    await runtime.pollClientOAuthQrLogin('qr-session-identifier-0002')

    expect(authenticate).not.toHaveBeenCalled()
    expect(host.authorizeHostAsOwned).not.toHaveBeenCalled()
    await runtime.close()
  })

  it('requires local Host authorization before listing devices', async () => {
    const rows = ['ACCOUNT_AUTH_REQUIRED', 'DEVICE_OWNERSHIP_REQUIRED', 'DEVICE_REVOKED', 'AUTH_INVALID', 'TOKEN_EXPIRED'] as const
    await runScenarios(
      rows.map((row, index) => {
        const error = row
        return {
          name: scenarioName('does not list devices when the local Host authorization is %s', row, index),
          run: async () => {
            const directory = await mkdtemp(join(tmpdir(), 'dsh-client-host-auth-'))
            directories.push(directory)
            const listDevices = vi.fn(async () => [])
            const host = {
              hostStatus: vi.fn(() => ({
                configured: true,
                online: false,
                reconnecting: false,
                error,
                authorized: true,
                accountRequired: true,
              })),
            } as unknown as HostAuthorizationControl
            const runtime = new ClientModeRuntime(
              config(),
              new IdentityStore({ directory }),
              { bindIdentity: vi.fn(), listDevices } as unknown as ClientServerApi,
              logger(),
              host,
            )
            await runtime.start()

            await expect(runtime.devices()).rejects.toMatchObject({ code: error })
            // The browser must receive the domain code, not the envelope's
            // generic "internal" code, to return to account authorization.
            const result = await runtime.handleControl('devices', {}, new AbortController().signal)
            expect(() => unwrapControlResult(result, 'Request failed')).toThrow(expect.objectContaining({ code: error }))
            expect(listDevices).not.toHaveBeenCalled()
            await runtime.close()
          },
        }
      }),
      async () => {
        await cleanupScenario1()
      },
    )
  })

  it('hydrates paginated and legacy directories with bounded authorization work and stable order', async () => {
    await runScenarios([50, 301].map(pageSize => ({ name: `page size ${pageSize}`, run: async () => {
      const directory = await mkdtemp(join(tmpdir(), 'dsh-directory-pages-'))
      directories.push(directory)
      const identityKey = generateKeyPair(new Uint8Array(32).fill(21)).publicKey
      const hosts = Array.from({ length: 301 }, (_, i) => ({ deviceId: `host-${i}`, name: `Host ${i}`,
        role: 'host' as const, platform: 'linux', membershipId: `membership-${i}`, identityKey }))
      let active = 0, peak = 0, completed = 0
      const server = {
        baseUrl: 'https://remote.test', bindIdentity() {},
        async *devicePages() {
          for (let i = 0; i < hosts.length; i += pageSize) {
            expect(completed).toBe(i)
            yield hosts.slice(i, i + pageSize)
          }
        },
        async deviceFor(id: string) {
          active++; peak = Math.max(peak, active)
          try {
            if (active > 8) throw new Error('directory request overload')
            await new Promise(resolve => setTimeout(resolve, Number(id.slice(5)) % 3))
            return hosts.find(host => host.deviceId === id)!
          } finally { active-- }
        },
        async presenceFor() { completed++; return { online: true } },
      } as unknown as ClientServerApi
      const identities = new IdentityStore({ directory })
      const runtime = new ClientModeRuntime(config(), identities, server, logger())
      await runtime.start()
      try {
        const devices = await runtime.devices()
        expect(devices.map(device => device.deviceId)).toEqual(hosts.map(host => host.deviceId))
        expect(devices.every(device => device.online)).toBe(true)
        expect(peak).toBeGreaterThan(1)
        expect(peak).toBeLessThanOrEqual(8)
        expect(completed).toBe(301)
        expect(hosts.every(host => identities.trustedPeer(host.deviceId)?.publicKey === identityKey)).toBe(true)
      } finally { await runtime.close() }
    } })), cleanupScenario1)
  })

  it('cancels queued discovery without starting another page or pinning late identities', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-directory-cancel-'))
    directories.push(directory)
    let ready!: () => void
    const started = new Promise<void>(resolve => { ready = resolve })
    let calls = 0, pages = 0
    const hosts = Array.from({ length: 50 }, (_, i) => ({ deviceId: `host-${i}`, name: `Host ${i}`,
      platform: 'linux', membershipId: `membership-${i}` }))
    const presenceFor = vi.fn()
    const server = { bindIdentity() {},
      async *devicePages() { pages++; yield hosts; pages++; yield hosts },
      async deviceFor(_id: string, signal: AbortSignal) {
        calls++
        return new Promise((_, reject) => {
          signal.addEventListener('abort', () => reject(signal.reason), { once: true })
          if (calls === 8) ready()
        })
      }, presenceFor,
    } as unknown as ClientServerApi
    const identities = new IdentityStore({ directory })
    const runtime = new ClientModeRuntime(config(), identities, server, logger())
    await runtime.start()
    const controller = new AbortController()
    const rejected = expect(runtime.devices(controller.signal)).rejects.toThrow('cancel discovery')
    try {
      await started
      controller.abort(new Error('cancel discovery'))
      await rejected
      expect(calls).toBe(8)
      expect(pages).toBe(1)
      expect(presenceFor).not.toHaveBeenCalled()
      expect(identities.trustedPeer('host-0')).toBeUndefined()
    } finally { controller.abort(); await runtime.close() }
  })

  it('pins Host identity from an account-authorized device detail and rejects key replacement', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'dsh-client-trust-'))
    directories.push(directory)
    const identities = new IdentityStore({ directory })
    const first = generateKeyPair(new Uint8Array(32).fill(21))
    const replacement = generateKeyPair(new Uint8Array(32).fill(22))
    let identityKey = first.publicKey
    const server = {
      baseUrl: 'https://dsh.r2049.cn',
      bindIdentity: vi.fn(),
      devicePages: async function* () { yield [{
        deviceId: 'host-device-1',
        name: 'Workstation',
        platform: 'linux',
        membershipId: 'membership-1',
      }] },
      deviceFor: vi.fn(async () => ({
        deviceId: 'host-device-1',
        name: 'Workstation',
        role: 'host' as const,
        platform: 'linux',
        identityKey,
        membershipId: 'membership-1',
      })),
      presenceFor: vi.fn(async () => ({ online: true })),
    } as unknown as ClientServerApi
    const runtime = new ClientModeRuntime(config(), identities, server, logger())
    await runtime.start()

    await expect(runtime.devices()).resolves.toMatchObject([{ deviceId: 'host-device-1', online: true }])
    expect(identities.trustedPeer('host-device-1')).toMatchObject({
      publicKey: first.publicKey,
      membershipId: 'membership-1',
    })

    identityKey = replacement.publicKey
    await expect(runtime.devices()).rejects.toMatchObject({ code: 'PEER_IDENTITY_MISMATCH' })
    expect(identities.trustedPeer('host-device-1')?.publicKey).toBe(first.publicKey)
    await runtime.close()
  })
})

function config(): ResolvedConfig {
  return {
    terminal: { enabled: false },
    httpServerAllowlist: [],
    sidebar: { entry: 'standard' },
    loopback: { ports: [] },
    enabled: true,
    role: 'both',
    serverUrl: 'https://dsh.r2049.cn',
    deviceName: 'Local Harness',
    forceRelay: false,
    rotatePinnedPeerKey: false,
    logLevel: 'error',
    reconnect: { enabled: true, initialDelayMs: 100, maxDelayMs: 1_000, jitter: 0 },
    codex: { enabled: false, binary: 'codex' },
    cursor: { enabled: false, binary: 'agent' },
  }
}

function logger(): SafeLogger {
  return { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() } as unknown as SafeLogger
}
