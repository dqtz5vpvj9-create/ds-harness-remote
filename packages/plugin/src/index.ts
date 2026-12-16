import { basename, dirname } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { SettingsForms } from '@deepseek-ai/dsh-settings'
import { ClientModeRuntime, type HostConnectionHandle } from './client-runtime.js'
import {
  Config,
  entryConfigSchema,
  resolveConfig,
  type Config as ConfigShape,
  type ConfigInput,
  type EntryConfig,
  type ResolvedConfig,
} from './config.js'
import type { HostWebServerLike } from './control-route.js'
import { PluginControlRuntime, type PluginSettingsBinding } from './control-runtime.js'
import { runHmrSafe, type HmrContextLike } from './hmr-safe-settings.js'
import { HostLogStore, resolveHostLogPath } from './host-log-store.js'
import {
  IdentityStore,
  prepareDefaultIdentityDirectory,
  resetDefaultIdentityRoles,
  serverStorageDirectory,
} from './identity-store.js'
import { SafeLogger, type LogLevel } from './logging.js'
import { LocalPluginUpgrade, type PluginManagerUpdate } from './plugin-self-update.js'
import { safeStartupError } from './safe-error.js'
import { ClientServerApi } from './server-api.js'
import { ServerCredentialStore } from './server-credentials.js'
import { HostPluginRuntime } from './service.js'
import { PluginUpdateChecker } from './update-check.js'

declare module '@deepseek-ai/cordis' {
  interface Context {
    dshRemote: HostPluginRuntime
    dshRemoteClient: ClientModeRuntime
  }
}

export const name = 'ds-harness-remote'
export { Config }

const legacyLoaderModuleNames = new Set(['@dsh-remote/plugin'])
const pluginSettingsNamespace = 'ds-harness-remote'
const DEFAULT_ENTRY_ID = 'ds-harness-remote'
const INCLUDE_ENTRY_PREFIX = 'include:'

interface LegacySettingsScopeLike {
  get(): ConfigInput
  replace(section: Config): Promise<unknown>
}

interface LegacySettingsProviderLike {
  register(ns: string, schema: unknown, options: {
    base?: ConfigInput
    applies?: 'live' | 'restart'
    validate?: (value: ConfigInput) => void
  }): LegacySettingsScopeLike
}

type SettingsServiceLike = SettingsForms | LegacySettingsProviderLike

interface LoaderEntryLike {
  id: string
  options: {
    id: string
    name?: string
    disabled?: boolean | null
  }
}

interface LoaderLike {
  entries(): Iterable<LoaderEntryLike>
  locate?(fiber?: unknown): string | undefined
  update(id: string, options: { disabled?: boolean | null }): unknown
}

export function apply(ctx: Context, entry: EntryConfig | ConfigShape | undefined = undefined): void {
  const readConfig = (): ConfigInput => readEntryConfig(entry)
  const entryId = locateEntryId(ctx)
  ctx.inject(['settings'], async (settingsContext) => {
    const settings = settingsContext.settings
    if (!isLegacySettingsProvider(settings)) {
      settingsContext.effect(() => settings.configure({ auto: false }, ctx.fiber))
    }
    await activate(settingsContext, readConfig, entryId)
  })
}

async function activate(
  ctx: Context,
  readConfig: () => ConfigInput,
  entryId: string,
): Promise<void> {
  const settings = ctx.get('settings', false) as SettingsServiceLike | undefined
  const settingsBinding = await createSettingsBinding(ctx, settings, readConfig, entryId)
  const immediateConnection = ctx.get('connection', false) as HostConnectionHandle | undefined
  const immediateWebServer = ctx.get('webServer', false) as HostWebServerLike | undefined
  const config: ResolvedConfig = resolveConfig(settingsBinding?.get() ?? readConfig())
  const logStore = new HostLogStore({ filePath: resolveHostLogPath({ profile: resolveLogProfileName(ctx) }) })
  const readSafeLogLevel = (): LogLevel => {
    try {
      const raw = (settingsBinding?.get() ?? readConfig()).logLevel
      if (raw === 'debug' || raw === 'info' || raw === 'warn' || raw === 'error') return raw
    } catch { /* Keep logging with initial level if live config cannot be read. */ }
    return config.logLevel
  }
  const logger = new SafeLogger({
    debug: message => { logStore.record('debug', message); ctx.logger.debug(message); console.debug(message) },
    info: message => { logStore.record('info', message); ctx.logger.info(message); console.info(message) },
    warn: message => { logStore.record('warn', message); ctx.logger.warn(message); console.warn(message) },
    error: message => { logStore.record('error', message); ctx.logger.error(message); console.error(message) },
  }, readSafeLogLevel)
  let defaultIdentityDirectory = new IdentityStore().directory
  let initialStorageError: unknown
  try {
    defaultIdentityDirectory = await prepareDefaultIdentityDirectory()
  } catch (error) {
    initialStorageError = error
  }

  const bindControlRoute = (controlRuntime: PluginControlRuntime, onConnected?: () => void) => {
    if (immediateConnection !== undefined) {
      onConnected?.()
      return controlRuntime.register(immediateConnection, immediateWebServer)
    }
    let disposeLate: (() => Promise<void>) | undefined
    ctx.inject(['connection'], connCtx => {
      const conn = connCtx.get('connection', false) as HostConnectionHandle | undefined
      if (conn === undefined) return
      const ws = connCtx.get('webServer', false) as HostWebServerLike | undefined
      connCtx.effect(() => {
        onConnected?.()
        const dispose = controlRuntime.register(conn, ws)
        disposeLate = dispose
        return async () => {
          if (disposeLate === dispose) disposeLate = undefined
          await dispose()
        }
      }, 'ds-harness-remote control route')
    })
    return async () => {
      await disposeLate?.()
      disposeLate = undefined
    }
  }

  if (!config.enabled) {
    const controlRuntime = new PluginControlRuntime(
      config,
      defaultIdentityDirectory,
      settingsBinding,
      undefined,
      undefined,
      undefined,
      undefined,
      true,
      logStore,
    )
    if (initialStorageError !== undefined) {
      logger.error('Remote plugin startup failed', safeStartupError(initialStorageError))
      controlRuntime.setStartupFailure(initialStorageError, { storageAvailable: false })
    }
    ctx.effect(() => {
      const dispose = bindControlRoute(controlRuntime)
      return async () => {
        await dispose()
        await logStore.flush()
      }
    }, 'ds-harness-remote disabled control')
    return
  }

  const updateChecker = new PluginUpdateChecker(logger)
  const pluginUpgrade = new LocalPluginUpgrade(
    updateChecker,
    () => readPluginManager(ctx),
    listener => {
      const buses = ctx.events === ctx[Context.root].events ? [ctx[Context.root].events] : [ctx[Context.root].events, ctx.events]
      const dispose = buses.map(events => events.on('plugin-manager/update-state', listener, { global: true }))
      return () => { for (const stop of dispose) stop() }
    },
  )

  const createRuntimes = (nextConfig: ResolvedConfig) => {
    const hostIdentities = new IdentityStore({
      directory: nextConfig.serverUrl === undefined
        ? defaultIdentityDirectory
        : serverStorageDirectory(defaultIdentityDirectory, nextConfig.serverUrl, 'host'),
      role: 'host',
    })
    const runtime = new HostPluginRuntime(nextConfig, hostIdentities, logger)

    let clientRuntime: ClientModeRuntime | undefined
    const activeConnection = ctx.get('connection', false) as HostConnectionHandle | undefined
    if (nextConfig.serverUrl !== undefined && (activeConnection !== undefined || nextConfig.multiHost || nextConfig.role === 'client' || nextConfig.role === 'both')) {
      const clientIdentities = new IdentityStore({
        directory: serverStorageDirectory(defaultIdentityDirectory, nextConfig.serverUrl, 'client'),
        role: 'client',
      })
      clientRuntime = new ClientModeRuntime(
        nextConfig,
        clientIdentities,
        new ClientServerApi(nextConfig.serverUrl, new ServerCredentialStore(clientIdentities.directory), fetch, nextConfig.httpServerAllowlist),
        logger,
        runtime,
      )
    }

    return { runtime, clientRuntime }
  }

  let runtime: HostPluginRuntime | undefined
  let clientRuntime: ClientModeRuntime | undefined
  let hostServiceProvided = false
  let clientServiceProvided = false
  if (initialStorageError === undefined) {
    ;({ runtime, clientRuntime } = createRuntimes(config))
  }
  let closed = false
  let startup: Promise<void> | undefined
  let replacement: Promise<{ client: ClientModeRuntime | undefined; host: HostPluginRuntime }> | undefined

  const syncOptionalService = (
    serviceName: 'dshRemote' | 'dshRemoteClient',
    value: HostPluginRuntime | ClientModeRuntime,
    owned: boolean,
  ) => {
    try {
      if (serviceName === 'dshRemote') {
        if (owned) ctx.dshRemote = value as HostPluginRuntime
        else ctx.provide('dshRemote', value as HostPluginRuntime)
      } else if (owned) {
        ctx.dshRemoteClient = value as ClientModeRuntime
      } else {
        ctx.provide('dshRemoteClient', value as ClientModeRuntime)
      }
      return true
    } catch {
      logger.warn('failed to provide remote service', {
        service: serviceName,
        code: 'SERVICE_PROVIDE_CONFLICT',
      })
      return false
    }
  }

  const replaceServer = (next: ResolvedConfig) => {
    const previousReplacement = replacement
    const operation = async () => {
      await startup?.catch(() => undefined)
      await previousReplacement?.catch(() => undefined)
      if (closed) throw new Error('Remote plugin is closed')
      const shutdown = await Promise.allSettled([clientRuntime?.close(), runtime?.close()])
      const failure = shutdown.find(result => result.status === 'rejected')
      if (failure?.status === 'rejected') throw failure.reason
      if (closed) throw new Error('Remote plugin is closed')
      defaultIdentityDirectory = await prepareDefaultIdentityDirectory()
      controlRuntime.setIdentityDirectory(defaultIdentityDirectory)
      const fresh = createRuntimes(next)
      try {
        await fresh.runtime.start()
        await fresh.clientRuntime?.start()
        if (closed) throw new Error('Remote plugin is closed')
      } catch (error) {
        await Promise.allSettled([fresh.clientRuntime?.close(), fresh.runtime.close()])
        throw error
      }
      runtime = fresh.runtime
      clientRuntime = fresh.clientRuntime
      controlRuntime.clearStartupFailure()
      hostServiceProvided = syncOptionalService('dshRemote', runtime, hostServiceProvided)
      if (clientRuntime !== undefined) {
        clientServiceProvided = syncOptionalService('dshRemoteClient', clientRuntime, clientServiceProvided)
      }
      if (ctx.get('connection', false) !== undefined) updateChecker.start()
      return { client: clientRuntime, host: runtime }
    }
    replacement = operation()
    return replacement
  }

  const controlRuntime = new PluginControlRuntime(
    config,
    defaultIdentityDirectory,
    settingsBinding,
    clientRuntime,
    runtime,
    replaceServer,
    pluginUpgrade,
    true,
    logStore,
  )
  if (initialStorageError !== undefined) {
    controlRuntime.setStartupFailure(initialStorageError, { storageAvailable: false })
  }

  if (runtime !== undefined) {
    hostServiceProvided = syncOptionalService('dshRemote', runtime, hostServiceProvided)
  }
  if (clientRuntime !== undefined) {
    clientServiceProvided = syncOptionalService('dshRemoteClient', clientRuntime, clientServiceProvided)
  }
  await disableLegacyLoaderEntries(ctx, logger)
  await ctx.effect(async () => {
    let hasConnection = immediateConnection !== undefined
    const disposeControl = bindControlRoute(controlRuntime, () => {
      hasConnection = true
    })
    if (initialStorageError !== undefined) {
      logger.error('Remote plugin startup failed', safeStartupError(initialStorageError))
    } else {
      try {
        startup = (async () => {
          await runtime!.start()
          if (clientRuntime !== undefined) {
            await clientRuntime.start()
          }
        })()
        await startup
        if (hasConnection) updateChecker.start()
      } catch (error) {
        logger.error('Remote plugin startup failed', safeStartupError(error))
        controlRuntime.setStartupFailure(error)
        await Promise.allSettled([clientRuntime?.close(), runtime?.close()])
      }
    }
    return async () => {
      closed = true
      updateChecker.stop()
      await replacement?.catch(() => undefined)
      await disposeControl()
      await clientRuntime?.close()
      await runtime?.close()
      await logStore.flush()
    }
  }, 'ds-harness-remote lifecycle')
}

function resolveLogProfileName(ctx: Context): string | undefined {
  const envProfile = process.env.DSH_PROFILE?.trim()
  if (envProfile) return envProfile
  const baseDir = (ctx[Context.root] as { baseDir?: unknown } | undefined)?.baseDir
  if (typeof baseDir === 'string' && baseDir.trim().length > 0) {
    const trimmed = baseDir.trim()
    if (basename(dirname(trimmed)) === 'profiles') {
      const segment = basename(trimmed)
      if (segment.length > 0) return segment
    }
  }
  return undefined
}

function readEntryConfig(entry: EntryConfig | ConfigShape | undefined): ConfigInput {
  if (entry === undefined) return {}
  return isEntryConfig(entry) ? entry.get() : entry
}

function isEntryConfig(value: EntryConfig | ConfigShape): value is EntryConfig {
  return typeof (value as { get?: unknown }).get === 'function'
}

function readPluginManager(ctx: Context): PluginManagerUpdate | undefined {
  const candidate = ctx.get('pluginManager', false) ?? ctx[Context.root].get('pluginManager', false)
  if (
    typeof candidate !== 'object'
    || candidate === null
    || typeof (candidate as { listBundles?: unknown }).listBundles !== 'function'
    || typeof (candidate as { updateBundle?: unknown }).updateBundle !== 'function'
  ) return undefined
  return candidate as PluginManagerUpdate
}

function locateEntryId(ctx: Context): string {
  const loader = ctx.get('loader', false) as LoaderLike | undefined
  const located = loader?.locate?.(ctx.fiber)
  if (located === undefined) return DEFAULT_ENTRY_ID
  if (typeof loader?.entries === 'function') {
    for (const entry of loader.entries()) {
      if (entry.id === located) return entry.options.id
    }
  }
  return located.startsWith(INCLUDE_ENTRY_PREFIX) ? located.slice(INCLUDE_ENTRY_PREFIX.length) : located
}

async function createSettingsBinding(
  ctx: Context,
  settings: SettingsServiceLike | undefined,
  readConfig: () => ConfigInput,
  entryId: string,
): Promise<PluginSettingsBinding | undefined> {
  if (settings === undefined) return undefined
  const hmr = ctx.get('hmr', false) as HmrContextLike | undefined
  if (!isLegacySettingsProvider(settings)) {
    return {
      get: readConfig,
      replace: section => runHmrSafe<void>(async () => { await settings.replace(entryId, section) }, hmr),
    }
  }
  const base = readConfig()
  const resolveRegistration = (input?: unknown) =>
    entryConfigSchema((input === undefined ? base : input) as Parameters<typeof entryConfigSchema>[0])
  const scope = settings.register(pluginSettingsNamespace, resolveRegistration, {
    base,
    applies: 'restart',
    validate: value => { resolveConfig(value) },
  })
  return {
    get: () => scope.get(),
    replace: section => runHmrSafe<void>(async () => { await scope.replace(section) }, hmr),
  }
}

function isLegacySettingsProvider(value: unknown): value is LegacySettingsProviderLike {
  return typeof value === 'object' && value !== null
    && typeof (value as { register?: unknown }).register === 'function'
}

async function disableLegacyLoaderEntries(ctx: Context, logger: SafeLogger): Promise<void> {
  const loader = ctx.get('loader', false) as LoaderLike | undefined
  if (!isLoaderLike(loader)) return

  const currentEntryId = loader.locate?.(ctx.fiber)
  for (const entry of loader.entries()) {
    const moduleName = entry.options.name
    if (moduleName === undefined || !legacyLoaderModuleNames.has(moduleName)) continue
    if (entry.id === currentEntryId || entry.options.disabled === true) continue

    try {
      await loader.update(entry.id, { disabled: true })
      logger.warn('disabled legacy loader entry', { entryId: entry.id, moduleName })
    } catch {
      logger.warn('failed to disable legacy loader entry', {
        entryId: entry.id,
        moduleName,
        code: 'LOADER_UPDATE_FAILED',
      })
    }
  }
}

function isLoaderLike(value: unknown): value is LoaderLike {
  return typeof value === 'object' && value !== null
    && typeof (value as { entries?: unknown }).entries === 'function'
    && typeof (value as { update?: unknown }).update === 'function'
}

export type { ResolvedConfig } from './config.js'
export { resolveConfig } from './config.js'
export { ConnectionController, ConnectionRejectedError } from './connection-controller.js'
export type { PeerConnectionContext, RpcRouterFactory } from './connection-controller.js'
export {
  fingerprint,
  IdentityInvalidError,
  IdentityStore,
  prepareDefaultIdentityDirectory,
  resetDefaultIdentityRoles,
  serverStorageDirectory,
} from './identity-store.js'
export type { HostIdentity, IdentityErrorCode, RemoteDeviceRole, ResetIdentityOptions, TrustedPeer } from './identity-store.js'
export { ClientServerApi, HostServerApi, ServerApiError } from './server-api.js'
export { HostServerConnection } from './server-connection.js'
export type { WebSocketFactory } from './server-connection.js'
export { ServerCredentialStore, ServerCredentialsInvalidError } from './server-credentials.js'
export type { ServerCredentials } from './server-credentials.js'
export { HOST_CAPABILITIES, RpcError, RpcRouter } from './rpc-router.js'
export { HostPluginRuntime } from './service.js'
export { ClientModeError, ClientModeRuntime } from './client-runtime.js'
export { PluginControlRuntime } from './control-runtime.js'
export { ClientSecureTransport } from './client-secure-transport.js'
export { runCli } from './cli.js'
export type { RemoteCliDependencies } from './cli.js'
export type { AuthenticatedPeerChannel } from './types.js'
