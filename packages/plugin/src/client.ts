import type { LocaleKey, Translate } from './client-locale.js'
import { en, localeNamespace, ru, uk, zh } from './client-locale.js'
import { subscribeRemoteRecovery } from './client-recovery.js'
import { unwrapControlResult } from './client/control-result.js'
import { createRemotePluginOptions } from './client/settings.js'
import { installStyle } from './client/shell.js'
import type {
  ClientReact,
  ControlResult,
  RemoteStatus,
} from './client/types.js'
import { CONTROL_RPC_PREFIX, STATUS_STREAM_PATH } from './control-route.js'
import { createStatusFeed } from './status-stream.js'

declare global {
  interface Window {
    __ModuleLoader__: {
      load(input: { id: string; factory: (require: (id: string) => unknown) => unknown }): void
    }
    __DS_HARNESS_REMOTE_CLIENT_ACTIVE__?: boolean
  }
}

declare const DSH_REMOTE_CLIENT_MODULE_ID: string | undefined

const clientModuleId = typeof DSH_REMOTE_CLIENT_MODULE_ID === 'string'
  ? DSH_REMOTE_CLIENT_MODULE_ID
  : 'ds-harness-remote'
const controlRouteBackoffStepsMs = [1_000, 2_000, 5_000, 10_000, 30_000] as const

class ControlRouteUnavailableError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'ControlRouteUnavailableError'
  }
}

function controlRouteUnavailableStatus(): RemoteStatus {
  return {
    mode: 'local',
    available: false,
    controlUnavailable: true,
    connected: false,
    transport: 'Disconnected',
    remoteFeatures: { web: false, capabilities: [] },
    hostAuthorizationAvailable: false,
  }
}

window.__ModuleLoader__.load({
  id: clientModuleId,
  factory: require => {
    const module = { exports: {} as Record<string, unknown> }
    const React = require('react') as ClientReact
    const RemotePluginOptions = createRemotePluginOptions(React)

    function RemotePluginSettingsAction(props: { t: Translate; subject?: unknown }): unknown {
      if (pluginSubjectPackageName(props.subject) !== 'ds-harness-remote') return null
      const label = props.t('openPluginSettings')
      return React.createElement('button', {
        type: 'button',
        className: 'dshRemoteDetailSettingsAction',
        'aria-label': label,
        onClick: (event: Event) => {
          const button = event.currentTarget as Element | null
          const page = button?.closest('[data-plugin-detail],[data-plugin-row-detail]') ?? document
          const target = page.querySelector('[data-dsh-remote-settings]')
          target?.scrollIntoView({ behavior: 'smooth', block: 'start' })
        },
      }, label)
    }

    const inject = ['connection', 'slots', 'locale']

    function apply(ctx: {
      connection: { rpc: { call(channel: string, endpoint: string, payload: unknown): Promise<ControlResult> }; reconnect?(): void }
      effect(effect: () => (() => void), label: string): void
      locale: {
        bind(namespace: string): Translate
        getLocale(): { active: 'zh' | 'en' }
        register(namespace: string, dictionaries: { zh: typeof zh; en: typeof en } & Record<string, Record<LocaleKey, string>>): () => void
      }
      slots: {
        inject(name: string, factory: () => unknown): void
        register(options: Record<string, unknown>, component: unknown): unknown
      }
    }): void {
      if (window.__DS_HARNESS_REMOTE_CLIENT_ACTIVE__) return
      window.__DS_HARNESS_REMOTE_CLIENT_ACTIVE__ = true
      ctx.effect(() => () => { window.__DS_HARNESS_REMOTE_CLIENT_ACTIVE__ = false }, 'ds-harness-remote: client singleton')

      const t = ctx.locale.bind(localeNamespace)
      let controlRouteRetryAfter = 0
      let controlRouteBackoffIndex = 0
      const control = async <T,>(endpoint: string, payload: unknown = {}): Promise<T> => {
        if (endpoint === 'status' && Date.now() < controlRouteRetryAfter) {
          return controlRouteUnavailableStatus() as T
        }
        let result: ControlResult
        try {
          result = await ctx.connection.rpc.call(CONTROL_RPC_PREFIX, endpoint, payload)
          controlRouteRetryAfter = 0
          controlRouteBackoffIndex = 0
        } catch (reason) {
          if (!isMissingControlRoute(reason)) throw reason
          const delayMs = controlRouteBackoffStepsMs[Math.min(controlRouteBackoffIndex, controlRouteBackoffStepsMs.length - 1)]!
          controlRouteBackoffIndex += 1
          controlRouteRetryAfter = Date.now() + delayMs
          if (endpoint === 'status') return controlRouteUnavailableStatus() as T
          throw new ControlRouteUnavailableError(t('remoteControlUnavailable'))
        }
        return unwrapControlResult(result, t('remoteRequestFailed')) as T
      }

      const statusFeed = createStatusFeed<RemoteStatus>({
        url: STATUS_STREAM_PATH.slice(1),
        readStatus: () => control<RemoteStatus>('status'),
        // Local mode has no remote carrier to recover. Opening plugin settings
        // wakes the feed immediately, remote connections keep the normal cadence.
        backgroundIntervalMs: status => status.mode === 'local' ? 30_000 : undefined,
        onFallback: reason => {
          console.warn('ds-harness-remote: status event stream unavailable, polling status instead:', reason)
        },
      })
      ctx.effect(() => () => statusFeed.close(), 'ds-harness-remote: status stream')
      ctx.effect(() => subscribeRemoteRecovery(statusFeed, () => ctx.connection.reconnect?.()), 'ds-harness-remote: carrier recovery')
      ctx.effect(() => ctx.locale.register(localeNamespace, { zh, en, ru, uk }), 'ds-harness-remote: dictionaries')
      ctx.effect(() => installStyle(clientModuleId), 'ds-harness-remote: client styles')

      ctx.slots.inject('plugins.row.config', () => ctx.slots.register({
        name: 'plugins.row.config',
        key: 'ds-harness-remote#ds-harness-remote',
        locale: localeNamespace,
        inject: () => ({
          control,
          statusFeed,
          preferredQrProvider: ctx.locale.getLocale().active === 'zh' ? 'zhihu' : 'github',
        }),
      }, RemotePluginOptions))

      ctx.slots.inject('plugins.bundle.config', () => ctx.slots.register({
        name: 'plugins.bundle.config',
        key: 'ds-harness-remote',
        locale: localeNamespace,
        inject: () => ({
          control,
          statusFeed,
          preferredQrProvider: ctx.locale.getLocale().active === 'zh' ? 'zhihu' : 'github',
        }),
      }, RemotePluginOptions))

      ctx.slots.inject('plugins.detail.actions', () => ctx.slots.register({
        name: 'plugins.detail.actions',
        id: 'ds-harness-remote-settings-link',
        order: 30,
        locale: localeNamespace,
        inject: () => ({}),
      }, RemotePluginSettingsAction))
    }

    function pluginSubjectPackageName(subject: unknown): string | undefined {
      if (typeof subject !== 'object' || subject === null) return undefined
      const pkg = (subject as { pkg?: unknown }).pkg
      if (typeof pkg !== 'object' || pkg === null) return undefined
      const name = (pkg as { name?: unknown }).name
      return typeof name === 'string' ? name : undefined
    }

    function isMissingControlRoute(reason: unknown): boolean {
      return reason instanceof Error
        && reason.message.startsWith(`transport failure for ${CONTROL_RPC_PREFIX}/`)
        && (reason.message.endsWith(': HTTP 404') || reason.message.endsWith(': HTTP 405'))
    }

    module.exports.apply = apply
    module.exports.inject = inject
    return module.exports
  },
})
