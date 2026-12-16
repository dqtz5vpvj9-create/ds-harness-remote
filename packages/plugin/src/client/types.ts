import type { LocaleKey } from '../client-locale.js'

export interface ControlResult<T = unknown> {
  ok: boolean
  value?: T
  error?: { code?: string; message?: string; details?: Record<string, unknown> }
}

export type RemoteTransportPreference = 'lan' | 'p2p' | 'turn' | 'relay'

export interface RemoteStatus {
  mode: 'local' | 'remote'
  target?: { deviceId: string; name: string }
  available: boolean
  controlUnavailable?: boolean
  startupError?: {
    code: string
    message: string
  }
  deviceName?: string
  deviceId?: string
  serverUrl?: string
  connected?: boolean
  recoveryGeneration?: number
  clientAuthRequired?: boolean
  connectedTargetDeviceId?: string
  transport?: 'LAN' | 'P2P' | 'TURN' | 'Relay' | 'Disconnected'
  preferredTransports?: RemoteTransportPreference[]
  connectionProgress?: {
    targetDeviceId: string
    phase: 'checking-host' | 'authorizing-peer' | 'probing' | 'connected'
    activeTransports?: RemoteTransportPreference[]
  }
  remoteFeatures?: {
    web?: boolean
    capabilities?: readonly string[]
  }
  network?: RemoteNetworkDetails
  /** npm dist-tags lookup result; present after the plugin's first successful registry check. */
  update?: {
    currentVersion: string
    latestVersion: string
    checkedAt: number
    /** Set when this Desktop install can be updated in place. */
    upgrade?: 'ready'
  }
  hostAuthorizationAvailable: boolean
  host?: {
    deviceId?: string
    pairingHostOnly?: boolean
    configured: boolean
    online: boolean
    reconnecting: boolean
    recoveryExpiresAt?: number
    lastActiveAt?: number
    error?: string
    account?: string
    authorized: boolean
    accountRequired: boolean
    connectedClients?: Array<{
      deviceId: string
      name: string
      platform?: string
      mode?: 'LAN' | 'P2P' | 'TURN' | 'Relay'
    }>
  }
}

interface RemoteNetworkDetails {
  connectionId?: string
  connectedAt?: number
  recoveryExpiresAt?: number
  controlChannelUrl: string
  controlChannelState: 'connecting' | 'open' | 'closing' | 'closed'
  preferredTransports: RemoteTransportPreference[]
  local: { deviceId: string; name: string; platform: string }
  remote: { deviceId: string; name: string; platform: string }
  webRtc?: {
    mode?: 'LAN' | 'P2P' | 'TURN'
    connectionState: string
    iceConnectionState: string
    dataChannelState?: string
    localCandidateType?: string
    remoteCandidateType?: string
    localAddress?: string
    remoteAddress?: string
    protocol?: string
    relayProtocol?: string
    currentRoundTripTimeMs?: number
    availableOutgoingBitrate?: number
    bytesSent?: number
    bytesReceived?: number
  }
}

export interface RemoteDevice {
  deviceId: string
  name: string
  platform: string
  online: boolean
  clientVersion?: string
  harnessVersion?: string
}

export interface OAuthQrSession {
  qrId: string
  scanUrl: string
  expiresIn: number
}

export type OAuthProvider = string

export type LoginMethod = `oauth:${string}` | 'password'

export interface OAuthQrPollResult {
  status: 'pending' | 'expired' | 'complete'
}

interface PluginSettings {
  enabled?: boolean
  role?: 'host' | 'client' | 'both'
  serverUrl?: string
  terminal?: { enabled?: boolean }
  hostControl?: { enabled?: boolean }
  loopback?: { ports?: number[] }
  remoteTools?: { enabled?: boolean }
  forceRelay?: boolean
  logLevel?: 'debug' | 'info' | 'warn' | 'error'
  reconnect?: boolean | {
    enabled?: boolean
    initialDelayMs?: number
    maxDelayMs?: number
    jitter?: number
  }
  codex?: {
    enabled?: boolean
    binary?: string
  }
  cursor?: {
    enabled?: boolean
    binary?: string
  }
  acp?: { enabled?: boolean; backends?: Array<{ id: string; enabled?: boolean; command?: string; args?: string[]; cwd?: string }> }
  sidebar?: { entry?: SidebarEntryStyle }
}

export type SidebarEntryStyle = 'standard' | 'compact'

export interface SidebarEntryPreference {
  read: () => SidebarEntryStyle
  subscribe: (listener: () => void) => () => void
  publish: (style: SidebarEntryStyle) => void
}

export type PortalRenderer = (children: unknown, container: Element) => unknown

export interface PluginSettingsView {
  config: PluginSettings
  deviceName: string
  writable: boolean
  applies: 'live' | 'restart'
  association?: PluginAssociation
  associations?: Partial<Record<'host' | 'client', PluginAssociation>>
  acpAvailability?: Record<string, boolean>
  startupError?: {
    code: string
    message: string
  }
}

export type PluginLogLevel = 'debug' | 'info' | 'warn' | 'error'
export type PluginLogFilter = 'all' | 'warn'

export interface PluginLogEntry {
  seq: number
  timestamp: string
  level: PluginLogLevel
  line: string
}

export interface PluginLogView {
  logLevel: PluginLogLevel
  entries: PluginLogEntry[]
  totalBuffered: number
  filePath?: string
  fileError?: string
}

export interface PluginAssociation {
  method: 'account' | 'host_registration_code' | 'owned_device' | 'device_pairing'
  account?: string
}

export interface PluginConfigureResult {
  status: 'authorized'
  role: 'host' | 'client'
  account?: string
  settings: PluginSettingsView
}

export interface RemoteConnectionProgress {
  label: LocaleKey
  detail: LocaleKey
  percent: number
  transports?: RemoteTransportPreference[]
  activeTransports?: RemoteTransportPreference[]
  routeVerb?: 'trying' | 'using'
}

/** React is supplied by Harness ModuleLoader, never bundled as a second runtime. */
export type ClientReact = {
  Fragment: unknown
  createElement(type: unknown, props?: Record<string, unknown> | null, ...children: unknown[]): unknown
  useEffect(effect: () => void | (() => void), deps: unknown[]): void
  useCallback<T>(callback: T, deps: unknown[]): T
  useMemo<T>(factory: () => T, deps: unknown[]): T
  useRef<T>(initial: T): { current: T }
  useState<T>(initial: T | (() => T)): [T, (value: T | ((previous: T) => T)) => void]
  useSyncExternalStore<T>(
    subscribe: (onStoreChange: () => void) => () => void,
    getSnapshot: () => T,
    getServerSnapshot?: () => T,
  ): T
}
