import type { Context, Volatile } from '@deepseek-ai/cordis'

export interface Config {
  enabled?: boolean
  role?: 'host' | 'client' | 'both'
  serverUrl?: string
  httpServerAllowlist?: string[]
  deviceName?: string
  terminal?: { enabled?: boolean }
  remoteTools?: { enabled?: boolean }
  sidebar?: { entry?: 'standard' | 'compact' }
  hostControl?: { enabled?: boolean }
  loopback?: { ports?: number[] }
  forceRelay?: boolean
  /** Requires a server supporting remote.multi-host.v1. Default: false. */
  multiHost?: boolean
  rotatePinnedPeerKey?: boolean
  logLevel?: 'debug' | 'info' | 'warn' | 'error'
  reconnect?: boolean | {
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
  acp?: {
    enabled?: boolean
    backends?: Array<{
      id: string
      enabled?: boolean
      command?: string
      args?: string[]
      cwd?: string
    }>
    backend?: string
    command?: string
    args?: string[]
    cwd?: string
  }
}

export interface RemoteWebSource {
  call(input: unknown): Promise<unknown>
  close(): void
}

export interface RemoteWebLink {
  call(input: unknown, signal?: AbortSignal): Promise<unknown>
  onClose(listener: () => void): () => void
}

export interface RemoteHostService {
  registerWebSource(factory: () => RemoteWebSource): () => void
  registerOwnedClient(descriptor: unknown): Promise<{
    serverUrl: string
    deviceId: string
    identityKey: string
    tokens: unknown
    account: string
  }>
  createAcpSourcePort(backend: string, storageDir?: string): unknown
}

export interface RemoteHostClient {
  authorizeThroughHost(): Promise<void>
  disconnectHost(hostId: string): Promise<void>
  webForHost(hostId: string, identityKey: string, signal?: AbortSignal): Promise<RemoteWebLink>
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    dshRemote: RemoteHostService
    dshRemoteClient: RemoteHostClient
  }
}

export declare const name: 'ds-harness-remote'
export declare const Config: unknown
export declare function apply(ctx: Context, config?: Config | Volatile<Config>): void
export declare function runCli(args?: readonly string[]): Promise<number>
