import { EventEmitter } from 'node:events'
import { lstatSync, readFileSync } from 'node:fs'
import net from 'node:net'
import path from 'node:path'
import { PassThrough } from 'node:stream'
import type { ChildProcessWithoutNullStreams } from 'node:child_process'

export const DEFAULT_WIN_BROKER_STATE = 'D:/hapi/state/engine-broker.json'

function isProcessAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (err) {
    return (err as NodeJS.ErrnoException)?.code === 'EPERM'
  }
}

export function isBrokerConfigured(explicit?: string): boolean {
  if (process.env.HAPI_DSH_DISABLE_ENGINE_BROKER === '1') return false
  if (!explicit && process.env.VITEST && process.env.HAPI_DSH_ALLOW_BROKER_IN_TEST !== '1') return false
  if (process.platform === 'win32') {
    const direct = explicit ?? process.env.HAPI_DSH_ENGINE_BROKER_SOCK
    if (direct && direct.startsWith('\\\\.\\pipe\\')) return true
    if (process.env.HAPI_DSH_ENGINE_BROKER_STATE) return true
    try {
      if (lstatSync(DEFAULT_WIN_BROKER_STATE).isFile()) return true
    } catch { /* fall through */ }
    try {
      // On Windows production hosts D:/hapi/state exists even during the brief window
      // when engine-broker.json is being recreated; treat as configured so startup fails closed.
      return lstatSync(path.dirname(DEFAULT_WIN_BROKER_STATE)).isDirectory()
    } catch {
      return false
    }
  }
  return Boolean(explicit ?? process.env.HAPI_DSH_ENGINE_BROKER_SOCK)
}

export async function probeBrokerSocketConnectable(sockPath: string, timeoutMs = 400): Promise<boolean> {
  return new Promise(resolve => {
    let settled = false
    const finish = (ok: boolean) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      try { socket.destroy() } catch { /* ignore */ }
      resolve(ok)
    }
    const socket = net.createConnection(sockPath)
    const timer = setTimeout(() => finish(false), Math.max(50, timeoutMs))
    timer.unref?.()
    socket.once('connect', () => finish(true))
    socket.once('error', () => finish(false))
    socket.once('close', () => finish(false))
  })
}

export async function waitForAvailableBrokerSocket(explicit?: string, maxWaitMs?: number): Promise<string | null> {
  const tryConnectable = async (): Promise<string | null> => {
    const candidate = resolveAvailableBrokerSocket(explicit)
    if (!candidate) return null
    if (await probeBrokerSocketConnectable(candidate)) return candidate
    return null
  }
  const immediate = await tryConnectable()
  if (immediate) return immediate
  const envWait = Number(process.env.HAPI_DSH_ENGINE_BROKER_WAIT_MS)
  const effectiveWait = maxWaitMs ?? (Number.isFinite(envWait) && envWait >= 0 ? envWait : 8_000)
  if (!isBrokerConfigured(explicit) || effectiveWait <= 0) return null
  const deadline = Date.now() + effectiveWait
  let delayMs = 100
  while (Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, Math.min(delayMs, Math.max(20, deadline - Date.now()))))
    const sock = await tryConnectable()
    if (sock) return sock
    delayMs = Math.min(250, Math.round(delayMs * 1.4))
  }
  return await tryConnectable()
}

export function resolveAvailableBrokerSocket(explicit?: string): string | null {
  if (process.env.HAPI_DSH_DISABLE_ENGINE_BROKER === '1') return null
  if (!explicit && process.env.VITEST && process.env.HAPI_DSH_ALLOW_BROKER_IN_TEST !== '1') return null
  if (process.platform === 'win32') {
    const direct = explicit ?? process.env.HAPI_DSH_ENGINE_BROKER_SOCK
    if (direct && direct.startsWith('\\\\.\\pipe\\')) return direct
    const statePath = process.env.HAPI_DSH_ENGINE_BROKER_STATE ?? DEFAULT_WIN_BROKER_STATE
    try {
      const parsed = JSON.parse(readFileSync(statePath, 'utf8')) as { pid?: unknown; pipe?: unknown }
      if (typeof parsed.pid === 'number' && typeof parsed.pipe === 'string'
        && parsed.pipe.startsWith('\\\\.\\pipe\\') && isProcessAlive(parsed.pid)) {
        return parsed.pipe
      }
    } catch {
      return null
    }
    return null
  }
  // Only the configured Host may attach. An independent local Host or test
  // otherwise displaces the active client of the same broker-owned engine.
  const sockPath = explicit ?? process.env.HAPI_DSH_ENGINE_BROKER_SOCK
  if (!sockPath) return null
  try {
    const st = lstatSync(sockPath)
    if (!st.isSocket()) return null
    if (typeof process.getuid === 'function' && st.uid !== process.getuid()) return null
    if ((st.mode & 0o077) !== 0) return null
    return sockPath
  } catch {
    return null
  }
}

export interface BrokerAttachOptions {
  readonly sockPath: string
  readonly key: string
  readonly bin: string
  readonly args: readonly string[]
  readonly cwd: string
  readonly env: Record<string, string | undefined>
  readonly knownRuns?: ReadonlyArray<{ sourceSessionId?: string; runId?: string; operationId?: string }>
}

/**
 * Connects to the standalone Linux Engine Broker over Unix Domain Socket and
 * presents a ChildProcessWithoutNullStreams-compatible proxy.
 *
 * Crucially, `kill()` closes ONLY the Unix client socket without terminating the
 * broker-owned engine child, allowing `hapi-dsh-host.service` to restart freely
 * while keeping live `agy acp --stdio` sessions uninterrupted.
 */
export interface BrokerEngineStatus {
  readonly key: string
  readonly alive: boolean
  readonly pid?: number | null
  readonly startedAt?: number
  readonly engineGeneration?: string
  readonly inFlightCount: number
  readonly inFlightSessionIds?: readonly string[]
}

export interface BrokerExitedEngineStatus {
  readonly key: string
  readonly pid?: number | null
  readonly startedAt?: number
  readonly engineGeneration?: string
  readonly exitedAt?: number
  readonly code?: number | null
  readonly signal?: string | null
  readonly inFlightSessionIds?: readonly string[]
}

export interface BrokerStatusSnapshot {
  readonly engines: BrokerEngineStatus[]
  readonly lastExited: BrokerExitedEngineStatus[]
}

export async function queryBrokerSnapshot(explicit?: string): Promise<BrokerStatusSnapshot | null> {
  const sockPath = resolveAvailableBrokerSocket(explicit)
  if (!sockPath) return null
  return new Promise(resolve => {
    let settled = false
    const chunks: Buffer[] = []
    const finish = (value: BrokerStatusSnapshot | null) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      try { socket.destroy() } catch { /* ignore */ }
      resolve(value)
    }
    const socket = net.createConnection(sockPath)
    const timer = setTimeout(() => finish(null), 200)
    timer.unref?.()
    socket.on('connect', () => {
      socket.write('{"__broker":"status"}\n')
    })
    socket.on('data', (chunk: Buffer) => {
      chunks.push(chunk)
      if (!chunk.includes(10)) return
      try {
        const full = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks)
        const nl = full.indexOf(10)
        const parsed = JSON.parse(full.subarray(0, nl).toString('utf8')) as {
          ok?: boolean
          engines?: Array<Record<string, unknown>>
          lastExited?: Array<Record<string, unknown>>
        }
        if (parsed?.ok !== true || !Array.isArray(parsed.engines)) return finish(null)
        const list: BrokerEngineStatus[] = []
        for (const engine of parsed.engines) {
          if (!engine || typeof engine.key !== 'string') continue
          list.push({
            key: engine.key,
            alive: engine.alive === true,
            ...(typeof engine.pid === 'number' || engine.pid === null ? { pid: engine.pid } : {}),
            ...(typeof engine.startedAt === 'number' ? { startedAt: engine.startedAt } : {}),
            ...(typeof engine.engineGeneration === 'string' ? { engineGeneration: engine.engineGeneration } : {}),
            inFlightCount: typeof engine.inFlightCount === 'number' ? engine.inFlightCount : 0,
            ...(Array.isArray(engine.inFlightSessionIds)
              ? { inFlightSessionIds: engine.inFlightSessionIds.filter((v): v is string => typeof v === 'string') }
              : {}),
          })
        }
        const lastExited: BrokerExitedEngineStatus[] = []
        if (Array.isArray(parsed.lastExited)) {
          for (const row of parsed.lastExited) {
            if (!row || typeof row.key !== 'string') continue
            lastExited.push({
              key: row.key,
              ...(typeof row.pid === 'number' || row.pid === null ? { pid: row.pid } : {}),
              ...(typeof row.startedAt === 'number' ? { startedAt: row.startedAt } : {}),
              ...(typeof row.engineGeneration === 'string' ? { engineGeneration: row.engineGeneration } : {}),
              ...(typeof row.exitedAt === 'number' ? { exitedAt: row.exitedAt } : {}),
              ...(typeof row.code === 'number' || row.code === null ? { code: row.code } : {}),
              ...(typeof row.signal === 'string' || row.signal === null ? { signal: row.signal } : {}),
              ...(Array.isArray(row.inFlightSessionIds)
                ? { inFlightSessionIds: row.inFlightSessionIds.filter((v): v is string => typeof v === 'string') }
                : {}),
            })
          }
        }
        finish({ engines: list, lastExited })
      } catch {
        finish(null)
      }
    })
    socket.on('error', () => finish(null))
    socket.on('close', () => finish(null))
  })
}

export async function queryAllBrokerEnginesStatus(explicit?: string): Promise<BrokerEngineStatus[] | null> {
  const snap = await queryBrokerSnapshot(explicit)
  return snap ? snap.engines : null
}

export async function queryBrokerEngineStatus(key: string, explicit?: string): Promise<BrokerEngineStatus | null> {
  const engines = await queryAllBrokerEnginesStatus(explicit)
  if (!engines) return null
  return engines.find(item => item.key === key) ?? null
}

async function sendBrokerControl<T extends Record<string, unknown>>(
  payload: Record<string, unknown>,
  explicit?: string,
  timeoutMs = 6_500,
): Promise<T | null> {
  const sockPath = resolveAvailableBrokerSocket(explicit)
  if (!sockPath) {
    // P0 #1: Even on a cold-started Host before any session has attached, if Broker IS configured
    // (e.g. HAPI_DSH_ENGINE_BROKER_SOCK set on Linux or Windows Broker enabled) and the socket is
    // temporarily absent during Broker restart, NEVER return `null` (which would cause fallback to
    // local ThreadQueueContainer and create a split-brain second queue)!
    if (isBrokerConfigured(explicit)) {
      return {
        ok: false,
        brokerTransportError: true,
        code: 'BROKER_UNAVAILABLE',
        error: '源机托管服务暂未就绪，原有托管队列保持不变，请稍后重试。',
      } as unknown as T
    }
    return null
  }
  return new Promise(resolve => {
    let settled = false
    const chunks: Buffer[] = []
    const finish = (value: T | null) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      try { socket.destroy() } catch { /* ignore */ }
      resolve(value)
    }
    const socket = net.createConnection(sockPath)
    const timer = setTimeout(() => finish({
      ok: false,
      brokerTransportError: true,
      code: 'BROKER_TIMEOUT',
      error: 'Timed out waiting for source engine broker response.',
    } as unknown as T), Math.max(100, timeoutMs))
    timer.unref?.()
    socket.on('connect', () => {
      socket.write(`${JSON.stringify(payload)}\n`)
    })
    socket.on('data', (chunk: Buffer) => {
      chunks.push(chunk)
      if (!chunk.includes(10)) return
      try {
        const full = chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks)
        const nl = full.indexOf(10)
        const parsed: unknown = JSON.parse(full.subarray(0, nl).toString('utf8'))
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
          finish({
            ok: false,
            brokerTransportError: true,
            code: 'BROKER_PROTOCOL_ERROR',
            error: 'Source engine broker returned non-object JSON payload.',
          } as unknown as T)
          return
        }
        finish(parsed as T)
      } catch {
        finish({
          ok: false,
          brokerTransportError: true,
          code: 'BROKER_PROTOCOL_ERROR',
          error: 'Source engine broker returned malformed JSON.',
        } as unknown as T)
      }
    })
    socket.on('error', err => finish({
      ok: false,
      brokerTransportError: true,
      code: 'BROKER_IO_ERROR',
      error: err?.message || 'Source engine broker connection error.',
    } as unknown as T))
    socket.on('close', () => finish({
      ok: false,
      brokerTransportError: true,
      code: 'BROKER_IO_ERROR',
      error: 'Source engine broker closed connection before replying.',
    } as unknown as T))
  })
}

export async function queryBrokerStatus(
  explicit?: string,
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({ __broker: 'status' }, explicit)
}

export async function queryBrokerReceiptStatus(
  operationId: string,
  explicit?: string,
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({ __broker: 'receipt_status', operationId }, explicit)
}

export async function queryBrokerExecutorSnapshot(
  sessionId: string,
  explicit?: string,
  lookupOperationId?: string,
  options?: { engineKey?: string; lookupRunId?: string },
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({
    __broker: 'executor_snapshot',
    sessionId,
    ...(lookupOperationId ? { lookupOperationId } : {}),
    ...(options?.engineKey ? { engineKey: options.engineKey } : {}),
    ...(options?.lookupRunId ? { lookupRunId: options.lookupRunId } : {}),
  }, explicit)
}

export async function enqueueBrokerExecutorPrompt(
  req: {
    operationId: string
    itemId?: string
    sessionId: string
    engineKey?: string
    holdInQueue?: boolean
    seedUnverified?: boolean
    accessMode?: 'managed' | 'external_desktop' | 'unsupported'
    payload: Record<string, unknown>
  },
  explicit?: string,
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({ __broker: 'executor_enqueue', ...req }, explicit)
}

export async function operateBrokerExecutor(
  req: Record<string, unknown> & { operationId: string; sessionId: string; action: string },
  explicit?: string,
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({ __broker: 'executor_operate', ...req }, explicit)
}

export async function queryBrokerExecutorRunOutcomes(
  req: {
    key?: string
    knownRuns: ReadonlyArray<{ sourceSessionId?: string; runId?: string; operationId?: string }>
  },
  explicit?: string,
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({ __broker: 'executor_run_outcomes', ...req }, explicit)
}

export async function updateBrokerExecutorBackground(
  req: {
    sessionId: string
    runId: string
    observationSeq?: number
    tasks?: unknown[]
    detachedWithoutNotice?: boolean
    dbNotFullyIdle?: boolean
  },
  explicit?: string,
): Promise<Record<string, unknown> | null> {
  return sendBrokerControl({ __broker: 'executor_bg_update', ...req }, explicit)
}

export function connectBrokeredChild(options: BrokerAttachOptions): ChildProcessWithoutNullStreams {
  const emitter = new EventEmitter() as EventEmitter & {
    stdin: PassThrough
    stdout: PassThrough
    stderr: PassThrough
    pid: number | undefined
    exitCode: number | null
    signalCode: NodeJS.Signals | null
    killed: boolean
    kill: (signal?: NodeJS.Signals | number) => boolean
    unref: () => void
    ref: () => void
  }

  const stdin = new PassThrough()
  const stdout = new PassThrough()
  const stderr = new PassThrough()

  emitter.stdin = stdin
  emitter.stdout = stdout
  emitter.stderr = stderr
  emitter.pid = undefined
  emitter.exitCode = null
  emitter.signalCode = null
  emitter.killed = false

  const socket = net.createConnection(options.sockPath)
  let exited = false

  const finish = (code: number | null, signal: NodeJS.Signals | null): void => {
    if (exited) return
    exited = true
    emitter.exitCode = code
    emitter.signalCode = signal
    stdin.destroy()
    stdout.end()
    stderr.end()
    emitter.emit('exit', code, signal)
    emitter.emit('close', code, signal)
  }

  const handshake = JSON.stringify({
    __broker: 'attach',
    key: options.key,
    bin: options.bin,
    args: options.args,
    cwd: options.cwd,
    env: options.env,
    ...(options.knownRuns?.length ? { knownRuns: options.knownRuns } : {}),
  })
  socket.write(`${handshake}\n`)

  stdin.on('data', chunk => {
    if (!socket.destroyed && socket.writable) socket.write(chunk)
  })
  stdin.on('end', () => {
    if (!socket.destroyed) socket.end()
  })

  socket.on('data', chunk => {
    if (!stdout.destroyed) stdout.write(chunk)
  })
  socket.on('error', err => {
    if (!exited) emitter.emit('error', err)
    finish(1, null)
  })
  socket.on('close', () => {
    finish(emitter.killed ? 0 : 1, null)
  })

  emitter.kill = (signal?: NodeJS.Signals | number) => {
    if (exited) return false
    emitter.killed = true
    const sig = typeof signal === 'string' ? signal : 'SIGTERM'
    socket.end()
    socket.destroy()
    finish(0, sig)
    return true
  }
  emitter.unref = () => { socket.unref() }
  emitter.ref = () => { socket.ref() }

  return emitter as unknown as ChildProcessWithoutNullStreams
}
