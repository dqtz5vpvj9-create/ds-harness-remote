import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import { antigravitySpawnEnv, resolveAntigravityBinary } from '../antigravity-process.js'
import type { AgyAccounts } from './accounts.js'

const execFileAsync = promisify(execFile)
const USAGE_CACHE_TTL_MS = 60_000

export interface AgyUsageBucket {
  id: string
  name: string
  window: string
  remainingFraction: number
  usedPercent: number
  resetTime?: string
  description?: string
}

export interface AgyUsageGroup {
  name: string
  description?: string
  buckets: AgyUsageBucket[]
}

export interface AgyAccountUsage {
  provider: 'antigravity'
  fetchedAt: string
  /** The account whose quota this is, when the host can tell. */
  account?: string
  description?: string
  groups: AgyUsageGroup[]
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined
}

function asNonEmptyString(value: unknown): string | undefined {
  return typeof value === 'string' && value.trim() ? value.trim() : undefined
}

/**
 * Parses `agy usage --json` output into a normalized account quota snapshot.
 */
export function parseAgyUsage(stdout: string, fetchedAt = new Date().toISOString()): AgyAccountUsage {
  const trimmed = stdout.trim()
  if (!trimmed) throw new Error('Antigravity usage CLI returned empty output.')
  const parsed = asRecord(JSON.parse(trimmed))
  const command = asRecord(parsed?.command)
  const data = asRecord(command?.data)
  const rawGroups = Array.isArray(data?.groups) ? data.groups : []
  const groups: AgyUsageGroup[] = []
  for (const item of rawGroups) {
    const group = asRecord(item)
    const name = asNonEmptyString(group?.name)
    if (!name) continue
    const rawBuckets = Array.isArray(group?.buckets) ? group.buckets : []
    const buckets: AgyUsageBucket[] = []
    for (const rawBucket of rawBuckets) {
      const bucket = asRecord(rawBucket)
      const id = asNonEmptyString(bucket?.id)
      const bucketName = asNonEmptyString(bucket?.name)
      const window = asNonEmptyString(bucket?.window)
      const fractionRaw = bucket?.remaining_fraction
      if (!id || !bucketName || !window || typeof fractionRaw !== 'number' || !Number.isFinite(fractionRaw)) continue
      const remainingFraction = Math.max(0, Math.min(1, fractionRaw))
      const usedPercent = Math.round((1 - remainingFraction) * 1000) / 10
      const resetTime = asNonEmptyString(bucket?.reset_time)
      const description = asNonEmptyString(bucket?.description)
      buckets.push({
        id,
        name: bucketName,
        window,
        remainingFraction,
        usedPercent,
        ...(resetTime ? { resetTime } : {}),
        ...(description ? { description } : {}),
      })
    }
    if (!buckets.length) continue
    const description = asNonEmptyString(group?.description)
    groups.push({
      name,
      ...(description ? { description } : {}),
      buckets,
    })
  }
  if (!groups.length) throw new Error('Antigravity usage CLI returned no quota groups.')
  const description = asNonEmptyString(data?.description)
  return {
    provider: 'antigravity',
    fetchedAt,
    ...(description ? { description } : {}),
    groups,
  }
}

interface CacheEntry {
  value: AgyAccountUsage
  expiresAt: number
}

const cache = new Map<string, CacheEntry>()
const inFlight = new Map<string, Promise<AgyAccountUsage>>()

// A picker must not start quota CLIs: those would hold the same account
// lock needed by the new-session bootstrap. Only expose unexpired results.
export function listedAgyUsage(emails: string[], preferredBinary?: string): AgyAccountUsage[] {
  const binary = resolveAntigravityBinary(preferredBinary)
  const now = Date.now()
  return emails.flatMap(email => {
    const entry = cache.get(`${binary}\n${email}`)
    return entry && entry.expiresAt > now && entry.value.account === email ? [entry.value] : []
  })
}

export function resetAgyUsageCache(): void {
  cache.clear()
  inFlight.clear()
}

export async function readAgyUsage(
  preferredBinary?: string,
  options: {
    force?: boolean
    timeoutMs?: number
    run?: (binary: string, args: string[], env?: NodeJS.ProcessEnv) => Promise<string>
    /** Read only the quota of the requested, verified CLI login. */
    account?: { accounts: AgyAccounts; email?: string }
  } = {},
): Promise<AgyAccountUsage> {
  const binary = resolveAntigravityBinary(preferredBinary)
  const expected = options.account?.email ?? options.account?.accounts.capture()
  const key = `${binary}\n${expected ?? ''}`
  const now = Date.now()
  // Only coalesce reads of the same login.
  const pending = inFlight.get(key)
  if (pending) return pending
  const hit = cache.get(key)
  if (!options.force && hit && hit.expiresAt > now) return hit.value
  cache.delete(key)
  const timeoutMs = options.timeoutMs ?? 20_000
  const abort = new AbortController()
  const { signal } = abort
  let timer: ReturnType<typeof setTimeout>
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const error = new Error('Antigravity quota query timed out.')
      abort.abort(error)
      reject(error)
    }, timeoutMs)
  })
  const run = async (args: string[], env?: NodeJS.ProcessEnv) => {
    signal.throwIfAborted()
    if (options.run) return env ? options.run(binary, args, env) : options.run(binary, args)
    const { stdout, stderr } = await execFileAsync(binary, args, {
      signal, maxBuffer: 1024 * 1024, encoding: 'utf8', windowsHide: true, env: env ?? antigravitySpawnEnv(),
    })
    return args[0] === 'login' ? stdout + '\n' + stderr : stdout
  }
  const query = (async () => {
    const accounts = options.account?.accounts
    const stdout = expected && accounts
      ? await accounts.withUsageProfile(expected, async home => {
          // The headless CLI must use the selected profile even when the service
          // account has an unrelated desktop login. Never export this env to a pane.
          const env = antigravitySpawnEnv({ ...process.env, HOME: home, USERPROFILE: home }, home)
          if (process.platform === 'win32') env.SSH_CONNECTION ||= '127.0.0.1 0 127.0.0.1 22'
          // Neither command depends on the other. Keep the profile until both exit.
          const [login, usage] = await Promise.allSettled([run(['login', '--status'], env), run(['usage', '--json'], env)])
          if (login.status === 'rejected') throw new Error('Antigravity login unavailable.')
          const ids = login.value.match(/[\w.+%-]+@[\w.-]+/g)
          if (ids?.length !== 1 || ids[0] !== expected) throw new Error('Antigravity login mismatch.')
          if (usage.status === 'rejected') throw usage.reason
          return usage.value
        })
      : await run(['usage', '--json'])
    signal.throwIfAborted()
    if (options.account && !options.account.email && accounts?.capture() !== expected) {
      throw new Error('Antigravity account changed during quota query.')
    }
    const value = { ...parseAgyUsage(stdout), ...(expected ? { account: expected } : {}) }
    cache.set(key, { value, expiresAt: Date.now() + USAGE_CACHE_TTL_MS })
    return value
  })()
  const work = Promise.race([query, expired]).finally(() => {
    clearTimeout(timer)
    if (inFlight.get(key) === work) inFlight.delete(key)
  })
  inFlight.set(key, work)
  return work
}

/** Both limits belong to the selected model pool. Unknown or incomplete quota never authorizes a switch. */
export function modelQuota(usage: AgyAccountUsage, model: string) {
  const pool = /gemini/i.test(model) ? 'gemini' : /claude|gpt/i.test(model) ? '3p' : undefined
  if (!pool) return
  const buckets = usage.groups.flatMap(g => g.buckets).filter(b => b.id.startsWith(pool + '-'))
  if (!buckets.some(b => b.window === 'weekly') || !buckets.some(b => b.window === '5h')) return
  return buckets.reduce((a, b) => a.remainingFraction <= b.remainingFraction ? a : b)
}
