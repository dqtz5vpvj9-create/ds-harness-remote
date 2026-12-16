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
    run?: (binary: string, args: string[]) => Promise<string>
    /** Reads this account's quota by placing it in the credential store for the command. */
    account?: { accounts: AgyAccounts; email?: string }
  } = {},
): Promise<AgyAccountUsage> {
  const binary = resolveAntigravityBinary(preferredBinary)
  const expected = options.account?.email ?? options.account?.accounts.capture()
  const key = `${binary}\n${expected ?? ''}`
  const now = Date.now()
  // Refresh bypasses a completed snapshot, but never queues another CLI
  // behind a live read holding the same account's launch lock.
  const pending = inFlight.get(key)
  if (pending) return pending
  const hit = cache.get(key)
  if (!options.force && hit && hit.expiresAt > now) return hit.value
  // Include the account lock in the budget. A timed-out waiter must never
  // switch the credential store when the previous launch eventually finishes.
  const timeoutMs = options.timeoutMs ?? (process.platform === 'win32' ? 12_000 : 20_000)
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
  const read = async (account?: string) => {
    signal.throwIfAborted()
    if (account !== expected) throw new Error('Antigravity account changed before quota query.')
    const stdout = options.run
      ? await options.run(binary, ['usage', '--json'])
      : (await execFileAsync(binary, ['usage', '--json'], {
          signal,
          maxBuffer: 1024 * 1024,
          encoding: 'utf8',
          windowsHide: true,
          env: antigravitySpawnEnv(),
        })).stdout
    signal.throwIfAborted()
    if (account && options.account?.accounts.capture() !== account) {
      throw new Error('Antigravity account changed during quota query.')
    }
    const value = { ...parseAgyUsage(stdout), ...(account ? { account } : {}) }
    cache.set(key, { value, expiresAt: Date.now() + USAGE_CACHE_TTL_MS })
    return value
  }
  const query = options.account ? options.account.accounts.withAccount(options.account.email, read, signal) : read()
  const work = Promise.race([query, expired]).finally(() => {
    clearTimeout(timer)
    if (inFlight.get(key) === work) inFlight.delete(key)
  })
  inFlight.set(key, work)
  return work
}
