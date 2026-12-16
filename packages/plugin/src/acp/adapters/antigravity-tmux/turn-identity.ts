import { type Stats, closeSync, constants, fstatSync, lstatSync, openSync, readSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import type { DatabaseSync, StatementSync } from 'node:sqlite'
import { extractUserRequestInner } from '../antigravity/transcript-loader.js'
import { antigravityRootForAppDataDir } from '../antigravity/roots.js'

const nodeRequire = createRequire(import.meta.url)

interface CachedDb {
  dbPath: string
  db: DatabaseSync
  stmt: StatementSync
  inode: number
  version: StatementSync
  lastVersion?: number
  cache: Map<string, string | null | undefined>
}

let cached: CachedDb | undefined

function closeCached(): void {
  if (!cached) return
  try { cached.db.close() } catch { /* ignore */ }
  cached = undefined
}

/** A present row with no recorded input time returns null. Keep the native
 * text verbatim: distinct inputs can fall in the same JavaScript millisecond. */
export function queryNativeInputIdentity(db: DatabaseSync, nativeId: string): string | null | undefined {
  const row = db.prepare('SELECT last_user_input_time FROM conversation_summaries WHERE conversation_id = ?').get(nativeId)
  return inputTime(row?.last_user_input_time)
}

function inputTime(time: unknown): string | null | undefined {
  // A new conversation can have a Go zero time before its first USER_INPUT.
  if (time === null || time === '' || (typeof time === 'string' && time.startsWith('0001-01-01'))) return null
  return typeof time === 'string' && time.trim() ? time : undefined
}

/**
 * A WAL can be reused without a visible change in size or timestamp. Compare
 * data_version on the same read-only handle so commits by AGY invalidate the
 * cached timestamps even while its database files stay open.
 */
export function readNativeInputIdentity(
  nativeId: string,
  dbPath = antigravityRootForAppDataDir('antigravity-cli', 'cli').dbPath,
): string | null | undefined {
  try {
    const { ino: inode } = statSync(dbPath)
    if (cached && (cached.dbPath !== dbPath || cached.inode !== inode)) closeCached()
    if (!cached) {
      const { DatabaseSync } = nodeRequire('node:sqlite') as typeof import('node:sqlite')
      const db = new DatabaseSync(dbPath, { readOnly: true })
      try {
        const stmt = db.prepare('SELECT last_user_input_time FROM conversation_summaries WHERE conversation_id = ?')
        const version = db.prepare('PRAGMA data_version')
        cached = { dbPath, db, stmt, version, inode, cache: new Map() }
      } finally {
        if (!cached) db.close()
      }
    }
    const version = cached.version.get()?.data_version
    if (typeof version !== 'number') {
      closeCached()
      return undefined
    }
    if (cached.lastVersion !== version) {
      cached.lastVersion = version
      cached.cache.clear()
    }
    if (cached.cache.has(nativeId)) return cached.cache.get(nativeId)
    const row = cached.stmt.get(nativeId) as { last_user_input_time?: unknown } | undefined
    const value = inputTime(row?.last_user_input_time)
    if (cached.cache.size > 512) cached.cache.clear()
    cached.cache.set(nativeId, value)
    return value
  } catch {
    closeCached()
    return undefined
  }
}

/** AGY may commit USER_INPUT to its step log several seconds before updating
 * the summary row. Only entries appended after our pre-Enter mark can identify
 * this submission. Retain the cursor and native identity, never the content. */
export function markNativeInput(
  id: string,
  path = join(antigravityRootForAppDataDir('antigravity-cli', 'cli').brainDir, id, '.system_generated', 'logs', 'transcript.jsonl'),
  first = false,
) {
  // The first submit can create the log. Only a confirmed blank summary
  // permits binding a new file, and only at native step zero.
  let fileIdentity: Stats | undefined
  try { fileIdentity = lstatSync(path) } catch (error) {
    if (!first || (error as NodeJS.ErrnoException).code !== 'ENOENT') return undefined
  }
  if (fileIdentity && !fileIdentity.isFile()) return undefined
  let offset = fileIdentity?.size ?? 0
  const requireFirst = !fileIdentity
  let identified: string | undefined
  let invalid = false
  return {
    get identified() { return identified !== undefined },
    get invalidated() { return invalid },
    read(expected?: string): string | undefined {
      if (invalid) return undefined
      try {
        const file = lstatSync(path)
        fileIdentity ??= file
        const { dev, ino } = fileIdentity
        if (!file.isFile() || file.dev !== dev || file.ino !== ino || file.size < offset || file.size - offset > 8 * 1024 * 1024) {
          invalid = true
          return undefined
        }
        if (file.size === offset) return expected === undefined ? identified : undefined
        const fd = openSync(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
        try {
          const current = fstatSync(fd)
          if (current.dev !== dev || current.ino !== ino || current.size !== file.size) return undefined
          const delta = Buffer.alloc(file.size - offset)
          if (readSync(fd, delta, 0, delta.length, offset) !== delta.length || delta.at(-1) !== 10) return undefined
          let latest = identified
          for (const line of delta.toString('utf8').split('\n')) {
            if (!line.trim()) continue
            const row = JSON.parse(line)
            if (row.type !== 'USER_INPUT') continue
            // Skip non-explicit or settings-change entries instead of poisoning the tracker.
            if (row.source !== 'USER_EXPLICIT'
              || (typeof row.content === 'string' && row.content.trimStart().startsWith('<USER_SETTINGS_CHANGE>'))) {
              continue
            }
            if (!Number.isSafeInteger(row.step_index) || row.step_index < 0
              || (requireFirst && !latest && row.step_index !== 0)
              || typeof row.created_at !== 'string' || !Number.isFinite(Date.parse(row.created_at))) {
              invalid = true
              return undefined
            }
            // An idle editor alone cannot acknowledge Enter. Only one fresh
            // explicit input with the full submitted text can do so.
            if (expected !== undefined && (latest || typeof row.content !== 'string' ||
                (row.content !== expected && extractUserRequestInner(row.content) !== expected))) {
              invalid = true
              return undefined
            }
            latest = `agy:${id}:step:${row.step_index}:${row.created_at}`
          }
          identified = latest
          offset = file.size
          return identified
        } finally {
          closeSync(fd)
        }
      } catch {
        return undefined
      }
    },
  }
}
