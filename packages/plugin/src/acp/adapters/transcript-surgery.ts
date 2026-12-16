import { execFile } from 'node:child_process'
import { existsSync, promises as fs } from 'node:fs'
import { createRequire } from 'node:module'
import { dirname, join, resolve } from 'node:path'
import { promisify } from 'node:util'
import { RpcError } from '../../safe-error.js'
import type { AcpCatalogBackend } from '../virtual-catalog.js'
import { antigravitySpawnEnv, resolveAntigravityBinary } from './antigravity-process.js'
import { clearTranscriptLoaderCache } from './antigravity/transcript-loader.js'
import { resolveAntigravityBrainDirSync, resolveAntigravityRoots } from './antigravity/roots.js'

const nodeRequire = createRequire(import.meta.url)
const execFileAsync = promisify(execFile)

async function cleanAntigravityConversationOfficial(nativeId: string): Promise<boolean> {
  try {
    const binary = resolveAntigravityBinary()
    const { stdout } = await execFileAsync(binary, ['conversations', 'clean', '--yes', nativeId], {
      timeout: 8_000,
      maxBuffer: 256 * 1024,
      encoding: 'utf8',
      windowsHide: true,
      env: antigravitySpawnEnv(),
    })
    return /Deleted\s+[1-9]\d*\s+conversation/i.test(stdout)
  } catch {
    return false
  }
}

function deleteAntigravitySummaryRow(brainStore: string, nativeId: string): boolean {
  const dbPath = join(dirname(brainStore), 'conversation_summaries.db')
  if (!existsSync(dbPath)) return false
  let db: { exec(sql: string): void; prepare(sql: string): { run(...args: unknown[]): { changes?: number } }; close(): void } | undefined
  try {
    const { DatabaseSync } = nodeRequire('node:sqlite') as { DatabaseSync: new (p: string) => NonNullable<typeof db> }
    db = new DatabaseSync(dbPath)
    db.exec('PRAGMA busy_timeout=3000;')
    const res = db.prepare('DELETE FROM conversation_summaries WHERE conversation_id = ?').run(nativeId)
    return (res?.changes ?? 0) > 0
  } catch {
    return false
  } finally {
    try { db?.close() } catch {}
  }
}

export interface TranscriptPathOverrides {
  antigravityBrainDir?: string
  claudeProjectsDir?: string
  hermesSessionsDir?: string
}

function validateId(id: string): void {
  if (typeof id !== 'string' || !/^[a-zA-Z0-9_-]{1,240}$/.test(id)) {
    throw new RpcError('INVALID_MESSAGE', 'Invalid conversation ID.')
  }
}

const mutations = new Map<string, Promise<void>>()

async function mutate(root: string, run: () => Promise<boolean>, nativeId?: string): Promise<boolean> {
  const work = (mutations.get(root) ?? Promise.resolve()).then(async () => {
    try { return await run() }
    finally { clearTranscriptLoaderCache(nativeId) }
  })
  const tail = work.then(() => undefined, () => undefined)
  mutations.set(root, tail)
  try { return await work }
  finally { if (mutations.get(root) === tail) mutations.delete(root) }
}

const missing = (error: unknown) => (error as NodeJS.ErrnoException)?.code === 'ENOENT'

async function realRoot(root: string): Promise<string | undefined> {
  return fs.realpath(root).catch(error => { if (!missing(error)) throw error; return undefined })
}

async function directory(path: string, create: boolean): Promise<boolean> {
  if (create) await fs.mkdir(path).catch(error => { if (error.code !== 'EEXIST') throw error })
  const entry = await fs.lstat(path).catch(error => { if (!missing(error)) throw error })
  if (entry?.isSymbolicLink()) throw new RpcError('HISTORY_UNAVAILABLE', 'Invalid native transcript directory.')
  return entry?.isDirectory() ?? false
}

export async function deleteTranscriptOnDisk(
  backend: AcpCatalogBackend,
  nativeId: string,
  _cwd: string,
  overrides?: TranscriptPathOverrides,
): Promise<{ deletedOnDisk: boolean }> {
  if (backend !== 'antigravity') return { deletedOnDisk: false }
  validateId(nativeId)
  const root = resolve(overrides?.antigravityBrainDir ?? resolveAntigravityBrainDirSync(nativeId))
  const cleanupAntigravitySummaries = (store: string): boolean => {
    let removed = deleteAntigravitySummaryRow(store, nativeId)
    if (!overrides?.antigravityBrainDir) {
      for (const extraRoot of resolveAntigravityRoots()) {
        if (resolve(extraRoot.brainDir) !== resolve(store)) {
          removed = deleteAntigravitySummaryRow(extraRoot.brainDir, nativeId) || removed
        }
      }
    }
    return removed
  }
  const deletedOnDisk = await mutate(root, async () => {
    // Prefer the official `agy conversations clean --yes <id>` CLI first so trajectory
    // `.pb` files, SQLite summaries, and presence metadata are reclaimed cleanly.
    // Skip CLI invocation when tests supply an isolated `antigravityBrainDir` override.
    const cleanedByCli = !overrides?.antigravityBrainDir
      ? await cleanAntigravityConversationOfficial(nativeId)
      : false
    const store = await realRoot(root)
    if (!store) return cleanedByCli
    const source = join(store, nativeId)
    if (!await directory(source, false)) {
      return cleanupAntigravitySummaries(store) || cleanedByCli
    }
    const trash = join(store, '.trash')
    if (!await directory(trash, true)) throw new RpcError('HISTORY_UNAVAILABLE', 'Invalid native transcript trash directory.')
    await fs.rename(source, join(trash, `${nativeId}-${Date.now()}`))
    cleanupAntigravitySummaries(store)
    return true
  }, nativeId)
  return { deletedOnDisk }
}
