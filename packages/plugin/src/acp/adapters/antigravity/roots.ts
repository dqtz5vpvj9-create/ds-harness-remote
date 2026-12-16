import { existsSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

export type AntigravityRootKind = 'cli' | 'desktop'

export interface AntigravityStorageRoot {
  readonly kind: AntigravityRootKind
  readonly appDataDir: string
  readonly rootDir: string
  readonly brainDir: string
  readonly dbPath: string
}

const VALID_CONVERSATION_ID = /^[a-zA-Z0-9_-]{1,256}$/

export function antigravityRootForAppDataDir(
  appDataDir: string,
  kind: AntigravityRootKind,
  homeDir = homedir(),
): AntigravityStorageRoot {
  const rootDir = resolve(homeDir, '.gemini', appDataDir)
  return {
    kind,
    appDataDir,
    rootDir,
    brainDir: join(rootDir, 'brain'),
    dbPath: join(rootDir, 'conversation_summaries.db'),
  }
}

export function antigravityStorageRoots(homeDir = homedir()): AntigravityStorageRoot[] {
  const cli = antigravityRootForAppDataDir('antigravity-cli', 'cli', homeDir)
  const desktop = antigravityRootForAppDataDir('antigravity', 'desktop', homeDir)
  const roots: AntigravityStorageRoot[] = [cli]
  if (existsSync(desktop.dbPath) || existsSync(desktop.brainDir)) {
    roots.push(desktop)
  }
  return roots
}

/**
 * Resolve which storage roots to scan.
 * When a caller passes an explicit `baseDir` or `dbPath` (tests or isolated harnesses),
 * strictly scope to that single explicit root so host directories never leak into fixtures.
 */
export function resolveAntigravityRoots(
  explicitBaseDir?: string,
  explicitDbPath?: string,
  homeDir = homedir(),
): AntigravityStorageRoot[] {
  if (explicitBaseDir !== undefined || explicitDbPath !== undefined) {
    const brainDir = explicitBaseDir !== undefined
      ? resolve(explicitBaseDir)
      : join(dirname(resolve(explicitDbPath!)), 'brain')
    const rootDir = dirname(brainDir)
    const dbPath = explicitDbPath !== undefined
      ? resolve(explicitDbPath)
      : join(rootDir, 'conversation_summaries.db')
    const kind: AntigravityRootKind = rootDir.endsWith(`${join('.gemini', 'antigravity')}`) ? 'desktop' : 'cli'
    return [{
      kind,
      appDataDir: kind === 'desktop' ? 'antigravity' : 'antigravity-cli',
      rootDir,
      brainDir,
      dbPath,
    }]
  }
  return antigravityStorageRoots(homeDir)
}

function fileMtimeMs(path: string): number | undefined {
  try {
    const st = statSync(path, { throwIfNoEntry: false })
    return st ? st.mtimeMs : undefined
  } catch {
    return undefined
  }
}

/**
 * Determine which Antigravity root owns `conversationId` based on actual disk presence
 * (`transcript.jsonl` > `brain/<id>` directory > `conversations/<id>.db`).
 */
export function resolveAntigravityConversationRootSync(
  conversationId: string,
  explicitBaseDir?: string,
  homeDir = homedir(),
): AntigravityStorageRoot {
  const roots = resolveAntigravityRoots(explicitBaseDir, undefined, homeDir)
  if (roots.length === 1 || !VALID_CONVERSATION_ID.test(conversationId)) {
    return roots[0]!
  }

  let bestTranscript: { root: AntigravityStorageRoot; mtimeMs: number } | undefined
  let bestBrain: { root: AntigravityStorageRoot; mtimeMs: number } | undefined
  let bestConvDb: { root: AntigravityStorageRoot; mtimeMs: number } | undefined

  for (const root of roots) {
    const transcriptMtime = fileMtimeMs(join(root.brainDir, conversationId, '.system_generated', 'logs', 'transcript.jsonl'))
    if (transcriptMtime !== undefined && (!bestTranscript || transcriptMtime > bestTranscript.mtimeMs)) {
      bestTranscript = { root, mtimeMs: transcriptMtime }
    }
    const brainMtime = fileMtimeMs(join(root.brainDir, conversationId))
    if (brainMtime !== undefined && (!bestBrain || brainMtime > bestBrain.mtimeMs)) {
      bestBrain = { root, mtimeMs: brainMtime }
    }
    const convDbMtime = fileMtimeMs(join(root.rootDir, 'conversations', `${conversationId}.db`))
    if (convDbMtime !== undefined && (!bestConvDb || convDbMtime > bestConvDb.mtimeMs)) {
      bestConvDb = { root, mtimeMs: convDbMtime }
    }
  }

  return bestTranscript?.root ?? bestBrain?.root ?? bestConvDb?.root ?? roots[0]!
}

export function resolveAntigravityBrainDirSync(
  conversationId: string,
  explicitBaseDir?: string,
  homeDir = homedir(),
): string {
  return resolveAntigravityConversationRootSync(conversationId, explicitBaseDir, homeDir).brainDir
}

/**
 * Decode Antigravity Desktop / CLI workspace file URIs safely across platforms.
 * Desktop often encodes Windows drive colons as `file:///c%3A/...` (lowercase drive),
 * while CLI uses `file:///C:/...` (uppercase drive). Normalize both to a canonical path.
 */
export function parseAntigravityWorkspaceUri(uri: string): string | undefined {
  if (typeof uri !== 'string' || !uri.startsWith('file://')) return undefined
  const normalizedUri = uri.replace(/^file:\/\/\/([a-zA-Z])%3[aA]\//, (_, drive: string) => `file:///${drive.toUpperCase()}:/`)
  try {
    const raw = fileURLToPath(normalizedUri)
    const resolved = resolve(raw)
    if (process.platform === 'win32') {
      return resolved.replace(/^([a-z]):\\/, (_, drive: string) => `${drive.toUpperCase()}:\\`)
    }
    return resolved
  } catch {
    return undefined
  }
}
