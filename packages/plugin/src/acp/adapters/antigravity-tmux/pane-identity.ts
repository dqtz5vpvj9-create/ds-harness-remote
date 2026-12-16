import { lstat, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { RpcError } from '../../../safe-error.js'
import { antigravityRootForAppDataDir } from '../antigravity/roots.js'
import type { PaneInfo } from './types.js'

function linuxPresencePid(locks: string, dev: bigint, ino: bigint) {
  const major = ((dev >> 8n) & 0xfffn) | ((dev >> 32n) & ~0xfffn)
  const minor = (dev & 0xffn) | ((dev >> 12n) & ~0xffn)
  for (const line of locks.split('\n')) {
    const match = /^\d+:\s+FLOCK\s+ADVISORY\s+WRITE\s+([1-9]\d*)\s+([a-f\d]+):([a-f\d]+):(\d+)\s+0\s+EOF\s*$/i.exec(line)
    if (match && BigInt('0x' + match[2]) === major && BigInt('0x' + match[3]) === minor && BigInt(match[4]) === ino)
      return Number(match[1])
  }
}

export function ownsLinuxPresence(locks: string, dev: bigint, ino: bigint, pids: number | ReadonlySet<number>) {
  const pid = linuxPresencePid(locks, dev, ino)
  return pid !== undefined && (typeof pids === 'number' ? pid === pids : pids.has(pid))
}

function unavailable(): never {
  throw new RpcError('AGY_CONVERSATION_IN_USE', 'The conversation is active outside a controllable foreground terminal.')
}

/** Match the lock's foreground process to a specific tmux root. A shell may have
 * started agy after the window was named. Never scan or target other sessions. */
export async function linuxConversationPane(id: string, panes: readonly PaneInfo[]): Promise<PaneInfo | undefined> {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(id)) return unavailable()
  const path = join(antigravityRootForAppDataDir('antigravity-cli', 'cli').rootDir, 'presence', id + '.lock')
  const file = await lstat(path, { bigint: true }).catch(error => {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error
  })
  if (!file) return undefined
  if (!file.isFile()) return unavailable()
  const owner = linuxPresencePid(await readFile('/proc/locks', 'utf8'), file.dev, file.ino)
  if (!owner) return undefined
  let pid = owner, tty: number | undefined
  const roots = new Map(panes.filter(p => !p.dead).map(p => [p.pid, p]))
  const seen = new Set<number>()
  while (pid > 1 && !seen.has(pid)) {
    seen.add(pid)
    const row = await readFile('/proc/' + pid + '/stat', 'utf8').catch(unavailable)
    const [, parent, group, , terminal, foreground] = row.slice(row.lastIndexOf(')') + 2).trim().split(/\s+/)
    if (!Number(terminal) || (tty !== undefined && Number(terminal) !== tty)
        || (pid === owner && (Number(group) < 1 || group !== foreground))) return unavailable()
    tty = Number(terminal)
    const pane = roots.get(pid)
    if (pane) return pid === owner ? pane : { ...pane, borrowed: true }
    pid = Number(parent)
  }
  return unavailable()
}

function isProcessAlive(pid: number): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    return (error as NodeJS.ErrnoException)?.code === 'EPERM'
  }
}

function tokenizeStartCommand(raw: string): string[] | undefined {
  const trimmed = raw.trim()
  if (!trimmed) return undefined
  const tokens: string[] = []
  let current = ''
  let active = false
  let quote: '"' | "'" | undefined
  for (let i = 0; i < trimmed.length; i++) {
    const ch = trimmed[i]!
    if (quote === "'") {
      if (ch === "'") quote = undefined
      else current += ch
      continue
    }
    if (quote === '"') {
      if (ch === '"') {
        quote = undefined
      } else if (ch === '\\' && (trimmed[i + 1] === '"' || trimmed[i + 1] === '\\')) {
        current += trimmed[++i]!
      } else {
        current += ch
      }
      continue
    }
    if (/\s/.test(ch)) {
      if (active) {
        tokens.push(current)
        current = ''
        active = false
      }
      continue
    }
    if (/[;|&`$<>\r\n\0]/.test(ch)) return undefined
    if (ch === "'" || ch === '"') {
      quote = ch
      active = true
      continue
    }
    if (ch === '\\' && trimmed[i + 1] === ' ') {
      current += ' '
      active = true
      i++
      continue
    }
    current += ch
    active = true
  }
  if (quote !== undefined) return undefined
  if (active) tokens.push(current)
  return tokens
}

/**
 * Verifies from `#{pane_start_command}` that a pane was directly spawned for
 * `sessionId` (without an outer interactive shell wrapper or foreign target),
 * independent of executable basename or live child `pane_current_command`.
 */
export function launchedForConversation(startCommand: string, sessionId: string): boolean {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(sessionId)) return false
  const tokens = tokenizeStartCommand(startCommand)
  if (!tokens || !tokens.length) return false
  let i = 0
  if (tokens[i] === '--') i++
  if (tokens[i] === 'env') {
    i++
    while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) i++
    if (tokens[i] === '--') i++
  }
  const program = tokens[i++]
  if (!program || program.startsWith('-')) return false
  let matched = false
  while (i < tokens.length) {
    const arg = tokens[i++]!
    if (!/^--[a-zA-Z0-9][\w-]*(?:=.*)?$/.test(arg)) return false
    const eq = arg.indexOf('=')
    const flag = eq >= 0 ? arg.slice(0, eq) : arg
    if (flag === '--command' || flag === '--eval' || flag === '--rcfile' || flag === '--init-file') return false
    let value: string | undefined
    if (eq >= 0) {
      value = arg.slice(eq + 1)
    } else if (i < tokens.length && !tokens[i]!.startsWith('-')) {
      if (/^\/[a-zA-Z]$/.test(tokens[i]!)) return false
      value = tokens[i++]
    }
    if (flag === '--conversation') {
      if (value !== sessionId) return false
      matched = true
    }
  }
  return matched
}

export async function ownsNativeConversation(
  id: string,
  pane: PaneInfo,
  platform: NodeJS.Platform = process.platform,
  checkAlive?: (pid: number) => boolean,
): Promise<boolean> {
  if (pane.dead || pane.inputOff === true || !Number.isSafeInteger(pane.pid) || pane.pid <= 0 || !/^[a-zA-Z0-9_-]{1,256}$/.test(id)) return false
  if (platform === 'linux') return !!await linuxConversationPane(id, [pane]).catch(() => undefined)
  if (pane.inputOff !== false || typeof pane.startCommand !== 'string' || !launchedForConversation(pane.startCommand, id)) return false
  const alive = checkAlive ?? (platform === 'win32' && process.platform === 'win32' ? isProcessAlive : undefined)
  if (alive && !alive(pane.pid)) return false
  return true
}
