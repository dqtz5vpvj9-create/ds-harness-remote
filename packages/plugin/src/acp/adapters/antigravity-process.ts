import { accessSync, constants, existsSync, readFileSync, statSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'

export function antigravitySpawnEnv(baseEnv: NodeJS.ProcessEnv = process.env, homeDir: string = homedir()): NodeJS.ProcessEnv {
  if (process.platform === 'linux' && !baseEnv.SSH_CONNECTION && !baseEnv.SSH_CLIENT && !baseEnv.SSH_TTY) {
    if ((!baseEnv.DISPLAY && !baseEnv.WAYLAND_DISPLAY)
      || Boolean(baseEnv.INVOCATION_ID || baseEnv.JOURNAL_STREAM)
      || existsSync(join(baseEnv.HOME || homeDir, '.gemini/antigravity-cli/antigravity-oauth-token'))) {
      return { ...baseEnv, SSH_CONNECTION: '127.0.0.1 0 127.0.0.1 22' }
    }
  }
  return baseEnv
}

/**
 * Minimal environment overrides for tmux/psmux `-e` flags.
 * Never dump the full `process.env` onto CLI arguments: Linux vars with trailing `;`
 * or newlines break tmux command parsing, and Windows risks hitting the 32KB CLI limit.
 */
export function antigravityMuxEnvOverrides(baseEnv: NodeJS.ProcessEnv = process.env, homeDir: string = homedir()): Record<string, string> {
  const env = antigravitySpawnEnv(baseEnv, homeDir)
  const overrides: Record<string, string> = {}
  if (env.SSH_CONNECTION && env.SSH_CONNECTION !== baseEnv.SSH_CONNECTION) {
    overrides.SSH_CONNECTION = env.SSH_CONNECTION
  }
  return overrides
}

function isExecutableFile(path: string, mode = process.platform === 'win32' ? constants.F_OK : constants.X_OK): boolean {
  try {
    accessSync(path, mode)
    return statSync(path).isFile()
  } catch {
    return false
  }
}

const HEADLESS_WRAPPER_RE = /(?:^|[\\/])agy-background(?:\.exe)?$/i

function unwrapHeadlessWrapper(candidate: string): string | undefined {
  if (!HEADLESS_WRAPPER_RE.test(candidate)) return candidate
  try {
    const target = readFileSync(join(dirname(candidate), 'agy-path.txt'), 'utf8').trim()
    if (target && !HEADLESS_WRAPPER_RE.test(target) && isExecutableFile(target)) return target
  } catch { /* Fall through to standard console agy candidates. */ }
  return undefined
}

export function resolveAntigravityBinary(preferred?: string): string {
  const trimmed = preferred?.trim()
  if (trimmed && trimmed !== 'agent' && trimmed !== 'cursor' && trimmed !== 'agy' && trimmed !== 'antigravity') {
    const direct = unwrapHeadlessWrapper(trimmed)
    if (direct) return direct
  }
  const envBin = process.env.AGY_BIN?.trim()
  if (envBin) {
    const unwrapped = unwrapHeadlessWrapper(envBin)
    if (unwrapped && isExecutableFile(unwrapped, process.platform === 'win32' ? constants.F_OK : constants.X_OK)) return unwrapped
  }
  const candidates = process.platform === 'win32'
    ? [
        ...(process.env.LOCALAPPDATA ? [
          join(process.env.LOCALAPPDATA, 'ThesisReview', 'antigravity-cli-v1', 'agy.exe'),
          join(process.env.LOCALAPPDATA, 'Programs', 'Antigravity', 'agy.exe'),
          join(process.env.LOCALAPPDATA, 'antigravity-cli', 'agy.exe'),
          join(process.env.LOCALAPPDATA, 'Microsoft', 'WinGet', 'Links', 'agy.exe'),
        ] : []),
        join(homedir(), '.local', 'bin', 'agy.exe'),
      ]
    : [join(homedir(), '.local/bin/agy'), '/var/lib/dsh/.local/bin/agy']
  return candidates.find(candidate => isExecutableFile(candidate)) ?? 'agy'
}
