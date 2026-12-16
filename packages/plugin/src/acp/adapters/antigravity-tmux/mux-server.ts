import { lstat, readFile, stat } from 'node:fs/promises'
import { isAbsolute, join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { RpcError } from '../../../safe-error.js'
import type { MuxRun } from './mux-driver.js'

export interface MuxEndpoint {
  pid: string
  args: string[]
  socket?: string
  inode?: bigint
  device?: bigint
  session: string
}

function absent(code: number, stderr: string) {
  return code === 1 && /^(?:psmux: )?(?:no server running on [^\n]+|error connecting to [^\n]+ \((?:No such file or directory|Connection refused)\)|no sessions|no current target|can't find session: [^\n]+)$/i.test(stderr.trim())
}

async function socketInfo(path: string) {
  try {
    const s = await lstat(path, { bigint: true })
    if (!s.isSocket() || (typeof process.getuid === 'function' && s.uid !== BigInt(process.getuid()))) {
      throw new Error('Cannot establish mux socket ownership')
    }
    return s
  } catch (error) {
    if ((error as NodeJS.ErrnoException)?.code === 'ENOENT') return undefined
    throw new Error('Cannot establish mux socket ownership')
  }
}

async function isInsideHostService(): Promise<boolean> {
  try {
    const cgroup = await readFile('/proc/self/cgroup', 'utf8')
    return /\/hapi-dsh-host\.service(?=\/|\n|$)/.test(cgroup)
  } catch {
    return false
  }
}

/**
 * Shares the user's everyday default tmux/psmux namespace while isolating
 * HHPI conversations inside a dedicated session (default `hhpi-agy`).
 *
 * - Linux: attaches to the user's default tmux server (preferring `$TMUX` if set,
 *   otherwise the standard per-user `default` socket), so `tmux ls` / `Prefix+s`
 *   lists `hhpi-agy` alongside everyday sessions with zero interference.
 * - Windows: uses psmux's default namespace (no `-L`), where `hhpi-agy` runs as
 *   its own dedicated session alongside the user's everyday sessions (`0`, etc.).
 *   Users can switch into it anytime via `psmux attach -t hhpi-agy` or `Prefix+s`,
 *   without colliding with other per-session psmux PIDs or touching session `0`.
 */
function isProcessAlive(pidText: string): boolean {
  const pid = Number(pidText)
  if (!Number.isSafeInteger(pid) || pid <= 0) return false
  try {
    process.kill(pid, 0)
    return true
  } catch (error) {
    // EPERM means the process exists even if signaling is restricted; ESRCH means gone.
    return (error as NodeJS.ErrnoException)?.code === 'EPERM'
  }
}

function desktopUnavailable(): never {
  throw new RpcError('AGY_DESKTOP_UNAVAILABLE', 'The signed-in Windows desktop is unavailable for Antigravity.')
}

function windowsTool(name: string) {
  return join(process.env.SystemRoot || 'C:\\Windows', 'System32', name)
}

export class MuxServer {
  private bound?: MuxEndpoint
  private selecting?: Promise<MuxEndpoint | undefined>

  constructor(
    private readonly binary: string,
    private readonly platform: NodeJS.Platform,
    private readonly session: string,
    private readonly run: MuxRun,
    private readonly provision?: () => Promise<void>,
  ) {}

  private resolveUnixSocket(): string {
    const current = process.env.TMUX
    if (current) {
      const match = /^(.*),(\d+),\d+$/.exec(current)
      if (match?.[1] && isAbsolute(match[1])) return match[1]
    }
    const base = process.env.TMUX_TMPDIR || '/tmp'
    const uid = typeof process.getuid === 'function' ? process.getuid() : 0
    return join(base, `tmux-${uid}`, 'default')
  }

  private async probeUnix(): Promise<MuxEndpoint | undefined> {
    const socket = this.resolveUnixSocket()
    const info = await socketInfo(socket)
    if (!info) return undefined
    const probeArgs = ['-N', '-S', socket]
    const args = ['-S', socket]
    const result = await this.run(this.binary, [...probeArgs, 'display-message', '-p', '#{pid}'])
    if (absent(result.code, result.stderr)) return undefined
    const pid = result.stdout.trim()
    if (result.code || !/^[1-9]\d*$/.test(pid)) throw new Error('Cannot identify live tmux server')
    if (this.platform === 'linux') {
      const owner = await stat('/proc/' + pid).catch(() => undefined)
      if (owner && typeof process.getuid === 'function' && owner.uid !== process.getuid()) {
        throw new Error('Tmux server has different UID')
      }
    }
    return { args, pid, socket, inode: info.ino, device: info.dev, session: this.session }
  }

  // A psmux server owns the ConPTY children. Only check the Windows session
  // when binding a new server, never on the polling / input path.
  private async windowsSession(pid: string): Promise<number> {
    const info = await this.run(windowsTool('tasklist.exe'), ['/FI', 'PID eq ' + pid, '/FO', 'CSV', '/NH']).catch(desktopUnavailable)
    const row = /^"[^"]+","(\d+)","[^"]*","(\d+)",/.exec(info.stdout.trim())
    if (info.code || !row || row[1] !== pid) return desktopUnavailable()
    return Number(row[2])
  }

  private async startWindowsServer(): Promise<MuxEndpoint> {
    if (await this.windowsSession(String(process.pid)) !== 0) {
      // An interactive client can create its own session directly.
      return { args: [], pid: '', session: this.session }
    }
    if (this.session !== 'hhpi-agy') return desktopUnavailable()
    const task = await this.run(windowsTool('schtasks.exe'), ['/Run', '/TN', 'HHPI-AGY-Desktop']).catch(desktopUnavailable)
    if (task.code) return desktopUnavailable()
    // Task Scheduler acknowledges dispatch before the interactive user process
    // publishes its server. Never fall back to new-session from Session 0.
    const until = Date.now() + 6000
    do {
      const endpoint = await this.probeWindows()
      if (endpoint) return endpoint
      await delay(150)
    } while (Date.now() < until)
    return desktopUnavailable()
  }

  private async probeWindows(): Promise<MuxEndpoint | undefined> {
    // Query only the dedicated `hhpi-agy` session inside the default psmux namespace.
    // Other everyday psmux sessions run in their own per-session servers and are ignored.
    const result = await this.run(this.binary, ['list-sessions', '-F', '#{pid}|#{session_name}'])
    if (absent(result.code, result.stderr)) return undefined
    if (result.code) throw new Error('Cannot inspect psmux sessions')
    for (const line of result.stdout.split(/\r?\n/)) {
      const match = /^([1-9]\d*)\|(.+)$/.exec(line.trim())
      if (match && match[2] === this.session) {
        if (await this.windowsSession(match[1]!) === 0) return desktopUnavailable()
        return { args: [], pid: match[1], session: this.session }
      }
    }
    return undefined
  }

  private async discover(): Promise<MuxEndpoint | undefined> {
    return this.platform === 'win32' ? this.probeWindows() : this.probeUnix()
  }

  private async startLinuxServer(): Promise<void> {
    const socket = this.resolveUnixSocket()
    if (await isInsideHostService()) {
      const res = await this.run('systemd-run', [
        '--user', '--quiet', '--collect', '--service-type=forking',
        '--unit=hhpi-agy-default-mux.service', '--expand-environment=no',
        '--setenv=TMUX=',
        ...(process.env.TMUX_TMPDIR ? [`--setenv=TMUX_TMPDIR=${process.env.TMUX_TMPDIR}`] : []),
        '--', this.binary, '-S', socket, 'start-server', ';', 'set-option', '-g', 'exit-empty', 'off',
      ])
      if (res.code === 0) return
    }
    const direct = await this.run(this.binary, ['-S', socket, 'start-server', ';', 'set-option', '-g', 'exit-empty', 'off'])
    if (direct.code !== 0 && !absent(direct.code, direct.stderr)) {
      throw new Error(`Tmux bootstrap unavailable (${direct.code})`)
    }
  }

  private async select(create: boolean): Promise<MuxEndpoint | undefined> {
    let endpoint = await this.discover()
    if (!endpoint && create) {
      if (this.provision) {
        await this.provision()
        endpoint = await this.discover()
      } else if (this.platform === 'win32') {
        endpoint = await this.startWindowsServer()
        if (!endpoint.pid) return endpoint
      } else {
        await this.startLinuxServer()
        endpoint = await this.discover()
      }
      if (!endpoint) throw new Error('Native mux server unavailable')
    }
    if (endpoint) this.bound = endpoint
    return endpoint
  }

  invalidate(): void {
    this.bound = undefined
  }

  async get(create: boolean, rediscover = false): Promise<MuxEndpoint | undefined> {
    const bound = this.bound
    if (bound) {
      if (bound.socket) {
        const s = await socketInfo(bound.socket)
        if (!s || s.dev !== bound.device || s.ino !== bound.inode) {
          if (!rediscover) throw new Error('Mux server socket changed')
          if (this.bound === bound) this.bound = undefined
        }
      } else if (bound.pid && this.platform === 'win32' && process.platform === 'win32' && !this.provision) {
        if (!isProcessAlive(bound.pid)) {
          if (!rediscover) throw new Error('Mux server exited')
          if (this.bound === bound) this.bound = undefined
        }
      }
      if (this.bound) return this.bound
    }
    if (this.selecting) {
      const found = await this.selecting
      if (found || !create) return found
    }
    this.selecting = this.select(create).finally(() => { this.selecting = undefined })
    return this.selecting
  }
}
