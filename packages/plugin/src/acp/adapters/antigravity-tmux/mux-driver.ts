import { execFile } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { RpcError } from '../../../safe-error.js'
import type { PaneCapture, PaneInfo, VerifiedPaneTarget } from './types.js'
import { psmuxFrame, tmuxFrame } from './terminal-frame.js'
import { launchedForConversation, linuxConversationPane } from './pane-identity.js'
import { readPsmuxWindow } from './psmux-window.js'
import { MuxServer, type MuxEndpoint } from './mux-server.js'

interface CommandResult { code: number; stdout: string; stderr: string }
export type MuxRun = (binary: string, args: string[], stdin?: string, env?: NodeJS.ProcessEnv) => Promise<CommandResult>
export interface MuxDriverOptions {
  platform?: NodeJS.Platform
  binary?: string
  /** Dedicated session name inside the user's shared tmux/psmux namespace. Defaults to `hhpi-agy`. */
  namespace?: string
  run?: MuxRun
  readWindow?: typeof readPsmuxWindow
  /** Optional custom server provisioner, invoked only after confirmed absence. */
  ensureServer?: () => Promise<void>
}
export interface MuxLaunch { binary: string; cwd: string; args: string[]; env?: NodeJS.ProcessEnv }

const DEFAULT_WIDTH = '160'
const DEFAULT_HEIGHT = '45'

const execute: MuxRun = (binary, args, stdin, env) => new Promise((resolve, reject) => {
  const child = execFile(binary, args, {
    env, encoding: 'utf8', timeout: 15_000, maxBuffer: 4 * 1024 * 1024, windowsHide: true,
  }, (error, stdout, stderr) => {
    // Node's error.message includes the command line (potentially pasted content).
    if (error && (typeof error.code !== 'number' || error.killed)) reject(new Error('Mux process failed'))
    else resolve({ code: typeof error?.code === 'number' ? error.code : 0, stdout, stderr })
  })
  child.stdin?.on('error', () => reject(new Error('Mux stdin failed')))
  child.stdin?.end(stdin)
})

const paneFields = ['pane_id', 'window_id', 'pane_pid', 'pane_dead', 'pane_width', 'pane_height',
  'cursor_x', 'cursor_y', 'alternate_on', 'session_attached', 'pane_in_mode']
const nativeName = '#{?#{m/r:[^A-Za-z0-9_-],#{window_name}},!,#{window_name}}'
const format = paneFields.map(key => `#{${key}}`).join('|')

function parsePane(row: string): PaneInfo {
  const [id, windowId, ...fields] = row.trim().split('|')
  if (!/^%\d+$/.test(id) || !/^@\d+$/.test(windowId) || fields.length !== 9 ||
      fields.some(field => !/^\d+$/.test(field) || !Number.isSafeInteger(Number(field)))) {
    throw new Error('Invalid mux pane metadata')
  }
  const [pid, dead, width, height, cursorX, cursorY, alternate, attached, inMode] = fields.map(Number)
  return { id, windowId, pid, dead: !!dead, width, height, cursorX, cursorY, alternate: !!alternate, attached: !!attached, inMode: !!inMode }
}

function paneTarget(id: string): string {
  if (!/^%\d+$/.test(id)) throw new Error('Invalid pane ID')
  return id
}

// Mux clients have their own command-list grammar even with shell:false.
function dataArg(value: string): string {
  if (/[\0\r\n]|;$/.test(value)) throw new Error('Unsupported mux argument')
  return value
}

const creationQueues = new Map<string, Promise<void>>()

export class MuxDriver {
  private readonly binary: string
  private readonly session: string
  private readonly windows: boolean
  private readonly linux: boolean
  private readonly run: MuxRun
  private readonly readWindow: typeof readPsmuxWindow
  private readonly server: MuxServer
  private readonly pending = new Map<string, Promise<PaneInfo>>()
  private readonly queueKey: string

  constructor(options: MuxDriverOptions = {}) {
    const platform = options.platform ?? process.platform
    this.windows = platform === 'win32'
    this.linux = platform === 'linux'
    this.binary = options.binary ?? (this.windows ? 'psmux' : 'tmux')
    this.session = options.namespace ?? 'hhpi-agy'
    if (!/^[a-zA-Z0-9_-]+$/.test(this.session)) throw new Error('Invalid mux session name')
    this.run = options.run ?? execute
    this.readWindow = options.readWindow ?? readPsmuxWindow
    this.queueKey = JSON.stringify([platform, this.binary, this.session])
    this.server = new MuxServer(this.binary, platform, this.session, this.run, options.ensureServer)
  }

  private async invoke(server: MuxEndpoint, args: string[], stdin?: string) {
    if (server.pid && server !== await this.server.get(false)) throw new Error('Native mux server changed')
    return this.run(this.binary, [...server.args, ...args], stdin)
  }

  private async command(server: MuxEndpoint, args: string[], stdin?: string) {
    const result = await this.invoke(server, args, stdin)
    if (result.code !== 0) throw new Error(`Mux ${args[0]} failed (${result.code})`)
    return result.stdout
  }

  private sessionAbsentStderr(code: number, stderr: string, session: string) {
    if (code !== 1) return false
    const message = stderr.trim().replace(/^psmux: /, '')
    return message === 'no current target'
      || message === 'no sessions'
      || [session, '=' + session].some(s => message === "can't find session: " + s)
      || /^no server running on /i.test(message)
      || /^error connecting to /i.test(message)
  }

  private async sessionExists(server: MuxEndpoint) {
    if (this.windows) return server.pid !== ''
    const result = await this.invoke(server, ['has-session', '-t', '=' + server.session])
    if (result.code === 0) return true
    if (this.sessionAbsentStderr(result.code, result.stderr, server.session)) return false
    throw new Error('Mux session lookup failed')
  }

  private async ownedRows(server: MuxEndpoint, allowAbsent = false) {
    // A preview returns the tiled layout only. Exclude zoomed Windows
    // targets here, alongside linked windows and windows with extra panes.
    const unavailable = '#{window_linked}'
    const result = await this.invoke(server, ['list-panes', '-s', '-t', '=' + server.session + ':', '-F',
      `#{pid}|#{session_name}|#{session_grouped}|${nativeName}|${unavailable}|#{window_panes}|${format}|#{?pane_input_off,1,0}|#{pane_start_command}`])
    if (result.code !== 0) {
      if (allowAbsent && this.sessionAbsentStderr(result.code, result.stderr, server.session)) {
        if (this.windows) this.server.invalidate()
        return { windows: [] as Array<{ nativeId: string; exclusive: boolean; pane: PaneInfo }>, lastPane: false, absent: true }
      }
      throw new Error(`Mux list-panes failed (${result.code})`)
    }
    const lines = result.stdout.trimEnd().split(/\r?\n/).filter(Boolean)
    const owner = server.pid + '|' + server.session + '|0|'
    const windows = []
    for (const line of lines) {
      if (!line.startsWith(owner)) throw new Error('Unverified server or grouped Antigravity session')
      const [name, linked, paneCount, ...data] = line.slice(owner.length).split('|')
      if (!/^[a-zA-Z0-9_-]+$/.test(name)) continue
      if (data.length < 13 || (data[11] !== '0' && data[11] !== '1')) throw new Error('Invalid mux pane metadata')
      const base = parsePane(data.slice(0, 11).join('|'))
      const pane: PaneInfo = { ...base, inputOff: data[11] === '1', startCommand: data.slice(12).join('|') }
      windows.push({ nativeId: name, exclusive: linked === '0', pane })
    }
    return { windows, lastPane: lines.length === 1, absent: false }
  }

  private async lookup(server: MuxEndpoint, sessionId: string, allowAbsent = false) {
    const { windows, absent } = await this.ownedRows(server, allowAbsent)
    if (absent) return { pane: undefined, absent: true }
    if (this.linux) {
      const owner = await linuxConversationPane(sessionId, windows.filter(w => w.exclusive).map(w => w.pane))
      if (owner) {
        const named = windows.some(w => w.pane.id === owner.id && w.nativeId === sessionId)
        return { pane: named ? owner : { ...owner, borrowed: true }, absent: false }
      }
    }
    const matches = windows.filter(w => w.nativeId === sessionId)
    if (matches.length > 1) throw new Error('Ambiguous Antigravity window')
    if (matches[0] && !matches[0].exclusive) throw new Error('Linked or split Antigravity window')
    return { pane: matches[0]?.pane, absent: false }
  }

  async find(sessionId: string): Promise<PaneInfo | undefined> {
    if (!/^[a-zA-Z0-9_-]+$/.test(sessionId)) throw new Error('Invalid native session ID')
    const server = await this.server.get(false, true)
    if (!server || !await this.sessionExists(server)) return undefined
    return (await this.lookup(server, sessionId, true)).pane
  }

  ensure(sessionId: string, launch: MuxLaunch): Promise<PaneInfo> {
    const pending = this.pending.get(sessionId)
    if (pending) return pending
    const previous = creationQueues.get(this.queueKey) ?? Promise.resolve()
    const operation = previous.then(async () => {
      if (!/^[a-zA-Z0-9_-]+$/.test(sessionId)) throw new Error('Invalid native session ID')
      let server = await this.server.get(true, true)
      if (!server) throw new Error('Native mux server unavailable')
      let exists = await this.sessionExists(server)
      if (exists) {
        const looked = await this.lookup(server, sessionId, true)
        if (looked.pane) return looked.pane
        if (looked.absent) {
          const replacement = await this.server.get(true, true)
          if (!replacement) throw new Error('Native mux server unavailable')
          server = replacement
          exists = await this.sessionExists(server)
          if (exists) {
            const restored = await this.lookup(server, sessionId)
            if (restored.pane) return restored.pane
          }
        }
      }
      if (!exists && this.linux) await linuxConversationPane(sessionId, [])
      const windowCommand = ['new-window', '-d', '-t', '=' + server.session + ':']
      if (!this.windows) windowCommand.push('-S')
      const sessionCommand = ['new-session', '-d', '-s', server.session, '-x', DEFAULT_WIDTH, '-y', DEFAULT_HEIGHT]
      const command = exists ? windowCommand : sessionCommand
      const args = ['-n', sessionId, '-c', dataArg(launch.cwd)]
      for (const [key, value] of Object.entries(launch.env ?? {})) {
        if (value === undefined) continue
        if (!key || key.includes('=')) throw new Error('Invalid environment name')
        const entry = `${key}=${value}`
        if (this.windows) {
          if (/[\0\r\n]/.test(entry)) throw new Error('Unsupported mux environment')
          args.push('-e', entry)
        } else args.push('-e', dataArg(entry))
      }
      args.push('--')
      if (!this.windows && !launch.args.length) args.push('env', '--')
      if (this.windows && !launch.args.length && !/^[\p{L}\p{N}_ .:\\/\-]+$/u.test(launch.binary)) {
        throw new Error('Unsupported single-token Windows executable')
      }
      args.push(dataArg(launch.binary), ...launch.args.map(dataArg))
      const result = await this.invoke(server, [...command, ...args])
      if (result.code !== 0) {
        const duplicate = result.stderr.trim().replace(/^psmux: /, '') === 'duplicate session: ' + server.session
        if (exists || !duplicate) throw new Error(`Mux ${command[0]} failed (${result.code})`)
        if (!server.pid) {
          this.server.invalidate()
          server = await this.server.get(false, true) ?? server
        }
        const found = (await this.lookup(server, sessionId)).pane
        if (found) return found
        await this.command(server, [...windowCommand, ...args])
      } else if (!server.pid) {
        this.server.invalidate()
        server = await this.server.get(false, true) ?? server
      }
      const created = (await this.lookup(server, sessionId)).pane
      if (!created) throw new Error('Created Antigravity window unavailable')
      // Only resize detached windows we just created if they came up narrower than default;
      // never fight a human client who is attached to the shared session.
      if (!created.attached && (created.width < Number(DEFAULT_WIDTH) || created.height < Number(DEFAULT_HEIGHT))) {
        await this.command(server, ['resize-window', '-t', '=' + server.session + ':' + created.windowId, '-x', DEFAULT_WIDTH, '-y', DEFAULT_HEIGHT]).catch(() => {})
      }
      return (await this.lookup(server, sessionId)).pane ?? created
    }).finally(() => this.pending.delete(sessionId))
    const settled = operation.then(() => {}, () => {})
    creationQueues.set(this.queueKey, settled)
    void settled.then(() => {
      if (creationQueues.get(this.queueKey) === settled) creationQueues.delete(this.queueKey)
    })
    this.pending.set(sessionId, operation)
    return operation
  }

  private async info(id: string) {
    paneTarget(id)
    const server = await this.server.get(false)
    if (!server) throw new Error('Native mux server unavailable')
    const { windows, lastPane } = await this.ownedRows(server)
    const matches = windows.filter(w => w.pane.id === id && w.exclusive)
    if (matches.length !== 1) throw new Error('Pane outside owned Antigravity window')
    const { pane, nativeId } = matches[0]!
    const windowTarget = '=' + server.session + ':' + pane.windowId
    return { pane, nativeId, windows, server, lastPane, windowTarget, target: windowTarget + '.' + pane.id }
  }

  private async verifiedInfo(expected: VerifiedPaneTarget, action: 'input' | 'close' | 'resize') {
    paneTarget(expected.id)
    if (!/^@\d+$/.test(expected.windowId)) throw new Error('Invalid window ID')
    if (!Number.isSafeInteger(expected.pid) || expected.pid <= 0) throw new Error('Invalid pane PID')
    if (!/^[a-zA-Z0-9_-]{1,256}$/.test(expected.sessionId)) throw new Error('Invalid native session ID')
    if (expected.borrowed) {
      if (!this.linux) throw new RpcError('ACP_PANE_CHANGED', 'Borrowed panes are unsupported on this platform.')
      if (action === 'close') throw new RpcError('AGY_CONVERSATION_IN_USE', 'The foreground terminal belongs to the user.')
    }
    const found = await this.info(expected.id)
    const { pane, nativeId, windows } = found
    if (pane.windowId !== expected.windowId || pane.pid !== expected.pid) {
      throw new RpcError('ACP_PANE_CHANGED', 'The terminal pane changed before the operation ran.')
    }
    if (expected.borrowed) {
      const owner = await linuxConversationPane(expected.sessionId, [pane]).catch(() => undefined)
      if (!owner || owner.id !== pane.id || owner.pid !== pane.pid) {
        throw new RpcError('ACP_PANE_CHANGED', 'The borrowed terminal no longer owns the target conversation.')
      }
    } else {
      if (nativeId !== expected.sessionId) {
        throw new RpcError('ACP_PANE_CHANGED', 'The terminal window no longer matches the target conversation.')
      }
      if (windows.filter(w => w.nativeId === expected.sessionId).length !== 1) {
        throw new Error('Ambiguous Antigravity window')
      }
      if (this.windows) {
        if (typeof pane.inputOff !== 'boolean' || typeof pane.startCommand !== 'string') {
          throw new Error('Invalid mux pane metadata')
        }
        if (!launchedForConversation(pane.startCommand, expected.sessionId)) {
          throw new RpcError('ACP_PANE_CHANGED', 'The Windows pane is not a direct conversation launch accepting programmatic input.')
        }
      }
    }
    if (action === 'input' && (pane.dead || (this.windows ? pane.inputOff !== false : pane.inputOff === true))) {
      throw new Error('Pane is not accepting programmatic input')
    }
    return found
  }

  async capture(paneId: string, purpose: 'observe' | 'control' = 'control'): Promise<PaneCapture> {
    const { pane, target, server } = await this.info(paneId)
    if (this.windows) {
      // A preview is private to this reader. Control additionally checks the
      // session's modal state without targeting (or showing) another window.
      const preview = await this.readWindow(server, pane.windowId)
      const guard = purpose === 'control'
        ? await this.command(server, ['dump-state', '-t', '=' + server.session + ':'])
        : undefined
      return psmuxFrame(pane, preview, server.session, guard)
    }
    // -J joins physical wraps, invalidating cursor_y. Sample the cursor with
    // the frame in a single tmux command list, without attaching a new client.
    const output = await this.command(server, ['capture-pane', '-p', '-e', '-N', '-t', target,
      ';', 'display-message', '-p', '-t', target, format + '|#{cursor_flag}'])
    return tmuxFrame(pane, output, parsePane)
  }

  private async exitMode(server: MuxEndpoint, target: string, pane: PaneInfo): Promise<void> {
    if (!pane.inMode) return
    await this.command(server, ['copy-mode', '-q', '-t', target])
  }

  async paste(expected: VerifiedPaneTarget, text: string): Promise<void> {
    const { pane, target, server } = await this.verifiedInfo(expected, 'input')
    await this.exitMode(server, target, pane)
    if (this.windows && text.length <= 4000) {
      await this.command(server, ['send-paste', '-t', target, Buffer.from(text, 'utf8').toString('base64')])
      return
    }
    const buffer = 'agy-' + randomUUID()
    await this.command(server, ['load-buffer', '-b', buffer, '-'], text)
    try {
      await this.command(server, ['paste-buffer', '-p', '-r', '-d', '-b', buffer, '-t', target])
    } catch (error) {
      await this.command(server, ['delete-buffer', '-b', buffer]).catch(() => {})
      throw error
    }
  }

  async keys(expected: VerifiedPaneTarget, keys: string[]): Promise<void> {
    if (keys.some(key => !key || key.startsWith('-'))) throw new Error('Invalid mux key')
    const { pane, target, server } = await this.verifiedInfo(expected, 'input')
    const guard = expected.rollback
    if (guard && (expected.borrowed || pane.inMode ||
        pane.cursorX !== guard.cursorX || pane.cursorY !== guard.cursorY ||
        pane.width !== guard.width || pane.height !== guard.height ||
        keys.length !== 1 || (keys[0] !== 'C-u' && keys[0] !== 'BSpace'))) {
      throw new RpcError('ACP_PANE_CHANGED', 'The editor changed before paste rollback.')
    }
    if (keys.length) {
      const mapped = keys.map(dataArg)
      await this.exitMode(server, target, pane)
      await this.command(server, ['send-keys', '-t', target, ...mapped])
    }
  }

  async close(expected: VerifiedPaneTarget): Promise<void> {
    const { target, server, lastPane } = await this.verifiedInfo(expected, 'close')
    await this.command(server, ['kill-pane', '-t', target])
    if (this.windows && lastPane) this.server.invalidate()
  }

  async resize(expected: VerifiedPaneTarget, width: number, height: number): Promise<void> {
    if (![width, height].every(n => Number.isSafeInteger(n) && n > 0)) throw new Error('Invalid pane size')
    const { server, windowTarget } = await this.verifiedInfo(expected, 'resize')
    await this.command(server, ['resize-window', '-t', windowTarget, '-x', String(width), '-y', String(height)])
  }
}
