import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { MuxDriver, type MuxRun } from '../src/acp/adapters/antigravity-tmux/mux-driver.js'
import type { VerifiedPaneTarget } from '../src/acp/adapters/antigravity-tmux/types.js'

const fs = vi.hoisted(() => ({ lstat: vi.fn(), stat: vi.fn(), readFile: vi.fn() }))
vi.mock('node:fs/promises', () => fs)

const uid = process.getuid?.() ?? 1002
const session = 'hhpi-agy'
const defaultSocket = `/tmp/tmux-${uid}/default`
const success = (stdout = '') => ({ code: 0, stdout, stderr: '' })
const failure = (stderr: string) => ({ code: 1, stdout: '', stderr })
const metadata = (i: number, w = 160, h = 45, attached = 0, inMode = 0, alternate = 1) =>
  `%${12 + i}|@${7 + i}|${12345 + i}|0|${w}|${h}|12|8|${alternate}|${attached}|${inMode}`
const startCmd = (name: string, platform: NodeJS.Platform = 'linux') => platform === 'win32'
  ? `"C:\\Program Files\\Antigravity\\agy.exe" --conversation ${name}`
  : `"/apps/Antigravity CLI/agy" --conversation ${name}`
const target = (sessionId = 'a', i = 0, extra: Partial<VerifiedPaneTarget> = {}): VerifiedPaneTarget => ({
  id: `%${12 + i}`, windowId: `@${7 + i}`, pid: 12345 + i, sessionId, ...extra,
})
const pane = {
  id: '%12', windowId: '@7', pid: 12345, dead: false, width: 160, height: 45,
  cursorX: 12, cursorY: 8, alternate: true, attached: false, inMode: false,
  inputOff: false, startCommand: startCmd('a'),
}
const launch = {
  binary: '/apps/Antigravity CLI/agy', cwd: '/home/me/test project',
  args: ['--conversation', 'a & b', '--model', 'name with spaces'], env: { AGY_FLAG: 'some value' },
}

let serverPid: number | undefined
let serverInode = 100
beforeEach(() => {
  vi.resetAllMocks()
  vi.stubEnv('TMUX', '')
  vi.stubEnv('TMUX_TMPDIR', '/tmp')
  serverPid = 2702543
  serverInode = 100
  fs.lstat.mockImplementation(async (path: string) => {
    if (!serverPid || path !== defaultSocket) throw Object.assign(new Error(), { code: 'ENOENT' })
    return { isSocket: () => true, uid: BigInt(uid), dev: 5n, ino: BigInt(serverInode) }
  })
  fs.stat.mockResolvedValue({ uid })
  fs.readFile.mockResolvedValue('0::/user.slice/hapi-dsh-host.service')
})
afterEach(() => vi.unstubAllEnvs())

function mux(initial: string[] = [], platform: NodeJS.Platform = 'linux', extraWinSessions: string[] = ['9416|0'], listedAlternate = 1) {
  const names = [...initial]
  const frames: string[] = []
  const guards: string[] = []
  const commands: string[][] = []
  const run = vi.fn<MuxRun>(async (bin, raw) => {
    if (bin.endsWith('tasklist.exe')) return success(`"psmux.exe","${raw[1]!.split(' ').at(-1)}","Console","2","1,234 K"`)
    if (bin === 'systemd-run') {
      serverPid = 101
      return success()
    }
    const offset = raw[0] === '-N' && raw[1] === '-S' ? 3 : raw[0] === '-S' ? 2 : 0
    const args = raw.slice(offset)
    commands.push(args)
    switch (args[0]) {
      case 'start-server':
        serverPid = 202
        return success()
      case 'display-message':
        return serverPid ? success(String(serverPid)) : failure(`no server running on ${defaultSocket}`)
      case 'list-sessions': {
        const rows = [...extraWinSessions, ...(serverPid && names.length ? [`${serverPid}|${session}`] : [])]
        return rows.length ? success(rows.join('\n')) : failure('psmux: no server running on default')
      }
      case 'has-session':
        return names.length ? success() : failure('no current target')
      case 'list-panes':
        return success(names.map((name, i) => {
          const owner = `${serverPid}|${session}`
          const label = /^[A-Za-z0-9_-]+$/.test(name) ? name : '!'
          return [owner, '0', label, '0', '1', metadata(i, 160, 45, 0, 0, listedAlternate), '0', startCmd(label, platform)].join('|')
        }).join('\n'))
      case 'new-session':
        if (platform === 'win32' && !serverPid) serverPid = 54132
        names.push(args[args.indexOf('-n') + 1])
        return success()
      case 'new-window':
        names.push(args[args.indexOf('-n') + 1])
        return success()
      case 'capture-pane': return success(frames.shift() ?? '')
      case 'dump-state': return success(guards.shift() ?? '{}')
      case 'copy-mode':
      case 'send-keys': case 'send-paste': case 'resize-window': case 'kill-pane':
      case 'load-buffer': case 'delete-buffer': case 'paste-buffer': return success()
      default: throw new Error(`Unexpected mux command: ${args[0]}`)
    }
  })
  const readWindow = vi.fn(async (_server: unknown, _window: string) => frames.shift() ?? '')
  return { driver: new MuxDriver({ run, platform, readWindow }), commands, run, names, frames, guards, readWindow }
}

describe('shared default Linux tmux server (dedicated hhpi-agy session)', () => {
  it('reuses the user default tmux socket and creates dedicated 160x45 hhpi-agy session', async () => {
    const { driver, run, commands } = mux()
    expect(await driver.find('a')).toBeUndefined()
    const ready = await driver.ensure('a', { ...launch, env: { TMPDIR: '/mnt/cache/data-cache' } })
    expect(ready).toEqual(pane)
    expect(run.mock.calls.every(([bin, args]) => bin === 'tmux' && args.includes('-S') && args.includes(defaultSocket))).toBe(true)
    expect(run.mock.calls.some(([, args]) => args.includes('-L'))).toBe(false)
    const create = commands.find(c => c[0] === 'new-session')!
    expect(create).toEqual([
      'new-session', '-d', '-s', session, '-x', '160', '-y', '45', '-n', 'a', '-c', launch.cwd,
      '-e', 'TMPDIR=/mnt/cache/data-cache', '--', launch.binary, ...launch.args,
    ])
  })

  it('bootstraps the default tmux server via systemd-run without -N when inside hapi-dsh-host.service', async () => {
    serverPid = undefined
    const { driver, run } = mux()
    expect(await driver.find('a')).toBeUndefined()
    await Promise.all([driver.ensure('a', launch), driver.ensure('b', launch)])
    const services = run.mock.calls.filter(([bin]) => bin === 'systemd-run')
    expect(services).toHaveLength(1)
    expect(services[0][1]).toContain('--service-type=forking')
    expect(services[0][1]).toContain(defaultSocket)
    expect(services[0][1]).not.toContain('-N')
  })

  it('pins socket inode so a replaced server cannot receive a stale pane ID', async () => {
    const { driver, commands } = mux(['a'])
    await driver.find('a')
    serverInode = 999
    await expect(driver.close(target('a'))).rejects.toThrow('changed')
    expect(commands.some(c => c[0] === 'kill-pane')).toBe(false)
    expect(await driver.find('a')).toEqual(pane)
  })

  it('coalesces concurrent creation and never resizes a human-attached window', async () => {
    const { driver, run, commands } = mux()
    const other = new MuxDriver({ run, platform: 'linux' })
    const one = driver.ensure('a', launch)
    expect(driver.ensure('a', launch)).toBe(one)
    const both = await Promise.all([one, other.ensure('a', launch), other.ensure('b', launch)])
    expect(both.map(p => p.id)).toEqual(['%12', '%12', '%13'])
    expect(commands.filter(c => c[0].startsWith('new-')).map(c => c.slice(0, c.indexOf('-c')))).toEqual([
      ['new-session', '-d', '-s', session, '-x', '160', '-y', '45', '-n', 'a'],
      ['new-window', '-d', '-t', `=${session}:`, '-S', '-n', 'b'],
    ])
    expect(commands.some(c => c[0] === 'resize-window')).toBe(false)
  })

  it('rejects unowned panes, invalid dimensions, and command-list delimiters', async () => {
    const { driver, commands } = mux(['conv'])
    for (const action of [
      () => driver.close(target('conv', 0, { id: '%80' })),
      () => driver.resize(target('conv', 0, { id: '%80' }), 90, 30),
      () => driver.paste(target('conv', 0, { id: '%80' }), 'abc'),
      () => driver.keys(target('conv', 0, { id: '%80' }), ['Enter']),
    ]) {
      await expect(action()).rejects.toThrow('outside owned')
    }
    await expect(driver.close(target('conv', 0, { id: '0:0' }))).rejects.toThrow('Invalid pane')
    await expect(driver.resize(target('conv'), 0, 35)).rejects.toThrow('Invalid pane size')
    await expect(driver.keys(target('conv'), [';', 'kill-server'])).rejects.toThrow()
    await expect(driver.ensure('other', { ...launch, args: ['x;', 'new-window'] })).rejects.toThrow()
    expect(commands.some(c => ['kill-server', 'send-keys', 'new-window'].includes(c[0]))).toBe(false)
  })

  it('rechecks attachment, cursor and key before removing any draft text', async () => {
    const { driver, commands, run } = mux(['a'])
    await driver.find('a')
    const rollback = { width: 160, height: 45, cursorX: 12, cursorY: 8 }
    const expected = target('a', 0, { rollback })
    run.mockResolvedValueOnce(success(`${serverPid}|${session}|0|a|0|1|${metadata(0, 160, 45, 1)}|0|${startCmd('a')}`))
    await expect(driver.keys(expected, ['C-u'])).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
    await expect(driver.keys(expected, ['Enter'])).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
    rollback.cursorX++
    await expect(driver.keys(expected, ['BSpace'])).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
    expect(commands.some(c => c[0] === 'send-keys')).toBe(false)
  })

  it('bracket-pastes unique buffers and cleans only a failed paste', async () => {
    const { driver, commands, run } = mux(['a', 'b'])
    const text = '第一行\n  second $HOME & "quoted"\n'
    await Promise.all([driver.paste(target('a', 0), text), driver.paste(target('b', 1), 'other')])
    const loads = run.mock.calls.filter(([, args]) => args.includes('load-buffer'))
    expect(new Set(loads.map(call => call[2]))).toEqual(new Set([text, 'other']))
    expect(commands).toContainEqual(['paste-buffer', '-p', '-r', '-d', '-b', loads.find(call => call[2] === text)![1].at(-2), '-t', `=${session}:@7.%12`])
    run.mockResolvedValueOnce(success(`${serverPid}|${session}|0|a|0|1|${metadata(0)}|0|${startCmd('a')}`))
      .mockResolvedValueOnce(success())
      .mockResolvedValueOnce(failure('gone'))
    await expect(driver.paste(target('a', 0), text)).rejects.toThrow('paste-buffer')
    expect(commands.at(-1)?.[0]).toBe('delete-buffer')
  })

  it('exits copy-mode before paste/keys without disturbing read-only capture', async () => {
    const { driver, commands, run, frames } = mux(['a'])
    await driver.find('a')
    commands.length = 0
    const inModeRow = `${serverPid}|${session}|0|a|0|1|${metadata(0, 57, 39, 1, 1)}|0|${startCmd('a')}`
    // capture() reads the underlying screen without exiting the user's scrollback copy-mode
    run.mockResolvedValueOnce(success(inModeRow))
    frames.push('scrollback' + '\n'.repeat(39) + metadata(0, 57, 39, 1, 1) + '|1\n')
    const cap = await driver.capture('%12')
    expect(cap.pane.inMode).toBe(true)
    expect(commands.some(c => c[0] === 'copy-mode')).toBe(false)

    // keys() exits copy-mode first so Enter / Escape reaches agy instead of being swallowed
    commands.length = 0
    run.mockResolvedValueOnce(success(inModeRow))
    await driver.keys(target('a'), ['Enter'])
    expect(commands.map(c => c[0])).toEqual(['copy-mode', 'send-keys'])
    expect(commands[0]).toEqual(['copy-mode', '-q', '-t', `=${session}:@7.%12`])

    // paste() also exits copy-mode before pasting
    commands.length = 0
    run.mockResolvedValueOnce(success(inModeRow))
    await driver.paste(target('a'), 'hello')
    expect(commands.map(c => c[0])).toEqual(['copy-mode', 'load-buffer', 'paste-buffer'])

    // Normal mode (inMode=0) issues zero extra copy-mode commands
    commands.length = 0
    await driver.keys(target('a'), ['Enter'])
    expect(commands.some(c => c[0] === 'copy-mode')).toBe(false)
  })
})

describe('shared default Windows psmux namespace (dedicated hhpi-agy session)', () => {
  function service(start: 'desktop' | 'denied' | 'legacy' | 'unknown') {
    const { names, run, commands } = mux(start === 'legacy' ? ['a'] : [], 'win32')
    const native = run.getMockImplementation()!
    run.mockImplementation(async (bin, args) => {
      if (bin.endsWith('tasklist.exe')) {
        if (start === 'unknown') return success('INFO: no tasks')
        const pid = args[1]!.split(' ').at(-1)
        const sid = pid === String(process.pid) || start === 'legacy' ? 0 : 3
        return success(`"psmux.exe","${pid}","Console","${sid}","1,234 K"`)
      }
      if (bin.endsWith('schtasks.exe')) {
        expect(args).toEqual(['/Run', '/TN', 'HHPI-AGY-Desktop'])
        if (start === 'denied') return failure('not available')
        names.push('desktop')
        return success()
      }
      return native(bin, args)
    })
    return { driver: new MuxDriver({ platform: 'win32', run }), commands, run }
  }

  it('creates only a window on the desktop when called from Session 0', async () => {
    const { driver, commands, run } = service('desktop')
    expect(await driver.find('a')).toBeUndefined()
    expect(run.mock.calls.some(([bin]) => bin.endsWith('schtasks.exe'))).toBe(false)
    await driver.ensure('a', launch)
    await driver.ensure('b', launch)
    expect(run.mock.calls.filter(([bin]) => bin.endsWith('schtasks.exe'))).toHaveLength(1)
    expect(commands.filter(c => c[0] === 'new-window')).toHaveLength(2)
    expect(commands.some(c => c[0] === 'new-session')).toBe(false)
  })

  it('keeps the verified replacement server when the cached one disappears during ensure', async () => {
    const { driver, commands, run } = service('desktop')
    await driver.ensure('a', launch)
    run.mockResolvedValueOnce(failure("psmux: can't find session: hhpi-agy"))
    await driver.ensure('b', launch)
    expect(commands.filter(c => c[0] === 'new-window')).toHaveLength(2)
    expect(commands.some(c => c[0] === 'new-session')).toBe(false)
  })

  it.each(['denied', 'legacy', 'unknown'] as const)('does not fall back to a background server for %s', async start => {
    const { driver, commands } = service(start)
    await expect(driver.ensure('a', launch)).rejects.toMatchObject({ code: 'AGY_DESKTOP_UNAVAILABLE' })
    expect(commands.every(c => c[0] === 'list-sessions')).toBe(true)
  })

  it('coexists alongside multiple everyday psmux sessions (0, dev) without touching them', async () => {
    serverPid = undefined
    const { driver, run, commands } = mux([], 'win32', ['9416|0', '20012|dev'])
    expect(await driver.find('a')).toBeUndefined()
    const binary = 'C:\\Users\\alice\\AppData\\Local\\AntigravityCli\\antigravity-cli-v1\\agy.exe'
    const ready = await driver.ensure('a', { ...launch, binary, env: { 'IDE Tool': 'C:\\Tools\\IDE;' } })
    expect(ready.id).toBe('%12')
    const create = commands.find(c => c[0] === 'new-session')!
    expect(create).toEqual([
      'new-session', '-d', '-s', session, '-x', '160', '-y', '45', '-n', 'a',
      '-c', launch.cwd, '-e', 'IDE Tool=C:\\Tools\\IDE;', '--', binary, ...launch.args,
    ])
    await driver.paste(target('a'), '你好\n世界')
    expect(commands).toContainEqual(['send-paste', '-t', `=${session}:@7.%12`, Buffer.from('你好\n世界').toString('base64')])
    await driver.close(target('a'))
    expect(commands).toContainEqual(['kill-pane', '-t', `=${session}:@7.%12`])
    // Never uses -L (shares default psmux namespace so human users see hhpi-agy in `psmux ls`)
    expect(run.mock.calls.every(([bin, args]) => bin.endsWith('tasklist.exe') || bin === 'psmux' && !args.includes('-L') && !args.includes('-S'))).toBe(true)
  })

  it('also bootstraps cleanly when zero Windows psmux sessions exist', async () => {
    serverPid = undefined
    const { driver } = mux([], 'win32', [])
    expect(await driver.find('a')).toBeUndefined()
    const ready = await driver.ensure('a', { ...launch, binary: 'C:\\agy.exe' })
    expect(ready.id).toBe('%12')
  })

  it('recovers automatically on Windows if hhpi-agy disappears after being cached', async () => {
    serverPid = undefined
    const { driver, run } = mux([], 'win32', ['9416|0'])
    const first = await driver.ensure('a', { ...launch, binary: 'C:\\agy.exe' })
    expect(first.id).toBe('%12')
    // Simulate external close of hhpi-agy while driver still caches the old PID.
    run.mockResolvedValueOnce(failure("psmux: can't find session: hhpi-agy"))
    expect(await driver.find('a')).toBeUndefined()
    // Next ensure recreates hhpi-agy cleanly instead of staying permanently bricked.
    const recreated = await driver.ensure('b', { ...launch, binary: 'C:\\agy.exe' })
    expect(recreated.id).toMatch(/^%\d+$/)
  })
})

describe('Linux live conversation selection', () => {
  function presence(ppid: number, foreground = 774) {
    const original = fs.lstat.getMockImplementation()!
    fs.lstat.mockImplementation(async (path: string) => path.endsWith('/sid.lock')
      ? { isFile: () => true, dev: 0x802n, ino: 942n } : original(path))
    fs.readFile.mockImplementation(async (path: string) => {
      if (path === '/proc/locks') return '5: FLOCK ADVISORY WRITE 774 08:02:942 0 EOF\n'
      if (path === '/proc/774/stat') return '774 (agy) S ' + ppid + ' 774 12345 34816 ' + foreground
      if (path === '/proc/12345/stat') return '12345 (zsh) S 1 12345 12345 34816 ' + foreground
      throw Object.assign(new Error('missing'), { code: 'ENOENT' })
    })
  }
  it('prefers the foreground lock holder inside the dedicated session over a stale matching name', async () => {
    presence(12345)
    const { driver, commands } = mux(['agy', 'sid'])
    expect(await driver.find('sid')).toMatchObject({ id: '%12', borrowed: true })
    expect((await driver.ensure('sid', launch)).id).toBe('%12')
    expect(commands.some(row => row[0].startsWith('new-'))).toBe(false)
  })
  it.each([[998, 774], [12345, 883]])('refuses an external or background lock holder %s %s', async (parent, foreground) => {
    presence(parent, foreground)
    const { driver, commands } = mux(['agy', 'sid'])
    await expect(driver.ensure('sid', launch)).rejects.toMatchObject({ code: 'AGY_CONVERSATION_IN_USE' })
    expect(commands.some(row => row[0].startsWith('new-'))).toBe(false)
  })

  it('permits paste, keys, and resize on a borrowed Linux pane without extra mux RPCs, refuses close, and aborts if lock moves', async () => {
    presence(12345)
    const { driver, commands } = mux(['agy'])
    const found = await driver.find('sid')
    expect(found).toMatchObject({ id: '%12', windowId: '@7', pid: 12345, borrowed: true })
    const borrowed = target('sid', 0, { borrowed: true })

    commands.length = 0
    await driver.paste(borrowed, 'hello')
    expect(commands.map(c => c[0])).toEqual(['list-panes', 'load-buffer', 'paste-buffer'])

    commands.length = 0
    await driver.keys(borrowed, ['Enter'])
    expect(commands.map(c => c[0])).toEqual(['list-panes', 'send-keys'])

    commands.length = 0
    await driver.resize(borrowed, 120, 40)
    expect(commands.map(c => c[0])).toEqual(['list-panes', 'resize-window'])

    commands.length = 0
    await expect(driver.close(borrowed)).rejects.toMatchObject({ code: 'AGY_CONVERSATION_IN_USE' })
    expect(commands).toEqual([])

    // Once the foreground CLI exits back to zsh (no presence lock), borrowed mutations fail closed.
    fs.readFile.mockImplementation(async (path: string) => path === '/proc/locks' ? '' : '')
    commands.length = 0
    await expect(driver.paste(borrowed, 'late')).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
    await expect(driver.keys(borrowed, ['Enter'])).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
    await expect(driver.resize(borrowed, 100, 30)).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
    expect(commands.every(c => c[0] === 'list-panes')).toBe(true)
  })
})

describe('native terminal frames', () => {
  it('uses physical rows and the cursor captured with the screen, rejecting wrong targets', async () => {
    const { driver, commands, frames } = mux(['a'])
    const grid = 'a'.repeat(160) + '\n\x1b[32mwrapped\x1b[0m\n> ' + '\n'.repeat(43)
    const sample = metadata(0).replace('|12|8|', '|2|2|')
    frames.push(grid + sample + '|1\n', grid + metadata(1) + '|1\n', grid.slice(1), 'short\n' + sample + '|1\n')
    const cap = await driver.capture('%12')
    expect(cap.frame?.source).toBe('tmux')
    expect(cap.frame?.rows[1].text).toBe('wrapped')
    expect(cap.frame?.rows[2].text).toBe('> ')
    expect(cap.pane.cursorY).toBe(2)
    expect(commands.find(c => c[0] === 'capture-pane')).not.toContain('-J')
    for (let i = 0; i < 3; i++) await expect(driver.capture('%12')).rejects.toThrow()
  })

  it('observes a background window without broadcasting it or falling back on a preview failure', async () => {
    const { driver, commands, readWindow, frames } = mux(['desk', 'agy'], 'win32')
    const layout = { type: 'leaf', id: 13, rows: 45, cols: 160, cursor_row: 8, cursor_col: 6,
      alternate_screen: true, copy_mode: false, view_offset: 0, scroll_offset: 0, hide_cursor: false,
      rows_v2: Array.from({ length: 45 }, () => ({ runs: [{ text: ' '.repeat(160), width: 160, flags: 0, fg: '', bg: '' }] })) }
    frames.push(JSON.stringify({ layout }), JSON.stringify({ layout, floating_pane_focused: true }), '{}')
    const cap = await driver.capture('%13', 'observe')
    expect(cap.pane.id).toBe('%13')
    expect(readWindow).toHaveBeenCalledWith(expect.objectContaining({session:'hhpi-agy',pid:String(serverPid)}), '@8')
    await expect(driver.capture('%13', 'observe')).rejects.toMatchObject({ recoverable: false })
    await expect(driver.capture('%13', 'observe')).rejects.toThrow()
    expect(commands.every(c => c[0] === 'list-sessions' || c[0] === 'list-panes')).toBe(true)
  })

  it('uses psmux runs for the addressed pane and rejects foreign, scrolled or malformed snapshots', async () => {
    // psmux 3.4 reports alternate_on=0 even while the AGY frame uses the alternate screen.
    const { driver, commands, frames } = mux(['hhpi-agy-a'], 'win32', [], 0)
    const rows = Array.from({ length: 45 }, () => ({ runs: [{ text: ' '.repeat(160), width: 160, flags: 0, fg: 'default', bg: 'default' }] }))
    rows[8].runs = [{ text: '> ', width: 2, flags: 0, fg: 'blue', bg: 'default' },
      { text: '中文' + ' '.repeat(154), width: 158, flags: 1, fg: 'gray', bg: 'default' }]
    const body = { type: 'leaf', id: 12, rows: 45, cols: 160, cursor_row: 8, cursor_col: 6,
      alternate_screen: true, copy_mode: false, view_offset: 0, scroll_offset: 0, hide_cursor: false, rows_v2: rows }
    const framesToRead = [{}, { id: 99 }, { view_offset: 2 }, { scroll_offset: 1 }, { copy_mode: true }, { alternate_screen: '1' }, { alternate_screen: undefined }, { rows_v2: rows.slice(1) },
      { cursor_col: -1 }, { rows_v2: [{ runs: [{ text: 'x', width: 1 }] }, ...rows.slice(1)] }]
    for (const patch of framesToRead) frames.push(JSON.stringify({ layout: { ...body, ...patch } }))
    const cap = await driver.capture('%12')
    expect(cap.frame?.source).toBe('psmux')
    expect(cap.pane.alternate).toBe(true)
    expect(cap.frame?.rows[8].text.trimEnd()).toBe('> 中文')
    expect(cap.pane.cursorX).toBe(6)
    expect(commands).toContainEqual(['dump-state', '-t', '=hhpi-agy:'])
    for (const patch of framesToRead.slice(1)) {
      await expect(driver.capture('%12')).rejects.toMatchObject({ recoverable: !('id' in patch || 'view_offset' in patch || 'scroll_offset' in patch || 'copy_mode' in patch || 'alternate_screen' in patch) })
    }
    expect(commands.some(c => ['select-window', 'send-keys'].includes(c[0]))).toBe(false)
  })

  it('accepts psmux 3.4 alternate_screen booleans with alternate_on=0 while blocking overlays, floats, foreign windows, input_off, and interactive shell panes', async () => {
    const { driver, commands, run, frames, guards } = mux(['hhpi-agy-a'], 'win32', [], 0)
    const rows = Array.from({ length: 45 }, () => ({ runs: [{ text: ' '.repeat(160), width: 160, flags: 0, fg: 'default', bg: 'default' }] }))
    const baseEnvelope = {
      session_name: 'hhpi-agy',
      windows: [{ id: 7, name: 'hhpi-agy-a', active: true }],
      clock_mode: false,
      popup_active: false,
      menu_active: false,
      confirm_active: false,
      display_panes: false,
      zoomed: false,
      layout: {
        type: 'leaf', id: 12, rows: 45, cols: 160, cursor_row: 8, cursor_col: 2,
        alternate_screen: true, copy_mode: false, view_offset: 0, scroll_offset: 0, hide_cursor: false, rows_v2: rows,
      },
    }
    const listRow = (inputOff: number, startCmd: string) =>
      `${serverPid}|${session}|0|hhpi-agy-a|0|1|${metadata(0, 160, 45, 0, 0, 0)}|${inputOff}|${startCmd}`
    await driver.find('hhpi-agy-a')

    // Both alternate_screen=true and alternate_screen=false are valid with list-panes alternate_on=0 on Windows ConPTY.
    for (const alt of [true, false]) {
      run.mockResolvedValueOnce(success(listRow(0, '"C:\\Program Files\\Antigravity\\agy.exe" --mode auto --conversation hhpi-agy-a')))
      frames.push(JSON.stringify({ ...baseEnvelope, layout: { ...baseEnvelope.layout, alternate_screen: alt } }))
      const cap = await driver.capture('%12')
      expect(cap.pane.alternate).toBe(alt)
      expect(cap.pane.inputOff).toBe(false)
      expect(cap.pane.startCommand).toBe('"C:\\Program Files\\Antigravity\\agy.exe" --mode auto --conversation hhpi-agy-a')
    }

    // Any active psmux overlay, floating pane, clock mode, copy-prompt cursor, zoom, or mismatched session/window rejects unrecoverably.
    const hijackedEnvelopes = [
      { popup_active: true },
      { menu_active: true },
      { confirm_active: true },
      { display_panes: true },
      { customize_active: true },
      { clock_mode: true },
      { status_cursor: 4 },
      { zoomed: true },
      { floats: [{ x: 10, y: 5, w: 80, h: 20, focused: true, rows: [] }] },
      { session_name: '0' },
      { windows: [{ id: 99, name: 'other', active: true }] },
    ]
    for (const override of hijackedEnvelopes) {
      frames.push(JSON.stringify({ layout: baseEnvelope.layout }))
      guards.push(JSON.stringify({ ...baseEnvelope, ...override }))
      await expect(driver.capture('%12')).rejects.toMatchObject({ recoverable: false })
    }

    // Never deliver paste or keys into an input-disabled pane or a default interactive shell pane (`startCommand === ""`).
    commands.length = 0
    run.mockResolvedValueOnce(success(listRow(1, 'C:\\agy.exe --conversation hhpi-agy-a')))
    await expect(driver.paste(target('hhpi-agy-a'), 'hello')).rejects.toThrow('input')
    run.mockResolvedValueOnce(success(listRow(0, '')))
    await expect(driver.keys(target('hhpi-agy-a'), ['Enter'])).rejects.toThrow('input')
    expect(commands.some(c => ['send-paste', 'send-keys'].includes(c[0]))).toBe(false)
  })

  it('verifies pid, windowId, window name, and Windows launch target in the final info query with zero extra RPCs', async () => {
    const { driver, commands, run } = mux(['conv-1'], 'win32', [])
    await driver.find('conv-1')
    const verified = target('conv-1')

    // Baseline: each mutation runs only its single existing list-panes query plus the action itself.
    commands.length = 0
    await driver.paste(verified, 'ok')
    expect(commands.map(c => c[0])).toEqual(['list-panes', 'send-paste'])
    commands.length = 0
    await driver.keys(verified, ['Enter'])
    expect(commands.map(c => c[0])).toEqual(['list-panes', 'send-keys'])
    commands.length = 0
    await driver.resize(verified, 120, 40)
    expect(commands.map(c => c[0])).toEqual(['list-panes', 'resize-window'])

    // Drift scenarios between readPane and paste/keys/resize/close (including a replaced PID with non-empty startCommand).
    const row = (winName: string, winId: string, pid: number, dead: number, cmd: string) =>
      `${serverPid}|${session}|0|${winName}|0|1|%12|${winId}|${pid}|${dead}|160|45|12|8|0|0|0|0|${cmd}`
    const drifts = [
      row('conv-1', '@7', 99999, 0, '"C:\\Tools\\other-cli.exe" --interactive'),
      row('conv-1', '@7', 99999, 0, startCmd('conv-1', 'win32')),
      row('conv-1', '@8', 12345, 0, startCmd('conv-1', 'win32')),
      row('conv-2', '@7', 12345, 0, startCmd('conv-1', 'win32')),
      row('conv-1', '@7', 12345, 0, startCmd('conv-2', 'win32')),
    ]
    commands.length = 0
    for (const drifted of drifts) {
      for (const mutate of [
        () => driver.paste(verified, 'secret'),
        () => driver.keys(verified, ['Enter']),
        () => driver.resize(verified, 120, 40),
        () => driver.close(verified),
      ]) {
        run.mockResolvedValueOnce(success(drifted))
        await expect(mutate()).rejects.toMatchObject({ code: 'ACP_PANE_CHANGED' })
      }
    }
    expect(commands.some(c => ['send-paste', 'send-keys', 'resize-window', 'kill-pane'].includes(c[0]))).toBe(false)

    // Dead HHPI-launched pane with matching pid/windowId/sessionId/startCommand remains closeable.
    commands.length = 0
    run.mockResolvedValueOnce(success(row('conv-1', '@7', 12345, 1, startCmd('conv-1', 'win32'))))
    await driver.close(verified)
    expect(commands.map(c => c[0])).toEqual(['kill-pane'])
  })

  it('fails closed on Windows when pane_input_off or pane_start_command metadata is missing or unexpanded', async () => {
    const { driver, commands, run } = mux(['conv-1'], 'win32', [])
    await driver.find('conv-1')
    const verified = target('conv-1')
    const malformedRows = [
      `${serverPid}|${session}|0|conv-1|0|1|${metadata(0, 160, 45, 0, 0, 0)}`,
      `${serverPid}|${session}|0|conv-1|0|1|${metadata(0, 160, 45, 0, 0, 0)}|0`,
      `${serverPid}|${session}|0|conv-1|0|1|${metadata(0, 160, 45, 0, 0, 0)}|#{?pane_input_off,1,0}|${startCmd('conv-1', 'win32')}`,
      `${serverPid}|${session}|0|conv-1|0|1|${metadata(0, 160, 45, 0, 0, 0)}|0|#{pane_start_command}`,
    ]
    commands.length = 0
    for (const badRow of malformedRows) {
      for (const op of [
        () => driver.find('conv-1').then(p => { if (p && badRow.endsWith('#{pane_start_command}')) throw new Error('unexpanded') }),
        () => driver.paste(verified, 'hello'),
        () => driver.keys(verified, ['Enter']),
        () => driver.resize(verified, 120, 40),
        () => driver.close(verified),
      ]) {
        run.mockResolvedValueOnce(success(badRow))
        await expect(op()).rejects.toThrow()
      }
    }
    expect(commands.some(c => ['send-paste', 'send-keys', 'resize-window', 'kill-pane'].includes(c[0]))).toBe(false)
  })
})
