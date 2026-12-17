import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { execFileSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'
import { SafeLogger } from '../src/logging.js'
import { HostLogStore } from '../src/host-log-store.js'
import { RpcError } from '../src/safe-error.js'
import { EventEmitter } from 'node:events'
import { PassThrough } from 'node:stream'
import { createRequire } from 'node:module'
import { bootstrapNativeSession } from '../src/acp/adapters/antigravity-tmux/session-bootstrap.js'
import type { resolveAntigravityBlankSession } from '../src/acp/adapters/antigravity/transcript-loader.js'
import { IntentRecovery, deepSeekAdvisor, deepSeekPlanner, type Advisor, type Planner } from '../src/acp/adapters/antigravity-tmux/deepseek-control.js'
import { TerminalFrameError } from '../src/acp/adapters/antigravity-tmux/terminal-frame.js'
import { parseScreen } from '../src/acp/adapters/antigravity-tmux/screen-parser.js'
import { launchedForConversation, ownsLinuxPresence, ownsNativeConversation } from '../src/acp/adapters/antigravity-tmux/pane-identity.js'
import { appendFileSync, mkdtempSync, readFileSync, rmSync, utimesSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { markNativeInput, queryNativeInputIdentity, readNativeInputIdentity } from '../src/acp/adapters/antigravity-tmux/turn-identity.js'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { AntigravityTmuxClient } from '../src/acp/adapters/antigravity-tmux/antigravity-tmux-client.js'
import { MuxDriver, type MuxRun } from '../src/acp/adapters/antigravity-tmux/mux-driver.js'
import * as watcher from '../src/acp/adapters/antigravity/transcript-watcher.js'
import { parseAgyModels } from '../src/acp/adapters/antigravity/models.js'
import type { PaneInfo, ScreenState, VerifiedPaneTarget } from '../src/acp/adapters/antigravity-tmux/types.js'
import type { AcpInboundMessage } from '../src/acp/adapters/acp-json-lines.js'

const previousInput = '2026-12-09 10:46:56.9474248+00:00'
const firstInput = '2026-12-09 10:46:56.9474249+00:00'
const secondInput = '2026-12-09 10:46:56.9474250+00:00'
const turn = (time: string) => 'agy:sid:input:' + time

const clients: AntigravityTmuxClient[] = []
afterEach(async () => { for (const client of clients.splice(0)) await client.close(); vi.restoreAllMocks() })
const idle = (): ScreenState => ({ phase: 'idle', options: [], inputText: '', mode: 'accept-edits' })
const modal = (name: string): ScreenState => ({ phase: 'awaiting_approval', prompt: name, modalId: name, options: [
  { id: '1', label: 'Yes, run command', selected: true }, { id: '2', label: 'Yes, and always allow', selected: false },
  { id: '3', label: 'No, cancel', selected: false },
] })
async function setup(initial = idle(), source: 'cli' | 'desktop' = 'cli',
  models = 'carbon-low\tGemini Carbon (Low)\ncarbon-high\tGemini Carbon (High)\nother\tGemini Other', args: string[] = [], confirmMs = 0, inputLog?: string, advisor?: Advisor, planner?: Planner, logger?: SafeLogger) {
  const ui = { state: initial, inputTime: previousInput as string | null | undefined }
  const readInputIdentity = vi.fn((_id: string) => ui.inputTime)
  const pane: PaneInfo = {
    id: '%2', pid: 12, windowId: '@3', cursorX: 0, cursorY: 0, width: 100, height: 28,
    alternate: true, attached: false, dead: false, inputOff: false,
    startCommand: '/usr/bin/agy --conversation sid',
  }
  const target: VerifiedPaneTarget = { id: '%2', pid: 12, windowId: '@3', sessionId: 'sid' }
  const driver = {
    find: vi.fn(async (_id: string): Promise<PaneInfo | undefined> => pane),
    ensure: vi.fn(async (_id: string, _args: unknown) => pane),
    capture: vi.fn(async () => ({ pane, text: JSON.stringify(ui.state) })),
    paste: vi.fn(async (_target: VerifiedPaneTarget, text: string) => { ui.state = { ...ui.state, phase: 'unknown', inputText: text } }),
    keys: vi.fn(async (_target: VerifiedPaneTarget, _keys: string[]) => { ui.inputTime = ui.inputTime === firstInput ? secondInput : firstInput; ui.state = { ...idle(), phase: 'running' } }),
    close: vi.fn(async (_target: VerifiedPaneTarget) => {}), resize: vi.fn(async (_target: VerifiedPaneTarget, w: number, h: number) => { pane.width = w; pane.height = h; ui.state = idle() }),
  }
  const ownsConversation = vi.fn(async (_id: string, _pane: PaneInfo) => true)
  const bootstrap = vi.fn(async (_binary: string, _cwd: string, _signal: AbortSignal) => 'native-from-acp')
  const resolveSession = vi.fn(async (id: string): ReturnType<typeof resolveAntigravityBlankSession> => ({ conversationId: id, source, title: '', cwd: process.cwd(), createdAt: 1, updatedAt: 1 }))
  const client = new AntigravityTmuxClient('test', logger, { driver, advisor, planner, parse: capture => capture.text.startsWith('{') ? JSON.parse(capture.text) : parseScreen(capture), confirmMs, resolveSession, bootstrap, ownsConversation, readInputIdentity, args,
    ...(inputLog && { markInput: (id: string, _path?: string, first?: boolean) => markNativeInput(id, inputLog, first) }),
    readModels: async () => parseAgyModels(models) })
  clients.push(client)
  await client.start()
  const messages: AcpInboundMessage[] = []
  client.onInbound(msg => messages.push(msg))
  const prompt = (text = 'alpha\nbeta', op = 'op') => client.call('session/prompt', { sessionId: 'sid', operationId: op, prompt: [{ type: 'text', text }] })
  return { client, ui, pane, target, driver, messages, prompt, resolveSession, bootstrap, ownsConversation, readInputIdentity }
}

describe('one terminal steer operation', () => {
  const steer = (client: AntigravityTmuxClient, expectedTurnId?: string, text = 'follow-up') =>
    client.call('session/prompt', { sessionId: 'sid', steer: true, expectedTurnId, operationId: 'op', prompt: [{ type: 'text', text }] })

  it.each([true, false])('checks live state before interrupting (running %s)', async running => {
    const { client, driver, ui } = await setup(running ? { ...idle(), phase: 'running' } : idle())
    driver.keys.mockImplementation(async (_, keys) => {
      ui.state = keys[0] === 'Escape' ? idle() : { ...idle(), phase: 'running' }
      if (keys[0] === 'Enter') ui.inputTime = firstInput
    })
    await expect(steer(client, running ? turn(previousInput) : turn(secondInput))).resolves.toMatchObject({ accepted: true, operationId: 'op' })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual(running ? [['Escape'], ['Enter']] : [['Enter']])
    expect(driver.paste).toHaveBeenCalledOnce()
  })

  it('never interrupts a different turn, a foreign draft, a modal or an invalid message', async () => {
    const { client, driver, ui } = await setup({ ...idle(), phase: 'running' })
    await expect(steer(client, turn(secondInput))).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
    await expect(steer(client, undefined, '\x03')).rejects.toMatchObject({ code: 'INVALID_MESSAGE' })
    ui.state.inputText = 'foreign'
    await expect(steer(client)).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    ui.state = modal('confirm')
    await expect(steer(client)).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    expect(driver.keys).not.toHaveBeenCalled()
    expect(driver.paste).not.toHaveBeenCalled()
  })

  it('skips Escape if the task finishes during ownership verification', async () => {
    const { client, driver, pane } = await setup()
    driver.capture.mockResolvedValueOnce({ pane, text: JSON.stringify({ ...idle(), phase: 'running' }) })
    await expect(steer(client)).resolves.toMatchObject({ accepted: true })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Enter']])
  })

  it('does not paste until interruption is confirmed', async () => {
    const { client, driver } = await setup({ ...idle(), phase: 'running' })
    await expect(steer(client)).rejects.toMatchObject({ code: 'ACP_CANCEL_UNCONFIRMED' })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Escape']])
    expect(driver.paste).not.toHaveBeenCalled()
  })
})

describe('native terminal control', () => {
  it('acknowledges a complete multiline paste when native execution begins, keeping normal pane geometry', async () => {
    const { prompt, driver, messages, client, target } = await setup()
    await expect(prompt()).resolves.toMatchObject({ accepted: true, phase: 'running', operationId: 'op' })
    expect(driver.keys.mock.calls).toEqual([[target, ['Enter']]])
    expect(driver.resize).not.toHaveBeenCalled()
    expect(messages).toContainEqual(expect.objectContaining({ params: { sessionId: 'sid', update: expect.objectContaining({ sessionUpdate: 'terminal_state', phase: 'running' }) } }))
    await client.close()
    expect(driver.close).not.toHaveBeenCalled()
  })

  it('waits through an incomplete startup frame without dispatching a second paste', async () => {
    const { prompt, driver } = await setup(idle(), 'cli', undefined, [], 800)
    driver.capture.mockRejectedValueOnce(new TerminalFrameError())
    await expect(prompt()).resolves.toMatchObject({ accepted: true })
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it.each(['paste', 'recheck', 'enter', 'cancel'])('waits for a consistent frame after %s without replaying actions', async stage => {
    const { client, prompt, driver, ui } = await setup(idle(), 'cli', undefined, [], 600)
    const capture = driver.capture.getMockImplementation()!
    const redraw = () => driver.capture.mockRejectedValueOnce(new TerminalFrameError())
    if (stage === 'paste' || stage === 'recheck') {
      const paste = driver.paste.getMockImplementation()!
      driver.paste.mockImplementationOnce(async (pane, text) => {
        await paste(pane, text)
        if (stage === 'recheck') driver.capture.mockImplementationOnce(capture)
        redraw()
      })
    }
    if (stage === 'enter') {
      const keys = driver.keys.getMockImplementation()!
      driver.keys.mockImplementationOnce(async (pane, data) => { await keys(pane, data); redraw() })
    }
    await expect(prompt()).resolves.toMatchObject({ accepted: true })
    if (stage === 'cancel') {
      driver.keys.mockImplementationOnce(async () => { ui.state = idle(); redraw() })
      await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: turn(firstInput) })).resolves.toEqual({ cancelled: true })
    }
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual(stage === 'cancel' ? [['Enter'], ['Escape']] : [['Enter']])
  })

  it('does not wait past a different pane after paste even if the next frame would look valid', async () => {
    const { prompt, driver } = await setup(idle(), 'cli', undefined, [], 500)
    const paste = driver.paste.getMockImplementation()!
    driver.paste.mockImplementationOnce(async (pane, text) => {
      await paste(pane, text)
      driver.capture.mockRejectedValueOnce(new TerminalFrameError(false))
    })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it.each(['中文  标题\nsecond  row\n正文', '中文\t标题\nsecond\trow\n正'])('rolls back only the failed multiline paste and accepts a subsequent manual send: %s', async draft => {
    const { prompt, driver, ui, pane } = await setup()
    const original = '中文\t标题\nsecond\trow\n正文'
    driver.paste.mockImplementationOnce(async () => { ui.state = { phase: 'unknown', options: [], inputText: draft } })
    const keys = driver.keys.getMockImplementation()!
    driver.keys.mockImplementation(async (target, data) => {
      if (data[0] === 'Enter') return keys(target, data)
      expect(target.rollback).toMatchObject({ width: pane.width, height: pane.height })
      const text = ui.state.inputText!
      const next = data[0] === 'BSpace' ? text.slice(0, -1) : text.replace(/[^\n]+$/, '')
      ui.state = next ? { phase: 'unknown', inputText: next, options: [] } : idle()
    })
    await expect(prompt(original)).rejects.toMatchObject({ code: 'ACP_PASTE_ROLLED_BACK' })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['C-u'], ['BSpace'], ['C-u'], ['BSpace'], ['C-u']])
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(ui.state).toEqual(idle())
    await expect(prompt('next', 'retry')).resolves.toMatchObject({ accepted: true })
    expect(driver.keys.mock.calls.at(-1)?.[1]).toEqual(['Enter'])
  })

  it.each(['attached', 'borrowed', 'different input', 'edit', 'modal', 'unrelated', 'resize'])('preserves the editor on %s during rollback', async why => {
    const { driver, pane, ui, prompt } = await setup()
    if (why === 'borrowed') pane.borrowed = true
    const capture = driver.capture.getMockImplementation()!
    driver.paste.mockImplementationOnce(async () => {
      ui.state = { phase: 'unknown', inputText: why === 'unrelated' ? 'other draft' : 'first  part\nnext', options: [] }
      driver.capture.mockImplementationOnce(capture).mockImplementationOnce(async () => {
        if (why === 'attached') pane.attached = true
        if (why === 'different input') ui.inputTime = firstInput
        if (why === 'edit') ui.state.inputText += ' edited'
        if (why === 'modal') ui.state = modal('question')
        if (why === 'resize') pane.width++
        return capture()
      })
    })
    await expect(prompt('first\tpart\nnext')).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('stops after a single rollback key when the editor changes unexpectedly', async () => {
    const { driver, ui, prompt } = await setup()
    driver.paste.mockImplementationOnce(async () => { ui.state = { phase: 'unknown', inputText: 'first  part\nnext', options: [] } })
    driver.keys.mockImplementationOnce(async () => { ui.state.inputText = 'other draft' })
    await expect(prompt('first\tpart\nnext')).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['C-u']])
    expect(ui.state.inputText).toBe('other draft')
  })

  it('does not press Enter after a redraw replaces the draft', async () => {
    const { prompt, driver, ui } = await setup(idle(), 'cli', undefined, [], 500)
    const capture = driver.capture.getMockImplementation()!
    driver.paste.mockImplementationOnce(async (pane, text) => {
      ui.state.inputText = text
      driver.capture.mockImplementationOnce(capture).mockImplementationOnce(async () => {
        ui.state.inputText = 'another draft'
        throw new TerminalFrameError()
      })
    })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('rejects native busy or occupied input and never queues the prompt', async () => {
    const { prompt, ui, driver } = await setup({ ...idle(), phase: 'running' })
    await expect(prompt()).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    ui.state = { ...idle(), phase: 'unknown', inputText: 'local draft' }
    await expect(prompt()).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    expect(driver.paste).not.toHaveBeenCalled()
  })

  it('aborts without pressing Enter when the pasted text never appears in the editor', async () => {
    const { prompt, driver, ui } = await setup()
    driver.paste.mockImplementation(async () => { ui.state.inputText = '' })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(ui.state.inputText).toBe('')
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('sends Enter once across an unknown acknowledgement and a repeated operation', async () => {
    const { prompt, driver, ui } = await setup()
    driver.keys.mockImplementation(async () => { ui.state = idle() })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    expect(driver.paste).toHaveBeenCalledTimes(1)
    expect(driver.keys).toHaveBeenCalledTimes(1)
  })

  it('normalizes only a parser-confirmed tiny pane', async () => {
    const { prompt, driver, pane, target } = await setup({ phase: 'unknown', tooSmall: true, options: [] })
    pane.width = 9
    await prompt()
    expect(driver.resize.mock.calls).toEqual([[target, 40, 28]])
  })

  it('rejects Desktop input before touching a pane and allows a pure load', async () => {
    const { prompt, client, driver } = await setup(idle(), 'desktop')
    await expect(prompt()).rejects.toMatchObject({ code: 'READ_ONLY' })
    await expect(client.call('session/load', { sessionId: 'sid' })).resolves.toMatchObject({ sessionId: 'sid' })
    expect(driver.ensure).not.toHaveBeenCalled()
  })

  it('revalidates the modal handle on every answer and exposes only single-use choices', async () => {
    const { client, driver, messages, ui } = await setup(modal('A'))
    const stop = await client.observe('sid')
    const req = messages.find(m => m.kind === 'request')!
    expect(req).toMatchObject({ method: 'session/request_permission', params: { options: [
      { optionId: '1', kind: 'allow_once' }, { optionId: '3', kind: 'reject_once' },
    ] } })
    const handle = req.kind === 'request' ? req.id : ''
    ui.state = modal('B')
    await expect(client.respond(handle, { decision: 'allow_once' })).rejects.toMatchObject({ code: 'ACP_APPROVAL_NOT_FOUND' })
    expect(driver.keys).not.toHaveBeenCalled()
    stop()
  })

  it('confirms the selected item after navigating a modal, then consumes the handle', async () => {
    const { client, driver, messages, ui } = await setup(modal('A'))
    const stop = await client.observe('sid')
    const req = messages.find(m => m.kind === 'request')!
    const handle = req.kind === 'request' ? req.id : ''
    driver.keys.mockImplementation(async (_, [key]) => {
      if (key === 'Down') {
        const pos = ui.state.options.findIndex(o => o.selected)
        ui.state.options.forEach((o, i) => { o.selected = i === pos + 1 })
      } else if (key === 'Enter') ui.state = idle()
    })
    await client.respond(handle, { decision: 'reject_once' })
    await expect(client.respond(handle, { decision: 'reject_once' })).rejects.toMatchObject({ code: 'ACP_APPROVAL_NOT_FOUND' })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Down'], ['Down'], ['Enter']])
    stop()
  })

  it('rejects a missing mode after one observed cycle', async () => {
    const { client, driver, ui } = await setup()
    driver.keys.mockImplementation(async () => { ui.state.mode = ui.state.mode === 'plan' ? 'accept-edits' : 'plan' })
    await expect(client.call('dsh/selectPermission', { sessionId: 'sid', preset: 'danger-full-access' })).rejects.toMatchObject({ code: 'ACP_MODE_UNCONFIRMED' })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['BTab'], ['BTab']])
  })

  it('confirms live model and effort through the footer while running', async () => {
    const { client, driver, ui, target } = await setup({ ...idle(), phase: 'running', model: 'Gemini Other', effort: 'low' })
    driver.keys.mockImplementation(async () => { ui.state = { ...idle(), phase: 'running', model: 'Gemini Carbon', effort: 'high' } })
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon', reasoningEffort: 'high' })).resolves.toMatchObject({ applied: { model: 'carbon', reasoningEffort: 'high' } })
    expect(driver.paste.mock.calls).toEqual([[target, '/model carbon-high']])
    driver.keys.mockImplementation(async () => { ui.state = { ...idle(), model: 'Gemini Carbon', effort: 'high' } })
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon', reasoningEffort: 'low' })).rejects.toMatchObject({ code: 'ACP_MODEL_UNCONFIRMED' })
  })

  it('returns only the official ID after catalog confirmation, without submitting input', async () => {
    const { client, bootstrap, resolveSession, driver } = await setup()
    const cwd = process.cwd()
    await expect(client.call('session/new', { cwd })).resolves.toEqual({ sessionId: 'native-from-acp', cwd })
    expect(bootstrap).toHaveBeenCalledOnce()
    expect(resolveSession).toHaveBeenCalledWith('native-from-acp')
    expect(driver.ensure).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
    for (const override of [{ source: 'desktop' as const }, { cwd: '/' }, { conversationId: 'other' }]) {
      resolveSession.mockResolvedValueOnce({ conversationId: 'native-from-acp', source: 'cli', title: '', createdAt: 1, updatedAt: 1, cwd, ...override })
      await expect(client.call('session/new', { cwd })).rejects.toMatchObject({ code: 'ACP_SESSION_ID_UNCONFIRMED' })
    }
    resolveSession.mockResolvedValueOnce(undefined)
    await expect(client.call('session/new', { cwd })).rejects.toMatchObject({ code: 'ACP_SESSION_ID_UNCONFIRMED' })
    expect(bootstrap).toHaveBeenCalledTimes(5)
    expect(driver.paste).not.toHaveBeenCalled()
  })

  it('keeps all existing session reads, control and prompt delivery off ACP', async () => {
    const { client, driver, prompt, bootstrap } = await setup()
    await client.call('session/load', { sessionId: 'sid' })
    await client.call('session/resume', { sessionId: 'sid' })
    const stop = await client.observe('sid')
    await client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })
    await prompt()
    stop()
    expect(bootstrap).not.toHaveBeenCalled()
    expect(driver.find).toHaveBeenCalledWith('sid')
    expect(driver.ensure).not.toHaveBeenCalled()
  })

  it('subscribes to transcript changes with no pane and sends only the invalidation', async () => {
    const { client, driver, messages } = await setup()
    driver.find.mockResolvedValue(undefined)
    let signal!: () => void
    const release = vi.fn()
    vi.spyOn(watcher, 'observeTranscript').mockImplementation((_, notify) => { signal = notify; return release })
    const stop = await client.observe('sid')
    signal()
    expect(messages).toEqual([{ kind: 'notification', method: 'session/update', params: { sessionId: 'sid', update: { sessionUpdate: 'transcript_changed' } } }])
    stop()
    expect(release).toHaveBeenCalledOnce()
    expect(driver.ensure).not.toHaveBeenCalled()
  })

  it.each(['find', 'capture'] as const)('retains the transcript watch when mux %s fails and recovers on the next poll', async failure => {
    vi.useFakeTimers()
    try {
      const { client, driver, messages } = await setup({ ...idle(), phase: 'running' })
      let changed!: () => void
      const removeWatch = vi.fn()
      const subscribe = vi.spyOn(watcher, 'observeTranscript').mockImplementation((_, notify) => {
        changed = notify
        return removeWatch
      })
      driver[failure].mockRejectedValueOnce(new Error('mux unavailable'))
      const stop = await client.observe('sid')
      const updates = () => messages.map(m => (m.params as { update?: { phase?: string; revision?: number; sessionUpdate: string } }).update)
      expect(updates()).toEqual([expect.objectContaining({ sessionUpdate: 'terminal_state', phase: 'unknown' })])
      expect(updates()[0]).not.toHaveProperty('turnId')
      changed()
      expect(updates()[1]).toEqual({ sessionUpdate: 'transcript_changed' })
      expect(removeWatch).not.toHaveBeenCalled()

      await vi.advanceTimersByTimeAsync(750)
      expect(updates()[2]).toMatchObject({ sessionUpdate: 'terminal_state', phase: 'running', turnId: turn(previousInput) })
      driver[failure].mockRejectedValueOnce(new Error('mux unavailable again'))
      await vi.advanceTimersByTimeAsync(750)
      expect(updates()[3]).toMatchObject({ sessionUpdate: 'terminal_state', phase: 'unknown' })
      expect(updates()[3]!.revision).toBeGreaterThan(updates()[2]!.revision!)
      changed()
      expect(updates()[4]).toEqual({ sessionUpdate: 'transcript_changed' })
      expect(driver.ensure).not.toHaveBeenCalled()
      expect(subscribe).toHaveBeenCalledOnce()
      driver.capture.mockRejectedValueOnce(new Error('capture still unavailable'))
      await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon' })).rejects.toThrow('capture still unavailable')
      expect(driver.paste).not.toHaveBeenCalled()
      expect(driver.keys).not.toHaveBeenCalled()
      stop()
      expect(removeWatch).toHaveBeenCalledOnce()
    } finally { vi.useRealTimers() }
  })

  it('rejects competing submissions while the first paste is in progress', async () => {
    const { prompt, driver, ui } = await setup()
    let release!: () => void
    const pasted = new Promise<void>(done => { release = done })
    driver.paste.mockImplementation(async (_, text) => { await pasted; ui.state = { ...idle(), inputText: text } })
    const first = prompt()
    await vi.waitFor(() => expect(driver.paste).toHaveBeenCalledOnce())
    await expect(prompt('competing', 'op2')).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    release()
    await first
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it('accepts only a visible answer from the current native question', async () => {
    const state = modal('Question?')
    state.phase = 'awaiting_question'
    state.options = [{ id: '1', selected: true, label: 'First' }, { id: '2', selected: false, label: 'Second' }]
    const { client, messages, driver } = await setup(state)
    const stop = await client.observe('sid')
    const message = messages.find(m => m.kind === 'request')
    expect(message).toMatchObject({ method: 'elicitation/create', params: { requestedSchema: { properties: { answer: { enum: ['First', 'Second'] } } } } })
    if (message?.kind !== 'request') throw new Error('Missing question')
    await expect(client.respond(message.id, { action: 'accept', content: { answer: 'Other' } })).rejects.toMatchObject({ code: 'INVALID_MESSAGE' })
    await client.respond(message.id, { action: 'accept', content: { answer: 'First' } })
    expect(driver.keys.mock.calls).toEqual([[{ id: '%2', pid: 12, windowId: '@3', sessionId: 'sid' }, ['Enter']]])
    stop()
  })

  it('reclaims only a continuously idle, empty, detached pane after thirty minutes', async () => {
    vi.useFakeTimers()
    try {
      const { client, prompt, ui, driver, pane, target } = await setup()
      await prompt()
      await vi.advanceTimersByTimeAsync(31 * 60_000)
      expect(driver.close).not.toHaveBeenCalled()
      ui.state = modal('A')
      await vi.advanceTimersByTimeAsync(31 * 60_000)
      ui.state = idle()
      pane.attached = true
      await vi.advanceTimersByTimeAsync(31 * 60_000)
      expect(driver.close).not.toHaveBeenCalled()
      pane.attached = false
      await vi.advanceTimersByTimeAsync(29 * 60_000)
      expect(driver.close).not.toHaveBeenCalled()
      await vi.advanceTimersByTimeAsync(2 * 60_000)
      expect(driver.close).toHaveBeenCalledWith(target)
      await client.close()
    } finally { vi.useRealTimers() }
  })

  it('confirms trust only for the matching workspace with the affirmative choice selected', async () => {
    const trust: ScreenState = { phase: 'trust_prompt', modalId: 'trust', prompt: 'Accessing workspace:\n' + process.cwd(),
      options: [{ id: '1', label: 'Yes, I trust this folder', selected: false }, { id: '2', label: 'No, exit', selected: true }] }
    const { client, driver, ui, target } = await setup(trust)
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })).rejects.toMatchObject({ code: 'ACP_TRUST_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
    trust.options[0].selected = true
    trust.options[1].selected = false
    driver.keys.mockImplementation(async () => { ui.state = idle() })
    await client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })
    expect(driver.keys.mock.calls).toEqual([[target, ['Enter']]])
  })

  it('refuses to write after native ownership or resume warnings, even when they scroll away', async () => {
    for (const [warning, code] of [
      ['When you opened this conversation it was already open in another CLI instance on this machine.', 'AGY_CONVERSATION_IN_USE'],
      ['warning: conversation "sid" not found', 'ACP_SESSION_ID_UNCONFIRMED'],
    ]) {
      const { client, prompt, driver, pane } = await setup()
      driver.capture.mockResolvedValueOnce({ pane, text: warning })
      await client.getSessionRuntimeState('sid')
      await expect(prompt()).rejects.toMatchObject({ code })
      expect(driver.paste).not.toHaveBeenCalled()
      expect(driver.keys).not.toHaveBeenCalled()
    }
  })
})

describe('native turn identity', () => {
  it('identifies the first native Windows input from its indexed timestamp while its step index is still -1', async () => {
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
    const db = new DatabaseSync(':memory:')
    try {
      db.exec('CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, step_count INTEGER, last_user_input_step_index INTEGER, last_user_input_time DATETIME)')
      const insert = db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?)')
      insert.run('blank', 0, -1, '0001-01-01 00:00:00+00:00')
      expect(queryNativeInputIdentity(db, 'blank')).toBeNull()
      insert.run('sid', 0, 0, null)
      insert.run('other', 99, 98, secondInput)
      const update = db.prepare('UPDATE conversation_summaries SET step_count = ?, last_user_input_step_index = ?, last_user_input_time = ? WHERE conversation_id = ?')
      const prepare = vi.spyOn(db, 'prepare')
      expect(queryNativeInputIdentity(db, 'sid')).toBeNull()
      const readSql = prepare.mock.calls[0][0]
      expect(db.prepare('EXPLAIN QUERY PLAN ' + readSql).get('sid')?.detail).toMatch(/SEARCH .*\(conversation_id=\?\)/)
      expect(queryNativeInputIdentity(db, 'absent')).toBeUndefined()

      const { client, driver, ui, prompt, readInputIdentity } = await setup()
      readInputIdentity.mockImplementation(id => queryNativeInputIdentity(db, id))
      driver.keys.mockImplementation(async () => { ui.state = { ...idle(), phase: 'running' } })
      const ack = await prompt()
      expect(ack).toMatchObject({ accepted: true, runtimeState: { phase: 'running', turnIdentityPending: true } })
      expect(ack).not.toHaveProperty('runtimeState.turnId')
      update.run(1, -1, firstInput, 'sid')
      expect((await client.getSessionRuntimeState('sid'))?.turnId).toBe(turn(firstInput))

      const reattached = await setup({ ...idle(), phase: 'running' })
      reattached.readInputIdentity.mockImplementation(id => queryNativeInputIdentity(db, id))
      expect((await reattached.client.getSessionRuntimeState('sid'))?.turnId).toBe(turn(firstInput))

      ui.state = idle()
      const next = await prompt('second', 'op2')
      expect(next).toMatchObject({ runtimeState: { phase: 'running', turnIdentityPending: true } })
      update.run(7, -1, secondInput, 'sid')
      expect((await client.getSessionRuntimeState('sid'))?.turnId).toBe(turn(secondInput))
      await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: turn(firstInput) })).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
      expect(driver.keys.mock.calls.map(call => call[1])).toEqual([['Enter'], ['Enter']])
    } finally { db.close() }
  })

  it('gives repeated turns distinct identities and blocks a delayed cancellation', async () => {
    const { client, prompt, driver, ui, target } = await setup()
    await expect(prompt()).resolves.toMatchObject({ runtimeState: { phase: 'running', turnId: turn(firstInput) } })
    ui.state = idle()
    expect(await client.getSessionRuntimeState('sid')).not.toHaveProperty('turnId')
    await expect(prompt('second', 'op2')).resolves.toMatchObject({ runtimeState: { phase: 'running', turnId: turn(secondInput) } })
    const cancel = (expectedTurnId: string) => client.call('session/cancel', { sessionId: 'sid', expectedTurnId })
    await expect(cancel(turn(firstInput))).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
    await expect(cancel('sid')).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
    expect(driver.keys.mock.calls.map(call => call[1])).toEqual([['Enter'], ['Enter']])
    driver.keys.mockImplementationOnce(async () => { ui.state = idle() })
    await expect(cancel(turn(secondInput))).resolves.toEqual({ cancelled: true })
    expect(driver.keys).toHaveBeenLastCalledWith(target, ['Escape'])
  })

  it('refuses an earlier modal handle for identical-looking approval text in a later turn', async () => {
    const { client, messages, ui, driver } = await setup(modal('same command'))
    const stop = await client.observe('sid')
    const first = messages.find(m => m.kind === 'request')
    if (first?.kind !== 'request') throw new Error('Missing permission request')
    await client.respondError(first.id, -32000, 'transport failed')
    ui.inputTime = secondInput
    await expect(client.respond(first.id, { decision: 'allow_once' })).rejects.toMatchObject({ code: 'ACP_APPROVAL_NOT_FOUND' })
    expect(driver.keys).not.toHaveBeenCalled()
    const stopSecond = await client.observe('sid')
    const second = messages.filter(m => m.kind === 'request').at(-1)
    expect(second?.id).not.toBe(first.id)
    stopSecond()
    stop()
  })

  it('keeps the phase visible but withholds controls if the native input identity is unreadable', async () => {
    const { client, prompt, driver, ui } = await setup()
    ui.inputTime = undefined
    driver.keys.mockImplementationOnce(async () => { ui.inputTime = firstInput; ui.state = modal('same command') })
    const ack = await prompt()
    expect(ack).toMatchObject({ accepted: true, runtimeState: { phase: 'awaiting_approval', turnIdentityPending: true } })
    expect(ack).not.toHaveProperty('runtimeState.turnId')
  })

  it('rechecks the native input time after an asynchronous capture before sending Escape', async () => {
    const { client, driver, ui, pane } = await setup({ ...idle(), phase: 'running' })
    driver.capture.mockImplementationOnce(async () => {
      ui.inputTime = firstInput
      return { pane, text: JSON.stringify(ui.state) }
    })
    await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: turn(previousInput) })).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('does not count a recovered old timestamp as a new input when the baseline was unreadable', async () => {
    const { ui, prompt, driver } = await setup()
    ui.inputTime = undefined
    driver.keys.mockImplementationOnce(async () => { ui.inputTime = previousInput; ui.state = idle() })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it('samples the summary just before Enter so a timestamp arriving during paste cannot acknowledge the send', async () => {
    const { prompt, driver, ui } = await setup()
    const paste = driver.paste.getMockImplementation()!
    driver.paste.mockImplementationOnce(async (p, text) => { await paste(p, text); ui.inputTime = firstInput })
    driver.keys.mockImplementationOnce(async () => { ui.state = idle() })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it.each(['first', 'existing', 'wrong text', 'conflicting summary', 'wrong step', 'two inputs', 'settings', 'partial', 'missing old log'])(
    'checks native USER_INPUT while the editor has already returned to idle: %s', async scenario => {
      const dir = mkdtempSync(join(tmpdir(), 'hhpi-quick-input-'))
      const path = join(dir, 'transcript.jsonl')
      const previous = scenario === 'existing' || scenario === 'missing old log'
      const entry = (step: number, text: string) => JSON.stringify({ type: 'USER_INPUT', source: 'USER_EXPLICIT',
        step_index: step, created_at: '2026-12-12T01:02:03Z', content: '<USER_REQUEST>\n' + text + '\n</USER_REQUEST>\n<METADATA/>' }) + '\n'
      try {
        if (scenario === 'existing') writeFileSync(path, entry(0, 'older'))
        const { prompt, driver, ui } = await setup(idle(), 'cli', undefined, [], 0, path)
        ui.inputTime = previous ? previousInput : null
        const text = '中文\n  alpha beta'
        driver.keys.mockImplementationOnce(async () => {
          ui.state = idle()
          if (scenario === 'conflicting summary') ui.inputTime = firstInput
          const row = entry(scenario === 'wrong step' || previous ? 1 : 0,
            scenario === 'wrong text' || scenario === 'conflicting summary' ? text + '!' : text)
          appendFileSync(path, scenario === 'two inputs' ? row + entry(1, text) : scenario === 'partial' ? row.slice(0, -1)
            : scenario === 'settings' ? row.replace('USER_EXPLICIT', 'SYSTEM') : row)
        })
        if (scenario === 'first' || scenario === 'existing') {
          await expect(prompt(text)).resolves.toMatchObject({ accepted: true, phase: 'idle' })
        } else {
          await expect(prompt(text)).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
          await expect(prompt(text)).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
        }
        expect(driver.paste).toHaveBeenCalledOnce()
        expect(driver.keys).toHaveBeenCalledOnce()
      } finally { rmSync(dir, { recursive: true, force: true }) }
    })

  it('uses the first native step for cancellation when the file was created after Enter', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'hhpi-first-step-'))
    const path = join(dir, 'transcript.jsonl')
    try {
      const { client, prompt, driver, ui } = await setup(idle(), 'cli', undefined, [], 0, path)
      ui.inputTime = null
      driver.keys.mockImplementationOnce(async () => { ui.state = { ...idle(), phase: 'running' } })
      await expect(prompt()).resolves.toMatchObject({ runtimeState: { turnIdentityPending: true } })
      writeFileSync(path, JSON.stringify({ step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT',
        created_at: '2026-12-12T01:02:03Z', content: 'alpha\nbeta' }) + '\n')
      const id = 'agy:sid:step:0:2026-12-12T01:02:03Z'
      expect(await client.getSessionRuntimeState('sid')).toMatchObject({ turnId: id })
      ui.inputTime = firstInput
      driver.keys.mockImplementationOnce(async () => { ui.state = idle() })
      await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: id })).resolves.toEqual({ cancelled: true })
      expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Enter'], ['Escape']])
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it('acknowledges Enter while the stored input time lags and withholds the previous turn ID', async () => {
    const { client, prompt, driver, ui } = await setup()
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...idle(), phase: 'running' } })
    const result = await prompt()
    expect(result).toMatchObject({ accepted: true, runtimeState: { phase: 'running', turnIdentityPending: true } })
    expect(result).not.toHaveProperty('runtimeState.turnId')
    await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: turn(previousInput) })).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
    ui.inputTime = firstInput
    await expect(client.getSessionRuntimeState('sid')).resolves.toMatchObject({ phase: 'running', turnId: turn(firstInput) })
    ui.state = { phase: 'unknown', options: [] }
    expect(await client.getSessionRuntimeState('sid')).not.toHaveProperty('turnId')
  })

  it('targets the appended native input during summary lag and refuses a subsequent user turn', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'hhpi-input-position-'))
    const path = join(dir, 'transcript.jsonl')
    const entry = (index: number, type = 'USER_INPUT') => JSON.stringify({
      step_index: index, source: 'USER_EXPLICIT', type, created_at: '2026-12-12T01:02:03Z',
    }) + '\n'
    try {
      writeFileSync(path, entry(1))
      const { client, prompt, driver, ui } = await setup(idle(), 'cli', undefined, [], 0, path)
      driver.keys.mockImplementationOnce(async () => { ui.state = { ...idle(), phase: 'running' } })
      await expect(prompt()).resolves.toMatchObject({ runtimeState: { turnIdentityPending: true } })
      appendFileSync(path, entry(2, 'SYSTEM'))
      expect(await client.getSessionRuntimeState('sid')).not.toHaveProperty('turnId')
      appendFileSync(path, entry(3))
      const id = 'agy:sid:step:3:2026-12-12T01:02:03Z'
      expect(await client.getSessionRuntimeState('sid')).toMatchObject({ turnId: id })
      ui.inputTime = firstInput
      appendFileSync(path, entry(4, 'PLANNER_RESPONSE'))
      expect(await client.getSessionRuntimeState('sid')).toMatchObject({ turnId: id })
      appendFileSync(path, entry(5))
      await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: id })).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
      expect(driver.keys).toHaveBeenCalledTimes(1)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it('discards an earlier idle poll and resolve completing after a running acknowledgement', async () => {
    vi.useFakeTimers()
    try {
      const { client, prompt, messages, driver, pane } = await setup()
      const stop = await client.observe('sid')
      let release!: () => void
      const gate = new Promise<void>(done => { release = done })
      const lateIdle = async () => { await gate; return { pane, text: JSON.stringify(idle()) } }
      driver.capture.mockImplementationOnce(lateIdle).mockImplementationOnce(lateIdle)
      await vi.advanceTimersByTimeAsync(750)
      const read = client.getSessionRuntimeState('sid')
      await Promise.resolve()
      const ack = await prompt() as { runtimeState: { revision: number; runtimeEpoch: string } }
      release()
      const current = await read
      expect(current).toMatchObject({ phase: 'running', turnId: turn(firstInput), runtimeEpoch: ack.runtimeState.runtimeEpoch })
      expect(current!.revision).toBeGreaterThan(ack.runtimeState.revision)
      const frames = messages.map(m => (m.params as { update?: { phase: string; revision: number } }).update)
      expect(frames.map(f => f?.phase)).toEqual(['idle', 'running'])
      expect(frames[1]!.revision).toBeGreaterThan(frames[0]!.revision)
      stop()
    } finally { vi.useRealTimers() }
  })
})

describe('cold native settings', () => {
  const catalog = 'gemini-4-carbon-high\tGemini 4 Carbon (High)\ngemini-4-carbon-low\tGemini 4 Carbon (Low)\nother\tGemini Other'

  it('reconciles a mode change during ownership verification without sending an obsolete cycle key', async () => {
    const { client, driver, ui, ownsConversation } = await setup({ ...idle(), model: 'Gemini 4 Carbon', effort: 'high' }, 'cli', catalog)
    ownsConversation.mockResolvedValueOnce(true).mockImplementationOnce(async () => { ui.state = { ...ui.state, mode: 'plan' }; return true })
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'plan' })).resolves.toMatchObject({ appliedMode: 'plan' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it.each([
    { model: 'gemini-4-carbon', reasoningEffort: 'high', wire: 'gemini-4-carbon-high', label: 'Gemini 4 Carbon' },
    { model: 'other', reasoningEffort: undefined, wire: 'other', label: 'Gemini Other' },
  ])('launches a missing pane with the catalog arguments for $model and confirms its footer', async target => {
    const configured = ['--input-format', 'stream-json', '--model=old', '--effort=low', '--model', 'other', '--effort', 'max', '--mode', 'plan']
    const { client, driver, pane, ui } = await setup(idle(), 'cli', catalog, configured)
    driver.find.mockResolvedValueOnce(undefined)
    driver.ensure.mockImplementationOnce(async () => {
      ui.state = { ...idle(), model: target.label, effort: target.reasoningEffort }
      return pane
    })
    const selection = { provider: 'antigravity', model: target.model, ...(target.reasoningEffort && { reasoningEffort: target.reasoningEffort }) }
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', ...selection })).resolves.toEqual({ selected: selection, applied: selection })
    const args = ['--model', target.wire, '--mode', 'plan', ...(target.reasoningEffort ? ['--effort', target.reasoningEffort] : []), '--conversation', 'sid']
    expect(driver.ensure.mock.calls).toEqual([['sid', expect.objectContaining({ args })]])
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
    expect(driver.resize).not.toHaveBeenCalled()
  })

  it('falls back to /effort when cold launch flags do not apply the requested effort', async () => {
    const { client, driver, ui, target } = await setup({
      ...idle(), mode: 'default', model: 'Gemini 4 Carbon', effort: 'low',
    }, 'cli', catalog)
    driver.find.mockResolvedValueOnce(undefined)
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...ui.state, phase: 'idle', effort: 'high', inputText: '' } })
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'gemini-4-carbon', reasoningEffort: 'high' }))
      .resolves.toMatchObject({ applied: { model: 'gemini-4-carbon', reasoningEffort: 'high' } })
    expect(driver.ensure).toHaveBeenCalledOnce()
    expect(driver.paste.mock.calls).toEqual([[target, '/effort high']])
  })

  it('waits for asynchronous native settings instead of writing into the initial empty editor', async () => {
    const { client, driver, pane, ui } = await setup({ ...idle(), mode: 'default' }, 'cli', catalog, [], 1000)
    Object.assign(pane, { width: 80, height: 24 })
    driver.find.mockResolvedValueOnce(undefined)
    driver.capture.mockImplementationOnce(async () => {
      const boot = { pane, text: JSON.stringify(ui.state) }
      ui.state = { ...idle(), model: 'Gemini 4 Carbon', effort: 'high' }
      return boot
    })
    // The first launch frame must not be accepted as ready.
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'gemini-4-carbon', reasoningEffort: 'high' }))
      .resolves.toMatchObject({ applied: { model: 'gemini-4-carbon', reasoningEffort: 'high' } })
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
    expect(driver.resize).not.toHaveBeenCalled()
  })

  it('applies a native permission preset on launch and preserves configured model and effort', async () => {
    const { client, driver } = await setup(idle(), 'cli', catalog, [
      '--dangerously-skip-permissions', '--mode=auto', '--model=gemini-4-carbon-low', '--mode', 'plan', '--effort', 'low',
    ])
    driver.find.mockResolvedValueOnce(undefined)
    await expect(client.call('dsh/selectPermission', { sessionId: 'sid', preset: 'workspace-write' }))
      .resolves.toMatchObject({ appliedMode: 'accept-edits', preset: 'workspace-write' })
    expect(driver.ensure.mock.calls).toEqual([['sid', expect.objectContaining({ args: [
      '--mode', 'accept-edits', '--model', 'gemini-4-carbon-low', '--effort', 'low', '--conversation', 'sid',
    ] })]])
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('cycles with BTab when cold launch mode flag is overridden and supports hot mode switch while running', async () => {
    const { client, driver, ui, target } = await setup()
    driver.find.mockResolvedValueOnce(undefined)
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...ui.state, mode: 'plan' } })
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'plan' })).resolves.toMatchObject({ appliedMode: 'plan' })
    expect(driver.keys.mock.calls).toEqual([[target, ['BTab']]])
    ui.state = { ...ui.state, phase: 'running', inputText: '' }
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...ui.state, mode: 'accept-edits' } })
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })).resolves.toMatchObject({ appliedMode: 'accept-edits' })
  })

  it('does not confirm a newly created default-mode pane while native settings are still initializing', async () => {
    const { client, driver, pane } = await setup()
    driver.find.mockResolvedValueOnce(undefined)
    Object.assign(pane, { width: 80, height: 24 })
    const divider = '─'.repeat(80)
    driver.capture.mockResolvedValue({ pane, text: [divider, '>', divider, '? for shortcuts'].join('\n') })
    await expect(client.call('session/new', { cwd: process.cwd(), mode: 'ask' })).rejects.toMatchObject({ code: 'ACP_TERMINAL_UNAVAILABLE' })
    expect(driver.ensure.mock.calls).toEqual([['native-from-acp', expect.objectContaining({ args: ['--mode', 'default', '--conversation', 'native-from-acp'] })]])
    expect(driver.keys).not.toHaveBeenCalled()
    expect(driver.resize).not.toHaveBeenCalled()
  })

  it('leaves model, effort and mode to the native conversation on ordinary cold prompts', async () => {
    const { prompt, driver, target } = await setup()
    driver.find.mockResolvedValueOnce(undefined)
    await expect(prompt()).resolves.toMatchObject({ accepted: true })
    expect(driver.ensure.mock.calls).toEqual([['sid', expect.objectContaining({ args: ['--conversation', 'sid'] })]])
    expect(driver.paste.mock.calls).toEqual([[target, 'alpha\nbeta']])
  })

  it('validates requested model, effort and mode before opening a pane', async () => {
    const { client, driver } = await setup(idle(), 'cli', catalog)
    driver.find.mockResolvedValue(undefined)
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'other', reasoningEffort: 'high' })).rejects.toThrow()
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'unsupported' })).rejects.toMatchObject({ code: 'INVALID_MESSAGE' })
    expect(driver.ensure).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })
})

describe('native control visibility', () => {
  it.each([
    ['confirmed', '? for shortcuts      Gemini 4 Carbon · high'],
    ['model only', '? for shortcuts      Gemini 4 Carbon'],
    ['still blank', '? for shortcuts'],
  ])('sets the first explicit model in an existing blank 80x24 pane: %s', async (outcome, afterEnter) => {
    const { client, pane, driver } = await setup(idle(), 'cli', 'gemini-4-carbon-high\tGemini 4 Carbon (High)')
    const created = await client.call('session/new', { cwd: process.cwd() }) as { sessionId: string }
    Object.assign(pane, { width: 80, height: 24, cursorX: 2, cursorY: 8 })
    const divider = '─'.repeat(80)
    let input = '', footer = '? for shortcuts'
    driver.capture.mockImplementation(async () => ({ pane, text: [divider, input ? '> ' + input : '>', divider, footer].join('\n') }))
    driver.paste.mockImplementation(async (_, text) => { input = text; footer = '' })
    driver.keys.mockImplementation(async () => {
      input = ''
      footer = afterEnter
    })

    const before = await client.getSessionRuntimeState(created.sessionId)
    expect(before).toMatchObject({ phase: 'idle', inputText: '', mode: 'default' })
    expect(before?.selection).toBeUndefined()
    const change = client.call('dsh/selectModel', { sessionId: created.sessionId, model: 'gemini-4-carbon', reasoningEffort: 'high' })
    if (outcome === 'confirmed') {
      const selection = { provider: 'antigravity', model: 'gemini-4-carbon', reasoningEffort: 'high' }
      await expect(change).resolves.toEqual({ selected: selection, applied: selection })
      await expect(client.getSessionRuntimeState(created.sessionId)).resolves.toMatchObject({ selection })
    } else {
      await expect(change).rejects.toMatchObject({ code: 'ACP_MODEL_UNCONFIRMED' })
      const observed = (await client.getSessionRuntimeState(created.sessionId))?.selection
      if (outcome === 'model only') expect(observed).toEqual({ provider: 'antigravity', model: 'gemini-4-carbon' })
      else expect(observed).toBeUndefined()
    }
    expect(driver.ensure).not.toHaveBeenCalled()
    expect(driver.paste.mock.calls).toEqual([[{ id: '%2', pid: 12, windowId: '@3', sessionId: created.sessionId }, '/model gemini-4-carbon-high']])
    expect(driver.keys.mock.calls).toEqual([[{ id: '%2', pid: 12, windowId: '@3', sessionId: created.sessionId }, ['Enter']]])
    expect(driver.resize).not.toHaveBeenCalled()
  })

  it('keeps 40x15 intact while applying the observed model effort', async () => {
    const { client, ui, pane, driver, target } = await setup({ ...idle(), model: 'Gemini Carbon', effort: 'low' })
    Object.assign(pane, { width: 40, height: 15 })
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...idle(), model: 'Gemini Carbon', effort: 'high' } })
    await client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon', reasoningEffort: 'high' })
    expect(driver.paste).toHaveBeenCalledWith(target, '/effort high')
    await expect(client.getSessionRuntimeState('sid')).resolves.toMatchObject({ selection: { provider: 'antigravity', model: 'carbon', reasoningEffort: 'high' } })
    expect(driver.resize).not.toHaveBeenCalled()
  })

  it('keeps a 30x10 window for text, then enlarges only for a clipped control', async () => {
    const { client, ui, pane, driver, prompt, target } = await setup({ ...idle(), mode: 'default' })
    Object.assign(pane, { width: 30, height: 10 })
    await prompt()
    expect(driver.resize).not.toHaveBeenCalled()
    ui.state = { ...idle(), mode: 'default' }
    driver.resize.mockImplementationOnce(async (_, width, height) => {
      Object.assign(pane, { width, height })
      ui.state = { ...idle(), mode: 'default', model: 'Gemini Carbon', effort: 'low' }
    })
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...ui.state, mode: 'plan' } })
    await client.call('session/set_mode', { sessionId: 'sid', modeId: 'plan' })
    expect(driver.resize.mock.calls).toEqual([[target, 40, 15]])
    expect(driver.keys).toHaveBeenLastCalledWith(target, ['BTab'])
  })

  it('uses the captured 30x10 and 40x15 footer layouts to gate native model changes', async () => {
    const { client, pane, driver, target } = await setup()
    Object.assign(pane, { width: 30, height: 10 })
    const footer = () => {
      const divider = '─'.repeat(pane.width)
      const status = pane.width === 30 ? '? for shortcuts' : '? for shortcuts   Gemini Carbon · high'
      return { pane, text: [divider, '>', divider, status].join('\n') }
    }
    driver.capture.mockImplementation(async () => footer())
    await expect(client.getSessionRuntimeState('sid')).resolves.toMatchObject({ phase: 'idle', model: undefined })
    expect(driver.resize).not.toHaveBeenCalled()
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon', reasoningEffort: 'high' })).resolves.toMatchObject({
      applied: { model: 'carbon', reasoningEffort: 'high' },
    })
    expect(driver.resize.mock.calls).toEqual([[target, 40, 15]])
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it.each([[30, 10, 1], [40, 15, 0], [100, 28, 0]])('requires a visible model before changing it at %ix%i', async (width, height, resizes) => {
    const { client, pane, driver } = await setup()
    Object.assign(pane, { width, height })
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon', reasoningEffort: 'high' })).rejects.toMatchObject({ code: 'ACP_MODEL_UNCONFIRMED' })
    expect(driver.resize).toHaveBeenCalledTimes(resizes)
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })
})

describe('native collapsed multiline paste', () => {
  const text = Array.from({ length: 80 }, (_, i) => `[E2E_AUTO_AGY_PASTE] 行 ${i} -- exact native multiline input`).join('\n')
  const chip = '[Pasted text #1 +80 lines]'

  async function terminal(display = chip) {
    const fixture = await setup()
    const { pane, driver, ui } = fixture
    Object.assign(pane, { width: 80, height: 24, cursorX: 28, cursorY: 8 })
    const divider = '─'.repeat(80)
    driver.capture.mockImplementation(async () => {
      const { phase, inputText } = ui.state
      if (phase !== 'idle' && phase !== 'unknown') return { pane, text: JSON.stringify(ui.state) }
      // The native capture at 80x24 has two full dividers, the numbered chip,
      // and a right-aligned footer without the shortcut hint after paste.
      const hint = phase === 'idle' ? '? for shortcuts' : ''
      const editor = inputText ? '> ' + inputText.replaceAll('\n', '\n  ') : '>'
      return { pane, text: [divider, editor, divider, hint.padEnd(58) + 'Gemini 4 Carbon · high'].join('\n') }
    })
    driver.paste.mockImplementation(async () => { ui.state = { phase: 'unknown', options: [], inputText: display } })
    return fixture
  }

  it('accepts the captured 80-line chip after one acknowledged atomic paste at original geometry', async () => {
    const { prompt, driver, target } = await terminal()
    expect(text.length).toBe(4629)
    await expect(prompt(text)).resolves.toMatchObject({ accepted: true, phase: 'running' })
    expect(driver.paste.mock.calls).toEqual([[target, text]])
    expect(driver.keys.mock.calls).toEqual([[target, ['Enter']]])
    expect(driver.resize).not.toHaveBeenCalled()
  })

  it.each([
    ['folded chip with different line count', '[Pasted text #1 +101 lines]'],
    ['wrapped/scrolled preview', '第1行...\n第2行...'],
    ['wrong character count', '[Pasted text #2 124 chars]'],
  ])('withholds Enter on unverified %s', async (_, display) => {
    const { prompt, driver } = await terminal(display)
    await expect(prompt(text)).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it.each(['SAMPLE', 'SAMPLE_WRONG', 'SAMPLE_EXTRA!'])('rejects a different short echo %s', async echo => {
    const { prompt, driver, ui } = await setup()
    driver.paste.mockImplementation(async () => { ui.state = { phase: 'unknown', options: [], inputText: echo } })
    await expect(prompt('SAMPLE_EXTRA')).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('checks that the folded item is unchanged immediately before Enter', async () => {
    const { prompt, driver, ui, ownsConversation } = await terminal()
    ownsConversation.mockImplementation(async () => {
      if (ui.state.inputText === chip) ui.state.inputText = '[Pasted text #2 +80 lines]'
      return true
    })
    await expect(prompt(text)).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('counts Unicode code points in a long single-line chip', async () => {
    const { prompt, driver } = await terminal('[Pasted text #2 2100 chars]')
    await expect(prompt('汉😃'.repeat(1050))).resolves.toMatchObject({ accepted: true })
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it('requires a verified empty editor before the atomic paste', async () => {
    const { prompt, driver, ui } = await terminal()
    ui.state = { ...idle(), inputText: ' ' }
    await expect(prompt(text)).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('aborts before Enter if a modal interrupts after paste', async () => {
    const { prompt, driver, ui, ownsConversation } = await terminal()
    ownsConversation.mockImplementation(async () => {
      if (ui.state.inputText === chip) {
        ui.state = { ...modal('confirm?'), inputText: chip }
      }
      return true
    })
    await expect(prompt(text)).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('sends no keys after a lost paste acknowledgement even when the correct chip appears', async () => {
    const { prompt, driver, ui } = await terminal()
    driver.paste.mockImplementationOnce(async () => {
      ui.state = { phase: 'unknown', inputText: chip, options: [] }
      throw new Error('lost acknowledgement')
    })
    await expect(prompt(text)).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(ui.state.inputText).toBe(chip)
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(driver.keys).not.toHaveBeenCalled()
  })
})

describe('one-off official ACP creation', () => {
  function peer() {
    const child = Object.assign(new EventEmitter(), {
      stdin: new PassThrough(), stdout: new PassThrough(), stderr: new PassThrough(),
      kill: vi.fn(), exitCode: null, signalCode: null,
    })
    const requests: Array<{ id: number; method: string; params: object }> = []
    child.stdin.on('data', bytes => requests.push(JSON.parse(bytes.toString())))
    const start = vi.fn(() => child as unknown as ChildProcessWithoutNullStreams)
    const reply = (id: number, body: object) => child.stdout.write(JSON.stringify({ jsonrpc: '2.0', id, ...body }) + '\n')
    return { child, start, reply, requests }
  }

  it('withholds a confirmed ID when the bootstrap process fails to close', async () => {
    vi.useFakeTimers()
    try {
      const { child, start, reply, requests } = peer()
      const creation = bootstrapNativeSession('agy', '/workspace', new AbortController().signal, start)
      const rejected = expect(creation).rejects.toMatchObject({ code: 'ACP_BOOTSTRAP_CLOSE_UNCONFIRMED' })
      reply(1, { result: { protocolVersion: 1 } })
      reply(2, { result: { sessionId: 'issued' } })
      await vi.advanceTimersByTimeAsync(3000)
      await rejected
      expect(child.kill.mock.calls).toEqual([['SIGTERM'], ['SIGKILL']])
      expect(requests.map(r => r.method)).toEqual(['initialize', 'session/new'])
    } finally { vi.useRealTimers() }
  })

  it.each(['owner close', 'caller abort'])('propagates %s to an in-progress session/new and waits for child close', async reason => {
    const { client, bootstrap, driver, resolveSession } = await setup()
    const { child, requests, reply, start } = peer()
    bootstrap.mockImplementationOnce((binary, cwd, signal) => bootstrapNativeSession(binary, cwd, signal, start))
    const caller = new AbortController()
    const creation = client.call('session/new', { cwd: process.cwd() }, undefined, caller.signal)
    const rejected = expect(creation).rejects.toMatchObject({ code: 'ACP_CLOSED' })
    await vi.waitFor(() => expect(requests[0]?.method).toBe('initialize'))
    reply(1, { result: { protocolVersion: 1 } })
    expect(requests[1]?.method).toBe('session/new')
    const closing = reason === 'owner close' ? client.close() : caller.abort()
    expect(child.stdin.writableEnded).toBe(true)
    expect(resolveSession).not.toHaveBeenCalled()
    child.emit('close', 0)
    await rejected
    await closing
    expect(bootstrap).toHaveBeenCalledOnce()
    expect(resolveSession).not.toHaveBeenCalled()
    expect(driver.ensure).not.toHaveBeenCalled()
  })

  it.each(['success', 'rejected', 'invalid ID', 'host closed'])('releases the ACP writer before completing on %s', async outcome => {
    const { child, start, reply, requests } = peer()
    const controller = new AbortController()
    let finished = false
    const result = bootstrapNativeSession('agy', '/workspace', controller.signal, start)
      .then(id => ({ id }), e => ({ error: e.code })).finally(() => { finished = true })
    expect(start).toHaveBeenCalledWith('agy', ['acp', '--stdio'], '/workspace')
    reply(1, { result: { protocolVersion: 1 } })
    expect(requests.map(r => r.method)).toEqual(['initialize', 'session/new'])
    expect(requests[1].params).toEqual({ cwd: '/workspace', mcpServers: [] })
    if (outcome === 'host closed') controller.abort()
    else if (outcome === 'rejected') reply(2, { error: { code: -32000 } })
    else reply(2, { result: { sessionId: outcome === 'success' ? 'real-native-id' : '../invalid' } })
    expect(child.stdin.writableEnded).toBe(true)
    await Promise.resolve()
    expect(finished).toBe(false)
    child.emit('close', 0)
    expect(await result).toEqual(outcome === 'success' ? { id: 'real-native-id' } : { error: outcome === 'host closed' ? 'ACP_CLOSED' : 'ACP_BOOTSTRAP_FAILED' })
    expect(requests).toHaveLength(2)
  })
})

describe('targeted native presence ownership', () => {
  it('requires the expected device, inode, pane PID, and held exclusive FLOCK together', () => {
    const lock = '2: FLOCK  ADVISORY  WRITE 12 08:03:9007199254741000 0 EOF'
    const inode = 9007199254741000n
    expect(ownsLinuxPresence(lock, 0x803n, inode, 12)).toBe(true)
    expect(ownsLinuxPresence(lock, 0x804n, inode, 12)).toBe(false)
    expect(ownsLinuxPresence(lock, 0x803n, inode + 1n, 12)).toBe(false)
    expect(ownsLinuxPresence(lock, 0x803n, inode, 13)).toBe(false)
    expect(ownsLinuxPresence(lock.replace('WRITE', 'READ'), 0x803n, inode, 12)).toBe(false)
    expect(ownsLinuxPresence(lock.replace('FLOCK', '-> FLOCK'), 0x803n, inode, 12)).toBe(false)
  })

  it('refuses to paste or close when a user switches conversations in the same named pane', async () => {
    const { client, driver, prompt, ownsConversation, pane } = await setup()
    ownsConversation.mockResolvedValue(false)
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_PANE_IDENTITY_UNCONFIRMED' })
    await expect(client.call('session/close', { sessionId: 'sid' })).rejects.toMatchObject({ code: 'ACP_PANE_IDENTITY_UNCONFIRMED' })
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })).rejects.toMatchObject({ code: 'ACP_PANE_IDENTITY_UNCONFIRMED' })
    expect(ownsConversation).toHaveBeenCalledWith('sid', pane)
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.close).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('rechecks ownership between paste and Enter and retains input when the lock changes', async () => {
    const { driver, prompt, ui, ownsConversation } = await setup()
    ownsConversation.mockResolvedValueOnce(true).mockResolvedValue(false)
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED', cause: { code: 'ACP_PANE_IDENTITY_UNCONFIRMED' } })
    expect(ui.state.inputText).toBe('alpha\nbeta')
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('allows session/close on dead panes even when no presence lock is held', async () => {
    const { client, driver, ownsConversation, pane, target } = await setup()
    pane.dead = true
    ownsConversation.mockResolvedValue(false)
    await expect(client.call('session/close', { sessionId: 'sid' })).resolves.toEqual({ closed: true })
    expect(driver.close).toHaveBeenCalledWith(target)
  })

  it('distinguishes direct conversation launches from user shell panes on Windows without relying on process-name regexes', async () => {
    const basePane: PaneInfo = {
      id: '%5', windowId: '@2', pid: 4321, dead: false, width: 160, height: 45,
      cursorX: 2, cursorY: 8, alternate: false, attached: false, inputOff: false,
    }
    for (const cmd of [
      '"C:\\Users\\alice\\AppData\\Local\\AntigravityCli\\antigravity-cli-v1\\agy.exe" --mode auto --conversation sid_1',
      '\'C:\\Program Files\\Antigravity CLI\\custom-wrapper.exe\' --model gemini-4-carbon-high --effort high --conversation sid_1',
      'D:\\tools\\node-launcher.exe --dangerously-skip-permissions --conversation=sid_1',
      'C:\\Tools(v2)\\agy.exe --conversation sid_1',
      'env -- /opt/custom/runner --conversation sid_1',
    ]) {
      expect(launchedForConversation(cmd, 'sid_1')).toBe(true)
      await expect(ownsNativeConversation('sid_1', { ...basePane, startCommand: cmd }, 'win32', () => true)).resolves.toBe(true)
    }

    for (const bad of [
      '',
      '   ',
      'pwsh.exe',
      'node',
      'pwsh -NoLogo -NoProfile -NoExit -Command "agy --conversation sid_1"',
      'pwsh --command "agy --conversation sid_1"',
      'cmd /k agy --conversation sid_1',
      'bash -c "agy --conversation sid_1"',
      'C:\\agy.exe --conversation sid_1 ; pwsh',
      '"C:\\Program Files\\Antigravity\\agy.exe" --conversation other_sid',
      'C:\\agy.exe --conversation sid_1 --conversation other_sid',
      'C:\\agy.exe --conversation',
    ]) {
      expect(launchedForConversation(bad, 'sid_1')).toBe(false)
      await expect(ownsNativeConversation('sid_1', { ...basePane, startCommand: bad }, 'win32', () => true)).resolves.toBe(false)
    }

    // Fails closed when startCommand or inputOff metadata is missing, input is disabled, or root PID exited.
    const validCmd = 'C:\\agy.exe --conversation sid_1'
    await expect(ownsNativeConversation('sid_1', { ...basePane, startCommand: undefined }, 'win32', () => true)).resolves.toBe(false)
    await expect(ownsNativeConversation('sid_1', { ...basePane, startCommand: validCmd, inputOff: undefined }, 'win32', () => true)).resolves.toBe(false)
    await expect(ownsNativeConversation('sid_1', { ...basePane, startCommand: validCmd, inputOff: true }, 'win32', () => true)).resolves.toBe(false)
    await expect(ownsNativeConversation('sid_1', { ...basePane, startCommand: validCmd }, 'win32', () => false)).resolves.toBe(false)
  })

  it('blocks send-paste and send-keys end-to-end when the Windows pane PID or windowId changes between readPane and the final MuxDriver info check', async () => {
    let pid = 12345
    let windowId = '@7'
    let startCommand = '"C:\\Program Files\\Antigravity\\agy.exe" --mode auto --conversation sid'
    let editorLine = '> '
    let replaceOnNextMutationInfo: 'paste' | 'enter' | undefined = 'paste'
    let pasteSeen = false
    const muxCalls: string[][] = []
    const makeFrame = () => {
      const rows = Array.from({ length: 45 }, () => ({ runs: [{ text: ' '.repeat(160), width: 160, flags: 0, fg: 'default', bg: 'default' }] }))
      const divider = '─'.repeat(160)
      rows[6] = { runs: [{ text: divider, width: 160, flags: 0, fg: 'gray', bg: 'default' }] }
      rows[7] = { runs: [{ text: editorLine.padEnd(160, ' '), width: 160, flags: 0, fg: 'default', bg: 'default' }] }
      rows[8] = { runs: [{ text: divider, width: 160, flags: 0, fg: 'gray', bg: 'default' }] }
      rows[9] = { runs: [{ text: '? for shortcuts'.padEnd(160, ' '), width: 160, flags: 0, fg: 'gray', bg: 'default' }] }
      return JSON.stringify({
        session_name: 'hhpi-agy',
        windows: [{ id: Number(windowId.slice(1)), name: 'sid', active: true }],
        layout: {
          type: 'leaf', id: 12, rows: 45, cols: 160, cursor_row: 7, cursor_col: editorLine.length,
          alternate_screen: true, copy_mode: false, view_offset: 0, scroll_offset: 0, hide_cursor: false, rows_v2: rows,
        },
      })
    }
    let listPanesCount = 0
    const run: MuxRun = async (_bin, args) => {
      if (_bin.endsWith('tasklist.exe')) return { code: 0, stdout: '"psmux.exe","54132","Console","2","1,234 K"', stderr: '' }
      muxCalls.push(args)
      if (args[0] === 'list-sessions') return { code: 0, stdout: '54132|hhpi-agy\n', stderr: '' }
      if (args[0] === 'list-panes') {
        listPanesCount++
        // In submit(): find(1), launch capture(2), submit stableSample capture(3), then paste's final info(4).
        if (replaceOnNextMutationInfo === 'paste' && listPanesCount === 4) {
          pid = 99999
          startCommand = '"C:\\Tools\\foreign-repl.exe" --interactive'
        }
        // After paste(4), until-first capture(5), until-echo capture(6), then keys(['Enter']) final info(7).
        if (replaceOnNextMutationInfo === 'enter' && pasteSeen && listPanesCount === 7) {
          pid = 88888
          windowId = '@9'
        }
        return {
          code: 0,
          stdout: `54132|hhpi-agy|0|sid|0|1|%12|${windowId}|${pid}|0|160|45|${editorLine.length}|7|0|0|0|0|${startCommand}\n`,
          stderr: '',
        }
      }
      if (args[0] === 'dump-state') return { code: 0, stdout: makeFrame(), stderr: '' }
      if (args[0] === 'send-paste') {
        pasteSeen = true
        editorLine = '> ' + Buffer.from(args[3]!, 'base64').toString('utf8')
        return { code: 0, stdout: '', stderr: '' }
      }
      if (args[0] === 'send-keys') return { code: 0, stdout: '', stderr: '' }
      throw new Error(`Unexpected command: ${args[0]}`)
    }
    const realDriver = new MuxDriver({ platform: 'win32', run, readWindow: async () => makeFrame() })
    const client = new AntigravityTmuxClient('test', undefined, {
      driver: realDriver,
      confirmMs: 100,
      ownsConversation: (id, p) => ownsNativeConversation(id, p, 'win32', () => true),
      resolveSession: async id => ({ conversationId: id, source: 'cli', title: '', cwd: process.cwd(), createdAt: 1, updatedAt: 1 }),
      readInputIdentity: () => previousInput,
      readModels: async () => parseAgyModels('carbon-low\tGemini Carbon (Low)'),
    })
    clients.push(client)
    await client.start()

    // 1. Replacement before paste: send-paste and send-keys are both blocked.
    await expect(client.call('session/prompt', {
      sessionId: 'sid', operationId: 'op-replaced-before-paste', prompt: [{ type: 'text', text: 'hello' }],
    })).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED', cause: { code: 'ACP_PANE_CHANGED' } })
    expect(muxCalls.some(c => c[0] === 'send-paste' || c[0] === 'send-keys')).toBe(false)

    // 2. Replacement right before Enter (after paste echo confirmed): send-keys is blocked and operationId is not stuck as unknown.
    pid = 12345
    windowId = '@7'
    startCommand = '"C:\\Program Files\\Antigravity\\agy.exe" --mode auto --conversation sid'
    editorLine = '> '
    pasteSeen = false
    listPanesCount = 0
    muxCalls.length = 0
    replaceOnNextMutationInfo = 'enter'
    await expect(client.call('session/prompt', {
      sessionId: 'sid', operationId: 'op-replaced-before-enter', prompt: [{ type: 'text', text: 'hello' }],
    })).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED', cause: { code: 'ACP_PANE_CHANGED' } })
    expect(muxCalls.filter(c => c[0] === 'send-paste')).toHaveLength(1)
    expect(muxCalls.some(c => c[0] === 'send-keys')).toBe(false)
  })

  it('never leaks modals from or writes to an unowned human shell window sharing the conversation name', async () => {
    const { client, driver, prompt, ownsConversation } = await setup(modal('foreign-shell-approval'))
    ownsConversation.mockResolvedValue(false)
    const inboundRequests: AcpInboundMessage[] = []
    client.onInbound(msg => { if (msg.kind === 'request') inboundRequests.push(msg) })
    const release = await client.observe('sid')
    const state = await client.getSessionRuntimeState('sid')
    expect(state).toMatchObject({ phase: 'unknown', options: [] })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_PANE_IDENTITY_UNCONFIRMED' })
    await expect(client.call('session/close', { sessionId: 'sid' })).rejects.toMatchObject({ code: 'ACP_PANE_IDENTITY_UNCONFIRMED' })
    expect(inboundRequests).toHaveLength(0)
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
    expect(driver.close).not.toHaveBeenCalled()
    release()
  })

  it('tolerates a recoverable torn frame right before submit, mode switch, or cancel without double-sending', async () => {
    const { client, prompt, driver, ui, target } = await setup(idle(), 'cli', undefined, [], 600)
    const normalCapture = driver.capture.getMockImplementation()!
    // 1st capture succeeds in launch(), 2nd capture (pre-paste check in submit()) hits a recoverable resize/redraw tear.
    driver.capture
      .mockImplementationOnce(normalCapture)
      .mockRejectedValueOnce(new TerminalFrameError(true))
    await expect(prompt('first message', 'op-pre-submit')).resolves.toMatchObject({ accepted: true })
    expect(driver.paste).toHaveBeenCalledTimes(1)
    expect(driver.keys).toHaveBeenCalledTimes(1)

    // Cancel while running hits a recoverable torn frame on initial inspection, waits for clean frame, and sends Escape once.
    ui.state = { ...idle(), phase: 'running' }
    driver.keys.mockClear()
    driver.keys.mockImplementationOnce(async () => { ui.state = idle() })
    driver.capture.mockRejectedValueOnce(new TerminalFrameError(true))
    await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: turn(firstInput) })).resolves.toEqual({ cancelled: true })
    expect(driver.keys.mock.calls).toEqual([[target, ['Escape']]])

    // Mode switch hits a recoverable torn frame on controlState inspection after launch, waits, and cycles BTab cleanly.
    driver.keys.mockClear()
    driver.keys.mockImplementationOnce(async () => { ui.state = { ...idle(), mode: 'auto' } })
    driver.capture
      .mockImplementationOnce(normalCapture)
      .mockRejectedValueOnce(new TerminalFrameError(true))
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'auto' })).resolves.toMatchObject({ appliedMode: 'auto' })
    expect(driver.keys.mock.calls).toEqual([[target, ['BTab']]])
  })

  it('preserves modal handle when SQLite turnId flushes after modal was published, and supports Escape cancel', async () => {
    let inputTime: string | null = null
    const { client, driver, ui, readInputIdentity, target } = await setup()
    readInputIdentity.mockImplementation(() => inputTime)
    ui.state = {
      phase: 'awaiting_approval',
      modalId: 'modal-1',
      prompt: 'Requesting permission for:\n   echo hi',
      options: [
        { id: '1', label: 'Yes, run command', selected: true },
        { id: '4', label: 'No, cancel', selected: false },
      ],
    }
    const requests: Array<{ id: string | number; method: string }> = []
    client.onInbound(msg => { if (msg.kind === 'request') requests.push({ id: msg.id, method: msg.method }) })
    const release = await client.observe('sid')
    expect(requests).toHaveLength(1)
    const handle = requests[0]!.id
    // SQLite now flushes a real last_user_input_time; a new observe() re-announces the
    // SAME modal handle (never replaces or invalidates it).
    inputTime = '2026-12-09T12:00:00Z'
    const release2 = await client.observe('sid')
    expect(requests.every(r => r.id === handle)).toBe(true)
    // Reject via ACP outcome: cancelled should send Escape cleanly.
    driver.keys.mockImplementationOnce(async () => {
      ui.state = { phase: 'running', options: [] }
    })
    await client.respond(handle, { outcome: { outcome: 'cancelled' } })
    expect(driver.keys).toHaveBeenCalledWith(target, ['Escape'])
    release2()
    release()
  })

  it('defers model and mode changes cleanly while an approval modal is open instead of failing AGENT_BUSY', async () => {
    const { client, driver, ui } = await setup()
    ui.state = {
      phase: 'awaiting_approval',
      modalId: 'modal-busy',
      prompt: 'Requesting permission for:\n   echo hi',
      model: 'Gemini 4 Carbon',
      effort: 'low',
      options: [
        { id: '1', label: 'Yes, run command', selected: true },
        { id: '4', label: 'No, cancel', selected: false },
      ],
    }
    await expect(client.call('dsh/selectModel', { sessionId: 'sid', model: 'carbon', reasoningEffort: 'high' })).resolves.toMatchObject({
      selected: { provider: 'antigravity', model: 'carbon', reasoningEffort: 'high' },
      deferred: true,
    })
    await expect(client.call('session/set_mode', { sessionId: 'sid', modeId: 'plan' })).resolves.toMatchObject({
      mode: 'plan',
      deferred: true,
    })
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('never submits a truncated write-in response', async () => {
    const { client, driver, ui, messages } = await setup()
    ui.state = { phase: 'awaiting_question', modalId: 'question', prompt: 'Question 1/1: Choose',
      options: [{id: '1', label: 'one', selected: false}, {id: '2', label: 'Write-in...', writeIn: true, selected: true}] }
    const stop = await client.observe('sid')
    const request = messages.find(m => m.kind === 'request')
    if (!request || request.kind !== 'request') throw new Error('missing question')
    driver.keys.mockImplementation(async () => { ui.state.writeInOpen = true; ui.state.writeInText = '' })
    driver.paste.mockImplementation(async () => { ui.state.writeInText = 'abc' })
    await expect(client.respond(request.id, { action: 'accept', content: { answer: 'abcdef' } }))
      .rejects.toMatchObject({ code: 'ACP_MODAL_UNCONFIRMED' })
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(driver.keys).toHaveBeenCalledTimes(1)
    stop()
  })

  it('toggles multi-select checkboxes via Space and submits Write-in free-text answers via paste + Enter', async () => {
    const { client, driver, ui } = await setup()
    ui.state = {
      phase: 'awaiting_question',
      modalId: 'q-multi',
      prompt: 'Question 1/1: Pick fruits',
      multiSelect: true,
      options: [
        { id: '1', label: 'Apple', selected: true, checked: false },
        { id: '2', label: 'Banana', selected: false, checked: false },
        { id: '3', label: 'Orange', selected: false, checked: false },
        { id: '4', label: 'Write-in...', selected: false, writeIn: true },
      ],
    }
    const requests: Array<{ id: string | number; params: Record<string, unknown> }> = []
    client.onInbound(msg => {
      if (msg.kind === 'request') requests.push({ id: msg.id, params: msg.params as Record<string, unknown> })
    })
    const release = await client.observe('sid')
    expect(requests).toHaveLength(1)
    expect(requests[0]!.params).toMatchObject({
      mode: 'form',
      requestedSchema: {
        type: 'object',
        properties: {
          answers: { type: 'array', items: { type: 'string', enum: ['Apple', 'Banana', 'Orange'] } },
          other: { type: 'string' },
        },
      },
    })
    driver.keys.mockImplementation(async (_target: VerifiedPaneTarget, keys: string[]) => {
      const k = keys[0]
      const cur = ui.state.options.findIndex(o => o.selected)
      if (k === 'Down' && cur >= 0 && cur + 1 < ui.state.options.length) {
        ui.state.options[cur]!.selected = false
        ui.state.options[cur + 1]!.selected = true
      } else if (k === 'Up' && cur > 0) {
        ui.state.options[cur]!.selected = false
        ui.state.options[cur - 1]!.selected = true
      } else if (k === 'Space' && cur >= 0 && !ui.state.options[cur]!.writeIn) {
        ui.state.options[cur]!.checked = !ui.state.options[cur]!.checked
      } else if (k === 'Enter') {
        if (ui.state.options[cur]?.writeIn && !ui.state.writeInOpen) {
          ui.state.writeInOpen = true
          ui.state.writeInText = ''
        } else {
          ui.state = { phase: 'running', options: [] }
        }
      }
    })
    driver.paste.mockImplementation(async (_target: VerifiedPaneTarget, text: string) => {
      ui.state.writeInText = text
    })
    await client.respond(requests[0]!.id, {
      action: 'accept',
      content: { answers: ['Apple', 'Orange'], other: 'Mango 芒果' },
    })
    expect(driver.paste).toHaveBeenCalledWith({ id: '%2', pid: 12, windowId: '@3', sessionId: 'sid' }, 'Mango 芒果')
    expect(ui.state.phase).toBe('running')
    release()
  })

  it('detects a second committed native turn even with unchanged file size and timestamps', () => {
    const dir = mkdtempSync(join(tmpdir(), 'hhpi-turn-reuse-'))
    const dbPath = join(dir, 'conversation_summaries.db')
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
    const db = new DatabaseSync(dbPath)
    try {
      db.exec('PRAGMA journal_mode = WAL; CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, last_user_input_time TEXT)')
      db.prepare('INSERT INTO conversation_summaries VALUES (?, ?)').run('conv-1', firstInput)
      db.exec('PRAGMA wal_checkpoint(RESTART)')
      const stamp = () => {
        utimesSync(dbPath, 1700000000, 1700000000)
        utimesSync(dbPath + '-wal', 1700000000, 1700000000)
      }
      stamp()
      expect(readNativeInputIdentity('conv-1', dbPath)).toBe(firstInput)
      db.prepare('UPDATE conversation_summaries SET last_user_input_time = ? WHERE conversation_id = ?').run(secondInput, 'conv-1')
      stamp()
      expect(queryNativeInputIdentity(db, 'conv-1')).toBe(secondInput)
      expect(readNativeInputIdentity('conv-1', dbPath)).toBe(secondInput)
    } finally {
      db.close()
      readNativeInputIdentity('conv-1', join(dir, 'absent.db'))
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it('invalidates cached native input identity when SQLite updates or temporarily disappears on disk', () => {
    const dir = mkdtempSync(join(tmpdir(), 'hhpi-turn-id-'))
    const dbPath = join(dir, 'conversation_summaries.db')
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
    try {
      const db = new DatabaseSync(dbPath)
      db.exec('PRAGMA journal_mode = WAL; CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, last_user_input_time TEXT)')
      db.prepare('INSERT INTO conversation_summaries VALUES (?, ?)').run('conv-1', firstInput)
      expect(readNativeInputIdentity('conv-1', dbPath)).toBe(firstInput)

      // Update row (changes WAL mtime/size) and verify cached lookup invalidates immediately.
      db.prepare('UPDATE conversation_summaries SET last_user_input_time = ? WHERE conversation_id = ?').run(secondInput, 'conv-1')
      expect(readNativeInputIdentity('conv-1', dbPath)).toBe(secondInput)

      // Transient removal clears cached handle; recreating DB recovers cleanly.
      db.close()
      rmSync(dbPath, { force: true })
      rmSync(dbPath + '-wal', { force: true })
      rmSync(dbPath + '-shm', { force: true })
      expect(readNativeInputIdentity('conv-1', dbPath)).toBeUndefined()

      const db2 = new DatabaseSync(dbPath)
      db2.exec('CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, last_user_input_time TEXT)')
      db2.prepare('INSERT INTO conversation_summaries VALUES (?, ?)').run('conv-1', previousInput)
      db2.close()
      expect(readNativeInputIdentity('conv-1', dbPath)).toBe(previousInput)
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it('launches each conversation with its own account and restarts an idle pane after the choice changes', async () => {
    let live: PaneInfo | undefined
    let nextPid = 30
    let state: ScreenState = idle()
    const used: Array<string | undefined> = []
    let want = 'a@x.com'
    const accounts = {
      preferred: vi.fn((_id?: string) => want),
      capture: vi.fn(() => undefined),
      plan: () => undefined, monitoredSessions: () => [],
      paneAccount: vi.fn((): string | null | undefined => undefined),
      recordLaunch: vi.fn(),
      forgetPane: vi.fn(),
      withAccount: vi.fn(async <T,>(email: string | undefined, fn: (effective?: string) => Promise<T>) => { used.push(email); return fn(email) }),
    }
    const driver = {
      find: vi.fn(async (_id: string) => live),
      ensure: vi.fn(async (_id: string, _args: unknown) => {
        live = { id: '%9', pid: nextPid++, windowId: '@9', cursorX: 0, cursorY: 0, width: 100, height: 28, alternate: true, attached: false, dead: false }
        return live
      }),
      capture: vi.fn(async () => ({ pane: live!, text: JSON.stringify(state) })),
      paste: vi.fn(async () => {}), keys: vi.fn(async () => {}), resize: vi.fn(async () => {}),
      close: vi.fn(async () => { live = undefined }),
    }
    const createClient = () => new AntigravityTmuxClient('test', undefined, {
      driver, accounts: accounts as never, confirmMs: 0,
      parse: capture => JSON.parse(capture.text),
      resolveSession: async id => ({ conversationId: id, source: 'cli', title: '', cwd: process.cwd(), createdAt: 1, updatedAt: 1 }),
      ownsConversation: async () => true, readInputIdentity: () => previousInput,
      readModels: async () => parseAgyModels('carbon-low\tGemini Carbon (Low)'),
    })
    let client = createClient()
    clients.push(client)
    await client.start()
    await client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })
    expect(used).toEqual(['a@x.com'])
    const firstPid = live!.pid
    await client.call('session/set_mode', { sessionId: 'sid', modeId: 'accept-edits' })

    // The same choice never restarts the pane.
    const stop = await client.observe('sid')
    await vi.waitFor(() => expect(driver.capture).toHaveBeenCalled())
    expect(driver.close).not.toHaveBeenCalled()

    // A new choice restarts the idle pane once, signed in with the new account.
    want = 'b@x.com'
    await vi.waitFor(() => expect(used).toEqual(['a@x.com', 'b@x.com']), { timeout: 3000 })
    expect(driver.close).toHaveBeenCalledTimes(1)
    expect(live!.pid).not.toBe(firstPid)
    expect(accounts.recordLaunch).toHaveBeenLastCalledWith('sid', live, 'b@x.com')

    // A busy pane is never interrupted for an account change.
    state = { ...idle(), phase: 'running' }
    want = 'a@x.com'
    await new Promise(resolve => setTimeout(resolve, 900))
    expect(driver.close).toHaveBeenCalledTimes(1)
    stop()

    // A replacement Host sees the same live process. Its pending choice is
    // applied only after the pane becomes idle.
    await client.close()
    accounts.paneAccount.mockReturnValue('b@x.com')
    client = createClient()
    clients.push(client)
    await client.start()
    const stopAfterRestart = await client.observe('sid')
    state = idle()
    await vi.waitFor(() => expect(used).toEqual(['a@x.com', 'b@x.com', 'a@x.com']), { timeout: 3000 })
    const switching = Promise.withResolvers<void>()
    const continueSwitch = Promise.withResolvers<void>()
    driver.close.mockImplementationOnce(async () => {
      switching.resolve()
      await continueSwitch.promise
      live = undefined
    })
    want = 'b@x.com'
    await switching.promise
    const close = client.call('session/close', { sessionId: 'sid' })
    continueSwitch.resolve()
    await expect(close).resolves.toEqual({ closed: true })
    expect(live).toBeUndefined()
    stopAfterRestart()
  })
})


it('can submit to an adopted shell but never terminates the user window', async () => {
  const { client, pane, prompt, driver } = await setup()
  Object.assign(pane, { borrowed: true })
  await expect(prompt()).resolves.toMatchObject({ accepted: true })
  await expect(client.call('session/close', { sessionId: 'sid' })).rejects.toMatchObject({ code: 'AGY_CONVERSATION_IN_USE' })
  expect(driver.close).not.toHaveBeenCalled()
})

it('classifies a lost owner after paste as unsubmitted and a lost capture after Enter as uncertain', async () => {
  const { prompt, driver, ownsConversation } = await setup()
  ownsConversation.mockResolvedValueOnce(true).mockResolvedValueOnce(false)
  await expect(prompt()).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
  expect(driver.keys).not.toHaveBeenCalled()
  const second = await setup()
  second.driver.keys.mockImplementationOnce(async () => {
    second.driver.capture.mockRejectedValueOnce(Object.assign(new Error('gone'), { code: 'ENOENT' }))
  })
  await expect(second.prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
  await expect(second.prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
  expect(second.driver.keys).toHaveBeenCalledTimes(1)
})

it('dismisses only an empty completion overlay on explicit submit and waits for the real editor', async () => {
  const { client, ui, prompt, driver } = await setup({ ...idle(), phase: 'unknown', emptyCompletion: true })
  await client.getSessionRuntimeState('sid')
  expect(driver.keys).not.toHaveBeenCalled()
  driver.keys.mockImplementationOnce(async () => { ui.state = idle() })
  await expect(prompt()).resolves.toMatchObject({ accepted: true })
  expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Escape'], ['Enter']])
  const other = await setup({ ...idle(), phase: 'unknown', emptyCompletion: true })
  other.driver.keys.mockImplementationOnce(async () => { other.ui.state = { ...idle(), phase: 'running' } })
  await expect(other.prompt()).rejects.toMatchObject({ code: 'AGENT_BUSY' })
  expect(other.driver.paste).not.toHaveBeenCalled()
})

describe('AGY optional terminal notices', () => {
  async function fixture(planner: Planner) {
    const info = vi.fn()
    const host = await setup(idle(), 'cli', undefined, [], 0, undefined, undefined, planner,
      new SafeLogger({ info, debug: vi.fn(), error: vi.fn(), warn: vi.fn() }))
    const { driver, pane, ui } = host
    const screen = { open: true, visible: false, title: "How's the CLI experience so far? Help us improve:",
      choices: '[1] Good  [2] Fine  [3] Bad  [0] Skip', closes: true }
    driver.capture.mockImplementation(async () => {
      if (!screen.open) return { pane, text: JSON.stringify(ui.state) }
      const lines = Array<string>(pane.height - 5).fill('private history')
      lines.push('', screen.title, screen.choices, '', '? for shortcuts   private-model')
      return { pane: { ...pane, cursorX: 15, cursorY: pane.height - 1 }, text: lines.join('\n'),
        frame: { source: 'psmux' as const, cursorVisible: screen.visible, rows: lines.map(text => ({ text, runs: [{ text }] })) } }
    })
    driver.keys.mockImplementation(async (_, [key]) => {
      if (key === 'Enter') {
        ui.inputTime = firstInput
        ui.state = { ...idle(), phase: 'running' }
      } else if (screen.closes) screen.open = false
    })
    return { ...host, screen, info }
  }

  it.each([true, false])('skips the observed feedback survey only on explicit input (steer %s)', async steer => {
    const plan = vi.fn<Planner>().mockResolvedValue('stop')
    const { client, driver, info } = await fixture(plan)
    await client.getSessionRuntimeState('sid')
    expect(driver.keys).not.toHaveBeenCalled()
    await expect(client.call('session/prompt', { sessionId: 'sid', operationId: 'op', steer,
      prompt: [{type: 'text', text: 'private input'}] })).resolves.toMatchObject({ accepted: true })
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['0'], ['Enter']])
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(plan).not.toHaveBeenCalled()
    expect(info.mock.calls[0][0]).toContain('"detail":"feedback"')
    expect(info.mock.calls[0][0]).not.toContain('private')
  })

  it('offers a new notice to DeepSeek and resolves the choice against the actual displayed key', async () => {
    const plan = vi.fn<Planner>().mockResolvedValue('option-1')
    const { screen, prompt, driver, info } = await fixture(plan)
    screen.title = 'Optional feedback about private project'
    screen.choices = '[1] Take survey  [7] I would rather pass  [s] Skip'
    await expect(prompt()).resolves.toMatchObject({ accepted: true })
    expect(plan).toHaveBeenCalledOnce()
    expect(plan.mock.calls[0][0]).toMatchObject({ menu: true, options: ['Take survey','I would rather pass','Skip'], allowed: ['option-1','option-2','stop'] })
    expect(JSON.stringify(plan.mock.calls)).not.toContain('private')
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['7'], ['Enter']])
    expect(info.mock.calls[0][0]).not.toContain('Take survey')
  })

  it.each(['draft','approval','changed','rating','stuck','hidden-skip','replacement'])('protects %s when recovering a notice', async kind => {
    const plan = vi.fn<Planner>().mockResolvedValue('stop')
    const { screen, driver, prompt, ui } = await fixture(plan)
    screen.choices = '[1] Good  [2] Bad  [7] Skip'
    if (kind === 'draft') screen.visible = true
    if (kind === 'approval') screen.title = 'Allow this command?'
    if (kind === 'hidden-skip') screen.choices = '[1] Good [2] Fine'
    if (kind === 'stuck') screen.closes = false
    plan.mockImplementation(async facts => {
      if (facts.step !== 'dialog') return 'stop'
      if (kind === 'changed') screen.choices = '[7] Good [0] Skip'
      if (kind === 'replacement') { screen.open = false; ui.state.inputText = 'another draft' }
      return kind === 'rating' ? 'option-0' : 'option-2'
    })
    await expect(prompt()).rejects.toThrow()
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual(kind === 'stuck' ? [['7']] : [])
    expect(driver.paste).not.toHaveBeenCalled()
  })
})

describe('DeepSeek control recovery', () => {
  const compose = 'F1 keyboard shortcuts · private-model · /private/path'
  const stop = 'Esc to stop generation · private-model · 100%'
  async function terminal(advisor: Advisor) {
    const base = await setup(idle(), 'cli', undefined, [], 0, undefined, advisor)
    const { pane, driver, ui } = base
    const screen = { footer: compose, input: '', visible: true, alternate: false, placeholder: '' }
    driver.capture.mockImplementation(async () => {
      const divider = '─'.repeat(pane.width)
      const lines = ['private-history', divider, '> ' + (screen.input || screen.placeholder), divider, screen.footer]
      while (lines.length < pane.height) lines.push('')
      return {
        pane: { ...pane, cursorX: 2 + screen.input.length, cursorY: 2, alternate: screen.alternate },
        text: lines.join('\n'),
        frame: { source: 'tmux' as const, cursorVisible: screen.visible, rows: lines.map(text => ({ text, runs: [{ text }] })) },
      }
    })
    driver.paste.mockImplementation(async (_, text) => { screen.input = text })
    driver.keys.mockImplementation(async (_, keys) => {
      screen.input = ''
      screen.footer = keys[0] === 'Enter' ? 'esc to cancel' : '? for shortcuts'
      if (keys[0] === 'Enter') ui.inputTime = firstInput
    })
    return { ...base, screen }
  }

  it('recovers a running footer without a turn ID and submits exactly once', async () => {
    const ask = vi.fn<Advisor>().mockResolvedValue('interrupt')
    const { client, screen, driver, ui } = await terminal(ask)
    screen.footer = stop
    ui.inputTime = null
    await expect(client.call('session/prompt', {
      sessionId: 'sid', operationId: 'op', steer: true, prompt: [{ type: 'text', text: 'hello' }],
    })).resolves.toMatchObject({ accepted: true })
    expect(ask).toHaveBeenCalledOnce()
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Escape'], ['Enter']])
    expect(driver.paste).toHaveBeenCalledOnce()
  })

  it('uses only shortcut labels, never history, private paths, models or drafts, and sends exactly once', async () => {
    const ask = vi.fn<Advisor>().mockResolvedValue('submit')
    const { client, prompt, driver, target } = await terminal(ask)
    await client.getSessionRuntimeState('sid')
    expect(ask).not.toHaveBeenCalled()
    await expect(prompt('private-draft')).resolves.toMatchObject({ accepted: true })
    expect(ask).toHaveBeenCalledOnce()
    expect(ask.mock.calls[0][0]).toEqual(['f1', 'keyboard', 'shortcuts'])
    expect(driver.paste.mock.calls).toEqual([[target, 'private-draft']])
    expect(driver.keys.mock.calls).toEqual([[target, ['Enter']]])
  })

  it.each(['', 'Auto mode: edits & safe commands auto-approved (shift+tab to cycle)'])(
    'sends one Escape for the requested running turn with native placeholder %s', async placeholder => {
    const ask = vi.fn<Advisor>().mockResolvedValue('interrupt')
    const { client, screen, driver, target } = await terminal(ask)
    screen.placeholder = placeholder
    screen.footer = stop
    await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: turn(previousInput) })).resolves.toEqual({ cancelled: true })
    expect(ask).toHaveBeenCalledOnce()
    expect(driver.keys.mock.calls).toEqual([[target, ['Escape']]])
    expect(driver.paste).not.toHaveBeenCalled()
  })

  it.each([true, false])('never lets a decision cancel a later turn (explicit target %s)', async explicit => {
    const ask = vi.fn<Advisor>()
    const { client, screen, driver, ui } = await terminal(ask)
    screen.footer = stop
    ask.mockImplementation(async () => { ui.inputTime = secondInput; return 'interrupt' })
    await expect(client.call('session/cancel', { sessionId: 'sid', expectedTurnId: explicit ? turn(previousInput) : undefined })).rejects.toMatchObject({ code: 'CANCEL_TARGET_MISMATCH' })
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('does not invoke the advisor on a normal frame', async () => {
    const ask = vi.fn<Advisor>()
    const { screen, prompt } = await terminal(ask)
    screen.footer = '? for shortcuts'
    await expect(prompt('hello')).resolves.toMatchObject({ accepted: true })
    expect(ask).not.toHaveBeenCalled()
  })

  it.each(['draft', 'cursor-at-start', 'copy', 'hidden', 'modal', 'mixed', 'slash', 'wrong-key', 'no-evidence', 'dead'])('does not outsource %s', async scenario => {
    const ask = vi.fn<Advisor>().mockResolvedValue('submit')
    const { pane, screen, prompt, driver } = await terminal(ask)
    if (scenario === 'draft') screen.input = 'private-draft'
    if (scenario === 'cursor-at-start') screen.placeholder = 'a local draft with the cursor parked at column two'
    if (scenario === 'copy') pane.inMode = true
    if (scenario === 'hidden') screen.visible = false
    if (scenario === 'modal') screen.footer = 'F1 shortcuts · enter confirm'
    if (scenario === 'mixed') screen.footer = 'F1 help · esc stop'
    if (scenario === 'wrong-key') screen.footer = stop
    if (scenario === 'no-evidence') screen.footer = 'F1 private'
    if (scenario === 'dead') pane.dead = true
    await expect(prompt(scenario === 'slash' ? '/model private' : 'private')).rejects.toThrow()
    expect(ask).not.toHaveBeenCalled()
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it.each(['stale', 'switched', 'draft', 'wrong-action', 'owner', 'wait', 'timeout', 'abort'])('fails closed on %s during inference', async scenario => {
    const ask = vi.fn<Advisor>()
    const { client, screen, driver, ownsConversation } = await terminal(ask)
    const abort = new AbortController()
    ask.mockImplementation(async () => {
      if (scenario === 'switched') screen.alternate = true
      if (scenario === 'stale') screen.footer = 'F1 shortcuts · changed'
      if (scenario === 'draft') screen.input = 'local edit'
      if (scenario === 'owner') ownsConversation.mockResolvedValue(false)
      if (scenario === 'timeout') throw Error('timeout')
      if (scenario === 'abort') abort.abort()
      return scenario === 'wrong-action' ? 'interrupt' : scenario === 'wait' ? 'wait' : 'submit'
    })
    await expect(client.call('session/prompt', { sessionId: 'sid', prompt: [{ type: 'text', text: 'private' }] }, undefined, abort.signal)).rejects.toThrow()
    expect(ask).toHaveBeenCalledOnce()
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })

  it('does not override a changed echo or an unconfirmed Enter', async () => {
    const ask = vi.fn<Advisor>().mockResolvedValue('submit')
    const { driver, screen, prompt } = await terminal(ask)
    driver.paste.mockImplementationOnce(async () => { screen.input = 'wrong' })
    await expect(prompt('hello')).rejects.toMatchObject({ code: 'ACP_INPUT_UNCONFIRMED' })
    expect(driver.keys).not.toHaveBeenCalled()
    screen.input = ''
    driver.keys.mockImplementationOnce(async () => { screen.input = '' })
    await expect(prompt('hello')).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    await expect(prompt('hello')).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    expect(driver.keys).toHaveBeenCalledOnce()
    expect(ask).toHaveBeenCalledTimes(2)
  })

  it.each(['{"action":"approve"}', '{"action":"submit","keys":["Enter"]}', 'not-json', 'null'])('rejects invalid model output %s', async content => {
    const send = vi.spyOn(globalThis, 'fetch').mockResolvedValue(Response.json({ choices: [{ finish_reason: 'stop', message: { content } }] }))
    await expect(deepSeekAdvisor('test')(['f1', 'help'], new AbortController().signal)).resolves.toBe('wait')
    expect(send).toHaveBeenCalledOnce()
    expect(send.mock.calls[0][0]).toBe('https://api.deepseek.com/chat/completions')
    expect(send.mock.calls[0][1]?.redirect).toBe('error')
  })
})

describe('DeepSeek intent recovery', () => {
  const fixture = (plan: Planner, state = idle(), log?: string) =>
    setup(state, 'cli', undefined, [], 0, log, undefined, plan)

  it.each(['whitespace', 'partial', 'repeated'])('bounds a verified three-line rollback (%s) and never submits a distorted echo', async kind => {
    const plan = vi.fn<Planner>().mockImplementation(async facts => facts.step === 'rolled_back' ? 'repaste' : 'refresh')
    const { driver, prompt, ui } = await fixture(plan)
    const original = 'private\ttext\n第二行\nthird'
    const distort = async () => {
      ui.state = { phase: 'unknown', inputText: kind === 'partial' ? original.slice(0, -1) : original.replace('\t', '  '), options: [] }
    }
    driver.paste.mockImplementationOnce(distort)
    if (kind === 'repeated') driver.paste.mockImplementationOnce(distort)
    const send = driver.keys.getMockImplementation()!
    driver.keys.mockImplementation(async (target, keys) => {
      if (keys[0] === 'Enter') return send(target, keys)
      const current = ui.state.inputText!
      const next = keys[0] === 'BSpace' ? current.slice(0, -1) : current.replace(/[^\n]+$/, '')
      ui.state = next ? { phase: 'unknown', inputText: next, options: [] } : idle()
    })
    if (kind === 'repeated') {
      await expect(prompt(original, 'private-operation')).rejects.toMatchObject({ code: 'ACP_PASTE_ROLLED_BACK' })
      expect(driver.paste).toHaveBeenCalledTimes(2)
      expect(driver.keys.mock.calls.flatMap(c => c[1])).not.toContain('Enter')
      expect(ui.state).toEqual(idle())
      expect(plan.mock.calls.map(c => c[0].step)).toEqual(['echo'])
      expect(plan.mock.calls[0][0].allowed).not.toContain('repaste')
      return
    }
    await expect(prompt(original, 'private-operation')).resolves.toMatchObject({ accepted: true, operationId: 'private-operation' })
    expect(driver.paste.mock.calls.map(c => c[1])).toEqual([original, original])
    expect(driver.keys.mock.calls.map(c => c[1][0])).toEqual(['C-u','BSpace','C-u','BSpace','C-u','Enter'])
    const facts = plan.mock.calls.map(c => c[0])
    expect(facts.map(f => f.step)).toEqual(kind === 'partial' ? ['echo', 'rolled_back'] : [])
    expect(JSON.stringify(facts)).not.toMatch(/private|第二行|third|sid|%2/)
  })

  it('uses a fresh screen when the original parser cannot find any keyboard hints', async () => {
    const plan = vi.fn<Planner>().mockResolvedValue('verify')
    const { driver, prompt, ui } = await fixture(plan, { phase: 'unknown', options: [] })
    plan.mockImplementationOnce(async () => { ui.state = idle(); return 'verify' })
    await expect(prompt()).resolves.toMatchObject({ accepted: true })
    expect(plan).toHaveBeenCalledOnce()
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it('can finish a delayed paste without a second paste or a duplicate Enter', async () => {
    const plan = vi.fn<Planner>()
    const { driver, ui, prompt } = await fixture(plan)
    driver.paste.mockImplementationOnce(async () => {})
    plan.mockImplementationOnce(async () => { ui.state = { phase: 'unknown', inputText: 'original', options: [] }; return 'refresh' })
    await expect(prompt('original')).resolves.toMatchObject({ accepted: true })
    expect(plan.mock.calls[0][0].step).toBe('echo')
    expect(driver.paste).toHaveBeenCalledOnce()
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it('recovers a failed preflight with no permission to modify other drafts', async () => {
    const plan = vi.fn<Planner>().mockResolvedValue('refresh')
    const { driver, prompt } = await fixture(plan)
    driver.find.mockRejectedValueOnce(new Error('private path'))
    await expect(prompt()).resolves.toMatchObject({ accepted: true })
    expect(plan.mock.calls[0][0]).toMatchObject({ step: 'prepare', intent: 'session/prompt' })
    const other = await fixture(plan, { ...idle(), inputText: 'own local changes', phase: 'unknown' })
    await expect(other.prompt()).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    expect(other.driver.paste).not.toHaveBeenCalled()
    expect(other.driver.keys).not.toHaveBeenCalled()
    expect(JSON.stringify(plan.mock.calls)).not.toContain('own local changes')
  })

  it('never lets a plan replay Enter, even after losing confirmation or receiving malformed instructions', async () => {
    const plan = vi.fn<Planner>().mockResolvedValue('repaste')
    const { driver, prompt } = await fixture(plan)
    driver.keys.mockImplementationOnce(async () => {})
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    await expect(prompt()).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
    expect(plan).toHaveBeenCalledOnce()
    expect(plan.mock.calls[0][0].allowed).not.toContain('repaste')
    expect(driver.keys).toHaveBeenCalledOnce()
    expect(driver.paste).toHaveBeenCalledOnce()
  })

  it.each(['match', 'mismatch', 'old', 'two'])('resolves lost Enter locally only on one new exact native input (%s)', async kind => {
    const dir = mkdtempSync(join(tmpdir(), 'agy-native-'))
    try {
      const log = join(dir, 'input.jsonl')
      const entry = (content: string, step_index: number) => JSON.stringify({ type: 'USER_INPUT', source: 'USER_EXPLICIT',
        content, step_index, created_at: '2026-12-13T13:58:51Z' }) + '\n'
      writeFileSync(log, entry('sent', 6))
      const info = vi.fn()
      const plan = vi.fn<Planner>().mockResolvedValue('stop')
      const { driver, prompt } = await setup(idle(), 'cli', undefined, [], 0, log, undefined, plan,
        new SafeLogger({ info, debug: vi.fn(), warn: vi.fn(), error: vi.fn() }))
      driver.keys.mockImplementationOnce(async () => {
        if (kind !== 'old') appendFileSync(log, entry(kind === 'mismatch' ? 'other' : 'sent', 7))
        if (kind === 'two') appendFileSync(log, entry('sent', 8))
        driver.capture.mockRejectedValue(new Error('pane closed'))
        throw new Error('reply lost')
      })
      if (kind === 'match') {
        await expect(prompt('sent')).resolves.toMatchObject({ accepted: true })
        expect(plan).not.toHaveBeenCalled()
        expect(info.mock.calls[0][0]).toContain('"detail":"native_match"')
      } else {
        await expect(prompt('sent')).rejects.toMatchObject({ code: 'ACP_SUBMISSION_UNKNOWN' })
        expect(plan).toHaveBeenCalledOnce()
        expect(info.mock.calls[0][0]).toContain('"outcome":"unknown"')
      }
      expect(info).toHaveBeenCalledOnce()
      expect(driver.keys).toHaveBeenCalledOnce()
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it('separates overlapping requests and rejects untrusted values through the actual rotated host log and report', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'agy-report-'))
    try {
      const filePath = join(dir, 'host.log.1')
      const store = new HostLogStore({ filePath })
      const logger = new SafeLogger({ info: line => store.record('info', line), debug: vi.fn(), warn: vi.fn(), error: vi.fn() })
      const make = (decision: 'refresh' | 'stop') => new IntentRecovery('session/prompt', new AbortController().signal, async () => decision, logger)
      const retry = make('refresh')
      retry.observe({ ...idle(), inputText: 'private\ntext', model: 'private-model' })
      const failure = new RpcError('ACP_INPUT_UNCONFIRMED', 'private-message')
      await Promise.all([
        retry.run(async () => {
          await retry.choose('echo', failure)
          await retry.choose('echo', failure)
          return { accepted: true }
        }),
        make('stop').run(async () => { throw failure }).catch(() => {}),
        make('stop').run(async () => { throw new RpcError('private-code', 'private-text') }).catch(() => {}),
        make('stop').run(async () => ({ deferred: true })),
        make('stop').run(async () => ({ accepted: true })),
      ])
      await store.flush()
      const contents = readFileSync(filePath, 'utf8')
      expect(contents).not.toContain('private')
      const line = contents.split('\n').find(s => s.includes('"via":"deepseek"'))!
      writeFileSync(join(dir, 'host.log'), line.replace('"via":"deepseek"', '"via":"private"') + '\n' +
        '2026-12-13T01:01:00Z [INFO] [ds-harness-remote] AGY intent v1 {broken\n')
      const report = fileURLToPath(new URL('../../../scripts/agy-recovery-report.mjs', import.meta.url))
      const output = execFileSync(process.execPath, [report, dir], { encoding: 'utf8' })
      expect(output).not.toContain('private')
      const summary = JSON.parse(output)
      expect(summary).toMatchObject({ files: 2, requests: 5, rejected: 2, totals: [
        { total: 5, completed: 2, failed: 2, deferred: 1, withDeepSeek: 2, completedAfterAction: 1, completedWithoutDeepSeek: 1 },
      ] })
      expect(summary.patterns.find((r: { editor: string }) => r.editor === 'multi')).toMatchObject({ total: 1, completed: 1 })
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it('confirms a dropped Enter response only from a newly appended matching user input', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'agy-intent-'))
    try {
      const log = join(dir, 'input.jsonl')
      writeFileSync(log, '')
      const plan = vi.fn<Planner>().mockImplementation(async () => {
        appendFileSync(log, JSON.stringify({ type: 'USER_INPUT', source: 'USER_EXPLICIT', content: 'sent', step_index: 7,
          created_at: '2026-12-13T13:58:51Z' }) + '\n')
        return 'verify'
      })
      const { driver, prompt } = await fixture(plan, idle(), log)
      driver.keys.mockRejectedValueOnce(new Error('reply lost'))
      await expect(prompt('sent')).resolves.toMatchObject({ accepted: true })
      expect(plan.mock.calls[0][0].step).toBe('delivery')
      expect(driver.keys).toHaveBeenCalledOnce()
    } finally { rmSync(dir, { recursive: true, force: true }) }
  })

  it.each(['session/cancel', 'dsh/selectModel', 'dsh/selectPermission', 'session/set_mode'])('verifies late %s without reissuing the key', async method => {
    const plan = vi.fn<Planner>()
    const { client, driver, ui } = await fixture(plan, { ...idle(), phase: method === 'session/cancel' ? 'running' : 'idle', model: 'Gemini Other', effort: 'low' })
    driver.keys.mockImplementationOnce(async () => {})
    plan.mockImplementationOnce(async () => {
      ui.state = { ...idle(), model: 'Gemini Carbon', effort: 'high', mode: 'auto' }
      return 'verify'
    })
    await expect(client.call(method, { sessionId: 'sid', preset: 'danger-full-access', modeId: 'auto', model: 'carbon', reasoningEffort: 'high' })).resolves.toBeDefined()
    expect(plan.mock.calls[0][0].intent).toBe(method)
    expect(driver.keys).toHaveBeenCalledOnce()
  })

  it.each(['approval','question'])('resumes only the user-selected %s on the same dialog', async kind => {
    const plan = vi.fn<Planner>()
    const original = modal('private-text')
    if (kind === 'question') {
      original.phase = 'awaiting_question'
      original.options = [{ id: '1', label: 'private-answer', selected: true }]
    }
    const { client, messages, driver, ui } = await fixture(plan, original)
    const stop = await client.observe('sid')
    const req = messages.find(m => m.kind === 'request')!
    ui.state = { phase: 'unknown', options: [] }
    plan.mockImplementationOnce(async () => { ui.state = original; return 'verify' })
    await client.respond(req.kind === 'request' ? req.id : '', kind === 'approval' ? { decision: 'allow_once' } : { action: 'accept', content: { answer: 'private-answer' } })
    expect(plan.mock.calls[0][0].intent).toBe(kind)
    expect(JSON.stringify(plan.mock.calls)).not.toContain('private')
    expect(driver.keys.mock.calls.map(c => c[1])).toEqual([['Enter']])
    stop()
  })

  it('rechecks creation without a second bootstrap and reconciles a lost close reply', async () => {
    const plan = vi.fn<Planner>().mockResolvedValue('verify')
    const { client, driver, resolveSession, bootstrap } = await fixture(plan)
    resolveSession.mockResolvedValueOnce(undefined)
    await expect(client.call('session/new', { cwd: process.cwd() })).resolves.toMatchObject({sessionId: 'native-from-acp'})
    expect(bootstrap).toHaveBeenCalledOnce()
    driver.close.mockImplementationOnce(async () => { driver.find.mockResolvedValue(undefined); throw Error('response lost') })
    await expect(client.call('session/close', { sessionId: 'sid' })).resolves.toMatchObject({ closed: true })
    expect(driver.close).toHaveBeenCalledOnce()
    expect(plan.mock.calls.map(c => c[0].step)).toEqual(['catalog','close'])
  })

  it.each([429, 503, 200])('keeps provider faults distinct from deliberate stops (%i)', async status => {
    vi.spyOn(globalThis, 'fetch').mockResolvedValue(Response.json({ choices: [{ finish_reason: 'stop',
      message: { content: '{"action":"stop"}' } }] }, { status }))
    const info = vi.fn()
    const intent = new IntentRecovery('session/prompt', new AbortController().signal, deepSeekPlanner('test'),
      new SafeLogger({ info, debug: vi.fn(), error: vi.fn(), warn: vi.fn() }))
    await expect(intent.run(async () => { throw new Error('private') })).rejects.toThrow()
    const expected = status === 429 ? 'throttled' : status === 503 ? 'unavailable' : 'stop'
    expect(info.mock.calls[0][0]).toContain('"action":"' + expected + '"')
    expect(info.mock.calls[0][0]).not.toContain('private')
  })

  it('never accepts arbitrary commands or additional fields from the provider', async () => {
    const fetcher = vi.spyOn(globalThis, 'fetch').mockResolvedValue(Response.json({ choices: [{ finish_reason: 'stop',
      message: { content: '{"action":"refresh","keys":["Enter"]}' } }] }))
    const { driver, prompt } = await fixture(deepSeekPlanner('test'))
    driver.capture.mockRejectedValueOnce(new Error('secret session'))
    await expect(prompt('secret text')).rejects.toThrow()
    expect(fetcher).toHaveBeenCalledOnce()
    expect(fetcher.mock.calls[0][1]?.body).not.toContain('secret')
    expect(driver.paste).not.toHaveBeenCalled()
    expect(driver.keys).not.toHaveBeenCalled()
  })
})
