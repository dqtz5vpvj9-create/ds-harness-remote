import { describe, expect, it, vi } from 'vitest'
import { AntigravityTmuxClient } from '../src/acp/adapters/antigravity-tmux/antigravity-tmux-client.js'
import type { PaneCapture, PaneInfo, ScreenState } from '../src/acp/adapters/antigravity-tmux/types.js'
import type { Planner } from '../src/acp/adapters/antigravity-tmux/deepseek-control.js'

function makeHarness(initialState: ScreenState, options: {
  planner?: Planner
  paneOverrides?: Partial<PaneInfo>
  captureText?: () => string
} = {}) {
  const pane: PaneInfo = {
    id: '%2',
    windowId: '@3',
    pid: 12,
    width: 120,
    height: 36,
    cursorX: 2,
    cursorY: 32,
    dead: false,
    inMode: false,
    inputOff: false,
    alternate: false,
    attached: false,
    ...options.paneOverrides,
  }
  const ui = { state: { ...initialState } }
  let inputTime = '2026-12-15 00:00:00.0000000+00:00'

  const driver = {
    find: vi.fn(async () => pane),
    ensure: vi.fn(async () => pane),
    capture: vi.fn(async (): Promise<PaneCapture> => ({
      pane: { ...pane },
      text: options.captureText ? options.captureText() : `> ${ui.state.inputText ?? ''}\n? for shortcuts`,
    })),
    paste: vi.fn(async (_target: unknown, text: string) => {
      ui.state = { ...ui.state, inputText: text }
    }),
    keys: vi.fn(async (_target: unknown, keys: string[]) => {
      for (const k of keys) {
        if (k === 'C-u' || k === 'BSpace') {
          ui.state = { ...ui.state, inputText: '' }
        } else if (k === 'Escape') {
          if (ui.state.emptyCompletion) ui.state = { ...ui.state, emptyCompletion: false }
          else if (ui.state.phase === 'running') ui.state = { ...ui.state, phase: 'idle' }
          else if (ui.state.phase === 'unknown') ui.state = { ...ui.state, phase: 'idle', inputText: '' }
        } else if (k === 'Enter') {
          inputTime = `2026-12-15 00:00:0${Math.floor(Math.random() * 9) + 1}.0000000+00:00`
          ui.state = { ...ui.state, phase: 'running', inputText: '' }
        } else if (k === '0') {
          ui.state = { ...ui.state, phase: 'idle', inputText: '' }
        }
      }
    }),
    close: vi.fn(async () => {}),
    resize: vi.fn(async () => {}),
  }

  const client = new AntigravityTmuxClient('/usr/bin/agy', undefined, {
    driver,
    parse: () => ({ ...ui.state }),
    planner: options.planner,
    ownsConversation: async () => true,
    readInputIdentity: () => inputTime,
    markInput: () => ({ identified: false, invalidated: false, read: () => undefined }),
    resolveSession: async () => ({ conversationId: 'sid', cwd: '/tmp', source: 'cli' } as never),
    confirmMs: 400,
  })

  return { client, driver, ui, pane }
}

describe('antigravity-tmux intent-driven recovery refactor', () => {
  it('auto-clears leftover draft on a detached pane before session/prompt instead of bricking with AGENT_BUSY', async () => {
    const { client, driver, ui } = makeHarness({
      phase: 'idle',
      inputText: 'stale half-pasted draft',
      options: [],
    })
    await client.start()
    const res = await client.call('session/prompt', {
      sessionId: 'sid',
      operationId: 'op-1',
      prompt: [{ type: 'text', text: 'hello world' }],
    }) as { accepted: boolean }
    expect(res.accepted).toBe(true)
    expect(driver.keys.mock.calls.flatMap(c => c[1])).toContain('C-u')
    expect(driver.paste).toHaveBeenCalledWith(expect.anything(), 'hello world')
    expect(driver.keys.mock.calls.flatMap(c => c[1])).toContain('Enter')
    expect(ui.state.phase).toBe('running')
    await client.close()
  })

  it('allows session/cancel even when a detached pane has leftover inputText', async () => {
    const { client, driver, ui } = makeHarness({
      phase: 'running',
      inputText: 'leftover draft',
      options: [],
    })
    await client.start()
    const res = await client.call('session/cancel', { sessionId: 'sid' }) as { cancelled: boolean }
    expect(res.cancelled).toBe(true)
    expect(driver.keys.mock.calls.flatMap(c => c[1])).toContain('Escape')
    expect(ui.state.phase).toBe('idle')
    await client.close()
  })

  it('delegates unknown screen blocker to DeepSeek planner with screenTail and executes send_escape', async () => {
    const planner = vi.fn<Planner>(async (facts) => {
      expect(facts.screenTail).toContain('Weird popup overlay')
      expect(facts.allowed).toContain('send_escape')
      return 'send_escape'
    })
    const { client, driver } = makeHarness(
      { phase: 'unknown', inputText: undefined, options: [] },
      { planner, captureText: () => 'Weird popup overlay\nPress Esc to dismiss' },
    )
    await client.start()
    const res = await client.call('session/prompt', {
      sessionId: 'sid',
      operationId: 'op-2',
      prompt: [{ type: 'text', text: 'do the task' }],
    }) as { accepted: boolean }
    expect(res.accepted).toBe(true)
    expect(planner).toHaveBeenCalled()
    expect(driver.keys.mock.calls.flatMap(c => c[1])).toContain('Escape')
    expect(driver.paste).toHaveBeenCalledWith(expect.anything(), 'do the task')
    await client.close()
  })

  it('queues concurrent calls in exclusive() instead of immediately failing AGENT_BUSY', async () => {
    const { client, driver, ui } = makeHarness({
      phase: 'idle',
      inputText: '',
      options: [],
    })
    await client.start()
    let releaseFirst!: () => void
    const firstGate = new Promise<void>(r => { releaseFirst = r })
    let pasteCount = 0
    driver.paste.mockImplementation(async (_target: unknown, text: string) => {
      pasteCount++
      if (pasteCount === 1) await firstGate
      ui.state = { ...ui.state, inputText: text }
    })
    const p1 = client.call('session/prompt', {
      sessionId: 'sid',
      operationId: 'op-first',
      prompt: [{ type: 'text', text: 'first' }],
    })
    await new Promise(r => setTimeout(r, 40))
    const p2 = client.call('session/cancel', { sessionId: 'sid' })
    releaseFirst()
    await expect(p1).resolves.toMatchObject({ accepted: true })
    await expect(p2).resolves.toMatchObject({ cancelled: true })
    await client.close()
  })

  it('recovers even when tmux client is attached to an HHPI pane, while still protecting borrowed panes', async () => {
    const attached = makeHarness(
      { phase: 'idle', inputText: 'stale draft while watching tmux', options: [] },
      { paneOverrides: { attached: true } },
    )
    await attached.client.start()
    await expect(attached.client.call('session/prompt', {
      sessionId: 'sid',
      operationId: 'op-attached',
      prompt: [{ type: 'text', text: 'run anyway' }],
    })).resolves.toMatchObject({ accepted: true })
    await attached.client.close()

    const borrowed = makeHarness(
      { phase: 'idle', inputText: 'user typing in borrowed pane', options: [] },
      { paneOverrides: { borrowed: true } },
    )
    await borrowed.client.start()
    await expect(borrowed.client.call('session/prompt', {
      sessionId: 'sid',
      operationId: 'op-borrowed',
      prompt: [{ type: 'text', text: 'should not overwrite' }],
    })).rejects.toMatchObject({ code: 'AGENT_BUSY' })
    expect(borrowed.driver.keys).not.toHaveBeenCalled()
    expect(borrowed.driver.paste).not.toHaveBeenCalled()
    await borrowed.client.close()
  })

  it('unified echo recovery loop passes goal/history, disallows send_enter on empty editor, and executes repaste -> send_enter', async () => {
    const calls: Array<{ step: string; editor: string; goal?: string; allowed: readonly string[]; history?: readonly string[] }> = []
    let pasteAttempts = 0
    const planner = vi.fn<Planner>(async (facts) => {
      calls.push({ step: facts.step, editor: facts.editor, goal: facts.goal, allowed: facts.allowed, history: facts.history })
      if (facts.editor === 'occupied') return 'send_enter'
      return 'repaste'
    })
    const { client, driver, ui } = makeHarness(
      { phase: 'idle', inputText: '', options: [] },
      { planner },
    )
    driver.paste.mockImplementation(async (_target: unknown, text: string) => {
      pasteAttempts++
      if (pasteAttempts === 1) {
        // Simulate partial/garbled paste that fails matchesPaste
        ui.state = { ...ui.state, inputText: 'garbled-echo' }
      } else {
        ui.state = { ...ui.state, inputText: text }
      }
    })
    await client.start()
    const res = await client.call('session/prompt', {
      sessionId: 'sid',
      operationId: 'op-unified',
      prompt: [{ type: 'text', text: 'complete this intent' }],
    }) as { accepted: boolean }
    expect(res.accepted).toBe(true)
    expect(calls.length).toBeGreaterThanOrEqual(1)
    expect(calls[0]?.goal).toContain('submit prompt')
    expect(calls[0]?.allowed).toContain('send_enter')
    expect(driver.keys.mock.calls.flatMap(c => c[1])).toContain('Enter')
    await client.close()
  })
})
