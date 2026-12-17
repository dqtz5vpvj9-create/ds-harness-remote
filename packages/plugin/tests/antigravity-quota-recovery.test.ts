import { afterEach, describe, expect, it, vi } from 'vitest'
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { AntigravityTmuxClient } from '../src/acp/adapters/antigravity-tmux/antigravity-tmux-client.js'
import { AgyAccounts } from '../src/acp/adapters/antigravity/accounts.js'
import { parseAgyModels } from '../src/acp/adapters/antigravity/models.js'
import type { readAgyUsage } from '../src/acp/adapters/antigravity/usage.js'
import type { ScreenState, PaneInfo, VerifiedPaneTarget } from '../src/acp/adapters/antigravity-tmux/types.js'

const from = 'primary@example.test', to = 'backup@example.test'
const clients: AntigravityTmuxClient[] = []
const roots: string[] = []
afterEach(async () => {
  for (const c of clients.splice(0)) await c.close()
  for (const dir of roots.splice(0)) rmSync(dir, { recursive: true, force: true })
  vi.useRealTimers()
})

async function setup() {
  const home = mkdtempSync(join(tmpdir(), 'quota-'))
  roots.push(home)
  const state = join(home, 'prefs')
  const account = new AgyAccounts(home, state)
  mkdirSync(dirname(account.storePath), { recursive: true })
  for (const email of [to, from]) {
    writeFileSync(account.storePath, JSON.stringify({ id_token_email: email, token: { refresh_token: 'fixture' } }))
    account.capture()
  }
  const original = { id: '%9', windowId: '@2', pid: 51, attached: true, alternate: true, dead: false,
    width: 100, height: 32, cursorX: 2, cursorY: 24 }
  account.recordLaunch('sid', original, from)
  account.setFallback('sid', to)
  const accounts = new AgyAccounts(home, state)
  const idle: ScreenState = { phase: 'idle', inputText: '', mode: 'auto', options: [], model: 'Gemini Carbon', effort: 'high' }
  let pane: PaneInfo | undefined = original
  const ui = { screen: { ...idle, inputIssue: 'quota_exhausted' } as ScreenState, input: 'user1', quota: 1, primary: 0, stale: false }
  const driver = {
    find: vi.fn(async () => pane),
    ensure: vi.fn(async (_id: string, _args: unknown) => {
      expect(accounts.capture()).toBe(accounts.preferred('sid'))
      ui.screen = idle
      return pane = { ...original, id: '%10', pid: 77 }
    }),
    close: vi.fn(async () => { pane = undefined }),
    resize: vi.fn(async () => {}),
    capture: vi.fn(async () => ({ pane: pane!, text: JSON.stringify(ui.screen) })),
    paste: vi.fn(async (_target: VerifiedPaneTarget, text: string) => { ui.screen = { ...idle, phase: 'unknown', inputText: text } }),
    keys: vi.fn(async () => { ui.screen = { ...idle, phase: 'running' }; ui.input = 'continue' }),
  }
  const readUsage: typeof readAgyUsage = async (_, opts) => {
    const email = opts?.account?.email
    if (ui.stale) ui.input = 'user2'
    return { provider: 'antigravity', fetchedAt: new Date().toISOString(), account: email, groups: [{
      name: 'Gemini', buckets: ['weekly','5h'].map(window => ({ window, name: window, id: 'gemini-' + window,
        remainingFraction: window === '5h' ? 1 : email === from ? ui.primary : ui.quota, usedPercent: 0 })),
    }] }
  }
  const client = new AntigravityTmuxClient('test', undefined, {
    accounts, driver, readUsage, confirmMs: 10, readInputIdentity: () => ui.input,
    readModels: async () => parseAgyModels('gemini-carbon-high\tGemini Carbon (High)'),
    resolveSession: async id => ({ conversationId: id, source: 'cli', title: '', cwd: home, createdAt: 1, updatedAt: 1 }),
    ownsConversation: async () => true, parse: capture => JSON.parse(capture.text),
  })
  clients.push(client)
  await client.start()
  return { driver, accounts, ui, original, poll: () => client['poll']('sid') }
}

describe('source-owned quota continuation', () => {
  it('recovers a persisted plan with an attached terminal, no phone, the same model and one continuation', async () => {
    const { accounts, driver, poll } = await setup()
    expect(accounts.monitoredSessions()).toEqual(['sid'])
    await poll()
    expect(driver.close).toHaveBeenCalledOnce()
    expect(driver.ensure).toHaveBeenCalledWith('sid', expect.objectContaining({ args: ['--model','gemini-carbon-high','--effort','high','--mode','auto','--conversation','sid'] }))
    expect(driver.keys).toHaveBeenCalledWith(expect.objectContaining({ pid: 77 }), ['Enter'])
    expect(accounts.state('sid')).toMatchObject({ recoveryStatus: 'armed', effectiveEmail: to, fallbackEmail: from })
    expect(accounts.state().effectiveEmail).toBe(from)
    await poll()
    expect(driver.keys).toHaveBeenCalledOnce()
  })
  it('rotates back on a later exhaustion and keeps the same pair armed', async () => {
    const { accounts, driver, ui, poll } = await setup()
    const first = accounts.plan('sid')!
    await poll()
    expect(accounts.plan('sid')!.key).not.toBe(first.key)
    ui.primary = 0.7
    ui.quota = 0
    ui.input = 'next'
    ui.screen = { ...ui.screen, phase: 'idle', inputIssue: 'quota_exhausted' }
    await poll()
    await poll()
    expect(accounts.state('sid')).toMatchObject({ recoveryStatus: 'armed', effectiveEmail: from, fallbackEmail: to })
    expect(driver.keys).toHaveBeenCalledTimes(2)
    expect(driver.close).toHaveBeenCalledTimes(2)
  })
  it('waits for backup quota and rechecks without closing a draft or acting on stale input', async () => {
    const { accounts, ui, driver, poll } = await setup()
    ui.screen.inputText = 'draft'
    await poll()
    ui.screen.inputText = ''
    ui.stale = true
    await poll()
    ui.stale = false
    ui.quota = 0
    await poll()
    expect(accounts.state('sid').recoveryStatus).toBe('waiting')
    expect(driver.close).not.toHaveBeenCalled()
    expect(driver.paste).not.toHaveBeenCalled()
  })
  it('uses the source maintenance timer without a watch or manual poll', async () => {
    vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] })
    const { accounts, driver } = await setup()
    await vi.advanceTimersByTimeAsync(750)
    await vi.waitFor(() => expect(accounts.state('sid')).toMatchObject({ recoveryStatus: 'armed', effectiveEmail: to, fallbackEmail: from }))
    expect(driver.keys).toHaveBeenCalledOnce()
  })
  it('keeps the original login if its quota resets while both accounts are exhausted', async () => {
    const { accounts, ui, poll, driver } = await setup()
    ui.quota = 0
    await poll()
    const waiting = accounts.plan('sid')!
    expect(waiting.stage).toBe('waiting')
    accounts.advance('sid', waiting, { ...waiting, retryAt: 0 })
    ui.primary = 1
    await poll()
    expect(driver.keys).toHaveBeenCalledOnce()
    expect(accounts.state('sid')).toMatchObject({ recoveryStatus: 'armed', effectiveEmail: from, fallbackEmail: to })
  })
  it('never acts on a warning or closes a pane without a terminal quota error', async () => {
    const { accounts, ui, driver, poll } = await setup()
    ui.primary = .05
    await poll()
    expect(driver.close).not.toHaveBeenCalled()
    delete ui.screen.inputIssue
    ui.primary = 0
    await poll()
    expect(driver.close).not.toHaveBeenCalled()
    expect(accounts.preferred('sid')).toBe(from)
  })
  it('cannot switch borrowed panes or apply an opt-out to another conversation', async () => {
    const { accounts, driver, original, poll } = await setup()
    driver.find.mockResolvedValueOnce({ ...original, borrowed: true })
    await poll()
    expect(() => accounts.setFallback('sid', from)).toThrow()
    accounts.setFallback('sid', null)
    await poll()
    expect(driver.close).not.toHaveBeenCalled()
  })
  it('does not retry an uncertain Enter, even on another maintenance pass', async () => {
    const { accounts, driver, poll } = await setup()
    driver.keys.mockRejectedValueOnce(new Error('transport closed'))
    await poll()
    await poll()
    expect(driver.keys).toHaveBeenCalledOnce()
    expect(accounts.state('sid').recoveryStatus).toBe('unconfirmed')
    expect(accounts.monitoredSessions()).toEqual([])
  })
})
