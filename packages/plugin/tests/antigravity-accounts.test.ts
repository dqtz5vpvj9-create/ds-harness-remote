import { existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { readAgyUsage } from '../src/acp/adapters/antigravity/usage.js'
import { AgyAccounts } from '../src/acp/adapters/antigravity/accounts.js'

const roots: string[] = []
afterEach(() => { for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true }) })

function fixture() {
  const root = mkdtempSync(join(tmpdir(), 'agy-accounts-'))
  roots.push(root)
  const home = join(root, 'home')
  const dir = join(root, 'state')
  const store = join(home, '.gemini', 'antigravity-cli', 'antigravity-oauth-token')
  mkdirSync(join(home, '.gemini', 'antigravity-cli'), { recursive: true })
  const token = (email: string, access: string) => JSON.stringify({ token: { access_token: access, refresh_token: `r-${email}` }, auth_method: 'consumer', id_token_email: email })
  const login = (email: string, access = 'a1') => writeFileSync(store, token(email, access))
  const storeEmail = () => JSON.parse(readFileSync(store, 'utf8')).id_token_email as string
  return { accounts: new AgyAccounts(home, dir), login, store, storeEmail, dir }
}

describe('per-conversation Antigravity accounts', () => {
  it('reports unsupported without a file credential and runs launches unchanged', async () => {
    const root = mkdtempSync(join(tmpdir(), 'agy-accounts-none-'))
    roots.push(root)
    const accounts = new AgyAccounts(join(root, 'home'), join(root, 'state'))
    expect(accounts.state('c1')).toMatchObject({ supported: false, accounts: [], effectiveEmail: null })
    await expect(accounts.withAccount('a@x.com', async effective => effective)).resolves.toBeUndefined()
    expect(() => accounts.select('a@x.com')).toThrow(/switchable/)
  })

  it('keeps the newest token of every account that ever reached the store', () => {
    const f = fixture()
    f.login('a@x.com', 'old')
    f.accounts.capture()
    f.login('b@x.com')
    f.accounts.capture()
    f.login('a@x.com', 'new')
    f.accounts.capture()
    expect(f.accounts.accounts()).toEqual(['a@x.com', 'b@x.com'])
    expect(JSON.parse(readFileSync(join(f.dir, 'a@x.com.json'), 'utf8')).token.access_token).toBe('new')
  })

  it('places a conversation account in the store only while its launch runs, and preserves the other account', async () => {
    const f = fixture()
    f.login('a@x.com'); f.accounts.capture()
    f.login('b@x.com'); f.accounts.capture()
    f.accounts.select('b@x.com')
    f.accounts.select('a@x.com', 'mine')
    expect(f.accounts.preferred('mine')).toBe('a@x.com')
    expect(f.accounts.preferred('other')).toBe('b@x.com')
    // Another process refreshed B into the store meanwhile.
    f.login('b@x.com', 'refreshed')
    const seen = await f.accounts.withAccount(f.accounts.preferred('mine'), async effective => [effective, f.storeEmail()])
    expect(seen).toEqual(['a@x.com', 'a@x.com'])
    expect(JSON.parse(readFileSync(join(f.dir, 'b@x.com.json'), 'utf8')).token.access_token).toBe('refreshed')
  })

  it('serializes launches so one cannot swap the store under another', async () => {
    const f = fixture()
    f.login('a@x.com'); f.accounts.capture()
    f.login('b@x.com'); f.accounts.capture()
    const order: string[] = []
    let release!: () => void
    const first = f.accounts.withAccount('a@x.com', async () => {
      order.push('a:start')
      await new Promise<void>(resolve => { release = resolve })
      order.push(`a:end:${f.storeEmail()}`)
    })
    const second = f.accounts.withAccount('b@x.com', async () => { order.push(`b:${f.storeEmail()}`) })
    await new Promise(resolve => setTimeout(resolve, 10))
    release()
    await Promise.all([first, second])
    expect(order).toEqual(['a:start', 'a:end:a@x.com', 'b:b@x.com'])
  })

  it('ignores choices without a saved sign-in and lets a conversation fall back to the default', () => {
    const f = fixture()
    f.login('a@x.com'); f.accounts.capture()
    expect(() => f.accounts.select('missing@x.com', 'c1')).toThrow(/no saved sign-in/)
    f.accounts.select('a@x.com', 'c1')
    f.accounts.select(null, 'c1')
    expect(f.accounts.state('c1')).toMatchObject({ sessionEmail: null, defaultEmail: null, effectiveEmail: 'a@x.com', storeEmail: 'a@x.com' })
  })

  it('restores a binding for the same native process after the host restarts', () => {
    const f = fixture()
    f.login('a@x.com')
    f.accounts.capture()
    const pane = { id: '%3', pid: 133 }
    expect(f.accounts.paneAccount('c1', pane)).toBeUndefined()
    f.accounts.select('a@x.com', 'c1')
    expect(f.accounts.paneAccount('c1', pane)).toBeNull()
    f.accounts.recordLaunch('c1', pane, 'a@x.com')
    const restored = new AgyAccounts(join(roots[0]!, 'home'), f.dir)
    expect(restored.paneAccount('c1', pane)).toBe('a@x.com')
    expect(restored.paneAccount('c1', { ...pane, pid: 144 })).toBeNull()
    restored.forgetPane('c1')
    expect(f.accounts.paneAccount('c1', pane)).toBeUndefined()
  })

  it('reads a separate CLI profile for each login without changing the shared sign-in', async () => {
    const f = fixture()
    f.login('a@x.com'); f.accounts.capture()
    f.login('b@x.com'); f.accounts.capture()
    const homes = new Set<string>()
    const query = (email: string) => readAgyUsage('isolated-cli', {
      force: true, account: { accounts: f.accounts, email },
      run: async (_, args, env) => {
        expect(f.storeEmail()).toBe('b@x.com')
        const home = env!.HOME!
        expect(env!.USERPROFILE).toBe(home)
        homes.add(home)
        const actual = JSON.parse(readFileSync(join(home, '.gemini', 'antigravity-cli', 'antigravity-oauth-token'), 'utf8')).id_token_email
        expect(actual).toBe(email)
        if (args[0] === 'login') return 'Logged in as ' + actual
        return JSON.stringify({ command: { data: { groups: [{ name:'Gemini', buckets: [
          { name:'Weekly', window:'weekly', id:'gemini-weekly', remaining_fraction: actual==='a@x.com' ? 0.9 : 0 },
        ] }] } } })
      },
    })
    const rows = await Promise.all(['a@x.com','b@x.com'].map(query))
    expect(rows.map(r => r.groups[0]!.buckets[0]!.remainingFraction)).toEqual([.9,0])
    expect(homes.size).toBe(2)
    for (const home of homes) expect(existsSync(home)).toBe(false)
    expect(f.storeEmail()).toBe('b@x.com')
  })

  it('rejects a different CLI identity and removes the temporary profile on failure', async () => {
    const f = fixture()
    f.login('a@x.com'); f.accounts.capture()
    let home = ''
    await expect(readAgyUsage('mismatched-cli', {
      account: { accounts: f.accounts, email: 'a@x.com' },
      run: async (_, args, env) => {
        home = env!.HOME!
        return args[0] === 'login' ? 'Logged in as aa@x.com' : ''
      },
    })).rejects.toThrow(/login mismatch/i)
    expect(home).not.toBe('')
    expect(existsSync(home)).toBe(false)
  })
})
