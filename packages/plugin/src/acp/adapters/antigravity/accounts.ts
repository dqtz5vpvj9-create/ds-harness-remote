import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, readdirSync, renameSync, statSync, writeSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'

/**
 * Per-conversation Antigravity accounts.
 *
 * agy keeps exactly one credential per store and reads it once at process
 * start; every running process later refreshes its own token and writes it
 * back (last writer wins). A conversation therefore keeps the account it was
 * launched with, and a new launch takes whatever the store holds at that
 * moment. HHPI keeps one snapshot per account and, while holding a launch
 * lock, places the conversation's chosen account in the store before agy
 * starts. Snapshots are refreshed whenever any process rewrites the store, so
 * they keep the newest token of each account.
 *
 * Only the file store (`antigravity-oauth-token`, used when agy runs with the
 * keyring bypassed) can be switched; without it the feature reports
 * unsupported and launches behave as before.
 */

const EMAIL = /^[^\s@/\\]+@[^\s@/\\]+\.[^\s@/\\]+$/

export interface AgyAccountsState {
  supported: boolean
  accounts: string[]
  defaultEmail: string | null
  sessionEmail: string | null
  effectiveEmail: string | null
  storeEmail: string | null
}

interface LaunchBinding { paneId: string; pid: number; email: string }
interface Prefs { default?: string; sessions: Record<string, string>; panes?: Record<string, LaunchBinding | null> }

function stateDir(home: string): string {
  if (process.platform === 'win32') return join(process.env.LOCALAPPDATA || join(home, 'AppData', 'Local'), 'hhpi', 'agy-accounts')
  return join(process.env.XDG_STATE_HOME || join(home, '.local', 'state'), 'hhpi', 'agy-accounts')
}

function atomicWrite(path: string, data: Buffer | string): void {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
  const tmp = `${path}.${process.pid}.${Date.now()}.tmp`
  const fd = openSync(tmp, 'w', 0o600)
  try { writeSync(fd, typeof data === 'string' ? Buffer.from(data, 'utf8') : data); fsyncSync(fd) } finally { closeSync(fd) }
  renameSync(tmp, path)
}

export class AgyAccounts {
  private chain: Promise<unknown> = Promise.resolve()
  private lastStamp = ''
  private cachedPrefs?: { stamp: string; value: Prefs }

  constructor(private readonly home = homedir(), private readonly dir = stateDir(home)) {}

  get storePath(): string { return join(this.home, '.gemini', 'antigravity-cli', 'antigravity-oauth-token') }
  private get prefsPath(): string { return join(this.dir, 'prefs.json') }
  private snapshotPath(email: string): string { return join(this.dir, `${email}.json`) }

  supported(): boolean { return existsSync(this.storePath) }

  private parse(raw: Buffer): string | undefined {
    try {
      const value = JSON.parse(raw.toString('utf8')) as { id_token_email?: unknown; token?: { refresh_token?: unknown } }
      const email = typeof value.id_token_email === 'string' ? value.id_token_email.trim() : ''
      return EMAIL.test(email) && typeof value.token?.refresh_token === 'string' && value.token.refresh_token ? email : undefined
    } catch { return undefined }
  }

  /** Saves the store's current account as a snapshot when the store changed. Returns its email. */
  capture(): string | undefined {
    let raw: Buffer
    let stamp: string
    try {
      const st = statSync(this.storePath)
      stamp = `${st.ino}:${st.mtimeMs}:${st.size}`
      raw = readFileSync(this.storePath)
    } catch { return undefined }
    const email = this.parse(raw)
    if (email && stamp !== this.lastStamp) atomicWrite(this.snapshotPath(email), raw)
    this.lastStamp = stamp
    return email
  }

  accounts(): string[] {
    try {
      return readdirSync(this.dir)
        .filter(name => name.endsWith('.json') && name !== 'prefs.json')
        .map(name => name.slice(0, -'.json'.length))
        .filter(email => EMAIL.test(email))
        .sort()
    } catch { return [] }
  }

  private prefs(): Prefs {
    try {
      const st = statSync(this.prefsPath)
      const stamp = `${st.ino}:${st.mtimeMs}:${st.size}`
      if (this.cachedPrefs?.stamp === stamp) return this.cachedPrefs.value
      const value = JSON.parse(readFileSync(this.prefsPath, 'utf8')) as Partial<Prefs>
      const sessions: Record<string, string> = {}
      for (const [id, email] of Object.entries(value.sessions ?? {})) if (typeof email === 'string' && EMAIL.test(email)) sessions[id] = email
      const prefs = { ...(typeof value.default === 'string' && EMAIL.test(value.default) ? { default: value.default } : {}), sessions,
        ...(value.panes && typeof value.panes === 'object' && !Array.isArray(value.panes) ? { panes: value.panes } : {}) }
      this.cachedPrefs = { stamp, value: prefs }
      return prefs
    } catch { return { sessions: {} } }
  }

  /** The account a conversation should run with, if a usable snapshot exists. */
  preferred(sessionId?: string): string | undefined {
    const prefs = this.prefs()
    const want = (sessionId ? prefs.sessions[sessionId] : undefined) ?? prefs.default
    return want && this.accounts().includes(want) ? want : undefined
  }

  /** A null binding marks a requested switch on a pane whose launch predates tracking. */
  paneAccount(id: string, pane: { id: string; pid: number }): string | null | undefined {
    const bindings = this.prefs().panes
    if (!bindings || !Object.hasOwn(bindings, id)) return undefined
    const bound = bindings[id]
    return bound && bound.paneId === pane.id && bound.pid === pane.pid && EMAIL.test(bound.email) ? bound.email : null
  }

  recordLaunch(id: string, pane: { id: string; pid: number }, email: string): void {
    const current = this.prefs()
    const prefs = { ...current, panes: { ...current.panes, [id]: { paneId: pane.id, pid: pane.pid, email } } }
    atomicWrite(this.prefsPath, JSON.stringify(prefs, null, 2))
  }

  forgetPane(id: string): void {
    const prefs = this.prefs()
    if (!prefs.panes || !Object.hasOwn(prefs.panes, id)) return
    const panes = { ...prefs.panes }
    delete panes[id]
    atomicWrite(this.prefsPath, JSON.stringify({ ...prefs, panes }, null, 2))
  }

  state(sessionId?: string): AgyAccountsState {
    const supported = this.supported()
    const storeEmail = supported ? this.capture() ?? null : null
    const prefs = this.prefs()
    const sessionEmail = sessionId ? prefs.sessions[sessionId] ?? null : null
    return {
      supported,
      accounts: this.accounts(),
      defaultEmail: prefs.default ?? null,
      sessionEmail,
      effectiveEmail: this.preferred(sessionId) ?? storeEmail,
      storeEmail,
    }
  }

  /** Chooses the account for one conversation, or the default for conversations without a choice. */
  select(email: string | null, sessionId?: string): AgyAccountsState {
    if (!this.supported()) throw new Error('This host does not keep a switchable Antigravity credential.')
    if (email !== null && !this.accounts().includes(email)) throw new Error('This account has no saved sign-in on this host.')
    const prefs = structuredClone(this.prefs())
    if (sessionId) {
      prefs.panes ??= {}
      prefs.panes[sessionId] ??= null
      if (email === null) delete prefs.sessions[sessionId]
      else prefs.sessions[sessionId] = email
    } else if (email === null) delete prefs.default
    else prefs.default = email
    atomicWrite(this.prefsPath, JSON.stringify(prefs, null, 2))
    return this.state(sessionId)
  }

  /**
   * Runs `fn` while the store holds `email` (when a snapshot exists). Calls are
   * serialized so one launch cannot swap the store under another. `fn` receives
   * the account agy will read.
   */
  withAccount<T>(email: string | undefined, fn: (effective: string | undefined) => Promise<T>, signal?: AbortSignal): Promise<T> {
    const run = async () => {
      signal?.throwIfAborted()
      if (!this.supported()) return fn(undefined)
      const current = this.capture()
      if (!email || email === current || !this.accounts().includes(email)) return fn(current)
      atomicWrite(this.storePath, readFileSync(this.snapshotPath(email)))
      this.capture()
      return fn(email)
    }
    const next = this.chain.then(run, run)
    this.chain = next.catch(() => undefined)
    return next
  }
}

let shared: AgyAccounts | undefined
export function sharedAgyAccounts(): AgyAccounts {
  shared ??= new AgyAccounts()
  return shared
}
