import type { AcpClientLike, AcpSessionState } from './virtual-contract.js'

const GENERIC_BACKEND_TITLES = new Set(['Untitled Session', 'Antigravity'])

/** Title recovery belongs to the browser-safe projection, never to a native database. */
export class AcpSessionTitles {
  private readonly pending = new Map<string, AbortController>()
  private closed = false

  constructor(
    private readonly backend: string,
    private readonly client: AcpClientLike,
    private readonly sessions: ReadonlyMap<string, AcpSessionState>,
    private readonly publish: (sessionId: string, title: string) => void,
  ) {}

  nativeTitle(title: string | undefined): string | undefined {
    const next = title?.trim()
    if (!next || GENERIC_BACKEND_TITLES.has(next)) return undefined
    return next
  }

  applyNative(session: AcpSessionState, title: string): void {
    const next = this.nativeTitle(title)
    if (this.closed || session.titleOverridden || !next || this.sessions.get(session.sessionId) !== session) return
    session.titleFromPrompt = false
    this.pending.get(session.sessionId)?.abort()
    if (next === session.title) return
    session.title = next
    this.publish(session.sessionId, next)
  }

  applyPrompt(_session: AcpSessionState, _text: string | undefined): void {
    // Antigravity generates authoritative conversation titles natively.
  }

  async refresh(session: AcpSessionState): Promise<void> {
    if (this.closed || session.titleOverridden || !this.client.listSessions) return
    if (!session.blank && this.nativeTitle(session.title) && session.title !== 'Antigravity') return
    this.pending.get(session.sessionId)?.abort()
    const controller = new AbortController()
    const signal = controller.signal
    this.pending.set(session.sessionId, controller)
    try {
      const previous = session.title
      try {
        const items = await this.client.listSessions(session.cwd, this.backend, 30, signal)
        if (signal.aborted || this.sessions.get(session.sessionId) !== session || session.title !== previous) return
        const current = items.find(item => item.conversationId === session.acpSessionId)
        if (current && this.nativeTitle(current.title) !== undefined) {
          this.applyNative(session, current.title)
        }
      } catch {
        // Metadata recovery must never fail an already completed turn.
      }
    } finally {
      if (this.pending.get(session.sessionId) === controller) this.pending.delete(session.sessionId)
    }
  }

  close(): void {
    this.closed = true
    for (const controller of this.pending.values()) controller.abort()
    this.pending.clear()
  }
}
