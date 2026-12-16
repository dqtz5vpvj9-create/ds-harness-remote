import { expect, it, vi } from 'vitest'
import { mkdir, mkdtemp, readFile, rm, stat, utimes, writeFile } from 'node:fs/promises'
import { createRequire } from 'node:module'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { antigravitySessionCwd, resolveAntigravityBlankSession } from '../src/acp/adapters/antigravity/transcript-loader.js'
import { AntigravityEngineHost } from '../src/acp/antigravity-engine-host.js'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import { SafeLogger } from '../src/logging.js'

vi.mock('node:os', async importOriginal => {
  const os = await importOriginal<typeof import('node:os')>()
  return { ...os, homedir: vi.fn(os.homedir) }
})

const temporaryDirectory = process.env.TMPDIR ?? '/mnt/cache/data-cache'

it('persists a newly created blank session before close and restores it across virtual harness restarts', async () => {
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-blank-'))
  const stateFilePath = join(directory, 'virtual-state.json')
  const client = {
    listWorkspaces: async () => [], listSessions: async () => [], loadSessionHistory: async () => [],
    createSession: vi.fn(async (cwd: string) => ({ sessionId: 'blank', cwd })),
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }
  const open = () => new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity',
    undefined, undefined, stateFilePath)
  let facade = open()
  try {
    const created = await facade.sourceCreate('/repo', new AbortController().signal)
    expect(JSON.parse(await readFile(stateFilePath, 'utf8')).sessions['acp:blank']).toMatchObject({
      cwd: '/repo', blank: true, createdAt: expect.any(Number), updatedAt: created.updatedAt,
    })
    await facade.close()
    facade = open()
    await expect(facade.sourceCatalog()).resolves.toMatchObject([{ nativeId: 'blank', cwd: '/repo', updatedAt: created.updatedAt }])
    await expect(facade.sourceSnapshot('blank')).resolves.toMatchObject({ nativeId: 'blank', cwd: '/repo', entries: [] })
    expect(client.createSession).toHaveBeenCalledTimes(1)
  } finally {
    await facade.close()
    await rm(directory, { recursive: true, force: true })
  }
})

it('reads and restores legacy blank Antigravity sessions from disk before the worker is ready', async () => {
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-legacy-blank-'))
  const fixtureHome = homedir()
  vi.mocked(homedir).mockReturnValue(directory)
  const agyDir = join(directory, '.gemini', 'antigravity-cli')
  const dbPath = join(agyDir, 'conversation_summaries.db')
  const brain = join(agyDir, 'brain')
  const stateFilePath = join(directory, 'virtual-state.json')
  const ignore = () => undefined
  const logger = new SafeLogger({ debug: ignore, info: ignore, warn: ignore, error: ignore })
  let finishStartup!: () => void
  const startupGate = new Promise<void>(resolve => { finishStartup = resolve })
  let ready = false
  const prewarmSession = vi.fn()
  const host = new AntigravityEngineHost({ enabled: true, backends: [{ id: 'antigravity', enabled: true, command: 'fixture', args: [] }] }, logger, () => ({
    start: async () => { await startupGate; ready = true }, isReady: () => ready, prewarmSession,
    call: async () => { throw new Error('Unexpected live worker call') },
    respond: async () => {}, respondError: async () => {}, onInbound: () => ignore, onUnavailable: () => ignore, close: async () => {},
  }) as never)
  const call = vi.spyOn(host, 'dispatchCall')
  const client = host.createDirectClient()
  let facade: AcpVirtualHarness | undefined
  try {
    const conversationPath = join(agyDir, 'conversations', 'legacy.db')
    await mkdir(join(agyDir, 'conversations'), { recursive: true })
    await mkdir(join(brain, 'legacy'), { recursive: true })
    await writeFile(conversationPath, '')
    await utimes(conversationPath, new Date('2026-01-01T00:00:00Z'), new Date('2026-01-01T00:00:00Z'))
    const expectedTime = Math.trunc((await stat(conversationPath)).mtimeMs)
    const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
    const db = new DatabaseSync(dbPath)
    try {
      db.exec('CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT)')
      db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)').run('legacy', '',
        JSON.stringify([pathToFileURL(directory).href, 'file:///tmp/dsh-remote-agy-images-1002']), 0, '0001-01-01 00:00:00+00:00')
    } finally { db.close() }
    await expect(antigravitySessionCwd('legacy', dbPath)).resolves.toBe(directory)
    await expect(resolveAntigravityBlankSession('legacy', brain, dbPath)).resolves.toEqual({
      conversationId: 'legacy', cwd: directory, title: 'Untitled Session', createdAt: expectedTime, updatedAt: expectedTime, source: 'cli',
    })

    const startup = host.start()
    expect(host.status().state).toBe('starting')
    const params = { sessionId: 'acp:legacy', backend: 'antigravity' }
    await expect(host.dispatchCall('dsh/sessionHistory', params)).resolves.toMatchObject({ events: [] })
    await expect(host.dispatchCall('initialize', {})).rejects.toMatchObject({
      code: 'ACP_UNAVAILABLE', message: 'Antigravity service is starting up or currently unavailable on this machine.',
    })
    const listParams = { backend: 'antigravity', path: directory }
    await expect(host.dispatchCall('dsh/sessionList', listParams)).resolves.toEqual({ items: [] })
    expect(prewarmSession).not.toHaveBeenCalled()
    await writeFile(stateFilePath, JSON.stringify({ version: 1, archivedSessionIds: [], configStore: {}, sessions: {
      'acp:legacy': { customTitle: 'Recovered legacy title' },
    } }))
    facade = new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity', undefined, undefined, stateFilePath)
    const restored = { nativeId: 'legacy', cwd: directory, title: 'Recovered legacy title', updatedAt: expectedTime }
    await expect(facade.sourceCatalog()).resolves.toMatchObject([restored])
    expect(call).toHaveBeenCalledWith('dsh/sessionResolve', params)
    await expect(facade.sourceSnapshot('legacy')).resolves.toMatchObject({ ...restored, entries: [] })
    expect(JSON.parse(await readFile(stateFilePath, 'utf8')).sessions['acp:legacy']).toMatchObject({ cwd: directory, blank: true })
    expect(ready).toBe(false)
    finishStartup()
    await startup
    await expect(host.dispatchCall('dsh/sessionList', listParams)).resolves.toEqual({ items: [] })
    expect(prewarmSession).toHaveBeenCalledWith(directory)
  } finally {
    finishStartup()
    await facade?.close()
    await client.closeAll()
    await host.close()
    vi.mocked(homedir).mockReturnValue(fixtureHome)
    await rm(directory, { recursive: true, force: true })
  }
})

it('source discovery is read-only, source controls retain identity, and history errors remain errors', async () => {
  const createSession = vi.fn(async (cwd: string) => ({ sessionId: 'new-session', cwd }))
  const loadSessionHistory = vi.fn(async () => [{ type: 'event', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } }])
  const sessionModels = vi.fn(async () => ({ current: { provider: 'antigravity', model: 'flash' }, routable: true,
    groups: [{ id: 'antigravity', name: 'Antigravity', models: [{ id: 'flash', name: 'Flash' }] }], failures: [] }))
  const client = { createSession, loadSessionHistory, sessionModels,
    listWorkspaces: async () => [{ path: '/repo' }, { path: '/empty' }],
    listSessions: async (cwd: string) => cwd === '/repo' ? [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }] : [],
    prompt: async () => ({ accepted: true }), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }
  const facade = new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try {
    expect(await facade.sourceCatalog()).toMatchObject([{ nativeId: 'original', cwd: '/repo' }])
    expect(createSession).not.toHaveBeenCalled()
    expect(await facade.sourceCall('original', 'session/models', {}, new AbortController().signal)).toMatchObject({ current: { model: 'flash' } })
    expect(sessionModels).toHaveBeenCalledWith('original', 'antigravity')
    expect(loadSessionHistory).not.toHaveBeenCalled()
    expect((await facade.sourceCreate('/empty', new AbortController().signal)).nativeId).toBe('new-session')
    expect(createSession).toHaveBeenCalledTimes(1)
    await expect(facade.sourceSnapshot('not-owned')).rejects.toMatchObject({
      code: 'SESSION_NOT_FOUND', message: 'This conversation could not be found on the machine.',
    })
  } finally { await facade.close() }
  loadSessionHistory.mockRejectedValue(new Error('HISTORY_UNAVAILABLE'))
  const failed = new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try { await expect(failed.sourceSnapshot('original')).rejects.toThrow('HISTORY_UNAVAILABLE') }
  finally { await failed.close() }
})

it.each([3, 4])('keeps known sessions after %i consecutive incomplete catalog reads', async failures => {
  const incomplete = Object.assign(new Error('Transcript is being written'), { code: 'HISTORY_INCOMPLETE' })
  const listSessions = vi.fn(async () => [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }])
  const facade = new AcpVirtualHarness({
    listSessions, listWorkspaces: async () => [{ path: '/repo' }],
    createSession: async (cwd: string) => ({ sessionId: 'new', cwd }),
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try {
    await expect(facade.sourceCatalog()).resolves.toMatchObject([{ nativeId: 'original', title: 'Original' }])
    listSessions.mockClear()
    for (let i = 0; i < failures; i++) listSessions.mockRejectedValueOnce(incomplete)
    listSessions.mockResolvedValueOnce([{ conversationId: 'original', title: 'Updated', createdAt: 1, updatedAt: 3 }])
    await expect(facade.sourceCatalog()).resolves.toMatchObject([{ nativeId: 'original', title: failures === 3 ? 'Updated' : 'Original' }])
    expect(listSessions).toHaveBeenCalledTimes(4)
  } finally { await facade.close() }
})

it('model calls do not hydrate history or expose an unknown host selection', async () => {
  const loadSessionHistory = vi.fn(async () => { throw new Error('history should not be loaded') })
  const sessionModels = vi.fn(async () => ({ current: { provider: 'antigravity', model: 'host-settings' }, routable: true,
    groups: [{ id: 'antigravity', name: 'Antigravity', models: [{ id: 'flash', name: 'Flash' }] }], failures: [] }))
  const selectModel = vi.fn(async (_id: string, _backend: string, selection: { provider: string; model: string }) => selection)
  const facade = new AcpVirtualHarness({ loadSessionHistory, sessionModels, selectModel, createSession: async (cwd: string) => ({ sessionId: 'new', cwd }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }],
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  const clone = vi.spyOn(globalThis, 'structuredClone')
  try {
    await facade.sourceCall('original', 'session/models', {}, new AbortController().signal)
    expect(loadSessionHistory).not.toHaveBeenCalled()
    expect(clone).not.toHaveBeenCalled()
    expect((await facade.sourceCatalog())[0]?.selection).toBeUndefined()
    await facade.sourceCall('original', 'session/selectModel', { provider: 'antigravity', model: 'flash' }, new AbortController().signal)
    expect(loadSessionHistory).not.toHaveBeenCalled()
    expect((await facade.sourceCatalog())[0]?.selection).toMatchObject({ model: 'flash' })
    await expect(facade.sourceCall('missing', 'session/models', {}, new AbortController().signal)).rejects.toMatchObject({ code: 'SESSION_NOT_FOUND' })
  } finally { clone.mockRestore(); await facade.close() }
})

it('caps large catalogs and discovers workspaces with bounded concurrency', async () => {
  let active = 0, maximum = 0
  const facade = new AcpVirtualHarness({
    createSession: async (cwd: string) => ({ sessionId: 'new', cwd }),
    listWorkspaces: async () => Array.from({ length: 6 }, (_, i) => ({ path: `/repo${i}` })),
    listSessions: async (cwd: string) => {
      active++; maximum = Math.max(maximum, active)
      await new Promise(resolve => setTimeout(resolve, 5))
      active--
      return cwd === '/repo0' ? Array.from({ length: 10001 }, (_, i) => ({ conversationId: `id${i}`, title: `Session ${i}`, createdAt: i, updatedAt: i })) : []
    },
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    listDirectory: async () => ({}), openStream: async () => ({ close: async () => undefined }),
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try {
    const sessions = await facade.sourceCatalog()
    expect(sessions).toHaveLength(10000)
    expect(maximum).toBe(4)
  } finally { await facade.close() }
}, 30000)

it.each(['drain', 'cancel', 'failed', 'dispatch rejection', 'close'] as const)(
  'keeps source prompt receipts on their own turns on %s', async scenario => {
    let opens = 0
    let receive!: (frame: AgentAcpFrameData) => void
    const loadSessionHistory = vi.fn(async () => [])
    const prompt = vi.fn(async (_id: string, text: string) => {
      if (scenario === 'dispatch rejection' && text === 'two') throw new Error('RPC closed')
      return { accepted: true }
    })
    const facade = new AcpVirtualHarness({
      prompt, loadSessionHistory,
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'original', title: 'Original', createdAt: 1, updatedAt: 2 }],
      createSession: async (cwd: string) => ({ sessionId: 'original', cwd }),
      cancel: async () => ({}), respond: async () => ({}), listDirectory: async () => ({}),
      openStream: async (_id, handler) => { opens++; receive = handler; return { close: async () => undefined } },
    }, { deviceId: 'host', name: 'Host' }, 'antigravity')
    const signal = new AbortController().signal
    const snapshot = () => facade.sourceSnapshot('original')
    const update = (value: Record<string, unknown>) => receive({
      streamId: 'test', frame: { method: 'session/update', params: { sessionId: 'original', update: value } },
    })
    const eventStream = await facade.open('$events', {}, signal)
    const statuses = (async () => {
      const values: boolean[] = []
      for await (const frame of eventStream) {
        const event = frame as { event?: string; args?: [string, boolean] }
        if (event.event === 'api-session/status' && event.args) values.push(event.args[1])
      }
      return values
    })()
    const send = (text: string, requestId: string) => facade.sourceCall('original', 'session/prompt',
      { requestId, content: [{ type: 'text', text }] }, signal)
    const finish = () => update({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })
    const order = (entries: Awaited<ReturnType<typeof snapshot>>['entries']) => entries.map(({ event }) => {
      const data = event.data as { turn?: number; source?: { rpcId?: string } }
      return [event.type, data.source?.rpcId ?? data.turn]
    })
    try {
      expect(await send('one', 'req-1')).toEqual({ accepted: true })
      const request = { address: { kind: 'session', sessionId: 'acp:original' } }
      const views = await Promise.all([1, 2].map(() => facade.open('session/follow', { args: { request } }, signal)))
      expect(opens).toBe(1)
      const readers = views.map(view => view[Symbol.asyncIterator]())
      for (const reader of readers) expect((await reader.next()).value).toMatchObject({ type: 'snapshot' })
      update({ sessionUpdate: 'agent_thought_chunk', text: 'planning' })
      for (const reader of readers) expect((await reader.next()).value).toMatchObject({ type: 'assistant-stream', frame: { type: 'start' } })
      update({ sessionUpdate: 'agent_message_chunk', text: 'reply one' })
      loadSessionHistory.mockClear()
      expect(await send('two', 'req-2')).toEqual({ accepted: true, queued: true })
      expect(await send('three', 'req-3')).toEqual({ accepted: true, queued: true })
      update({ sessionUpdate: 'tool_call', toolCallId: 'call', status: 'in_progress' })
      const first = await snapshot()
      expect(order(first.entries)).toEqual([['turn/start', 1], ['step/start', 1], ['user/message', 'req-1'], ['assistant/message', 1], ['tool/call', 1]])
      expect(first.entries.find(row => row.event.type === 'assistant/message')?.event.data).toMatchObject({
        message: { content: [{ type: 'reasoning', text: 'planning' }, { type: 'text', text: 'reply one' }] },
      })
      expect(first.running).toBe(true)
      expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one'])

      if (scenario === 'cancel') await facade.sourceCall('original', 'session/cancel', {}, signal)
      if (scenario === 'close') await facade.close()
      if (scenario === 'failed') update({ sessionUpdate: 'prompt_failed' })
      else finish()

      if (scenario === 'drain') {
        const second = await snapshot()
        expect(second.running).toBe(true)
        expect(order(second.entries.slice(first.entries.length))).toEqual([
          ['tool/result', 1], ['step/end', 1], ['turn/end', 1], ['turn/start', 2], ['step/start', 2], ['user/message', 'req-2'],
        ])
        expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one', 'two'])
        finish()
        const third = await snapshot()
        expect(third.running).toBe(true)
        expect(order(third.entries.slice(second.entries.length))).toEqual([
          ['step/end', 2], ['turn/end', 2], ['turn/start', 3], ['step/start', 3], ['user/message', 'req-3'],
        ])
        expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one', 'two', 'three'])
        finish()
      } else if (scenario === 'dispatch rejection') {
        await vi.waitFor(async () => expect((await facade.sourceMetadata('original'))?.running).toBe(false))
        expect(prompt.mock.calls.map(([, text]) => text)).toEqual(['one', 'two'])
      } else {
        expect(prompt).toHaveBeenCalledTimes(1)
      }
      expect(loadSessionHistory).not.toHaveBeenCalled()
      if (scenario !== 'close') expect((await facade.sourceMetadata('original'))?.running).toBe(false)
    } finally { await facade.close() }
    if (scenario === 'drain' || scenario === 'dispatch rejection') expect(await statuses).toEqual([true, false])
  },
)

it.each(['success', 'prompt_failed', 'rejected dispatch'] as const)(
  'binds durable operationId strictly to explicit native user anchors without text-matching anonymous CLI echoes after %s', async scenario => {
    let receive!: (frame: AgentAcpFrameData) => void
    const diskUser = (seq: number, id: string, text: string, rpcId?: string) => Object.freeze({ type: 'event' as const, event: Object.freeze({
      seq, type: 'user/message', time: 99, data: Object.freeze({
        id,
        role: 'user',
        content: [{ type: 'text', text }],
        source: Object.freeze(rpcId ? { kind: 'user', rpcId } : { kind: 'user' }),
      }),
    }) })
    const rows = [diskUser(0, 'step:0', 'same')]
    const facade = new AcpVirtualHarness({
      loadSessionHistory: async () => rows.slice(), createSession: async () => ({ sessionId: 's' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 's', title: 'Test', createdAt: 1, updatedAt: 2 }],
      prompt: async () => { if (scenario === 'rejected dispatch') throw new Error('dispatch failed'); return {} },
      cancel: async () => ({}), respond: async () => ({}), listDirectory: async () => ({}),
      openStream: async (_id, handler) => { receive = handler; return { close: async () => {} } },
    }, { deviceId: 'host', name: 'Host' }, 'antigravity')
    const snapshot = () => facade.sourceSnapshot('s')
    const ids = (entries: Awaited<ReturnType<typeof snapshot>>['entries']) => entries.filter(row => row.event.type === 'user/message')
      .map(row => (row.event.data as { source: { rpcId?: string } }).source.rpcId)
    const send = (requestId: string) => facade.sourceCall('s', 'session/prompt',
      { requestId, content: [{ type: 'text', text: ' same ' }] }, new AbortController().signal)
    const end = (sessionUpdate: string) => receive({ streamId: 'test', frame: { method: 'session/update',
      params: { sessionId: 's', update: { sessionUpdate, message: 'failed upstream' } } } })
    try {
      await snapshot()
      if (scenario === 'rejected dispatch') await expect(send('first')).rejects.toThrow('dispatch failed')
      else { await send('first'); end(scenario === 'success' ? 'prompt_completed' : 'prompt_failed') }
      if (scenario === 'success') {
        expect(ids((await snapshot()).entries)).toEqual([undefined])
        await send('second')
        end('prompt_completed')
        // Explicit native `operation_id` / durable anchor binding restores exact rpcId, while an anonymous CLI prompt with identical text stays anonymous!
        rows.push(diskUser(1, 'step:1', 'same', 'first'), diskUser(2, 'step:2', 'same'))
        for (let i = 0; i < 2; i++) expect(ids((await snapshot()).entries)).toEqual([undefined, 'first', undefined])
      } else if (scenario === 'rejected dispatch') {
        // Pre-dispatch rejection never wrote a user turn; anonymous CLI prompt with identical text MUST NOT steal 'first'!
        rows.push(diskUser(1, 'step:1', 'same'))
        expect(ids((await snapshot()).entries)).toEqual([undefined, undefined])
      } else {
        for (let i = 0; i < 2; i++) {
          const result = await snapshot()
          expect(result.running).toBe(false)
          expect(ids(result.entries)).toEqual([undefined, 'first'])
          expect(result.entries.at(-1)?.event).toMatchObject({ type: 'turn/end', data: { reason: { kind: 'error' } } })
        }
        // Unverified anonymous disk user message with identical text stays anonymous when no explicit native anchor bound 'first'!
        rows.push(diskUser(1, 'step:99', 'same'))
        expect(ids((await snapshot()).entries)).toContain(undefined)
      }
    } finally { await facade.close() }
  })

it('migrates legacy receipts into normalized WAL rows and restores them without the JSON mirror', async () => {
  const { AcpDurableStateStore } = await import('../src/acp/virtual-state-machine.js')
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-ledger-'))
  const path = join(directory, 'virtual-state.json')
  const sid = 'acp:migration'
  const session = {
    cwd: directory, updatedAt: 42,
    interruptedTurns: [1], turnEndOverrides: { 2: { kind: 'error', error: { code: 'E503', message: 'busy' } } },
    settledTurnReceipts: { 3: { outcome: {kind: 'completed'}, completed: true } },
    deferredBrokerTerminalKind: 'aborted',
  }
  try {
    await writeFile(path, JSON.stringify({sessions:{[sid]:session}, archivedSessionIds:[sid], configStore:{mode:'plan'}}))
    const store = new AcpDurableStateStore(path)
    try {
      const state = store.load()
      expect(state.sessions[sid]).toMatchObject({turnOutcomes:{0:{kind:'aborted'},
        1:{kind:'interrupted'}, 2:{reason:session.turnEndOverrides[2]}, 3:{kind:'completed', completed:true},
      }})
      store.save(state)
      const mirror = JSON.parse(await readFile(path, 'utf8'))
      expect(mirror.configStore).toEqual({mode:'plan'})
      expect(mirror.sessions[sid]).toEqual(state.sessions[sid])
      const {DatabaseSync} = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
      const db = new DatabaseSync(path + '.sqlite', {readOnly:true})
      try {
        expect(db.prepare('PRAGMA journal_mode').get()?.journal_mode).toBe('wal')
        expect(db.prepare('SELECT turn,kind FROM acp_turn_outcomes ORDER BY turn').all()).toEqual([
          {turn:0, kind:'aborted'}, {turn:1, kind:'interrupted'}, {turn:2, kind:'error'}, {turn:3, kind:'completed'},
        ])
        expect(JSON.parse(String(db.prepare('SELECT state_json FROM acp_sessions').get()?.state_json))).toEqual({
          cwd:directory, updatedAt:42,
        })
      } finally { db.close() }
      // An external writer may still use the legacy JSON format after the first migration.
      await writeFile(path, JSON.stringify({...mirror, sessions:{[sid]:{...session, interruptedTurns:[1, 4]}}}))
      const newer = new Date(Date.now() + 2000)
      await utimes(path, newer, newer)
      expect(store.loadIfChanged()?.sessions[sid]?.turnOutcomes?.[4]?.kind).toBe('interrupted')
    } finally { store.close() }
    await rm(path)
    const reopened = new AcpDurableStateStore(path)
    try {
      expect(reopened.load()).toMatchObject({archivedSessionIds:[sid], configStore:{mode:'plan'}, sessions:{
        [sid]:{turnOutcomes:{2:{reason:session.turnEndOverrides[2]}}},
      }})
    } finally { reopened.close() }
  } finally { await rm(directory, {recursive:true, force:true}) }
})

it('strips one session identity prefix and preserves the opaque native suffix', async () => {
  const {formatBackendSessionId, nativeAcpId, parseAcpSessionId, toAcpSessionKey, toNativeSessionId} = await import('../src/acp/session-id-codec.js')
  for (const prefix of ['acp', 'agy', 'antigravity', 'antigravity-desktop', 'claude', 'cursor', 'opencode', 'pi', 'hermes']) {
    expect(toNativeSessionId(prefix + ':pi:inner')).toBe('pi:inner')
    expect(toAcpSessionKey(prefix + ':pi:inner')).toBe('acp:pi:inner')
  }
  for (const backend of ['antigravity','claude','cursor','pi','hermes','opencode'] as const) {
    expect(nativeAcpId(formatBackendSessionId(backend, 'pi:inner'), backend)).toBe('pi:inner')
  }
  expect(() => nativeAcpId('pi:other', 'claude', true)).toThrow()
  expect(parseAcpSessionId('opaque:key', 'claude')).toEqual({backend:'claude', nativeId:'opaque:key', canonicalKey:'acp:opaque:key'})
})

it('snapshot and hydration never write a transcript terminal reason back into the outcome ledger', async () => {
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-read-projection-'))
  const path = join(directory, 'virtual-state.json')
  let reason = {kind: 'error'}
  const facade = new AcpVirtualHarness({
    listWorkspaces: async () => [{path: directory}],
    listSessions: async () => [{conversationId:'read', title:'Read', createdAt:1, updatedAt:2}],
    loadSessionHistory: async () => [
      {type:'event', event:{seq:0, type:'turn/start', time:1, data:{turn:1}}},
      {type:'event', event:{seq:1, type:'turn/end', time:2, data:{turn:1, reason}}},
    ],
    createSession: async () => ({sessionId:'read'}), listDirectory: async () => ({}),
    prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
    openStream: async () => ({close:async () => {}}),
  }, {deviceId:'local', name:'Local'}, 'antigravity', undefined, undefined, path)
  try {
    await facade.sourceCatalog()
    for (const kind of ['error', 'completed']) {
      reason = {kind}
      expect((await facade.sourceSnapshot('read')).entries.at(-1)?.event.data).toMatchObject({reason})
      facade.persistDurableState()
      const {DatabaseSync} = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
      const db = new DatabaseSync(path + '.sqlite', {readOnly:true})
      try {
        expect(db.prepare('SELECT COUNT(*) AS n FROM acp_turn_outcomes').get()?.n).toBe(0)
      } finally { db.close() }
    }
  } finally {
    await facade.close()
    await rm(directory, {recursive:true, force:true})
  }
})

it('preserves independent turn and metadata writes from facades sharing a ledger', async () => {
  const { AcpLedgerDb, turnOutcome } = await import('../src/acp/acp-ledger-db.js')
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-shared-ledger-'))
  const path = join(directory, 'virtual-state.json')
  const first = new AcpLedgerDb(path)
  const second = new AcpLedgerDb(path)
  try {
    first.savePersistedStateSync({version:1, archivedSessionIds:[], sessions:{'acp:s':{cwd:directory}}})
    const a = first.load()
    const b = second.load()
    a.sessions['acp:s']!.turnOutcomes = {1:turnOutcome({kind:'completed'}, 100)}
    a.sessions['acp:s']!.customTitle = 'A'
    a.archivedSessionIds.push('acp:t')
    first.savePersistedStateSync(a)
    b.sessions['acp:s']!.turnOutcomes = {2:turnOutcome({kind:'error'}, 101)}
    b.sessions['acp:s']!.metadata = {key:'value'}
    second.savePersistedStateSync(b)
    expect(first.load()).toMatchObject({
      archivedSessionIds:['acp:t'], sessions:{'acp:s':{
        customTitle:'A', metadata:{key:'value'}, turnOutcomes:{1:{kind:'completed'}, 2:{kind:'error'}},
      }},
    })
  } finally {
    first.close()
    second.close()
    await rm(directory, {recursive:true, force:true})
  }
})

it('imports legacy storage additively and writes only SQLite on the production path', async () => {
  const { AcpLedgerDb, turnOutcome } = await import('../src/acp/acp-ledger-db.js')
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-additive-'))
  const json = join(directory, 'virtual-state.json')
  const sqlite = join(directory, 'virtual-state.sqlite')
  try {
    const old = new AcpLedgerDb(json)
    try {
      old.savePersistedStateSync({version: 1, archivedSessionIds: [], sessions: {
        kept: {cwd: '/keep'},
        shared: {cwd: '/newer', updatedAt: 70, turnOutcomes: {1: turnOutcome({kind: 'error'}, 20)}},
      }})
      const restored = {sessions: {
        added: {cwd: '/add'},
        shared: {cwd: '/older', updatedAt: 60, turnOutcomes: {
          1: turnOutcome({kind: 'completed'}, 90), 2: turnOutcome({kind: 'completed'}, 40),
        }},
      }}
      await writeFile(json, JSON.stringify(restored))
      const newer = new Date(Date.now() + 2000)
      await utimes(json, newer, newer)
      expect(old.loadIfChanged()?.sessions).toMatchObject({
        kept: {cwd: '/keep'}, shared: {cwd: '/newer', turnOutcomes: {1: {kind: 'error'}, 2: {kind: 'completed'}}},
      })
    } finally { old.close() }
    const primary = new AcpLedgerDb(sqlite)
    try {
      const state = primary.load()!
      expect(state.sessions).toMatchObject({
        kept: {cwd: '/keep'}, added: {cwd: '/add'}, shared: {cwd: '/newer', turnOutcomes: {1: {kind: 'error'}}},
      })
      const before = await readFile(json, 'utf8')
      primary.savePersistedStateSync({...state, sessions: {...state.sessions, next: {cwd: '/next'}}})
      expect(await readFile(json, 'utf8')).toBe(before)
    } finally { primary.close() }
    await writeFile(json, JSON.stringify({sessions: {late: {cwd: '/ignored'}}}))
    const reopened = new AcpLedgerDb(sqlite)
    try {
      const rows = reopened.load()!.sessions
      expect(rows.next?.cwd).toBe('/next')
      expect(rows.late).toBeUndefined()
    } finally { reopened.close() }
    await expect(stat(sqlite + '.sqlite')).rejects.toMatchObject({code: 'ENOENT'})
    const corrupt = join(directory, 'corrupt.json')
    await writeFile(corrupt, '{')
    const fresh = new AcpLedgerDb(join(directory, 'corrupt.sqlite'))
    try {
      expect(fresh.load()).toBeUndefined()
      await expect(stat(corrupt)).rejects.toMatchObject({code: 'ENOENT'})
    } finally { fresh.close() }
  } finally { await rm(directory, {recursive:true, force:true}) }
})

it('projects a cancelled background wait on repeated snapshot reads without settling the durable turn', async () => {
  const { AcpLedgerDb } = await import('../src/acp/acp-ledger-db.js')
  const directory = await mkdtemp(join(temporaryDirectory, 'acp-read-wait-'))
  const file = join(directory, 'virtual-state.json')
  const id = 'acp:read'
  const db = new AcpLedgerDb(file)
  try {
    db.savePersistedStateSync({version: 1, archivedSessionIds: [], sessions: {
      [id]: {cwd: directory, updatedAt: 1, pendingEndTurnOnBackgroundDrain: true,
        backgroundWait: {turn: 1, updatedAt: 1, tasks: [{processId:'build', kind:'command', title:null, command:'build', startedAt:1, autoWakeup:true}]}},
    }})
    const facade = new AcpVirtualHarness({
      listWorkspaces: async () => [{path:directory}], listSessions: async () => [],
      loadSessionHistory: async () => [
        {type:'event', event:{seq:1, type:'turn/start', time:1, data:{turn:1}}},
        {type:'event', event:{seq:2, type:'system', time:2, data:{text:'Task id "read/build" was canceled with result: canceled'}}},
        {type:'event', event:{seq:3, type:'turn/end', time:3, data:{turn:1, reason:{kind:'completed'}}}},
      ],
      createSession: async () => ({sessionId:'read'}), listDirectory: async () => ({}),
      prompt: async () => ({}), cancel: async () => ({}), respond: async () => ({}),
      openStream: async () => ({close:async () => {}}),
    }, {deviceId:'local', name:'Local'}, 'antigravity', undefined, undefined, file)
    const saves = vi.spyOn(AcpLedgerDb.prototype, 'savePersistedStateSync')
    try {
      for (let i = 0; i < 2; i++) {
        const snapshot = await facade.sourceSnapshot('read')
        expect(snapshot.entries.at(-1)?.event.data).toMatchObject({reason:{kind:'interrupted'}})
        expect(snapshot.backgroundActivity?.state).toBe('interrupted')
      }
      expect(saves).not.toHaveBeenCalled()
    } finally { saves.mockRestore(); await facade.close() }
    expect(db.load()!.sessions[id]?.turnOutcomes).toBeUndefined()
    expect(db.load()!.sessions[id]?.backgroundWait?.tasks).toHaveLength(1)
  } finally { db.close(); await rm(directory, {recursive:true, force:true}) }
})
