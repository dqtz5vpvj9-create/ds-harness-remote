import { mkdtempSync } from 'node:fs'
import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { describe, expect, it, vi } from 'vitest'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import type { AcpClientLike, AcpSessionState } from '../src/acp/virtual-contract.js'
import { AcpDurableStateStore } from '../src/acp/virtual-state-machine.js'
import {
  AcpVirtualHarness,
  assertAhpTransitionInvariants,
  type AhpThreadSnapshot,
} from '../src/acp/virtual-harness.js'

function nativeTerminalFixture(onPrompt: (sessionId: string, text: string) => void = () => {}) {
  const states = new Map<string, { phase: 'running' | 'idle'; turnId?: string }>()
  const listeners = new Map<string, (frame: AgentAcpFrameData) => void>()
  const cancelled: string[] = []
  const modes: Array<{ sessionId: string; modeId: string }> = []
  let inputStep = 0
  const openStream: AcpClientLike['openStream'] = async (sessionId, receive) => {
    listeners.set(sessionId, receive)
    return { close: async () => { listeners.delete(sessionId) } }
  }
  function setState(sessionId: string, phase: 'running' | 'idle', turnId?: string) {
    const state = { phase, turnId }
    states.set(sessionId, state)
    listeners.get(sessionId)?.({ frame: { method: 'session/update', params: {
      sessionId, update: { sessionUpdate: 'terminal_state', ...state },
    } } } as AgentAcpFrameData)
    return state
  }
  const call: NonNullable<AcpClientLike['call']> = async (method, params = {}) => {
    const sessionId = String(params.sessionId).replace(/^acp:/, '')
    const runtimeState = states.get(sessionId) ?? { phase: 'idle' }
    if (method === 'dsh/sessionResolve') return { found: true, runtimeState }
    if (method === 'session/get_runtime') return runtimeState
    if (method === 'session/prompt') {
      const blocks = params.prompt as Array<{ type: string; text: string }>
      expect(blocks).toEqual([{ type: 'text', text: expect.any(String) }])
      onPrompt(sessionId, blocks[0]!.text)
      return { accepted: true, runtimeState: setState(sessionId, 'running', `agy:${sessionId}:input:${++inputStep}`) }
    }
    if (method === 'session/cancel') {
      expect(runtimeState.phase).toBe('running')
      expect(params.expectedTurnId).toBe(runtimeState.turnId)
      cancelled.push(sessionId)
      setState(sessionId, 'idle')
      return { cancelled: true }
    }
    if (method === 'session/set_mode') modes.push({ sessionId, modeId: String(params.modeId) })
    return {}
  }
  function transcriptChanged(sessionId: string) {
    listeners.get(sessionId)?.({ frame: { method: 'session/update', params: {
      sessionId, update: { sessionUpdate: 'transcript_changed' },
    } } } as AgentAcpFrameData)
  }
  return { call, openStream, setState, cancelled, modes, transcriptChanged }
}

function createLifecycleFixture(backend: 'antigravity' | 'claude' = 'antigravity', stateFile?: string) {
  let createdCount = 0
  const prompted: Array<{ sessionId: string; text: string }> = []
  const cancelled: string[] = []
  const terminal = nativeTerminalFixture((sessionId, text) => prompted.push({ sessionId, text }))
  const archived: string[] = []
  const signal = new AbortController().signal

  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: `new-conv-${++createdCount}` }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'conv-life', title: 'Initial Title', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [
      { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 1, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1000, data: { id: 'u1', role: 'user', content: [{ type: 'text', text: 'Hello' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1001, data: { turn: 1, step: 1, message: { id: 'a1', role: 'assistant', content: [{ type: 'text', text: 'World' }], source: { kind: 'model', provider: backend, model: 'gemini' } } } } },
      { type: 'event', event: { seq: 4, type: 'step/end', time: 1002, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 5, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } },
    ],
    ...(backend === 'antigravity' ? { call: terminal.call } : {}),
    openStream: terminal.openStream,
    prompt: async (sessionId, text) => {
      if (backend === 'antigravity') throw new Error('Unexpected ACP prompt')
      prompted.push({ sessionId, text })
      return { accepted: true, stopReason: 'in_progress' }
    },
    cancel: async sessionId => {
      cancelled.push(sessionId)
      return { cancelled: true }
    },
    sessionModels: async () => ({
      current: { provider: backend, model: 'claude-opus-4-6-thinking', reasoningEffort: 'high' },
      routable: true,
      groups: [
        {
          id: backend,
          name: backend,
          models: [
            {
              id: 'claude-opus-4-6-thinking',
              name: 'Claude Opus 4.6 (Thinking)',
              reasoning: {
                defaultEffort: 'high',
                efforts: [{ id: 'low', name: 'Low' }, { id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }],
              },
            },
            {
              id: 'gemini-4-argon-high',
              name: 'Gemini 4 Argon',
              reasoning: {
                defaultEffort: 'high',
                efforts: [{ id: 'medium', name: 'Medium' }, { id: 'high', name: 'High' }],
              },
            },
          ],
        },
      ],
      failures: [],
    }),
    selectModel: async (_id, _backend, selection) => selection,
    archiveSession: async id => { archived.push(id); return { archived: true } },
    listDirectory: async () => ({}),
    respond: async () => ({}),
  }, { deviceId: 'host-1', name: 'Host' }, backend, undefined, undefined, stateFile)

  const homeDir = mkdtempSync(join(tmpdir(), 'ahp-lifecycle-'))
  harness.setPathOverrides({
    homeDir,
    antigravityBrainDir: join(homeDir, 'brain'),
  })
  return {
    harness, prompted, cancelled: backend === 'antigravity' ? terminal.cancelled : cancelled, archived, signal,
    async close() { await harness.close(); await rm(homeDir, { recursive: true, force: true }) },
  }
}

describe('ACP Primitives — Domain 3: Thread Lifecycle & Turn/History Surgery (22 primitives)', () => {
  it('reconciles old persisted hydration timestamps from native catalog on restart', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'ahp-catalog-time-'))
    const stateFile = join(dir, 'state.sqlite')
    new AcpDurableStateStore(stateFile).save({ version: 1, archivedSessionIds: [], sessions: {
      'acp:conv-life': { cwd: '/repo', createdAt: 1000, updatedAt: Date.now(), blank: false, customTitle: 'Recovered title' },
    } })
    const { harness, close } = createLifecycleFixture('antigravity', stateFile)
    try {
      const first = (await harness.sourceCatalog()).find(s => s.nativeId === 'conv-life')!
      expect(first.updatedAt).toBe(2000)
      expect(first.title).toBe('Recovered title')
      await harness.sourceSnapshot('conv-life')
      expect((await harness.sourceCatalog()).find(s => s.nativeId === 'conv-life')!.updatedAt).toBe(2000)
    } finally { await close(); await rm(dir, { recursive: true, force: true }) }
  })
  it('reading settled native history preserves the conversation activity timestamp', async () => {
    const { harness, close } = createLifecycleFixture()
    try {
      const before = (await harness.sourceCatalog()).find(s => s.nativeId === 'conv-life')!
      await harness.sourceSnapshot('conv-life')
      const after = (await harness.sourceCatalog()).find(s => s.nativeId === 'conv-life')!
      expect(after.updatedAt).toBe(before.updatedAt)
    } finally { await close() }
  })
  it('does not correct activity generated in this process before first native discovery', async () => {
    const { harness, signal, close } = createLifecycleFixture()
    try {
      await harness.sourceCall('conv-life', 'thread/start', { cwd: '/repo' }, signal)
      // A newly created session is persisted, but is not a restored snapshot.
      const state = (harness as unknown as { sessions: Map<string, AcpSessionState> }).sessions
      const live = state.get('acp:new-conv-1')!
      const activity = live.updatedAt
      ;(harness as unknown as { client: { listSessions: () => Promise<unknown[]> } }).client.listSessions = async () => [
        { conversationId: 'new-conv-1', cwd: '/repo', title: 'New', createdAt: 1000, updatedAt: 2000 },
      ]
      expect((await harness.sourceCatalog()).find(s => s.nativeId === 'new-conv-1')!.updatedAt).toBe(activity)
    } finally { await close() }
  })
  it('supports thread/list, thread/loaded/list, thread/read, thread/start, thread/resume, thread/fork, thread/name/set, thread/metadata/update, thread/archive, thread/unarchive, thread/unsubscribe, and thread/delete', async () => {
    const { harness, signal, close } = createLifecycleFixture()
    try {
      await harness.sourceCatalog()

      const list = await harness.sourceCall('conv-life', 'thread/list', {}, signal) as { data: Array<{ id: string }> }
      expect(list.data.map(t => t.id)).toContain('conv-life')

      const resumed = await harness.sourceCall('conv-life', 'thread/resume', {}, signal) as { thread: { id: string } }
      expect(resumed.thread.id).toBe('conv-life')

      const loaded = await harness.sourceCall('conv-life', 'thread/loaded/list', {}, signal) as { data: string[] }
      expect(loaded.data).toContain('conv-life')

      const read = await harness.sourceCall('conv-life', 'thread/read', { includeTurns: true }, signal) as {
        thread: { id: string; turns: Array<{ turnNumber: number; items: unknown[] }> }
      }
      expect(read.thread.id).toBe('conv-life')
      expect(read.thread.turns).toHaveLength(1)

      const renamed = await harness.sourceCall('conv-life', 'thread/name/set', { name: 'Renamed Thread' }, signal) as {
        thread: { title: string }
      }
      expect(renamed.thread.title).toBe('Renamed Thread')

      const metaUpdated = await harness.sourceCall('conv-life', 'thread/metadata/update', {
        metadata: { tag: 'release', priority: 1 },
      }, signal) as { metadata: { tag: string; priority: number } }
      expect(metaUpdated.metadata).toEqual({ tag: 'release', priority: 1 })

      const forked = await harness.sourceCall('conv-life', 'thread/fork', {}, signal) as {
        forkedFrom: string
        thread: { id: string; parentThreadId?: string; forkedFrom?: string }
      }
      expect(forked.thread.id).toBeTruthy()
      expect(forked.forkedFrom).toBe('conv-life')
      expect(forked.thread.forkedFrom).toBe('conv-life')
      expect(forked.thread.parentThreadId).toBeUndefined()
      expect((await harness.sourceMetadata(forked.thread.id))?.parentNativeId).toBeUndefined()

      const started = await harness.sourceCall('conv-life', 'thread/start', { cwd: '/repo' }, signal) as {
        thread: { id: string }
      }
      const startedId = started.thread.id
      expect(startedId).toBe('new-conv-2')

      const archived = await harness.sourceCall(startedId, 'thread/archive', {}, signal) as { archived: boolean }
      expect(archived.archived).toBe(true)
      expect((await harness.sourceCatalog()).map(thread => thread.nativeId)).not.toContain(startedId)
      expect(await harness.sourceCall('', 'thread/list', { archived: true }, signal)).toMatchObject({
        data: [expect.objectContaining({ id: startedId, archived: true })],
      })
      expect(await harness.sourceMetadata(startedId)).toMatchObject({ nativeId: startedId })
      expect(await harness.sourceSnapshot(startedId)).toMatchObject({ nativeId: startedId })

      const unarchived = await harness.sourceCall(startedId, 'thread/unarchive', {}, signal) as { archived: boolean }
      expect(unarchived.archived).toBe(false)
      expect((await harness.sourceCatalog()).map(thread => thread.nativeId)).toContain(startedId)

      const unsub = await harness.sourceCall(startedId, 'thread/unsubscribe', {}, signal) as { unsubscribed: boolean }
      expect(unsub.unsubscribed).toBe(true)

      const deleted = await harness.sourceCall(startedId, 'thread/delete', {}, signal) as { deleted: boolean }
      expect(deleted.deleted).toBe(true)
      expect((await harness.sourceCatalog()).map(thread => thread.nativeId)).not.toContain(startedId)
    } finally {
      await close()
    }
  })

  it('supports turn/start, turn/steer, turn/interrupt, turn/settings/update, review/start, thread/compact/start, rollout/compress, and thread/shellCommand while rejecting fake transcript surgery', async () => {
    const { harness, prompted, cancelled, signal, close } = createLifecycleFixture()
    try {
      await harness.sourceCatalog()

      // Fake transcript mutations (inject_items & revert) are honestly reported as method-unavailable
      await expect(harness.sourceCall('conv-life', 'thread/inject_items', {
        items: [{ role: 'user', text: 'Injected user prompt' }],
      }, signal)).rejects.toMatchObject({ code: 'method-unavailable' })
      await expect(harness.sourceCall('conv-life', 'thread/revert', { turn: 1 }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
      })

      const interrupt = async () => {
        const turnId = (await harness.sourceMetadata('conv-life'))?.activeTurnId
        expect(turnId).toMatch(/^agy:conv-life:input:/)
        await harness.sourceCall('conv-life', 'turn/interrupt', { turnId }, signal)
      }
      // Compact & compress send native /compact on antigravity
      const compacted = await harness.sourceCall('conv-life', 'thread/compact/start', {}, signal) as { compacted: boolean }
      expect(compacted.compacted).toBe(true)
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-life', text: '/compact' })
      await interrupt()

      const compressed = await harness.sourceCall('conv-life', 'rollout/compress', {}, signal) as { compacted: boolean }
      expect(compressed.compacted).toBe(true)
      await interrupt()

      // turn/start
      await harness.sourceCall('conv-life', 'turn/start', {
        clientUserMessageId: 'turn-start-1',
        input: [{ type: 'text', text: 'Start via turn/start' }],
      }, signal)
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-life', text: 'Start via turn/start' })

      // The client interrupts the observed turn before submitting a replacement.
      await expect(harness.sourceCall('conv-life', 'turn/steer', {
        expectedTurnId: (await harness.sourceMetadata('conv-life'))?.activeTurnId,
        input: [{ type: 'text', text: 'replacement' }],
      }, signal)).rejects.toMatchObject({ code: 'method-not-supported' })
      expect(prompted).toHaveLength(3)
      expect(cancelled).toHaveLength(2)
      await interrupt()
      await harness.sourceCall('conv-life', 'turn/start', {
        input: [{ type: 'text', text: 'replacement' }],
      }, signal)
      expect(prompted.at(-1)).toEqual({ sessionId: 'conv-life', text: 'replacement' })
      await interrupt()

      // review/start and thread/shellCommand are rejected rather than synthesized
      await expect(harness.sourceCall('conv-life', 'review/start', { target: { type: 'uncommittedChanges' } }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
      })
      await expect(harness.sourceCall('conv-life', 'thread/shellCommand', { command: 'git status' }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
      })
    } finally {
      await close()
    }
  })

  it('deletes antigravity conversation on disk via thread/delete and rejects fake transcript surgery', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ahp-transcript-'))
    const cwd = join(root, 'workspace')
    const antigravityBrainDir = join(root, 'brain')
    const diskId = crypto.randomUUID()
    const liveHarnesses: AcpVirtualHarness[] = []
    let closeBusy = true
    const signal = new AbortController().signal
    const transcriptPath = (id: string) => join(antigravityBrainDir, id, '.system_generated', 'logs', 'transcript.jsonl')
    const makeHarness = () => {
      const harness = new AcpVirtualHarness({
        createSession: async () => ({ sessionId: crypto.randomUUID() }),
        listWorkspaces: async () => [{ path: cwd }],
        listSessions: async () => {
          const ids = await readdir(antigravityBrainDir).catch(() => [])
          return (await Promise.all(ids.map(async conversationId => {
            const file = await stat(transcriptPath(conversationId)).catch(() => undefined)
            return file?.isFile() ? { conversationId, title: 'Disk thread', createdAt: 1, updatedAt: 2 } : undefined
          }))).filter(item => item !== undefined)
        },
        loadSessionHistory: async () => [],
        openStream: async () => ({ close: async () => {} }),
        prompt: async () => ({ accepted: true }),
        cancel: async () => ({ cancelled: true }),
        listDirectory: async () => ({}),
        respond: async () => ({}),
        call: async method => {
          if (method === 'session/close' && closeBusy) throw new Error('Pane is changing accounts')
          return {}
        },
      }, { deviceId: 'fixture-host', name: 'Fixture Host' }, 'antigravity')
      harness.setPathOverrides({ homeDir: root, antigravityBrainDir })
      liveHarnesses.push(harness)
      return harness
    }

    try {
      await mkdir(cwd)
      await mkdir(dirname(transcriptPath(diskId)), { recursive: true })
      await writeFile(transcriptPath(diskId), '')
      const harness = makeHarness()
      await harness.sourceCatalog()
      await expect(harness.sourceCall(diskId, 'thread/revert', { toTurn: 0 }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
      })
      await expect(harness.sourceCall(diskId, 'thread/inject_items', { items: [{ role: 'user', text: 'hi' }] }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
      })
      await expect(harness.sourceCall(diskId, 'thread/delete', {}, signal)).rejects.toThrow('Pane is changing accounts')
      expect((await stat(transcriptPath(diskId))).isFile()).toBe(true)
      closeBusy = false
      expect(await harness.sourceCall(diskId, 'thread/delete', {}, signal)).toMatchObject({ deleted: true, deletedOnDisk: true })
      await expect(stat(transcriptPath(diskId))).rejects.toMatchObject({ code: 'ENOENT' })
      const diskFiles = await readdir(antigravityBrainDir, { recursive: true })
      expect(diskFiles.some(path => path.split('/').includes('.trash') && path.includes(diskId))).toBe(true)
    } finally {
      for (const harness of liveHarnesses) await harness.close()
      await rm(root, { recursive: true, force: true })
    }
  })

  it('reports Antigravity transcript limits and uses native session creation for forks', async () => {
    const { harness, archived, signal, close } = createLifecycleFixture('antigravity')
    try {
      const capabilities = harness.sourceCapabilities()
      const unavailable = 'unavailable' in capabilities ? capabilities.unavailable : undefined
      expect(Object.keys(unavailable ?? {}).sort()).toEqual([
        'config/read',
        'config/value/write',
        'hhpi/queue/list',
        'hhpi/queue/pause',
        'hhpi/queue/resolveUnverified',
        'hhpi/queue/resume',
        'hhpi/queue/steer',
        'review/start',
        'thread/backgroundTerminals/clean',
        'thread/backgroundTerminals/dismiss',
        'thread/backgroundTerminals/terminate',
        'thread/inject_items',
        'thread/memoryMode/set',
        'thread/queue/add',
        'thread/queue/delete',
        'thread/queue/list',
        'thread/queue/reorder',
        'thread/queue/start',
        'thread/queue/update',
        'thread/revert',
        'thread/shellCommand',
      ])
      await expect(harness.sourceCall('conv-life', 'thread/revert', { toTurn: 1 }, signal)).rejects.toMatchObject({
        code: 'method-unavailable',
        message: unavailable?.['thread/revert'],
      })
      const fork = await harness.sourceCall('conv-life', 'thread/fork', { lastTurnId: 'turn:1' }, signal)
      expect(fork).toMatchObject({ forkedOnDisk: false, forkedFrom: 'conv-life', thread: { id: 'new-conv-1', forkedFrom: 'conv-life' } })
      expect((fork as { thread: { parentThreadId?: string } }).thread.parentThreadId).toBeUndefined()
      const forkRead = await harness.sourceCall('new-conv-1', 'thread/read', { includeTurns: true }, signal)
      expect(forkRead).toMatchObject({ thread: { turns: [{ id: 'turn:1' }] } })
      expect(JSON.stringify(forkRead)).toContain('World')

      expect(await harness.sourceCall('conv-life', 'thread/delete', {}, signal)).toMatchObject({ deleted: true, deletedOnDisk: false })
      expect(archived).toEqual([])
      expect((await harness.sourceCatalog()).map(thread => thread.nativeId)).toEqual(['new-conv-1'])
    } finally {
      await close()
    }
  })

  it('enforces formal state-machine invariants (INV-DURABILITY, INV-CONFIG-ANYTIME, INV-MONOTONIC, INV-SURGERY-MUTEX) across state transitions', async () => {
    const { harness, signal, close } = createLifecycleFixture('claude')
    try {
      await harness.sourceCatalog()

      const takeSnapshot = async (): Promise<AhpThreadSnapshot> => {
        const meta = await harness.sourceMetadata('conv-life')
        if (!meta) {
          return {
            status: 'idle',
            queueIds: [],
            updatedAt: 0,
            maxSeq: -1,
            archived: true,
            deleted: true,
          }
        }
        const q = await harness.sourceCall('conv-life', 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
        const read = await harness.sourceCall('conv-life', 'thread/read', { includeTurns: true }, signal) as {
          thread: { turns: Array<{ turnNumber: number }>; status: { type: string } }
        }
        return {
          status: meta.pendingRequests?.length ? 'waiting' : meta.running ? 'running' : 'idle',
          queueIds: q.data.map(item => item.id),
          selection: meta.selection as AhpThreadSnapshot['selection'],
          pendingModel: meta.pendingModel as AhpThreadSnapshot['pendingModel'],
          updatedAt: meta.updatedAt,
          maxSeq: read.thread.turns.length,
          archived: false,
          deleted: false,
        }
      }

      // 1. Start a turn so status === 'running'
      await harness.sourceCall('conv-life', 'turn/start', {
        clientUserMessageId: 'inv-turn-1',
        input: [{ type: 'text', text: 'Turn 1 running' }],
      }, signal)

      // 2. Enqueue items while running
      const q1 = await harness.sourceCall('conv-life', 'thread/queue/add', {
        clientUserMessageId: 'inv-q-1',
        input: [{ type: 'text', text: 'Queued item 1' }],
      }, signal) as { queuedSubmission: { id: string } }

      // 3. Verify that running turns exclude transcript mutations.
      for (const method of ['thread/revert', 'thread/archive', 'thread/delete', 'thread/inject_items', 'thread/compact/start', 'rollout/compress'] as const) {
        const before = await takeSnapshot()
        let outcome: { ok: boolean; errorCode?: string } = { ok: true }
        try {
          await harness.sourceCall('conv-life', method, { turn: 1 }, signal)
        } catch (err) {
          outcome = { ok: false, errorCode: String((err as { code?: string }).code ?? 'ERROR') }
        }
        const after = await takeSnapshot()
        expect(outcome.ok).toBe(false)
        assertAhpTransitionInvariants(before, { kind: 'surgery', method }, outcome, after)
      }

      // 4. Verify INV-CONFIG-ANYTIME & INV-READ-YOUR-WRITES while running
      {
        const before = await takeSnapshot()
        const selection = { provider: 'claude', model: 'gemini-4-argon-high', reasoningEffort: 'high' }
        await harness.sourceCall('conv-life', 'thread/settings/update', {
          model: selection.model,
          reasoningEffort: selection.reasoningEffort,
        }, signal)
        const after = await takeSnapshot()
        assertAhpTransitionInvariants(
          before,
          { kind: 'settings/update', selection },
          { ok: true },
          after,
        )
      }

      // 5. Verify INV-DURABILITY across turn/interrupt (queue item must remain intact)
      {
        const before = await takeSnapshot()
        await harness.sourceCall('conv-life', 'turn/interrupt', {}, signal)
        const after = await takeSnapshot()
        assertAhpTransitionInvariants(before, { kind: 'turn/interrupt' }, { ok: true }, after)
        expect(after.queueIds).toEqual([q1.queuedSubmission.id])
      }
    } finally {
      await close()
    }
  })

  it('persists fork context prelude across cold reopen and prepends it to the child first native prompt, filters thread/list by parentThreadId, enforces expectedTurnId, propagates /compact failure, checks terminal attachment handling', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-parity-'))
    const stateFile = join(dir, 'durable.json')
    const signal = new AbortController().signal
    const prompted: Array<{ sessionId: string; text: string }> = []
    let createdCount = 0
    let failFirstPrompt = false

    const terminal = nativeTerminalFixture((sessionId, text) => {
      if (failFirstPrompt) {
        failFirstPrompt = false
        throw new Error('transient prompt error')
      }
      prompted.push({ sessionId, text })
    })
    const makeHarness = () => {
      const h = new AcpVirtualHarness({
        createSession: async () => ({ sessionId: `fork-child-${++createdCount}` }),
        listWorkspaces: async () => [{ path: dir }],
        listSessions: async () => [
          { conversationId: 'conv-parent', title: 'Parent', createdAt: 1000, updatedAt: 2000 },
          { conversationId: 'conv-sub', title: 'Subagent', createdAt: 1000, updatedAt: 2100, parentNativeId: 'conv-parent', agentRole: 'researcher' },
        ],
        loadSessionHistory: async id => id.endsWith('conv-parent')
          ? [
              { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
              { type: 'event', event: { seq: 1, type: 'user/message', time: 1001, data: { id: 'u1', role: 'user', content: [{ type: 'text', text: 'Secret codename is Orion' }] } } },
              { type: 'event', event: { seq: 2, type: 'assistant/message', time: 1002, data: { turn: 1, step: 1, message: { id: 'a1', role: 'assistant', content: [{ type: 'text', text: 'Remembered Orion.' }] } } } },
              { type: 'event', event: { seq: 3, type: 'turn/end', time: 1003, data: { turn: 1, reason: { kind: 'completed' } } } },
            ]
          : [],
        openStream: terminal.openStream,
        call: terminal.call,
        prompt: async () => { throw new Error('Unexpected ACP prompt') },
        cancel: async () => { throw new Error('Unexpected ACP cancel') },
        listDirectory: async () => ({}),
        respond: async () => ({}),
      }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)
      h.setPathOverrides({ homeDir: dir })
      return h
    }

    let childId = ''
    const h1 = makeHarness()
    try {
      await h1.sourceCatalog()
      // 1. thread/list filters by parentThreadId
      const children = await h1.sourceCall('', 'thread/list', { parentThreadId: 'conv-parent' }, signal) as { data: Array<{ id: string }> }
      expect(children.data.map(t => t.id)).toEqual(['conv-sub'])

      // 2. thread/fork captures forkContextPrelude and persists it
      const forked = await h1.sourceCall('conv-parent', 'thread/fork', {}, signal) as { thread: { id: string; forkedFrom?: string } }
      childId = forked.thread.id
      expect(forked.thread.forkedFrom).toBe('conv-parent')
    } finally {
      await h1.close()
    }

    // 3. Cold reopen retains forkedFrom + forkContextPrelude and prepends prelude on first native prompt
    const h2 = makeHarness()
    try {
      await h2.sourceCatalog()
      const meta = await h2.sourceCall(childId, 'thread/read', {}, signal) as { thread: { forkedFrom?: string } }
      expect(meta.thread.forkedFrom).toBe('conv-parent')

      // If first prompt fails, prelude is retained for retry
      failFirstPrompt = true
      await expect(h2.sourceCall(childId, 'turn/start', { input: [{ type: 'text', text: 'What is the codename?' }] }, signal))
        .rejects.toThrow(/transient prompt error/)

      // Retry succeeds and sends inherited context prelude + current message, plus per-turn collaborationMode
      await h2.sourceCall(childId, 'turn/start', {
        collaborationMode: { mode: 'plan' },
        input: [{ type: 'text', text: 'What is the codename?' }],
      }, signal)
      expect(terminal.modes.at(-1)).toEqual({ sessionId: childId, modeId: 'plan' })
      expect(prompted.at(-1)?.sessionId).toBe(childId)
      expect(prompted.at(-1)?.text).toContain('Secret codename is Orion')
      expect(prompted.at(-1)?.text).toContain('What is the codename?')

      // Distinct activeTurnId + expectedTurnId enforcement on turn/steer and turn/interrupt
      const runningMeta = await h2.sourceMetadata(childId)
      expect(runningMeta?.activeTurnId).toBe(`agy:${childId}:input:1`)
      const turn1Id = runningMeta!.activeTurnId!

      await expect(h2.sourceCall(childId, 'turn/steer', {
        expectedTurnId: 'turn:999',
        input: [{ type: 'text', text: 'wrong turn' }],
      }, signal)).rejects.toMatchObject({ code: 'turn-mismatch' })

      await expect(h2.sourceCall(childId, 'turn/interrupt', { turnId: 'turn:999' }, signal))
        .rejects.toMatchObject({ code: 'turn-mismatch' })

      // A matching interrupt followed by a new submission must not replay the prelude.
      await h2.sourceCall(childId, 'turn/interrupt', { turnId: turn1Id }, signal)
      await h2.sourceCall(childId, 'turn/start', {
        input: [{ type: 'text', text: 'Followup without prelude' }],
      }, signal)
      expect(prompted.at(-1)?.text).toBe('Followup without prelude')

      const runningMeta2 = await h2.sourceMetadata(childId)
      expect(runningMeta2?.activeTurnId).toBe(`agy:${childId}:input:2`)
      expect(runningMeta2?.activeTurnId).not.toBe(turn1Id)

      // Matching turnId interrupts cleanly; subsequent expectedTurnId on idle rejects with turn-not-active
      await h2.sourceCall(childId, 'turn/interrupt', { turnId: runningMeta2!.activeTurnId! }, signal)
      expect((await h2.sourceMetadata(childId))?.activeTurnId).toBeNull()
      await expect(h2.sourceCall(childId, 'turn/steer', {
        expectedTurnId: runningMeta2!.activeTurnId!,
        input: [{ type: 'text', text: 'late steer' }],
      }, signal)).rejects.toMatchObject({ code: 'turn-not-active' })

      // 4. localImage + file input handling and rejection of unknown block types
      const imgPath = join(dir, 'pixel.png')
      const pngBytes = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==', 'base64')
      await writeFile(imgPath, pngBytes)
      const countBeforeImage = prompted.length
      await expect(h2.sourceCall(childId, 'turn/start', {
        input: [{ type: 'localImage', path: imgPath }],
      }, signal)).rejects.toMatchObject({ code: 'attachment-error' })
      expect(prompted).toHaveLength(countBeforeImage)
      await h2.sourceCall(childId, 'turn/start', {
        input: [{ type: 'file', path: join(dir, 'doc.txt'), name: 'doc.txt' }],
      }, signal)
      expect(prompted.at(-1)?.text).toContain(join(dir, 'doc.txt'))
      await h2.sourceCall(childId, 'turn/interrupt', { turnId: (await h2.sourceMetadata(childId))?.activeTurnId }, signal)

      await expect(h2.sourceCall(childId, 'turn/start', {
        input: [{ type: 'mystery_unsupported_block', foo: 1 }],
      }, signal)).rejects.toMatchObject({ code: 'bad-request' })

      // 5. /compact failure propagation restores prior contextPressure
      const sessionObj = (h2 as unknown as { sessions: Map<string, AcpSessionState> }).sessions.get(`acp:${childId}`)!
      sessionObj.contextPressure = { pressureTokens: 42000, contextWindow: 128000 }
      sessionObj.lastTranscriptPressure = 42000
      failFirstPrompt = true
      await expect(h2.sourceCall(childId, 'thread/compact/start', {}, signal))
        .rejects.toThrow(/transient prompt error/)
      expect(sessionObj.contextPressure).toEqual({ pressureTokens: 42000, contextWindow: 128000 })
      expect(sessionObj.lastTranscriptPressure).toBe(42000)
    } finally {
      await h2.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('persists >500-event forks across cold reopen preserving earliest history and preserves head+tail in large fork prelude', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-large-'))
    const stateFile = join(dir, 'durable.json')
    const signal = new AbortController().signal
    const prompted: Array<{ sessionId: string; text: string }> = []
    let createdCount = 0

    // 110 turns * 6 events = 660 events (> 500!), with large payloads (> 128 KiB total)
    const parentEvents: Array<{ type: 'event'; event: Record<string, unknown> }> = []
    let seq = 1
    for (let turn = 1; turn <= 110; turn++) {
      const filler = turn === 1
        ? `EARLIEST_MARKER_TURN_1 ${'A'.repeat(1800)}`
        : turn === 110
          ? `LATEST_MARKER_TURN_110 ${'Z'.repeat(1800)}`
          : `MIDDLE_TURN_${turn} ${'M'.repeat(1400)}`
      parentEvents.push(
        { type: 'event', event: { seq: seq++, type: 'turn/start', time: 1000 + turn, data: { turn } } },
        { type: 'event', event: { seq: seq++, type: 'step/start', time: 1000 + turn, data: { turn, step: 1 } } },
        { type: 'event', event: { seq: seq++, type: 'user/message', time: 1000 + turn, data: { id: `u-${turn}`, role: 'user', content: [{ type: 'text', text: filler }], source: { kind: 'user' } } } },
        { type: 'event', event: { seq: seq++, type: 'assistant/message', time: 1000 + turn, data: { turn, step: 1, message: { id: `a-${turn}`, role: 'assistant', content: [{ type: 'text', text: `Reply ${turn}` }], source: { kind: 'model', provider: 'antigravity', model: 'gemini' } } } } },
        { type: 'event', event: { seq: seq++, type: 'step/end', time: 1000 + turn, data: { turn, step: 1 } } },
        { type: 'event', event: { seq: seq++, type: 'turn/end', time: 1000 + turn, data: { turn, reason: { kind: 'completed' } } } },
      )
    }
    expect(parentEvents.length).toBe(660)

    const terminal = nativeTerminalFixture((sessionId, text) => prompted.push({ sessionId, text }))
    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: `fork-child-${++createdCount}` }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'parent-large', title: 'Large Parent', createdAt: 1000, updatedAt: 2000 },
        ...(createdCount > 0 ? [{ conversationId: 'fork-child-1', title: 'Large Parent (Fork)', createdAt: 2001, updatedAt: 2002 }] : []),
      ],
      loadSessionHistory: async sid => sid.endsWith('parent-large') ? parentEvents : [],
      openStream: terminal.openStream,
      call: terminal.call,
      prompt: async () => { throw new Error('Unexpected ACP prompt') },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    const h1 = makeHarness()
    let childId = ''
    try {
      await h1.sourceCatalog()
      const forked = await h1.sourceCall('parent-large', 'thread/fork', {}, signal) as { thread: { id: string } }
      childId = forked.thread.id
      await h1.close()

      // Cold reopen in a fresh harness reading only durable stateFile
      const h2 = makeHarness()
      try {
        await h2.sourceCatalog()
        const snap = await h2.sourceSnapshot(childId)
        expect(snap.entries).toHaveLength(660)
        expect(JSON.stringify(snap.entries[2])).toContain('EARLIEST_MARKER_TURN_1')
        expect(JSON.stringify(snap.entries.at(-4))).toContain('LATEST_MARKER_TURN_110')

        // First prompt on cold-reopened fork carries BOTH earliest and latest inherited context
        await h2.sourceCall(childId, 'turn/start', { input: [{ type: 'text', text: 'Summarize both ends' }] }, signal)
        expect(prompted.at(-1)?.text).toContain('EARLIEST_MARKER_TURN_1')
        expect(prompted.at(-1)?.text).toContain('LATEST_MARKER_TURN_110')
        expect(prompted.at(-1)?.text).toContain('Summarize both ends')
      } finally {
        await h2.close()
      }

      // Also verify parent transcript rehydration when persisted forkedEvents is absent
      const raw = JSON.parse(await readFile(stateFile, 'utf8'))
      delete raw.sessions[`acp:${childId}`].forkedEvents
      await writeFile(stateFile, JSON.stringify(raw))
      const h3 = makeHarness()
      try {
        await h3.sourceCatalog()
        const snap3 = await h3.sourceSnapshot(childId)
        expect(snap3.entries).toHaveLength(660)
        expect(JSON.stringify(snap3.entries[2])).toContain('EARLIEST_MARKER_TURN_1')
      } finally {
        await h3.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('marks >50,000-event forks with forkedEventsTruncated: true and recovers event 1 from parent on cold reopen', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-50k-'))
    const stateFile = join(dir, 'durable.json')
    const signal = new AbortController().signal
    let createdCount = 0

    // Construct 50,001 events across 1 turn so persisted snapshot is truncated to 50,000
    const parentEvents: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 1, type: 'user/message', time: 1001, data: { id: 'u-first', role: 'user', content: [{ type: 'text', text: 'EARLIEST_EVENT_1_MARKER' }], source: { kind: 'user' } } } },
    ]
    for (let i = 2; i < 50_000; i++) {
      parentEvents.push({
        type: 'event',
        event: { seq: i, type: 'step/start', time: 1000 + i, data: { turn: 1, step: i } },
      })
    }
    parentEvents.push({
      type: 'event',
      event: { seq: 50_000, type: 'turn/end', time: 51_000, data: { turn: 1, reason: { kind: 'completed' } } },
    })
    expect(parentEvents).toHaveLength(50_001)

    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: `fork-50k-${++createdCount}` }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'parent-50k', title: 'Huge Parent', createdAt: 1000, updatedAt: 2000 },
        ...(createdCount > 0 ? [{ conversationId: 'fork-50k-1', title: 'Huge Parent (Fork)', createdAt: 2001, updatedAt: 2002 }] : []),
      ],
      loadSessionHistory: async sid => sid.endsWith('parent-50k') ? parentEvents : [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    const h1 = makeHarness()
    try {
      await h1.sourceCatalog()
      const forked = await h1.sourceCall('parent-50k', 'thread/fork', {}, signal) as { thread: { id: string } }
      const childId = forked.thread.id
      await h1.close()

      // Persisted snapshot MUST explicitly flag truncation and spill forkedEvents to external sidecar
      const persisted = JSON.parse(await readFile(stateFile, 'utf8'))
      const persistedChild = persisted.sessions[`acp:${childId}`]
      expect(persistedChild.forkedEvents).toBeUndefined()
      expect(persistedChild.forkedEventsExternal).toBe(true)
      const sidecar = new AcpDurableStateStore(stateFile).loadForkedEvents(`acp:${childId}`)
      expect(sidecar).toHaveLength(50_000)
      expect(persistedChild.forkedEventsTruncated).toBe(true)

      // Cold reopen MUST NOT early-return on nonempty truncated snapshot; it must rehydrate all 50,001 events including event 1!
      const h2 = makeHarness()
      try {
        await h2.sourceCatalog()
        const snap = await h2.sourceSnapshot(childId)
        expect(snap.entries).toHaveLength(50_001)
        expect(JSON.stringify(snap.entries[1])).toContain('EARLIEST_EVENT_1_MARKER')
        expect(snap.entries.at(-1)?.event.type).toBe('turn/end')
      } finally {
        await h2.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  }, 30_000)

  it('retains forkedEventsTruncated and hydrated=false on failed or partial parent reads until full parent reaches forkBoundaryTurn', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-fail-partial-'))
    const stateFile = join(dir, 'durable.json')
    const signal = new AbortController().signal

    const fullParentEvents: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { id: 'u-t1', role: 'user', content: [{ type: 'text', text: 'EVENT_1_EARLIEST_MARKER' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 3, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } },
      { type: 'event', event: { seq: 4, type: 'turn/start', time: 2000, data: { turn: 2 } } },
      { type: 'event', event: { seq: 5, type: 'user/message', time: 2001, data: { id: 'u-t2', role: 'user', content: [{ type: 'text', text: 'TURN_2_BOUNDARY_MARKER' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 6, type: 'turn/end', time: 2002, data: { turn: 2, reason: { kind: 'completed' } } } },
    ]
    const partialParentMissingTurn2 = fullParentEvents.slice(0, 3) // nonempty, only turn 1 — does NOT reach forkBoundaryTurn = 2!
    const savedTruncatedTail = fullParentEvents.slice(3) // tail from turn 2 only (missing turn 1 event 1)

    await writeFile(stateFile, JSON.stringify({
      version: 1,
      sessions: {
        'acp:child-cold': {
          title: 'Forked Child',
          forkedFromNativeId: 'parent-cold',
          forkBoundaryTurn: 2,
          forkedEvents: savedTruncatedTail,
          forkedEventsTruncated: true,
        },
      },
    }))

    let parentMode: 'fail' | 'partial' | 'full' = 'fail'
    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'child-cold' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'parent-cold', title: 'Parent', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'child-cold', title: 'Forked Child', createdAt: 2001, updatedAt: 2002 },
      ],
      loadSessionHistory: async sid => {
        if (sid.endsWith('parent-cold')) {
          if (parentMode === 'fail') throw new Error('parent transcript temporarily unreadable')
          if (parentMode === 'partial') return partialParentMissingTurn2
          return fullParentEvents
        }
        return []
      },
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    const h = makeHarness()
    try {
      await h.sourceCatalog()
      const sessions = (h as unknown as {
        sessions: Map<string, { hydrated: boolean; staleHistory?: boolean; forkedEventsTruncated?: boolean }>
      }).sessions

      // (1) Failed parent read MUST NOT clear forkedEventsTruncated or mark child hydrated
      parentMode = 'fail'
      await h.sourceSnapshot('child-cold')
      const afterFail = sessions.get('acp:child-cold')!
      expect(afterFail.forkedEventsTruncated).toBe(true)
      expect(afterFail.hydrated).toBe(false)

      // (2) Nonempty partial parent missing forkBoundaryTurn (turn 2) MUST NOT clear forkedEventsTruncated or mark hydrated
      parentMode = 'partial'
      await h.sourceSnapshot('child-cold')
      const afterPartial = sessions.get('acp:child-cold')!
      expect(afterPartial.forkedEventsTruncated).toBe(true)
      expect(afterPartial.hydrated).toBe(false)

      // (3) Once full parent covering forkBoundaryTurn is readable, retry recovers event 1, clears flag, and marks hydrated
      parentMode = 'full'
      const recovered = await h.sourceSnapshot('child-cold')
      const afterFull = sessions.get('acp:child-cold')!
      expect(afterFull.forkedEventsTruncated).toBeUndefined()
      expect(afterFull.hydrated).toBe(true)
      expect(recovered.entries).toHaveLength(6)
      expect(JSON.stringify(recovered.entries[1])).toContain('EVENT_1_EARLIEST_MARKER')
    } finally {
      await h.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('rejects 50,000-event tail-only parent read during cold fork recovery and recovers only when all 50,001 events including seq 1 return', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-tail-only-50k-'))
    const stateFile = join(dir, 'durable.json')
    const signal = new AbortController().signal

    const fullParentEvents: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { id: 'u-1', role: 'user', content: [{ type: 'text', text: 'EVENT_1_ROOT_ANCHOR' }], source: { kind: 'user' } } } },
    ]
    for (let i = 3; i <= 50_000; i++) {
      fullParentEvents.push({
        type: 'event',
        event: { seq: i, type: 'assistant/delta', time: 1000 + i, data: { turn: 1, text: 'x' } },
      })
    }
    fullParentEvents.push({
      type: 'event',
      event: { seq: 50_001, type: 'turn/end', time: 52_000, data: { turn: 1, reason: { kind: 'completed' } } },
    })
    expect(fullParentEvents).toHaveLength(50_001)
    const truncatedTailOnly = fullParentEvents.slice(1) // seq 2..50001 (50,000 events, missing seq 1!)
    expect(truncatedTailOnly).toHaveLength(50_000)

    let createdCount = 0
    let parentMode: 'full' | 'tail-only' = 'full'
    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: `fork-anchor-${++createdCount}` }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'parent-anchor', title: 'Anchor Parent', createdAt: 1000, updatedAt: 2000 },
        ...(createdCount > 0 ? [{ conversationId: 'fork-anchor-1', title: 'Anchor Parent (Fork)', createdAt: 2001, updatedAt: 2002 }] : []),
      ],
      loadSessionHistory: async sid => {
        if (sid.endsWith('parent-anchor')) {
          return parentMode === 'tail-only' ? truncatedTailOnly : fullParentEvents
        }
        return []
      },
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    const h1 = makeHarness()
    try {
      await h1.sourceCatalog()
      const forked = await h1.sourceCall('parent-anchor', 'thread/fork', {}, signal) as { thread: { id: string } }
      const childId = forked.thread.id
      await h1.close()

      // Persisted snapshot MUST record exact pre-truncation anchors and spill forkedEvents to external sidecar
      const persisted = JSON.parse(await readFile(stateFile, 'utf8'))
      const persistedChild = persisted.sessions[`acp:${childId}`]
      expect(persistedChild.forkedEvents).toBeUndefined()
      expect(persistedChild.forkedEventsExternal).toBe(true)
      const sidecar = new AcpDurableStateStore(stateFile).loadForkedEvents(`acp:${childId}`)
      expect(sidecar).toHaveLength(50_000)
      expect(persistedChild.forkedEventsTruncated).toBe(true)
      expect(persistedChild.forkedEventsTotalCount).toBe(50_001)
      expect(persistedChild.forkedFirstEventSeq).toBe(1)

      // Cold reopen when parent returns ONLY the 50,000-event tail (seq 2..50001) MUST keep truncated + unhydrated!
      parentMode = 'tail-only'
      const h2 = makeHarness()
      try {
        await h2.sourceCatalog()
        const sessions = (h2 as unknown as {
          sessions: Map<string, { hydrated: boolean; staleHistory?: boolean; forkedEventsTruncated?: boolean }>
        }).sessions
        await h2.sourceSnapshot(childId)
        const afterTailOnly = sessions.get(`acp:${childId}`)!
        expect(afterTailOnly.forkedEventsTruncated).toBe(true)
        expect(afterTailOnly.hydrated).toBe(false)
        expect(afterTailOnly.staleHistory).toBe(true)

        // Retry once parent returns all 50,001 events (seq 1..50001) MUST recover event 1 and mark hydrated
        parentMode = 'full'
        const recovered = await h2.sourceSnapshot(childId)
        const afterFull = sessions.get(`acp:${childId}`)!
        expect(afterFull.forkedEventsTruncated).toBeUndefined()
        expect(afterFull.hydrated).toBe(true)
        expect(recovered.entries).toHaveLength(50_001)
        expect(recovered.entries[0]?.event.seq).toBe(1)
      } finally {
        await h2.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  }, 30_000)

  it('legacy truncated fork without anchors rejects parent read missing event 1 even when longer than saved tail', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-legacy-50k-'))
    const stateFile = join(dir, 'durable.json')

    const fullParentEvents: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { id: 'u-1', role: 'user', content: [{ type: 'text', text: 'LEGACY_EVENT_2' }], source: { kind: 'user' } } } },
    ]
    for (let i = 3; i <= 50_001; i++) {
      fullParentEvents.push({
        type: 'event',
        event: { seq: i, type: 'assistant/delta', time: 1000 + i, data: { turn: 1, text: 'x' } },
      })
    }
    fullParentEvents.push({
      type: 'event',
      event: { seq: 50_002, type: 'turn/end', time: 52_000, data: { turn: 1, reason: { kind: 'completed' } } },
    })
    const savedTail = fullParentEvents.slice(2) // seq 3..50002 (50,000 events)
    const missingEvent1Parent = fullParentEvents.slice(1) // seq 2..50002 (50,001 events > savedTail, still missing seq 1!)

    await writeFile(stateFile, JSON.stringify({
      version: 1,
      archivedSessionIds: [],
      deletedSessionIds: [],
      sessions: {
        'acp:legacy-child-1': {
          cwd: dir,
          createdAt: 2000,
          updatedAt: 3000,
          blank: false,
          forkedFromNativeId: 'legacy-parent',
          forkBoundaryTurn: 1,
          forkedEvents: savedTail,
          forkedEventsTruncated: true,
          // Legacy snapshot: no forkedEventsTotalCount, no forkedFirstEventSeq!
        },
      },
    }))

    let parentMode: 'missing-first' | 'full' = 'missing-first'
    const h = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'unused' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'legacy-parent', title: 'Legacy Parent', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'legacy-child-1', title: 'Legacy Child', createdAt: 2001, updatedAt: 3000 },
      ],
      loadSessionHistory: async sid => {
        if (sid.endsWith('legacy-parent')) {
          return parentMode === 'missing-first' ? missingEvent1Parent : fullParentEvents
        }
        return []
      },
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    try {
      await h.sourceCatalog()
      const sessions = (h as unknown as {
        sessions: Map<string, { hydrated: boolean; staleHistory?: boolean; forkedEventsTruncated?: boolean }>
      }).sessions

      // Parent returns 50,001 events (seq 2..50002) > 50,000 saved tail, but missing seq 1 -> MUST NOT clear flag!
      await h.sourceSnapshot('legacy-child-1')
      const afterPartial = sessions.get('acp:legacy-child-1')!
      expect(afterPartial.forkedEventsTruncated).toBe(true)
      expect(afterPartial.hydrated).toBe(false)
      expect(afterPartial.staleHistory).toBe(true)

      // Parent returns full 50,002 events starting at seq 1 -> MUST recover event 1 and mark hydrated!
      parentMode = 'full'
      const recovered = await h.sourceSnapshot('legacy-child-1')
      const afterFull = sessions.get('acp:legacy-child-1')!
      expect(afterFull.forkedEventsTruncated).toBeUndefined()
      expect(afterFull.hydrated).toBe(true)
      expect(recovered.entries).toHaveLength(50_002)
      expect(recovered.entries[0]?.event.seq).toBe(1)
    } finally {
      await h.close()
      await rm(dir, { recursive: true, force: true })
    }
  }, 30_000)

  it('recovers pre-upgrade Antigravity forkedFirstEventSeq=0 snapshot from 1-based parent', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-origins-'))
    const agyStateFile = join(dir, 'agy-durable.json')

    // Pre-upgrade Antigravity anchored fork (saved with forkedFirstEventSeq: 0, total 50,001)
    const agyOneBasedFull: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { id: 'u-agy', role: 'user', content: [{ type: 'text', text: 'AGY_FIRST_EVENT' }], source: { kind: 'user' } } } },
    ]
    for (let i = 3; i <= 50_000; i++) {
      agyOneBasedFull.push({ type: 'event', event: { seq: i, type: 'assistant/delta', time: 1000 + i, data: { turn: 1, text: 'a' } } })
    }
    agyOneBasedFull.push({ type: 'event', event: { seq: 50_001, type: 'turn/end', time: 52_000, data: { turn: 1, reason: { kind: 'completed' } } } })
    const agyMissingFirst = agyOneBasedFull.slice(0, 50_000)
    const agySavedTailZeroBased = agyOneBasedFull.slice(1).map((entry, idx) => ({
      type: 'event',
      event: { ...entry.event, seq: idx + 1 },
    }))

    await writeFile(agyStateFile, JSON.stringify({
      version: 1,
      sessions: {
        'acp:agy-pre-upgrade': {
          cwd: dir,
          createdAt: 2000,
          updatedAt: 3000,
          blank: false,
          forkedFromNativeId: 'agy-parent',
          forkBoundaryTurn: 1,
          forkedEvents: agySavedTailZeroBased,
          forkedEventsTruncated: true,
          forkedEventsTotalCount: 50_001,
          forkedFirstEventSeq: 0,
        },
      },
    }))

    let agyMode: 'short' | 'full' = 'short'
    const hAgy = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'unused' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'agy-parent', title: 'Agy Parent', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'agy-pre-upgrade', title: 'Agy Pre-Upgrade Child', createdAt: 2001, updatedAt: 3000 },
      ],
      loadSessionHistory: async sid => sid.endsWith('agy-parent') ? (agyMode === 'short' ? agyMissingFirst : agyOneBasedFull) : [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, agyStateFile)

    try {
      await hAgy.sourceCatalog()
      const agySessions = (hAgy as unknown as { sessions: Map<string, { hydrated: boolean; forkedEventsTruncated?: boolean }> }).sessions
      await hAgy.sourceSnapshot('agy-pre-upgrade')
      expect(agySessions.get('acp:agy-pre-upgrade')!.forkedEventsTruncated).toBe(true)
      expect(agySessions.get('acp:agy-pre-upgrade')!.hydrated).toBe(false)

      agyMode = 'full'
      const agyRecovered = await hAgy.sourceSnapshot('agy-pre-upgrade')
      expect(agySessions.get('acp:agy-pre-upgrade')!.forkedEventsTruncated).toBeUndefined()
      expect(agySessions.get('acp:agy-pre-upgrade')!.hydrated).toBe(true)
      expect(agyRecovered.entries).toHaveLength(50_001)
      expect(agyRecovered.entries[0]?.event.seq).toBe(1)
    } finally {
      await hAgy.close()
      await rm(dir, { recursive: true, force: true })
    }
  }, 30_000)

  it('recovers anchored Antigravity forks across 0-based and 1-based parent replays while rejecting replays missing first event', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-agy-origins-'))
    const diskToReplayState = join(dir, 'agy-0to1.json')
    const replayToReplayState = join(dir, 'agy-1to1.json')

    const agyReplayFull: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { id: 'u-agy', role: 'user', content: [{ type: 'text', text: 'AGY_FIRST' }], source: { kind: 'user' } } } },
    ]
    for (let i = 3; i <= 50_000; i++) {
      agyReplayFull.push({ type: 'event', event: { seq: i, type: 'assistant/delta', time: 1000 + i, data: { turn: 1, text: 'c' } } })
    }
    agyReplayFull.push({ type: 'event', event: { seq: 50_001, type: 'turn/end', time: 52_000, data: { turn: 1, reason: { kind: 'completed' } } } })
    const agyDiskFull = agyReplayFull.map((entry, idx) => ({ type: 'event', event: { ...entry.event, seq: idx } })) // seq 0..50000
    const agyDiskMissingZero = agyDiskFull.slice(1) // seq 1..50000 (starts at user/message not turn/start!)
    const agyReplayMissingOne = agyReplayFull.slice(1) // seq 2..50001 (50,000 events)

    await writeFile(diskToReplayState, JSON.stringify({
      version: 1,
      sessions: {
        'acp:agy-disk-child': {
          cwd: dir,
          createdAt: 2000,
          updatedAt: 3000,
          blank: false,
          forkedFromNativeId: 'agy-parent',
          forkBoundaryTurn: 1,
          forkedEvents: agyDiskFull.slice(1),
          forkedEventsTruncated: true,
          forkedEventsTotalCount: 50_001,
          forkedFirstEventSeq: 0,
        },
      },
    }))

    await writeFile(replayToReplayState, JSON.stringify({
      version: 1,
      sessions: {
        'acp:agy-replay-child': {
          cwd: dir,
          createdAt: 2000,
          updatedAt: 3000,
          blank: false,
          forkedFromNativeId: 'agy-parent',
          forkBoundaryTurn: 1,
          forkedEvents: agyReplayFull.slice(1),
          forkedEventsTruncated: true,
          forkedEventsTotalCount: 50_001,
          forkedFirstEventSeq: 1,
        },
      },
    }))

    let modeA: 'missing-zero' | 'replay-full' = 'missing-zero'
    const hA = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'unused' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'agy-parent', title: 'AGY Parent', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'agy-disk-child', title: 'AGY Disk Child', createdAt: 2001, updatedAt: 3000 },
      ],
      loadSessionHistory: async sid => sid.endsWith('agy-parent') ? (modeA === 'missing-zero' ? agyDiskMissingZero : agyReplayFull) : [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, diskToReplayState)

    let modeB: 'missing-one' | 'replay-full' = 'missing-one'
    const hB = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'unused' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'agy-parent', title: 'AGY Parent', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'agy-replay-child', title: 'AGY Replay Child', createdAt: 2001, updatedAt: 3000 },
      ],
      loadSessionHistory: async sid => sid.endsWith('agy-parent') ? (modeB === 'missing-one' ? agyReplayMissingOne : agyReplayFull) : [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, replayToReplayState)

    try {
      await hA.sourceCatalog()
      const sA = (hA as unknown as { sessions: Map<string, { hydrated: boolean; forkedEventsTruncated?: boolean }> }).sessions
      await hA.sourceSnapshot('agy-disk-child')
      expect(sA.get('acp:agy-disk-child')!.forkedEventsTruncated).toBe(true)
      expect(sA.get('acp:agy-disk-child')!.hydrated).toBe(false)

      modeA = 'replay-full'
      const recA = await hA.sourceSnapshot('agy-disk-child')
      expect(sA.get('acp:agy-disk-child')!.forkedEventsTruncated).toBeUndefined()
      expect(sA.get('acp:agy-disk-child')!.hydrated).toBe(true)
      expect(recA.entries).toHaveLength(50_001)
      expect(recA.entries[0]?.event.seq).toBe(1)

      await hB.sourceCatalog()
      const sB = (hB as unknown as { sessions: Map<string, { hydrated: boolean; forkedEventsTruncated?: boolean }> }).sessions
      await hB.sourceSnapshot('agy-replay-child')
      expect(sB.get('acp:agy-replay-child')!.forkedEventsTruncated).toBe(true)
      expect(sB.get('acp:agy-replay-child')!.hydrated).toBe(false)

      modeB = 'replay-full'
      const recB = await hB.sourceSnapshot('agy-replay-child')
      expect(sB.get('acp:agy-replay-child')!.forkedEventsTruncated).toBeUndefined()
      expect(sB.get('acp:agy-replay-child')!.hydrated).toBe(true)
      expect(recB.entries).toHaveLength(50_001)
      expect(recB.entries[0]?.event.seq).toBe(1)
    } finally {
      await hA.close()
      await hB.close()
      await rm(dir, { recursive: true, force: true })
    }
  }, 30_000)

  it('Antigravity anchored fork recovers via real acpHistoryEvents within the 10k ACP cap and fails closed on ACP_HISTORY_TOO_LARGE', async () => {
    const { acpHistoryEvents } = await import('../src/acp/history-events.js')
    const dir = await mkdtemp(join(tmpdir(), 'ahp-fork-agy-real-reader-'))
    const stateFile = join(dir, 'agy-real.json')

    const updates = [
      { kind: 'notification' as const, method: 'session/update', params: { sessionId: 'agy-parent', update: { sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'AGY_REAL_TURN_1' } } } },
      { kind: 'notification' as const, method: 'session/update', params: { sessionId: 'agy-parent', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'AGY_REAL_REPLY_1' } } } },
      { kind: 'notification' as const, method: 'session/update', params: { sessionId: 'agy-parent', update: { sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'AGY_REAL_TURN_2' } } } },
      { kind: 'notification' as const, method: 'session/update', params: { sessionId: 'agy-parent', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'AGY_REAL_REPLY_2' } } } },
    ]
    const realReplayEvents = acpHistoryEvents(updates, 'agy-parent', 'antigravity') as Array<{ type: 'event'; event: Record<string, unknown> }>
    expect(realReplayEvents[0]?.event.seq).toBe(0)
    expect(realReplayEvents[0]?.event.type).toBe('turn/start')

    const diskAnchoredTail = realReplayEvents.slice(-3)
    await writeFile(stateFile, JSON.stringify({
      version: 1,
      sessions: {
        'acp:agy-real-child': {
          cwd: dir,
          createdAt: 2000,
          updatedAt: 3000,
          blank: false,
          forkedFromNativeId: 'agy-parent',
          forkBoundaryTurn: 2,
          forkedEvents: diskAnchoredTail,
          forkedEventsTruncated: true,
          forkedEventsTotalCount: realReplayEvents.length,
          forkedFirstEventSeq: 0,
        },
      },
    }))

    let mode: 'too-large' | 'replay' = 'too-large'
    const h = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'unused' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'agy-parent', title: 'AGY Parent', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'agy-real-child', title: 'AGY Child', createdAt: 2001, updatedAt: 3000 },
      ],
      loadSessionHistory: async sid => {
        if (sid.endsWith('agy-parent')) {
          if (mode === 'too-large') throw Object.assign(new Error('Antigravity history exceeds the transfer limit.'), { code: 'ACP_HISTORY_TOO_LARGE' })
          return realReplayEvents
        }
        return []
      },
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    try {
      await h.sourceCatalog()
      const sessions = (h as unknown as { sessions: Map<string, { hydrated: boolean; staleHistory?: boolean; forkedEventsTruncated?: boolean }> }).sessions

      // Exceeding cap fails closed without clearing forkedEventsTruncated
      await h.sourceSnapshot('agy-real-child')
      expect(sessions.get('acp:agy-real-child')!.forkedEventsTruncated).toBe(true)
      expect(sessions.get('acp:agy-real-child')!.hydrated).toBe(false)
      expect(sessions.get('acp:agy-real-child')!.staleHistory).toBe(true)

      // Within cap, real acpHistoryEvents recovers the anchored fork cleanly
      mode = 'replay'
      const recovered = await h.sourceSnapshot('agy-real-child')
      expect(sessions.get('acp:agy-real-child')!.forkedEventsTruncated).toBeUndefined()
      expect(sessions.get('acp:agy-real-child')!.hydrated).toBe(true)
      expect(recovered.entries).toHaveLength(realReplayEvents.length)
      expect(JSON.stringify(recovered.entries)).toContain('AGY_REAL_TURN_1')
    } finally {
      await h.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('never renders a question below its own answer when live turnCounter drifted ahead of disk transcript numbering', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'agy-turn-skew-'))
    const stateFile = join(dir, 'virtual-state.sqlite')
    let diskRows: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 1, time: 1000, type: 'turn/start', data: { turn: 266 } } },
      { type: 'event', event: { seq: 2, time: 1001, type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: 'prior q' }], source: { kind: 'user', rpcId: 'rpc-266' } } } },
      { type: 'event', event: { seq: 3, time: 1002, type: 'assistant/message', data: { turn: 266, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'prior ans' }] } } } },
      { type: 'event', event: { seq: 4, time: 1003, type: 'turn/end', data: { turn: 266, reason: { kind: 'completed' } } } },
    ]
    const terminal = nativeTerminalFixture()
    const h = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'unused' }),
      listWorkspaces: async () => [{ path: dir, title: 'ws' }],
      listSessions: async () => [{ conversationId: 'conv-skew', title: 'Skew Test', createdAt: 1000, updatedAt: 2000, cwd: dir }],
      loadSessionHistory: async () => diskRows,
      openStream: terminal.openStream,
      prompt: async () => { throw new Error('Unexpected ACP prompt') },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
      call: terminal.call,
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    try {
      await h.sourceCatalog()
      await h.sourceSnapshot('conv-skew')
      const sessMap = (h as unknown as { sessions: Map<string, Record<string, unknown>> }).sessions
      const sess = sessMap.get('acp:conv-skew')!
      // Simulate historical counter/outcome drift (e.g. turnCounter=269 while disk ended at 266)
      sess.turnCounter = 269
      sess.turnOutcomes = { 269: { kind: 'aborted', reason: { kind: 'aborted' }, completed: false, updatedAt: 1500 } }
      // 1) computeNextTurnNumber on hydrated idle Antigravity session follows actual maxEventTurn + 1 (267), not 270!
      const nextTurn = (h as unknown as { computeNextTurnNumber: (s: unknown) => number }).computeNextTurnNumber(sess)
      expect(nextTurn).toBe(267)

      const question = '有什么可见可感知的变化？'
      const answer = '重构前后对比图 ANSWER'
      await h.sourceCall('conv-skew', 'session/prompt', {
        requestId: 'rpc-267', content: [{ type: 'text', text: question }],
      }, new AbortController().signal)
      const beforeDisk = await h.sourceSnapshot('conv-skew')
      expect(beforeDisk.running).toBe(true)
      expect(JSON.stringify(beforeDisk.entries)).not.toContain(question)

      // An older host could leave a live tail numbered 270 after disk turn 266.
      const curEvents = sess.events as Array<{ type: 'event'; event: Record<string, unknown> }>
      sess.events = [
        ...curEvents,
        { type: 'event', event: { seq: 5, time: 2000, type: 'turn/start', data: { turn: 270, turnId: 'turn:270' } } },
        { type: 'event', event: { seq: 6, time: 2000, type: 'step/start', data: { turn: 270, step: 1 } } },
        { type: 'event', event: { seq: 7, time: 2001, type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: question }], source: { kind: 'user', rpcId: 'rpc-267' } } } },
        { type: 'event', event: { seq: 8, time: 2002, type: 'tool/call', data: { turn: 270, step: 1, callId: 'c1', name: 'bash', arguments: '{}' } } },
        { type: 'event', event: { seq: 9, time: 2003, type: 'step/end', data: { turn: 270, step: 1 } } },
        { type: 'event', event: { seq: 10, time: 2004, type: 'turn/end', data: { turn: 270, reason: { kind: 'completed' } } } },
      ]
      diskRows = [
        ...diskRows,
        { type: 'event', event: { seq: 5, time: 2000, type: 'turn/start', data: { turn: 267 } } },
        { type: 'event', event: { seq: 6, time: 2000, type: 'step/start', data: { turn: 267, step: 1 } } },
        { type: 'event', event: { seq: 7, time: 2001, type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: question }], source: { kind: 'user' } } } },
        { type: 'event', event: { seq: 8, time: 2002, type: 'assistant/message', data: { turn: 267, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: answer }] } } } },
        { type: 'event', event: { seq: 9, time: 2003, type: 'step/end', data: { turn: 267, step: 1 } } },
        { type: 'event', event: { seq: 10, time: 2004, type: 'turn/end', data: { turn: 267, reason: { kind: 'completed' } } } },
      ]

      const checkOrdering = (snap: Awaited<ReturnType<typeof h.sourceSnapshot>>) => {
        const turns = snap.entries.filter(row => row.event.type === 'turn/start')
          .map(row => (row.event.data as { turn: number }).turn)
        expect(turns).toEqual([266, 267])
        const messages = snap.entries.filter(row => row.event.type === 'user/message' || row.event.type === 'assistant/message')
          .map(row => row.event)
        expect(messages.map(event => event.type)).toEqual(['user/message', 'assistant/message', 'user/message', 'assistant/message'])
        expect(messages[2]?.data).toMatchObject({ content: [{ text: question }] })
        expect(messages[3]?.data).toMatchObject({ turn: 267, message: { content: [{ text: answer }] } })
      }
      terminal.transcriptChanged('conv-skew')
      await vi.waitFor(async () => {
        const running = await h.sourceSnapshot('conv-skew')
        expect(running.running).toBe(true)
        checkOrdering(running)
      })
      terminal.setState('conv-skew', 'idle')
      const settled = await h.sourceSnapshot('conv-skew')
      expect(settled.running).toBe(false)
      checkOrdering(settled)
      expect(settled.committedCount).toBe(settled.entries.length)
      expect(sess.turnCounter).toBe(267)
    } finally {
      await h.close()
      await rm(dir, { recursive: true, force: true })
    }
  })
})
