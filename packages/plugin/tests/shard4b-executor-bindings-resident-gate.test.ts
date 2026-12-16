import { mkdtemp, mkdir, rm, writeFile, appendFile } from 'node:fs/promises'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import { randomUUID } from 'node:crypto'
import { describe, expect, it } from 'vitest'
import { createSessionExecutor, resolveExecutorSessionKeyString } from '../src/acp/session-executor.js'
import { AcpLedgerDb } from '../src/acp/acp-ledger-db.js'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
import { loadTranscriptEventsSlice, clearTranscriptLoaderCache, discoverAntigravitySessions } from '../src/acp/adapters/antigravity/transcript-loader.js'
import { deleteTranscriptOnDisk } from '../src/acp/adapters/transcript-surgery.js'
const nodeRequire = createRequire(import.meta.url)
const { DatabaseSync } = nodeRequire('node:sqlite') as typeof import('node:sqlite')

const tempBase = process.env.TMPDIR || '/mnt/cache/data-cache'

describe('Shard 4B Gate — Unified SessionExecutor, Durable operationId Bindings, & Zero Resident History', () => {
  it('Item 2a: namespaces executor_sessions safely while keeping antigravity bare nativeSid backward-compatible and migrating legacy schemas', async () => {
    const dir = await mkdtemp(join(tempBase, 'shard4b-ns-'))
    try {
      const dbPath = join(dir, 'legacy-executor.sqlite')
      const rawDb = new DatabaseSync(dbPath)
      // Simulate pre-upgrade `executor_sessions` table WITHOUT `native_session_id` column and an existing bare Antigravity row
      rawDb.exec(`
        CREATE TABLE executor_sessions (
          source_session_id TEXT PRIMARY KEY,
          engine_key TEXT NOT NULL DEFAULT 'antigravity',
          access_mode TEXT NOT NULL DEFAULT 'managed',
          owner_broker_id TEXT,
          writer_generation INTEGER NOT NULL DEFAULT 1,
          phase TEXT NOT NULL DEFAULT 'idle',
          active_run_id TEXT,
          active_operation_id TEXT,
          active_engine_generation TEXT,
          active_wire_id INTEGER,
          active_item_id TEXT,
          terminal_kind TEXT,
          terminal_source TEXT,
          cancel_requested_run_id TEXT,
          cancel_target_engine_generation TEXT,
          cancel_target_wire_id INTEGER,
          cancel_state TEXT,
          auto_drain_paused INTEGER NOT NULL DEFAULT 0,
          user_paused INTEGER NOT NULL DEFAULT 0,
          pause_reason TEXT,
          background_wait_json TEXT NOT NULL DEFAULT '[]',
          detached_bg_without_notice INTEGER NOT NULL DEFAULT 0,
          db_not_fully_idle INTEGER NOT NULL DEFAULT 0,
          db_probe_state TEXT,
          bg_observation_seq INTEGER NOT NULL DEFAULT 0,
          foreground_settled INTEGER NOT NULL DEFAULT 0,
          revision INTEGER NOT NULL DEFAULT 1,
          created_at INTEGER NOT NULL DEFAULT 1000,
          updated_at INTEGER NOT NULL
        );
      `)
      rawDb.prepare(`
        INSERT INTO executor_sessions (source_session_id, engine_key, phase, revision, created_at, updated_at)
        VALUES ('agy-live-conv-1', 'antigravity', 'idle', 7, 1000, 1000)
      `).run()
      rawDb.close()

      const db = new DatabaseSync(dbPath)
      try {
        const exec = createSessionExecutor(db, {
          brokerId: 'test-ns',
          attachmentDir: join(dir, 'attachments'),
        })

        // 1) Antigravity & antigravity-desktop hit bare nativeSid seamlessly
        expect(resolveExecutorSessionKeyString('agy-live-conv-1', 'antigravity')).toBe('agy-live-conv-1')
        expect(resolveExecutorSessionKeyString('agy-desk-conv-1', 'antigravity-desktop')).toBe('agy-desk-conv-1')
        const agySnap = exec.getSnapshot('agy-live-conv-1', { engineKey: 'antigravity' })
        expect(agySnap.revision).toBe(7)
        expect(agySnap.nativeSessionId).toBe('agy-live-conv-1')

        // 2) Non-Antigravity backends namespace as `${baseBackend}:${nativeSid}` and store bare `native_session_id`,
        // preventing cross-backend collision even if two engines share the same raw session UUID!
        const sharedUuid = 'shared-uuid-99'
        for (const backend of ['claude', 'hermes', 'opencode', 'cursor', 'pi'] as const) {
          const engineKey = backend === 'cursor' || backend === 'pi' ? `${backend}:${sharedUuid}` : backend
          const key = resolveExecutorSessionKeyString(sharedUuid, engineKey)
          expect(key).toBe(`${backend}:${sharedUuid}`)
          const enq = exec.enqueue({
            operationId: `op-${backend}-1`,
            sessionId: key,
            nativeSessionId: sharedUuid,
            engineKey,
            holdInQueue: true,
            payload: { prompt: [{ type: 'text', text: `hello ${backend}` }], text: `hello ${backend}` },
          })
          expect(enq.ok).toBe(true)
        }

        for (const backend of ['claude', 'hermes', 'opencode', 'cursor', 'pi'] as const) {
          const key = `${backend}:${sharedUuid}`
          const snap = exec.getSnapshot(key)
          expect(snap.sourceSessionId).toBe(key)
          expect(snap.nativeSessionId).toBe(sharedUuid)
          expect(snap.queue).toHaveLength(1)
          expect((snap.queue[0]!.payload as { text?: string }).text).toBe(`hello ${backend}`)
        }
      } finally {
        db.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('Item 2c: migrates legacy ledger queues without auto-resending unverified inFlight items', async () => {
    const dir = await mkdtemp(join(tempBase, 'shard4b-gw-all-'))
    try {
      // One-time startup migration of legacy `inFlightQueuedItem` -> `unverified` + `queuedPrompts` -> `queued`
      const migStateFile = join(dir, 'legacy-mig.json')
      const ledger = new AcpLedgerDb(migStateFile)
      ledger.savePersistedStateSync({
        version: 1,
        archivedSessionIds: [],
        deletedSessionIds: [],
        sessions: {
          'claude:conv-mig': {
            cwd: dir,
            updatedAt: 1000,
            blank: false,
            inFlightQueuedItem: {
              id: 'inf-legacy-1',
              requestId: 'op-inf-legacy-1',
              text: 'Unconfirmed crash item',
              images: [],
              imageBlocks: [],
            },
            queuedPrompts: [
              {
                id: 'q-legacy-2',
                requestId: 'op-q-legacy-2',
                text: 'Queued behind unconfirmed',
                images: [],
                imageBlocks: [],
              },
            ],
          } as never,
        },
      })
      ledger.close()

      const migDispatched: string[] = []
      const migHarness = new AcpVirtualHarness({
        createSession: async () => ({ sessionId: 'conv-mig' }),
        listWorkspaces: async () => [{ path: dir }],
        listSessions: async () => [{ conversationId: 'conv-mig', cwd: dir, title: 'Mig', createdAt: 1000, updatedAt: 2000 }],
        loadSessionHistory: async () => [],
        openStream: async () => ({ close: async () => {} }),
        prompt: async (_sid, text) => { migDispatched.push(text); return { accepted: true } },
        cancel: async () => ({ cancelled: true }),
        listDirectory: async () => ({}),
        respond: async () => ({}),
      }, { deviceId: 'host-mig', name: 'Host' }, 'claude', undefined, undefined, migStateFile)

      try {
        const signal = new AbortController().signal
        await migHarness.sourceCatalog()
        // MUST NOT have auto-resent the unverified inFlightQueuedItem!
        expect(migDispatched).toEqual([])
        const qList = await migHarness.sourceCall('conv-mig', 'hhpi/queue/list', {}, signal) as {
          unverifiedItem: { itemId: string; operationId: string; previewText: string } | null
          data: Array<{ id: string; state: string }>
        }
        expect(qList.unverifiedItem).toMatchObject({
          itemId: 'inf-legacy-1',
          operationId: 'op-inf-legacy-1',
          previewText: 'Unconfirmed crash item',
        })
        expect(qList.data.map(d => `${d.id}:${d.state}`)).toEqual([
          'inf-legacy-1:unverified',
          'q-legacy-2:queued',
        ])
        // Also verify zero legacy memory structures exist on harness or session
        const rawSess = (migHarness as unknown as { sessions: Map<string, Record<string, unknown>> }).sessions.get('claude:conv-mig')!
        expect('queuedPrompts' in rawSess).toBe(false)
        expect('inFlightQueuedItem' in rawSess).toBe(false)
      } finally {
        await migHarness.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('Item 3: binds rpcId strictly from explicit native operation_id or durable ID bindings and leaves concurrent CLI identical-text user prompts anonymous', async () => {
    const dir = await mkdtemp(join(tempBase, 'shard4b-opbind-'))
    try {
      // Antigravity transcript loader: 3 identical-text user messages ('git status')
      const agySid = randomUUID()
      const brainDir = join(dir, 'brain')
      const agyLogDir = join(brainDir, agySid, '.system_generated', 'logs')
      await mkdir(agyLogDir, { recursive: true })
      const agyTranscript = join(agyLogDir, 'transcript.jsonl')
      const agySteps = [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T01:00:00Z', content: 'git status', operation_id: 'op-explicit-agy-1' },
        { step_index: 1, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T01:00:01Z', content: 'clean 1' },
        { step_index: 2, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T01:00:02Z', content: 'git status' },
        { step_index: 3, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T01:00:03Z', content: 'clean 2' },
        { step_index: 4, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T01:00:04Z', content: 'git status' },
        { step_index: 5, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T01:00:05Z', content: 'clean 3' },
      ]
      await writeFile(agyTranscript, agySteps.map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')

      clearTranscriptLoaderCache()
      const agySlice = await loadTranscriptEventsSlice(agySid, `acp:${agySid}`, brainDir, {
        operationBindings: { 'step:2': 'op-bound-agy-2' },
      })
      const agyUserSources = agySlice.entries
        .filter(e => e.event.type === 'user/message')
        .map(e => ((e.event.data as { source?: { kind?: string; rpcId?: string } }).source))
      expect(agyUserSources).toEqual([
        { kind: 'user', rpcId: 'op-explicit-agy-1' },
        { kind: 'user', rpcId: 'op-bound-agy-2' },
        { kind: 'user' }, // Concurrent CLI user prompt with identical text MUST remain anonymous!
      ])
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('Item 1: retains 0 resident committed events in session.events while serving O(|tail|) incremental slices and on-demand thread/read, search, and fork', async () => {
    const dir = await mkdtemp(join(tempBase, 'shard4b-resident-'))
    try {
      const sid = randomUUID()
      const brainDir = join(dir, 'brain')
      const logDir = join(brainDir, sid, '.system_generated', 'logs')
      await mkdir(logDir, { recursive: true })
      const compactPath = join(logDir, 'transcript.jsonl')
      const fullPath = join(logDir, 'transcript_full.jsonl')

      // Write 3 settled turns (including a truncated tool output backfilled via byte span from transcript_full.jsonl)
      const initialCompact = [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T02:00:00Z', content: 'Turn one needle alpha', workspace_uris: [`file://${dir}`] },
        {
          step_index: 1,
          type: 'PLANNER_RESPONSE',
          status: 'DONE',
          created_at: '2026-12-07T02:00:01Z',
          content: 'Reply one',
          truncated_fields: ['tool_calls'],
          tool_calls: [{ id: 'tc-1', name: 'run_command', args: { CommandLine: 'echo full' }, result: 'TRUNC...' }],
        },
        { step_index: 2, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T02:00:02Z', content: 'Turn two question' },
        { step_index: 3, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T02:00:03Z', content: 'Reply two' },
        { step_index: 4, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T02:00:04Z', content: 'Turn three question' },
        { step_index: 5, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T02:00:05Z', content: 'Reply three' },
      ]
      const initialFull = initialCompact.map(step =>
        step.step_index === 1
          ? {
              ...step,
              truncated_fields: undefined,
              tool_calls: [{ id: 'tc-1', name: 'run_command', args: { CommandLine: 'echo full' }, result: 'UNTRUNCATED_FULL_RESULT_PAYLOAD' }],
            }
          : step,
      )
      await writeFile(compactPath, initialCompact.map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')
      await writeFile(fullPath, initialFull.map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')
      clearTranscriptLoaderCache()

      let forkedId = ''
      const harness = new AcpVirtualHarness({
        createSession: async () => {
          forkedId = randomUUID()
          return { sessionId: forkedId }
        },
        listWorkspaces: async () => [{ path: dir }],
        listSessions: async () => [{ conversationId: sid, cwd: dir, title: 'Zero Resident Session', createdAt: 1000, updatedAt: 2000 }],
        loadSessionHistory: async (reqSid) => {
          const native = reqSid.replace(/^acp:/, '')
          const sl = await loadTranscriptEventsSlice(native, `acp:${native}`, brainDir, { immutableEntries: true })
          return sl.entries
        },
        call: async (method: string, params?: Record<string, unknown>) => {
          if (method === 'dsh/sessionHistory') {
            const p = (params ?? {}) as { sessionId?: string; knownSettledCount?: number; beforeSeq?: number; throughSeq?: number; limit?: number }
            const native = String(p.sessionId ?? '').replace(/^acp:/, '')
            const sl = await loadTranscriptEventsSlice(native, `acp:${native}`, brainDir, {
              immutableEntries: true,
              ...(typeof p.knownSettledCount === 'number' ? { knownSettledCount: p.knownSettledCount } : {}),
              ...(typeof p.beforeSeq === 'number' ? { beforeSeq: p.beforeSeq } : {}),
              ...(typeof p.throughSeq === 'number' ? { throughSeq: p.throughSeq } : {}),
              ...(typeof p.limit === 'number' ? { limit: p.limit } : {}),
            })
            return {
              events: sl.entries,
              ...(typeof p.knownSettledCount === 'number' && sl.baseOffset > 0 ? { baseOffset: sl.baseOffset } : {}),
              ...(sl.paged ? { paged: true, hasMore: sl.hasMore, maxTurn: sl.maxTurn } : {}),
              totalLength: sl.totalLength,
              settledCount: sl.settledCount,
              inFlight: sl.inFlight,
            }
          }
          if (method === 'dsh/sessionResolve') {
            return { found: true, dbRunning: false, dbNotFullyIdle: false, inFlight: false }
          }
          return {}
        },
        openStream: async () => ({ close: async () => {} }),
        prompt: async () => ({ accepted: true }),
        cancel: async () => ({ cancelled: true }),
        listDirectory: async () => ({}),
        respond: async () => ({}),
      }, { deviceId: 'host-z', name: 'Host' }, 'antigravity', undefined, undefined, join(dir, 'state.json'))

      try {
        harness.setPathOverrides({ homeDir: dir, antigravityBrainDir: brainDir })
        await harness.sourceCatalog()

        // Cold read returns full 3-turn history with untruncated tool output, while `session.events` drops to 0 resident events!
        const coldSnap = await harness.sourceSnapshot(sid)
        expect(coldSnap.baseOffset ?? 0).toBe(0)
        expect(JSON.stringify(coldSnap.entries)).toContain('UNTRUNCATED_FULL_RESULT_PAYLOAD')
        const priorCommittedCount = coldSnap.committedCount!
        expect(priorCommittedCount).toBe(coldSnap.entries.length)
        const priorAnchor = coldSnap.entries[priorCommittedCount - 1]!.event

        const internalSession = (harness as unknown as { sessions: Map<string, { events: unknown[]; committedTurnMax?: number; committedSeqMax?: number }> }).sessions.get(`acp:${sid}`)!
        expect(internalSession.events).toHaveLength(0)
        expect(internalSession.committedTurnMax).toBe(3)
        expect(internalSession.committedSeqMax).toBeGreaterThan(0)

        // Append Turn 4 to disk -> incremental `sourceSnapshot` returns ONLY `[priorAnchor, ...turn4]` in O(|tail|) and drops back to 0 resident events!
        const turn4Steps = [
          { step_index: 6, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T02:00:06Z', content: 'Turn four incremental' },
          { step_index: 7, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T02:00:07Z', content: 'Reply four delta' },
        ]
        await appendFile(compactPath, turn4Steps.map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')
        await appendFile(fullPath, turn4Steps.map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')

        const deltaSnap = await harness.sourceSnapshot(sid, {
          committedCount: priorCommittedCount,
          committedAnchor: priorAnchor,
          committedRevision: coldSnap.committedRevision,
        })
        expect(deltaSnap.baseOffset).toBe(priorCommittedCount - 1)
        expect(deltaSnap.entries[0]!.event).toBe(priorAnchor)
        expect(deltaSnap.entries.length).toBeLessThan(coldSnap.entries.length)
        expect(JSON.stringify(deltaSnap.entries)).toContain('Reply four delta')
        expect(internalSession.events).toHaveLength(0)
        expect(internalSession.committedTurnMax).toBe(4)

        // On-demand `thread/read(includeTurns: true)`, `thread/search`, and `thread/fork` reconstruct full 4 turns while keeping `session.events` at 0!
        const signal = new AbortController().signal
        const threadRead = await harness.sourceCall(sid, 'thread/read', { includeTurns: true }, signal) as { thread: { turns: unknown[] } }
        expect(threadRead.thread.turns).toHaveLength(4)
        expect(internalSession.events).toHaveLength(0)

        const searchRes = await harness.sourceCall(sid, 'thread/search', { query: 'needle alpha' }, signal) as { data: Array<{ threadId: string }> }
        expect(searchRes.data.map(d => d.threadId)).toContain(sid)
        expect(internalSession.events).toHaveLength(0)

        const forkRes = await harness.sourceCall(sid, 'thread/fork', { maxTurn: 2 }, signal) as { forkedFrom: string; thread: { id: string } }
        expect(forkRes.forkedFrom).toBe(sid)
        expect(forkRes.thread.id).toBe(forkedId)
        expect(internalSession.events).toHaveLength(0)
      } finally {
        await harness.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('serves a lagging committedCount with native operation IDs in the incremental tail', async () => {
    const dir = await mkdtemp(join(tempBase, 'shard4b-att-lag-'))
    try {
      const sid = randomUUID()
      const brainDir = join(dir, 'brain')
      const logDir = join(brainDir, sid, '.system_generated', 'logs')
      await mkdir(logDir, { recursive: true })
      const compactPath = join(logDir, 'transcript.jsonl')
      const initialSteps = [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T03:00:00Z', content: 'Turn 1', workspace_uris: [`file://${dir}`] },
        { step_index: 1, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T03:00:01Z', content: 'Answer 1' },
      ]
      await writeFile(compactPath, initialSteps.map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')
      clearTranscriptLoaderCache()

      let fullHistoryCallsWithoutKnownSettled = 0
      const harness = new AcpVirtualHarness({
        createSession: async () => ({ sessionId: randomUUID() }),
        listWorkspaces: async () => [{ path: dir }],
        listSessions: async () => [{ conversationId: sid, cwd: dir, title: 'Spooled Att & Lag Slice', createdAt: 1000, updatedAt: 2000 }],
        loadSessionHistory: async (reqSid) => {
          fullHistoryCallsWithoutKnownSettled++
          const native = reqSid.replace(/^acp:/, '')
          const sl = await loadTranscriptEventsSlice(native, `acp:${native}`, brainDir, {
            immutableEntries: true,
            omitImageData: true,
          })
          return sl.entries
        },
        call: async (method: string, params?: Record<string, unknown>) => {
          if (method === 'dsh/sessionHistory') {
            const p = (params ?? {}) as { sessionId?: string; knownSettledCount?: number }
            if (typeof p.knownSettledCount !== 'number') fullHistoryCallsWithoutKnownSettled++
            const native = String(p.sessionId ?? '').replace(/^acp:/, '')
            const sl = await loadTranscriptEventsSlice(native, `acp:${native}`, brainDir, {
              immutableEntries: true,
              omitImageData: true,
              ...(typeof p.knownSettledCount === 'number' ? { knownSettledCount: p.knownSettledCount } : {}),
            })
            return {
              events: sl.entries,
              ...(typeof p.knownSettledCount === 'number' ? { baseOffset: sl.baseOffset } : {}),
              totalLength: sl.totalLength,
              settledCount: sl.settledCount,
              inFlight: sl.inFlight,
            }
          }
          if (method === 'dsh/sessionResolve') {
            return { found: true, dbRunning: false, dbNotFullyIdle: false, inFlight: false }
          }
          return {}
        },
        openStream: async () => ({ close: async () => {} }),
        prompt: async () => ({ accepted: true }),
        cancel: async () => ({ cancelled: true }),
        listDirectory: async () => ({}),
        respond: async () => ({}),
      }, { deviceId: 'host-att', name: 'Host' }, 'antigravity', undefined, undefined, join(dir, 'state.json'))

      try {
        harness.setPathOverrides({ homeDir: dir, antigravityBrainDir: brainDir })
        await harness.sourceCatalog()
        fullHistoryCallsWithoutKnownSettled = 0
        const snap1 = await harness.sourceSnapshot(sid)
        expect(fullHistoryCallsWithoutKnownSettled).toBe(1)
        const k1 = snap1.committedCount!
        const anchor1 = snap1.entries[k1 - 1]!.event

        await appendFile(compactPath, [
          { step_index: 2, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T03:00:02Z', content: 'Turn 2', operation_id: 'op-t2' },
          { step_index: 3, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T03:00:03Z', content: 'Answer 2' },
        ].map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')

        const snap2 = await harness.sourceSnapshot(sid, {
          committedCount: k1,
          committedAnchor: anchor1,
          committedRevision: snap1.committedRevision,
        })
        expect(snap2.baseOffset).toBe(k1 - 1)
        expect(snap2.committedCount).toBeGreaterThan(k1)
        expect(fullHistoryCallsWithoutKnownSettled).toBe(1)

        await appendFile(compactPath, [
          { step_index: 4, type: 'USER_INPUT', status: 'DONE', created_at: '2026-12-07T03:00:04Z', content: 'Turn 3', operation_id: 'op-t3' },
          { step_index: 5, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: '2026-12-07T03:00:05Z', content: 'Answer 3' },
        ].map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')

        const laggingSnap = await harness.sourceSnapshot(sid, {
          committedCount: k1,
          committedAnchor: anchor1,
          committedRevision: snap1.committedRevision,
        })
        // Must serve incremental slice right from `k1 - 1` starting with exact `anchor1`, with ZERO full-history fallbacks!
        expect(fullHistoryCallsWithoutKnownSettled).toBe(1)
        expect(laggingSnap.baseOffset).toBe(k1 - 1)
        expect(laggingSnap.entries[0]!.event).toBe(anchor1)
        const serializedLagging = JSON.stringify(laggingSnap.entries)
        expect(serializedLagging).toContain('Answer 2')
        expect(serializedLagging).toContain('Answer 3')
        expect(serializedLagging).toContain('op-t2')
        expect(serializedLagging).toContain('op-t3')
      } finally {
        await harness.close()
      }
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('Item 5: publishes the delayed assistant response from disk without a third turn and preserves sibling history after delete', async () => {
    const dir = await mkdtemp(join(tempBase, 'shard4b-turn2-answer-'))
    try {
      const sid = randomUUID()
      const brainDir = join(dir, 'brain')
      const logDir = join(brainDir, sid, '.system_generated', 'logs')
      await mkdir(logDir, { recursive: true })
      const compactPath = join(logDir, 'transcript.jsonl')
      const nowIso = new Date().toISOString()
      await writeFile(compactPath, [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: 'Turn 1 question' },
        { step_index: 1, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: nowIso, content: 'Turn 1 answer' },
      ].map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')
      clearTranscriptLoaderCache()

      const harness = new AcpVirtualHarness({
        createSession: async () => ({ sessionId: randomUUID() }),
        listWorkspaces: async () => [{ path: dir }],
        listSessions: async () => [{ conversationId: sid, cwd: dir, title: 'Rust HHPI', createdAt: 1000, updatedAt: 2000 }],
        loadSessionHistory: async (reqSid) => {
          const native = reqSid.replace(/^acp:/, '')
          const slice = await loadTranscriptEventsSlice(native, `acp:${native}`, brainDir, {
            immutableEntries: true,
            omitImageData: true,
          })
          return slice.entries
        },
        call: async (method: string, params?: Record<string, unknown>) => {
          if (method === 'dsh/sessionResolve') {
            return { found: true, sessionId: sid, cwd: dir, inFlight: false, dbRunning: false, dbNotFullyIdle: false }
          }
          if (method === 'dsh/sessionHistory') {
            const native = String(params?.sessionId ?? sid).replace(/^acp:/, '')
            const knownSettledCount = typeof params?.knownSettledCount === 'number' ? params.knownSettledCount : undefined
            const bindings = (params?.operationBindings && typeof params.operationBindings === 'object')
              ? params.operationBindings as Record<string, string>
              : undefined
            const slice = await loadTranscriptEventsSlice(native, `acp:${native}`, brainDir, {
              immutableEntries: true,
              omitImageData: true,
              ...(knownSettledCount !== undefined ? { knownSettledCount } : {}),
              ...(bindings ? { operationBindings: bindings } : {}),
            })
            return {
              ...(knownSettledCount !== undefined ? { baseOffset: slice.baseOffset } : {}),
              totalLength: slice.totalLength,
              settledCount: slice.settledCount,
              inFlight: slice.inFlight,
              events: slice.entries,
            }
          }
          return {}
        },
        openStream: async () => ({ close: async () => {} }),
        prompt: async () => ({ accepted: true }),
        cancel: async () => ({ cancelled: true }),
        listDirectory: async () => ({}),
        respond: async () => ({}),
      }, { deviceId: 'host-turn2', name: 'Host' }, 'antigravity', undefined, undefined, join(dir, 'vh-turn2.sqlite'))

      try {
        harness.setPathOverrides({ homeDir: dir, antigravityBrainDir: brainDir })
        await harness.sourceCatalog()
        const snap1 = await harness.sourceSnapshot(sid)
        const k1 = snap1.committedCount!
        const anchor1 = snap1.entries[k1 - 1]!.event
        expect(k1).toBe(6)
        expect(snap1.diskAuthoritative).toBe(true)

        const t2StartIso = new Date().toISOString()
        await appendFile(compactPath, JSON.stringify({
          step_index: 2,
          type: 'USER_INPUT',
          status: 'DONE',
          created_at: t2StartIso,
          content: '帮我rephrase一下我的问题',
        }) + '\n', 'utf8')

        const snapMidFlush = await harness.sourceSnapshot(sid, {
          committedCount: k1,
          committedAnchor: anchor1,
          committedRevision: snap1.committedRevision,
        })
        // Critical invariant: while Turn 2 on disk only has USER_INPUT (unclosed), it MUST NOT be sealed into committedCount or marked diskAuthoritative!
        expect(snapMidFlush.committedCount).toBe(k1)
        expect(snapMidFlush.diskAuthoritative).toBe(false)

        // 30ms later, PLANNER_RESPONSE flushes to transcript.jsonl — NO Turn 3 prompt is sent!
        await appendFile(compactPath, JSON.stringify({
          step_index: 3,
          type: 'PLANNER_RESPONSE',
          status: 'DONE',
          created_at: new Date().toISOString(),
          content: '按不同使用场景提供 4 个改写版本，可直接复制',
        }) + '\n', 'utf8')

        const snapAfterFlush = await harness.sourceSnapshot(sid, {
          committedCount: k1,
          committedAnchor: anchor1,
          committedRevision: snap1.committedRevision,
        })
        expect(snapAfterFlush.diskAuthoritative).toBe(true)
        expect(snapAfterFlush.committedCount).toBe(12)
        expect(JSON.stringify(snapAfterFlush.entries)).toContain('按不同使用场景提供 4 个改写版本，可直接复制')
        const internalSess = (harness as unknown as { sessions: Map<string, { events: unknown[] }> }).sessions.get(`acp:${sid}`)!
        expect(internalSess.events.length).toBe(0)
      } finally {
        await harness.close()
      }

      // Scoped Antigravity transcript delete evicts ONLY deleted conversationId without wiping sibling cached transcripts
      const siblingSid = randomUUID()
      const siblingLogDir = join(brainDir, siblingSid, '.system_generated', 'logs')
      await mkdir(siblingLogDir, { recursive: true })
      await writeFile(join(siblingLogDir, 'transcript.jsonl'), [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: 'Sibling keep cached' },
        { step_index: 1, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: nowIso, content: 'Sibling answer' },
      ].map(s => JSON.stringify(s)).join('\n') + '\n', 'utf8')
      await discoverAntigravitySessions('', 50, brainDir)
      const sibBefore = await loadTranscriptEventsSlice(siblingSid, `acp:${siblingSid}`, brainDir, { immutableEntries: true })
      const delRes = await deleteTranscriptOnDisk('antigravity', sid, dir, { antigravityBrainDir: brainDir })
      expect(delRes.deletedOnDisk).toBe(true)
      const sibAfter = await loadTranscriptEventsSlice(siblingSid, `acp:${siblingSid}`, brainDir, {
        knownSettledCount: sibBefore.totalLength,
        immutableEntries: true,
      })
      // Sibling incremental cache MUST remain warm (baseOffset === totalLength, 0 re-read events)!
      expect(sibAfter.baseOffset).toBe(sibBefore.totalLength)
      expect(sibAfter.entries.length).toBe(0)
    } finally {
      await rm(dir, { recursive: true, force: true })
    }
  })
})
