import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { describe, expect, it, vi } from 'vitest'
import { loadTranscriptEvents } from '../src/acp/adapters/antigravity/transcript-loader.js'
import { clearP0InterruptionDedupeForTests, recordP0SessionInterruption, registerP0InterruptionSink } from '../src/acp/p0-interruption-trace.js'
import type { AcpClientLike } from '../src/acp/virtual-contract.js'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'
describe('Shard 1 audit regressions', () => {
  it('Item 2: deduplicates reconcile_turn_end_overwrite across restarts and durable reloads', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'p0-dedupe-'))
    const logPath = join(dir, 'p0-session-interruptions.jsonl')
    const prevEnv = process.env.HAPI_DSH_P0_LOG_PATH
    process.env.HAPI_DSH_P0_LOG_PATH = logPath
    const observed: Array<{ turn: number; site: string }> = []
    const unsub = registerP0InterruptionSink(inc => observed.push({ turn: inc.turn, site: inc.site }))
    try {
      clearP0InterruptionDedupeForTests()
      const first = recordP0SessionInterruption({
        backend: 'antigravity',
        sessionId: 'acp:sess-173',
        nativeId: 'sess-173',
        turn: 173,
        site: 'reconcile_turn_end_overwrite',
        reasonKind: 'interrupted',
        cause: 'task_canceled',
        detail: 'first overwrite',
        context: {},
      })
      expect(first).toBeDefined()

      // Simulate Host restart (in-memory dedupe set cleared) with shifted cause
      clearP0InterruptionDedupeForTests()
      const second = recordP0SessionInterruption({
        backend: 'antigravity',
        sessionId: 'acp:sess-173',
        nativeId: 'sess-173',
        turn: 173,
        site: 'reconcile_turn_end_overwrite',
        reasonKind: 'interrupted',
        cause: 'interrupted_turns_latch_overwrite',
        detail: 'second overwrite after restart',
        context: {},
      })
      expect(second).toBeUndefined()
      const lines = (await readFile(logPath, 'utf8')).trim().split('\n').filter(Boolean)
      expect(lines).toHaveLength(1)
      expect(observed).toHaveLength(1)
    } finally {
      unsub()
      clearP0InterruptionDedupeForTests()
      if (prevEnv === undefined) delete process.env.HAPI_DSH_P0_LOG_PATH
      else process.env.HAPI_DSH_P0_LOG_PATH = prevEnv
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('Item 4c: thread/goal/set on antigravity rolls back and surfaces error when native prompt dispatch fails', async () => {
    const fakeClient: AcpClientLike = {
      call: vi.fn(async (method: string) => {
        if (method === 'session/prompt') throw new Error('upstream native goal rejected')
        return {}
      }),
      createSession: vi.fn(async (cwd: string) => ({ sessionId: 'conv-goal-fail', cwd })),
      prompt: vi.fn(),
      cancel: vi.fn(async () => ({ cancelled: true })),
      listDirectory: vi.fn(async () => ({ path: '/repo', entries: [] })),
      loadSessionHistory: vi.fn(async () => []),
      openStream: vi.fn(async () => ({ close: async () => undefined })),
      respond: vi.fn(async () => ({ resolved: true })),
    }
    const harness = new AcpVirtualHarness(fakeClient, { deviceId: 'host-1', name: 'host' }, 'antigravity')
    try {
      const signal = new AbortController().signal
      const created = await harness.sourceCreate('/repo', signal)
      await expect(
        harness.sourceCall(created.nativeId, 'thread/goal/set', { objective: 'Must not persist on failure' }, signal),
      ).rejects.toThrow('upstream native goal rejected')

      const fetched = await harness.sourceCall(created.nativeId, 'thread/goal/get', {}, signal)
      expect(fetched).toEqual({ goal: null })
    } finally {
      await harness.close()
    }
  })

  it('Item 5: transcript-loader closes outage-dropped turn (USER_INPUT -> USER_INPUT without PLANNER_RESPONSE) as interrupted', async () => {
    const baseDir = await mkdtemp(join(tmpdir(), 'agy-outage-turn-'))
    const convId = 'conv-outage-1'
    const logDir = join(baseDir, convId, '.system_generated', 'logs')
    await mkdir(logDir, { recursive: true })
    try {
      const lines = [
        JSON.stringify({ step_index: 1, type: 'USER_INPUT', created_at: '2026-12-03T10:00:00.000Z', content: 'first prompt dropped by outage' }),
        JSON.stringify({ step_index: 2, type: 'USER_INPUT', created_at: '2026-12-03T10:05:00.000Z', content: 'second prompt succeeds' }),
        JSON.stringify({ step_index: 3, type: 'PLANNER_RESPONSE', created_at: '2026-12-03T10:05:05.000Z', content: 'all good now', status: 'DONE' }),
      ]
      await writeFile(join(logDir, 'transcript.jsonl'), `${lines.join('\n')}\n`, 'utf8')
      const events = await loadTranscriptEvents(convId, `acp:${convId}`, baseDir)
      const turnEnds = events.filter(e => e.event.type === 'turn/end').map(e => e.event.data as { turn: number; reason: Record<string, unknown> })
      expect(turnEnds).toHaveLength(2)
      expect(turnEnds[0]).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })
      expect(turnEnds[1]).toMatchObject({ turn: 2, reason: { kind: 'completed' } })
    } finally {
      await rm(baseDir, { recursive: true, force: true })
    }
  })
})
