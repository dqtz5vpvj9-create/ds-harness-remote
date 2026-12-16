import { afterEach, describe, expect, it, vi } from 'vitest'
import { promises as fsPromises } from 'node:fs'
import { mkdtemp, mkdir, appendFile, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { clearTranscriptLoaderCache, loadTranscriptEvents } from '../src/acp/adapters/antigravity/transcript-loader.js'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function makeTurnLines(startTurn: number, count: number, baseTime: number): string[] {
  const lines: string[] = []
  for (let i = 0; i < count; i++) {
    const t = startTurn + i
    const stepBase = t * 2
    lines.push(JSON.stringify({
      step_index: stepBase,
      created_at: new Date(baseTime + stepBase * 1000).toISOString(),
      status: 'DONE',
      type: 'USER_INPUT',
      content: `Turn ${t} prompt ${'p'.repeat(180)}`,
    }))
    lines.push(JSON.stringify({
      step_index: stepBase + 1,
      created_at: new Date(baseTime + (stepBase + 1) * 1000).toISOString(),
      status: 'DONE',
      type: 'PLANNER_RESPONSE',
      content: `Turn ${t} reply ${'r'.repeat(420)}`,
    }))
  }
  return lines
}

describe('ACP single-line append workload & retry ownership gate', () => {
  const tempDirs: string[] = []
  afterEach(async () => {
    vi.useRealTimers()
    clearTranscriptLoaderCache()
    for (const dir of tempDirs.splice(0)) {
      await rm(dir, { recursive: true, force: true }).catch(() => undefined)
    }
  })

  it('reads only delta bytes on single-line append and stays identical to cold read after late full record', async () => {
    const baseDir = await mkdtemp(join(tmpdir(), 'acp-append-gate-'))
    tempDirs.push(baseDir)
    const convId = '11111111-2222-3333-4444-555555555555'
    const logsDir = join(baseDir, convId, '.system_generated', 'logs')
    await mkdir(logsDir, { recursive: true })
    const compactPath = join(logsDir, 'transcript.jsonl')
    const fullPath = join(logsDir, 'transcript_full.jsonl')
    const baseTime = 1_700_000_000_000

    // Pre-warm 150 turns (~110 KiB compact transcript)
    const initialLines = makeTurnLines(1, 150, baseTime)
    await writeFile(compactPath, `${initialLines.join('\n')}\n`, 'utf8')
    const initialSize = Buffer.byteLength(`${initialLines.join('\n')}\n`, 'utf8')
    expect(initialSize).toBeGreaterThan(90_000)

    const sessionId = `antigravity:${convId}`
    const warmEvents = await loadTranscriptEvents(convId, sessionId, baseDir)
    expect(warmEvents.length).toBeGreaterThan(200)

    // Measure actual read bytes across both fs.promises.open().read() and fs.promises.readFile()
    let bytesReadOnAppend = 0
    const origOpen = fsPromises.open.bind(fsPromises)
    const origReadFile = fsPromises.readFile.bind(fsPromises)
    const spyOpen = vi.spyOn(fsPromises, 'open').mockImplementation(async (...args) => {
      const handle = await origOpen(...args)
      const origRead = handle.read.bind(handle)
      handle.read = (async (...readArgs: Parameters<typeof handle.read>) => {
        const res = await origRead(...readArgs)
        bytesReadOnAppend += res.bytesRead
        return res
      }) as typeof handle.read
      return handle
    })
    const spyReadFile = vi.spyOn(fsPromises, 'readFile').mockImplementation((async (...args: Parameters<typeof fsPromises.readFile>) => {
      const out = await origReadFile(...args)
      bytesReadOnAppend += typeof out === 'string' ? Buffer.byteLength(out, 'utf8') : out.byteLength
      return out
    }) as typeof fsPromises.readFile)

    // Append 1 new turn with a truncated field + late transcript_full.jsonl entry
    const appendedUser = JSON.stringify({
      step_index: 500,
      created_at: new Date(baseTime + 500_000).toISOString(),
      status: 'DONE',
      type: 'USER_INPUT',
      content: 'Late append prompt',
    })
    const appendedAssistantTrunc = JSON.stringify({
      step_index: 501,
      created_at: new Date(baseTime + 501_000).toISOString(),
      status: 'DONE',
      type: 'PLANNER_RESPONSE',
      truncated_fields: ['content'],
      content: 'Truncated preview...',
    })
    const appendedFull = JSON.stringify({
      step_index: 501,
      created_at: new Date(baseTime + 501_000).toISOString(),
      status: 'DONE',
      type: 'PLANNER_RESPONSE',
      content: 'Full restored assistant response after late write',
    })
    const deltaPayload = `${appendedUser}\n${appendedAssistantTrunc}\n`
    await appendFile(compactPath, deltaPayload, 'utf8')
    await writeFile(fullPath, `${appendedFull}\n`, 'utf8')

    const incrementalEvents = await loadTranscriptEvents(convId, sessionId, baseDir)
    spyOpen.mockRestore()
    spyReadFile.mockRestore()

    // Disk read must be O(delta), not full 110 KiB file re-read
    const expectedDeltaMax = Buffer.byteLength(deltaPayload, 'utf8') + Buffer.byteLength(`${appendedFull}\n`, 'utf8') + 2048
    expect(bytesReadOnAppend).toBeGreaterThan(0)
    expect(bytesReadOnAppend).toBeLessThanOrEqual(expectedDeltaMax)
    expect(bytesReadOnAppend).toBeLessThan(initialSize / 10)

    // Cold-read parity check: incremental result must match fresh cold load identically
    clearTranscriptLoaderCache()
    const coldEvents = await loadTranscriptEvents(convId, sessionId, baseDir)
    expect(incrementalEvents).toEqual(coldEvents)
    const lastAssistant = [...incrementalEvents].reverse().find(e => e.event.type === 'assistant/message')
    expect(JSON.stringify(lastAssistant)).toContain('Full restored assistant response after late write')
  })

  it('keeps at most one pending out-of-turn retry timer per session and prevents stacking external drain snapshots', async () => {
    vi.useFakeTimers()
    const resolvers: Array<(v: unknown[]) => void> = []
    let historyCalls = 0
    const client = {
      call: vi.fn(async () => ({})),
      respond: vi.fn(async () => ({ resolved: true })),
      openStream: vi.fn(async () => ({ streamId: 's1', close: async () => {} })),
      listWorkspaces: vi.fn(async () => [{ path: '/repo', title: 'Repo', sessionCount: 1 }]),
      listSessions: vi.fn(async () => [{ conversationId: 'conv-retry', cwd: '/repo', title: 'Retry Test', createdAt: 100, updatedAt: 100 }]),
      loadSessionHistory: vi.fn(() => {
        historyCalls += 1
        return new Promise<unknown[]>(resolve => { resolvers.push(resolve) })
      }),
    }
    const harness = new AcpVirtualHarness(client as never, { deviceId: 'host', name: 'Host' }, 'antigravity')
    await harness.sourceCatalog()
    const internal = harness as unknown as {
      sessions: Map<string, any>
      outOfTurnRetryTimers: Map<string, ReturnType<typeof setTimeout>>
      refreshOutOfTurnSession(session: any, retryAttempt?: number): void
    }
    const session = [...internal.sessions.values()][0]!

    // Burst 5 overlapping out-of-turn refresh triggers while first hydration is in-flight
    for (let i = 0; i < 5; i++) internal.refreshOutOfTurnSession(session, 0)
    await vi.advanceTimersByTimeAsync(0)
    expect(internal.outOfTurnRetryTimers.size).toBe(0)
    expect(historyCalls).toBe(1)

    // Complete first read -> triggers single pending coalesced retry, NOT 5 chains
    resolvers.shift()!([])
    await vi.advanceTimersByTimeAsync(0)
    expect(historyCalls).toBe(2)
    expect(internal.outOfTurnRetryTimers.size).toBe(0)

    // Complete second read -> schedules at most 1 retry timer
    resolvers.shift()!([])
    await vi.advanceTimersByTimeAsync(0)
    expect(internal.outOfTurnRetryTimers.size).toBe(1)

    // Another rapid notification cancels the old timer instead of spawning a second chain
    const prevTimer = internal.outOfTurnRetryTimers.get(session.sessionId)
    internal.refreshOutOfTurnSession(session, 0)
    await vi.advanceTimersByTimeAsync(0)
    expect(internal.outOfTurnRetryTimers.size).toBe(0)
    expect(prevTimer).toBeDefined()
    resolvers.shift()!([])
    await vi.advanceTimersByTimeAsync(0)
    expect(internal.outOfTurnRetryTimers.size).toBe(1)

    // Verify ensureExternalDrainWatcher single-flight guard prevents stacking sourceSnapshot calls
    const snapResolvers: Array<() => void> = []
    let drainSnapCalls = 0
    const origSourceSnapshot = harness.sourceSnapshot.bind(harness)
    vi.spyOn(harness, 'sourceSnapshot').mockImplementation(() => {
      drainSnapCalls += 1
      return new Promise(resolve => {
        snapResolvers.push(() => resolve({ entries: [] } as never))
      })
    })
    session.running = false
    session.autoDrainPaused = false
    await harness.sourceCall(session.acpSessionId, 'thread/queue/add', {
      input: [{ type: 'text', text: 'queued' }],
    }, new AbortController().signal)
    ;(internal as unknown as { ensureExternalDrainWatcher(s: any): void }).ensureExternalDrainWatcher(session)
    await vi.advanceTimersByTimeAsync(3_500)
    expect(drainSnapCalls).toBe(1)
    snapResolvers.shift()!()
    await vi.advanceTimersByTimeAsync(1_050)
    expect(drainSnapCalls).toBe(2)
    snapResolvers.shift()!()
    vi.spyOn(harness, 'sourceSnapshot').mockImplementation(origSourceSnapshot)

    // Closing harness cancels all retry timers and external drain timers cleanly
    const callsBeforeClose = historyCalls
    await harness.close()
    expect(internal.outOfTurnRetryTimers.size).toBe(0)
    await vi.advanceTimersByTimeAsync(30_000)
    expect(historyCalls).toBe(callsBeforeClose)
    expect(drainSnapCalls).toBe(2)
  })
})
