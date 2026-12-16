import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import { afterEach, describe, expect, it } from 'vitest'

const nodeRequire = createRequire(import.meta.url)
const { DatabaseSync } = nodeRequire('node:sqlite') as typeof import('node:sqlite')

import { AcpSessionModelState } from '../src/acp/adapters/session-models.js'
import { imageDimensions, parseAcpImage } from '../src/acp/image-content.js'
import { deleteTranscriptOnDisk } from '../src/acp/adapters/transcript-surgery.js'
import { TranscriptWatcher } from '../src/acp/adapters/antigravity/transcript-watcher.js'
import {
  clearTranscriptLoaderCache,
  discoverAntigravitySessions,
  loadTranscriptEvents,
} from '../src/acp/adapters/antigravity/transcript-loader.js'
import { listBackgroundTerminals } from '../src/acp/adapters/ecosystem-discovery.js'
import { normalizeAcpToolCall, normalizeAcpToolResult } from '../src/acp/tool-normalizer.js'
import { AcpDurableStateStore } from '../src/acp/virtual-state-machine.js'
import { createSessionExecutor } from '../src/acp/session-executor.js'
import type { AcpSessionState } from '../src/acp/virtual-contract.js'
import { AcpLiveProjection } from '../src/acp/virtual-live.js'
import { AntigravityEngineHost } from '../src/acp/antigravity-engine-host.js'
import type { SafeLogger } from '../src/logging.js'
import type { ResolvedAcpConfig } from '../src/config.js'

const TMP_BASE = '/mnt/cache/data-cache'
const createdDirs: string[] = []

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await mkdtemp(join(TMP_BASE, prefix))
  createdDirs.push(dir)
  return dir
}

afterEach(async () => {
  clearTranscriptLoaderCache()
  while (createdDirs.length > 0) {
    const dir = createdDirs.pop()!
    await rm(dir, { recursive: true, force: true }).catch(() => undefined)
  }
})

function buildJpegWithFillBytesAndRst(width: number, height: number): Buffer {
  // Valid JPEG header with SOI + 0xFF 0xFF fill bytes before APP0 + RST0 standalone marker + 0xFF 0xFF before SOF0 + EOI
  const buf = Buffer.from([
    0xff, 0xd8, // SOI
    0xff, 0xff, 0xe0, 0x00, 0x04, 0x00, 0x00, // 0xFF fill + APP0 (len=4)
    0xff, 0xd0, // RST0 (standalone marker, no length field)
    0xff, 0xff, 0xc0, 0x00, 0x0b, 0x08,
    (height >> 8) & 0xff, height & 0xff,
    (width >> 8) & 0xff, width & 0xff,
    0x01, 0x01, 0x11, 0x00,
    0xff, 0xd9, // EOI
  ])
  return buf
}

function buildTinyVp8lWebp(width: number, height: number): Buffer {
  // Minimal 26-byte lossless WebP (VP8L) header: RIFF(4)+size(4)+WEBP(4)+VP8L(4)+chunkSize(4)+sig(1)+dims(4)+payload(1)
  const w = width - 1
  const h = height - 1
  const b0 = w & 0xff
  const b1 = ((w >> 8) & 0x3f) | ((h & 0x03) << 6)
  const b2 = (h >> 2) & 0xff
  const b3 = (h >> 10) & 0x0f
  const buf = Buffer.alloc(26)
  buf.write('RIFF', 0, 'ascii')
  buf.writeUInt32LE(18, 4)
  buf.write('WEBP', 8, 'ascii')
  buf.write('VP8L', 12, 'ascii')
  buf.writeUInt32LE(6, 16)
  buf[20] = 0x2f
  buf[21] = b0
  buf[22] = b1
  buf[23] = b2
  buf[24] = b3
  buf[25] = 0x00
  return buf
}

function createSilentLogger(): SafeLogger {
  return {
    debug: () => {},
    info: () => {},
    warn: () => {},
    error: () => {},
  } as unknown as SafeLogger
}

describe('Wave-2 Deep Bug Audit — packages/plugin/src/', () => {
  it('P1: AcpSessionModelState.select preserves already-committed model on effort failure and resets staged effort when selecting committed effort', async () => {
    const state = new AcpSessionModelState('claude')
    state.update({
      configOptions: [
        {
          id: 'model',
          type: 'select',
          currentValue: 'm1',
          options: [
            { value: 'm1', name: 'Model 1' },
            { value: 'm2', name: 'Model 2' },
          ],
        },
        {
          id: 'effort',
          type: 'select',
          currentValue: 'low',
          options: [
            { value: 'low', name: 'Low' },
            { value: 'high', name: 'High' },
          ],
        },
      ],
    })

    // Part A: stageDesired changes effort to 'high', then select('m1', 'low') must restore effort.current to 'low'
    state.stageDesired('m1', 'high')
    expect(state.catalog().current.reasoningEffort).toBe('high')
    const sameRes = await state.select('s1', 'm1', 'low', async () => {
      throw new Error('should not issue RPC when already committed to m1/low')
    })
    expect(sameRes.selected.reasoningEffort).toBe('low')
    expect(state.catalog().current.reasoningEffort).toBe('low')

    // Part B: model switches to m2 on upstream (succeeds), then effort RPC fails -> model.current must stay m2 (committed), not revert to m1
    await expect(
      state.select('s1', 'm2', 'high', async (_method, params) => {
        const p = params as { configId: string; value: string }
        if (p.configId === 'model') {
          return {
            configOptions: [
              {
                id: 'model',
                type: 'select',
                currentValue: 'm2',
                options: [
                  { value: 'm1', name: 'Model 1' },
                  { value: 'm2', name: 'Model 2' },
                ],
              },
              {
                id: 'effort',
                type: 'select',
                currentValue: 'low',
                options: [
                  { value: 'low', name: 'Low' },
                  { value: 'high', name: 'High' },
                ],
              },
            ],
          }
        }
        throw new Error('effort RPC rejected')
      }),
    ).rejects.toThrow('effort RPC rejected')

    expect(state.catalog().current.model).toBe('m2')
    expect(state.catalog().current.reasoningEffort).toBe('low')
  })

  it('P2: acp imageDimensions/parseAcpImage parses JPEG with 0xFF fill bytes + RST markers and valid 26-byte VP8L WebP', () => {
    const jpegBase64 = buildJpegWithFillBytesAndRst(320, 240).toString('base64')
    expect(imageDimensions('image/jpeg', jpegBase64)).toEqual({ width: 320, height: 240 })
    expect(parseAcpImage({ type: 'image', mimeType: 'image/jpeg', data: jpegBase64 }).mimeType).toBe('image/jpeg')

    const webpBase64 = buildTinyVp8lWebp(16, 12).toString('base64')
    expect(imageDimensions('image/webp', webpBase64)).toEqual({ width: 16, height: 12 })
    expect(parseAcpImage({ type: 'image', mimeType: 'image/webp', data: webpBase64 }).mimeType).toBe('image/webp')
  })

  it('P4: deleteTranscriptOnDisk does not create an orphan conversation_summaries.db when none exists', async () => {
    const root = await makeTempDir('utg-w2-p4-')
    const brainDir = join(root, 'brain')
    await mkdir(join(brainDir, 'conv-empty'), { recursive: true })
    const dbPath = join(root, 'conversation_summaries.db')
    expect(existsSync(dbPath)).toBe(false)

    const res = await deleteTranscriptOnDisk('antigravity', 'conv-empty', '/repo', { antigravityBrainDir: brainDir })
    expect(res.deletedOnDisk).toBe(true)
    expect(existsSync(dbPath)).toBe(false)
  })

  it('P6: TranscriptWatcher survives non-numeric step_index in transcript_full.jsonl without NaN poisoning and completes rewrite enrichment', async () => {
    const root = await makeTempDir('utg-w2-p6-')
    const logsDir = join(root, 'conv-p6', '.system_generated', 'logs')
    await mkdir(logsDir, { recursive: true })
    const compactPath = join(logsDir, 'transcript.jsonl')
    const fullPath = join(logsDir, 'transcript_full.jsonl')

    // Record 0 in full has NO step_index (metadata row), followed by real step_index 1
    await writeFile(
      fullPath,
      `${JSON.stringify({ type: 'METADATA', created_at: '2026-01-01T00:00:00Z' })}\n`
      + `${JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'FULL-THOUGHT-1', content: 'ok1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' })}\n`,
    )
    await writeFile(
      compactPath,
      `${JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'trunc...', truncated_fields: ['thinking'], content: 'ok1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' })}\n`,
    )

    const watcher = new TranscriptWatcher('conv-p6', root)
    const thoughts: Array<{ stepIndex: number; thinking: string }> = []
    watcher.on('thinking', payload => thoughts.push({ stepIndex: payload.stepIndex, thinking: payload.thinking }))

    await watcher.flush()
    expect(thoughts).toEqual([{ stepIndex: 1, thinking: 'FULL-THOUGHT-1' }])

    // Now append a second truncated planner step; if fullThrough was poisoned to NaN, step 2 would NOT be enriched
    await writeFile(
      fullPath,
      `${JSON.stringify({ type: 'METADATA', created_at: '2026-01-01T00:00:00Z' })}\n`
      + `${JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'FULL-THOUGHT-1', content: 'ok1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' })}\n`
      + `${JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, thinking: 'FULL-THOUGHT-2', content: 'ok2', status: 'DONE', created_at: '2026-01-01T00:00:02Z' })}\n`,
    )
    await writeFile(
      compactPath,
      `${JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'trunc...', truncated_fields: ['thinking'], content: 'ok1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' })}\n`
      + `${JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, thinking: 'trunc2...', truncated_fields: ['thinking'], content: 'ok2', status: 'DONE', created_at: '2026-01-01T00:00:02Z' })}\n`,
    )
    await watcher.flush()
    watcher.stop()
    expect(thoughts).toEqual([
      { stepIndex: 1, thinking: 'FULL-THOUGHT-1' },
      { stepIndex: 2, thinking: 'FULL-THOUGHT-2' },
    ])
  })

  it('P8: Antigravity transcript loader invalidates stale prefix when transcript_full.jsonl updates earlier record, and handles malformed DB last_modified_time without NaN', async () => {
    const root = await makeTempDir('utg-w2-p8-')
    const brainDir = join(root, 'brain')
    const logsDir = join(brainDir, 'conv-p8', '.system_generated', 'logs')
    await mkdir(logsDir, { recursive: true })
    const compactPath = join(logsDir, 'transcript.jsonl')
    const fullPath = join(logsDir, 'transcript_full.jsonl')

    const r0 = { type: 'USER_INPUT', step_index: 0, content: 'hi', created_at: '2026-01-01T00:00:00Z' }
    const r1Compact = { type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'short', truncated_fields: ['thinking'], content: 'a1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' }
    const r1FullV1 = { type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'FULL-V1', content: 'a1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' }
    const r1FullV2 = { type: 'PLANNER_RESPONSE', step_index: 1, thinking: 'FULL-V2-UPDATED', content: 'a1', status: 'DONE', created_at: '2026-01-01T00:00:01Z' }
    const r2 = { type: 'USER_INPUT', step_index: 2, content: 'next', created_at: '2026-01-01T00:00:02Z' }
    const r3 = { type: 'PLANNER_RESPONSE', step_index: 3, content: 'a2', status: 'DONE', created_at: '2026-01-01T00:00:03Z' }
    const r4 = { type: 'USER_INPUT', step_index: 4, content: 'third', created_at: '2026-01-01T00:00:04Z' }

    await writeFile(compactPath, `${[r0, r1Compact, r2, r3].map(x => JSON.stringify(x)).join('\n')}\n`)
    await writeFile(fullPath, `${JSON.stringify(r1FullV1)}\n`)

    const first = await loadTranscriptEvents('conv-p8', 'acp:conv-p8', brainDir)
    expect(JSON.stringify(first)).toContain('FULL-V1')

    // Update transcript_full.jsonl for record 1 AND append record 4 to compact (truncatedCount stays 1!)
    await writeFile(fullPath, `${JSON.stringify(r1FullV2)}\n`)
    await writeFile(compactPath, `${[r0, r1Compact, r2, r3, r4].map(x => JSON.stringify(x)).join('\n')}\n`)

    const second = await loadTranscriptEvents('conv-p8', 'acp:conv-p8', brainDir)
    expect(JSON.stringify(second)).toContain('FULL-V2-UPDATED')
    expect(JSON.stringify(second)).not.toContain('FULL-V1')

    // Part B: malformed last_modified_time in SQLite DB must not produce NaN timestamps
    const dbPath = join(root, 'conversation_summaries.db')
    const repoDir = join(root, 'repo')
    await mkdir(repoDir, { recursive: true })
    const db = new DatabaseSync(dbPath)
    db.exec(`CREATE TABLE conversation_summaries (
      conversation_id TEXT PRIMARY KEY,
      title TEXT,
      workspace_uris TEXT,
      step_count INTEGER,
      last_modified_time TEXT
    );`)
    db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)').run(
      'conv-p8',
      'Bad Time Row',
      JSON.stringify([`file://${repoDir}`]),
      3,
      'not-a-valid-date',
    )
    db.close()

    const discovered = await discoverAntigravitySessions(repoDir, 10, brainDir, dbPath)
    expect(discovered).toHaveLength(1)
    expect(Number.isFinite(discovered[0]!.createdAt)).toBe(true)
    expect(Number.isFinite(discovered[0]!.updatedAt)).toBe(true)
  })

  it('P9: ecosystem-discovery decodes percent-encoded file:// log URIs with spaces in Antigravity background tasks', async () => {
    const root = await makeTempDir('utg-w2-p9-')
    const brainDir = join(root, 'my brain dir')
    const logsDir = join(brainDir, 'conv-p9', '.system_generated', 'logs')
    const tasksDir = join(brainDir, 'conv-p9', '.system_generated', 'tasks')
    await mkdir(logsDir, { recursive: true })
    await mkdir(tasksDir, { recursive: true })

    const logFile = join(tasksDir, 'task-1.log')
    await writeFile(logFile, 'hello from background task\n')
    const encodedUri = `file://${logFile.split('/').map(encodeURIComponent).join('/')}`
    await writeFile(
      join(logsDir, 'transcript.jsonl'),
      `${JSON.stringify({
        type: 'GENERIC',
        created_at: new Date().toISOString(),
        content: `Tool is running as a background task with task id: conv-p9/task-1\nTask Description: echo hi\nTask logs are available at: ${encodedUri}`,
      })}\n`,
    )

    const items = await listBackgroundTerminals(
      'antigravity',
      { acpSessionId: 'conv-p9', cwd: root },
      new Set(),
      root,
      brainDir,
    )
    expect(items).toHaveLength(1)
    expect(items[0]!.logTail).toContain('hello from background task')
    expect(items[0]!.logBytes).toBeGreaterThan(0)
  })

  it('P10: tool-normalizer preserves empty string Replacement/new_string on deletion edits and empty Content on write_file so diff metadata renders', () => {
    const editCall = normalizeAcpToolCall('edit_file', {
      Path: '/repo/a.ts',
      Target: 'const deadCode = 1\n',
      Replacement: '',
    })
    expect(editCall.name).toBe('edit')
    expect(editCall.args.old_string).toBe('const deadCode = 1\n')
    expect(editCall.args.new_string).toBe('')

    const editRes = normalizeAcpToolResult('edit', editCall.args, 'Edited /repo/a.ts', false)
    expect(editRes.meta).toEqual({
      path: '/repo/a.ts',
      diffs: [{ path: '/repo/a.ts', oldText: 'const deadCode = 1\n', newText: '' }],
    })

    const writeCall = normalizeAcpToolCall('write_file', { Path: '/repo/empty.txt', Content: '' })
    expect(writeCall.name).toBe('write')
    expect(writeCall.args.content).toBe('')
    const writeRes = normalizeAcpToolResult('write', writeCall.args, 'Wrote /repo/empty.txt', false)
    expect(writeRes.meta).toEqual({
      path: '/repo/empty.txt',
      diffs: [{ path: '/repo/empty.txt', oldText: null, newText: '' }],
    })
  })

  it('P11: SessionExecutor reorder preserves exact ordered item IDs and AcpDurableStateStore.save recovers if parent dir is removed', async () => {
    const exec = createSessionExecutor(':memory:')
    try {
      exec.enqueue({
        operationId: 'req-1',
        itemId: 'item-1',
        sourceSessionId: 's1',
        engineKey: 'antigravity',
        holdInQueue: true,
        payload: { prompt: [{ type: 'text', text: 'first' }], text: 'first' },
      })
      const second = exec.enqueue({
        operationId: 'req-2',
        itemId: 'item-2',
        sourceSessionId: 's1',
        engineKey: 'antigravity',
        holdInQueue: true,
        payload: { prompt: [{ type: 'text', text: 'second' }], text: 'second' },
      })
      const reordered = exec.operate({
        operationId: 'reorder-1',
        sourceSessionId: 's1',
        action: 'reorder',
        expectedRevision: second.revision,
        orderedItemIds: ['item-2', 'item-1'],
      })
      expect(reordered.ok).toBe(true)
      const snap = exec.getSnapshot('s1')
      expect(snap.queue.map((x: { itemId: string }) => x.itemId)).toEqual(['item-2', 'item-1'])
    } finally {
      exec.close()
    }

    const root = await makeTempDir('utg-w2-p11-')
    const stateDir = join(root, 'nested')
    const stateFile = join(stateDir, 'state.json')
    const store = new AcpDurableStateStore(stateFile)
    store.save({ version: 1, archivedSessionIds: ['a'], sessions: {} })
    expect(existsSync(stateFile)).toBe(true)

    // Remove stateDir externally; next save with new data must recreate directory instead of failing silently
    await rm(stateDir, { recursive: true, force: true })
    store.save({ version: 1, archivedSessionIds: ['a', 'b'], sessions: {} })
    expect(existsSync(stateFile)).toBe(true)
    expect(store.load()?.archivedSessionIds).toEqual(['a', 'b'])
  })

  it('P14: AcpLiveProjection preserves richer tool arguments from terminal tool_call_update when initial tool_call had empty placeholder rawInput', () => {
    const pushed: Array<{ type: string; data: unknown }> = []
    const session: AcpSessionState = {
      sessionId: 'acp:live-1',
      acpSessionId: 'live-1',
      cwd: '/repo',
      blank: false,
      running: true,
      createdAt: 1,
      updatedAt: 1,
      events: [],
    }
    const follows = new Set<any>()
    const projection = new AcpLiveProjection({
      ensureSessionRegistered: () => session,
      sessions: new Map([[session.sessionId, session]]),
      drainQueuedPrompt: () => false,
      hydrateSession: async () => {},
      historyPage: () => ({} as any),
      follows,
      backend: 'antigravity',
      modelSelectionProjection: () => ({
        lastUsed: { provider: 'antigravity', model: 'm1' },
        next: { provider: 'antigravity', model: 'm1' },
      }),
      client: {} as any,
      emitRemoteEvent: () => {},
      selectedModels: new Map(),
      publishProjection: () => {},
      nextProjectionSeq: () => 1,
      refreshSessionTitle: async () => {},
      applySessionTitle: () => {},
      publishWorkspaceBaseline: () => {},
      pendingApprovals: new Map(),
      emitApproval: () => {},
      modelSelection: () => ({ provider: 'antigravity', model: 'm1' }),
      permissionsProjection: () => ({}),
      permissionSelection: () => undefined,
      persistDurableState: () => {},
    })

    const follow: any = {
      sessionId: session.sessionId,
      acpSessionId: session.acpSessionId,
      subscribers: new Set(),
      retainForPrompts: true,
      nextSeq: 0,
      turn: 1,
      stepOpen: true,
      step: 1,
      streamActive: false,
      assistantStreamRevision: 0,
      accumulatedText: '',
      activeToolCalls: new Map(),
      piToolOutputs: new Map(),
      piToolCalls: new Map(),
    }
    follows.add(follow)

    // Initial tool_call arrives with empty rawInput placeholder
    projection.acceptSessionUpdate(follow, {
      sessionId: 'live-1',
      update: {
        sessionUpdate: 'tool_call',
        toolCallId: 'call-1',
        kind: 'edit',
        title: 'Edit /repo/a.ts',
        status: 'in_progress',
        rawInput: {},
      },
    })
    // Terminal tool_call_update supplies the actual old_string / new_string
    projection.acceptSessionUpdate(follow, {
      sessionId: 'live-1',
      update: {
        sessionUpdate: 'tool_call_update',
        toolCallId: 'call-1',
        kind: 'edit',
        title: 'Edit /repo/a.ts',
        status: 'completed',
        rawInput: { file_path: '/repo/a.ts', old_string: 'old()', new_string: 'new()' },
        rawOutput: 'Edited',
      },
    })

    for (const row of session.events) pushed.push({ type: row.event.type, data: row.event.data })
    const resultEvent = pushed.find(e => e.type === 'tool/result')
    expect((resultEvent?.data as { meta?: unknown })?.meta).toEqual({
      path: '/repo/a.ts',
      diffs: [{ path: '/repo/a.ts', oldText: 'old()', newText: 'new()' }],
    })
  })

  it('P17: AntigravityEngineHost.close disposes the active client and marks the engine host disabled even when client.close() throws', async () => {
    let closedClient = false
    const config: ResolvedAcpConfig = {
      enabled: true,
      backends: [
        { id: 'antigravity', enabled: true, command: 'agy', args: [] },
      ],
    }

    const host = new AntigravityEngineHost(
      config,
      createSilentLogger(),
      () => ({
        async start() {},
        isReady: () => true,
        async call() { return {} },
        async respond() {},
        async respondError() {},
        onInbound: () => () => {},
        onUnavailable: () => () => {},
        async close() {
          closedClient = true
          throw new Error('antigravity close failed')
        },
      }) as never,
    )
    await host.start()
    expect(host.isAvailable()).toBe(true)

    await host.close()
    expect(closedClient).toBe(true)
    expect(host.isAvailable()).toBe(false)
    expect(host.status().state).toBe('disabled')
  })
})
