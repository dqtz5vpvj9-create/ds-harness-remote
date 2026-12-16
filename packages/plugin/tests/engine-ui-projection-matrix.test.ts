import { promises as fs } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { afterEach, describe, expect, it } from 'vitest'
import { loadTranscriptEvents, clearTranscriptLoaderCache } from '../src/acp/adapters/antigravity/transcript-loader.js'
import { AcpLiveProjection } from '../src/acp/virtual-live.js'
import type { AcpSessionState } from '../src/acp/virtual-contract.js'

const createdDirs: string[] = []

afterEach(async () => {
  clearTranscriptLoaderCache()
  for (const dir of createdDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true }).catch(() => {})
  }
})

describe('Engine x UI Projection Matrix (non-empty usage, todos, and file edits)', () => {
  it('Antigravity transcript emits assistant/message.usage, todo/write (done->completed), and multi-chunk edit args', async () => {
    const root = await fs.mkdtemp(join(tmpdir(), 'agy-proj-matrix-'))
    createdDirs.push(root)
    const convId = 'agy-matrix-conv-1'
    const logDir = join(root, convId, '.system_generated', 'logs')
    await fs.mkdir(logDir, { recursive: true })
    const lines = [
      {
        step_index: 0,
        source: 'USER_EXPLICIT',
        type: 'USER_INPUT',
        status: 'DONE',
        created_at: '2026-11-27T01:00:00Z',
        content: '<USER_REQUEST>\nUpdate files and track steps\n</USER_REQUEST>',
      },
      {
        step_index: 1,
        source: 'MODEL',
        type: 'PLANNER_RESPONSE',
        status: 'DONE',
        created_at: '2026-11-27T01:00:05Z',
        model: 'gemini-4-neon-high',
        input_tokens: 18500,
        cache_read_tokens: 12000,
        output_tokens: 420,
        thinking: 'Planning multi-chunk edit and step updates.',
        tool_calls: [
          {
            name: 'update_steps',
            args: {
              steps: [
                { title: 'Inspect schema', status: 'done' },
                { title: 'Wire usage and todos', status: 'in_progress' },
                { title: 'Verify on device', status: 'pending' },
              ],
            },
          },
          {
            name: 'multi_replace_file_content',
            args: {
              TargetFile: '/repo/src/app.ts',
              ReplacementChunks: [
                { TargetContent: 'const a = 1', ReplacementContent: 'const a = 2' },
                { TargetContent: 'const b = 3', ReplacementContent: 'const b = 4' },
              ],
            },
          },
          {
            name: 'write_file',
            args: {
              Path: '/brain/conv/report.md',
              Content: '# Report\nAll checks passed.',
              ArtifactMetadata: {
                UserFacing: true,
                RequestFeedback: false,
                Summary: 'Final verification report',
              },
            },
          },
        ],
      },
      {
        step_index: 2,
        source: 'MODEL',
        type: 'GENERIC',
        status: 'DONE',
        created_at: '2026-11-27T01:00:06Z',
        content: 'OK',
      },
      {
        step_index: 3,
        source: 'MODEL',
        type: 'GENERIC',
        status: 'DONE',
        created_at: '2026-11-27T01:00:07Z',
        content: 'Made 2 replacements in /repo/src/app.ts.',
      },
      {
        step_index: 4,
        source: 'MODEL',
        type: 'GENERIC',
        status: 'DONE',
        created_at: '2026-11-27T01:00:08Z',
        content: 'Created file.',
      },
      {
        step_index: 5,
        source: 'MODEL',
        type: 'PLANNER_RESPONSE',
        status: 'DONE',
        created_at: '2026-11-27T01:00:10Z',
        model: 'gemini-4-neon-high',
        input_tokens: 2100,
        cache_read_tokens: 30500,
        output_tokens: 180,
        content: 'All done.',
      },
    ]
    await fs.writeFile(join(logDir, 'transcript.jsonl'), lines.map(l => JSON.stringify(l)).join('\n') + '\n', 'utf8')

    const hydrated = await loadTranscriptEvents(convId, `agy:${convId}`, root)
    const events = hydrated.map(h => h.event)

    // 1. Context / Usage projection
    const assistantMsgs = events.filter(e => e.type === 'assistant/message')
    expect(assistantMsgs).toHaveLength(2)
    expect((assistantMsgs[0]!.data as Record<string, unknown>).usage).toEqual({
      inputTokens: 18500,
      cacheReadTokens: 12000,
      outputTokens: 420,
    })
    expect((assistantMsgs[1]!.data as Record<string, unknown>).usage).toEqual({
      inputTokens: 2100,
      cacheReadTokens: 30500,
      outputTokens: 180,
    })

    // 2. Progress / Todos projection (done -> completed)
    const todoEvents = events.filter(e => e.type === 'todo/write')
    expect(todoEvents).toHaveLength(1)
    expect((todoEvents[0]!.data as Record<string, unknown>).todos).toEqual([
      { content: 'Inspect schema', status: 'completed' },
      { content: 'Wire usage and todos', status: 'in_progress' },
      { content: 'Verify on device', status: 'pending' },
    ])

    // 3. Changes / Multi-chunk Edit projection
    const editCall = events.find(e => e.type === 'tool/call' && (e.data as Record<string, unknown>).name === 'edit')
    expect(editCall).toBeDefined()
    const editArgs = JSON.parse(String((editCall!.data as Record<string, unknown>).arguments))
    expect(editArgs.file_path).toBe('/repo/src/app.ts')
    expect(editArgs.edits).toEqual([
      { old_string: 'const a = 1', new_string: 'const a = 2' },
      { old_string: 'const b = 3', new_string: 'const b = 4' },
    ])

    // 4. Deliverables / User-Facing Artifact projection
    const delivered = events.filter(e => e.type === 'deliverables/presented')
    expect(delivered).toHaveLength(1)
    expect((delivered[0]!.data as Record<string, unknown>).files).toEqual([
      { path: '/brain/conv/report.md', description: 'Final verification report' },
    ])
  })

  it('Antigravity AcpLiveProjection emits plan todo/write and normalized multi-chunk edit diffs during live session/update stream', () => {
    const session: AcpSessionState = {
      sessionId: 'acp:agy-live-matrix-1',
      acpSessionId: 'agy-live-matrix-1',
      cwd: '/repo',
      blank: false,
      running: true,
      createdAt: 1_000,
      updatedAt: 1_000,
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
        lastUsed: { provider: 'antigravity', model: 'gemini-4-neon-high' },
        next: { provider: 'antigravity', model: 'gemini-4-neon-high' },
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
      modelSelection: () => ({ provider: 'antigravity', model: 'gemini-4-neon-high' }),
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

    projection.acceptSessionUpdate(follow, {
      sessionId: session.acpSessionId,
      update: {
        sessionUpdate: 'plan',
        entries: [
          { content: 'Step 1', status: 'completed' },
          { content: 'Step 2', status: 'in_progress' },
        ],
      },
    })
    projection.acceptSessionUpdate(follow, {
      sessionId: session.acpSessionId,
      update: {
        sessionUpdate: 'tool_call',
        toolCallId: 'tc_edit_1',
        kind: 'edit',
        title: 'edit_file',
        status: 'completed',
        rawInput: {
          Path: '/repo/src/index.ts',
          Edits: [
            { Target: 'old1', Replacement: 'new1' },
            { Target: 'old2', Replacement: 'new2' },
          ],
        },
        rawOutput: 'Applied 2 edits',
      },
    })

    const events = session.events.map(e => e.event)
    const todoEvents = events.filter(e => e.type === 'todo/write')
    expect(todoEvents).toHaveLength(1)
    expect((todoEvents[0]!.data as Record<string, unknown>).todos).toMatchObject([
      { content: 'Step 1', status: 'completed' },
      { content: 'Step 2', status: 'in_progress' },
    ])
    const editResult = events.find(e => e.type === 'tool/result')
    expect((editResult?.data as { meta?: { path?: string; diffs?: unknown[] } })?.meta?.path).toBe('/repo/src/index.ts')
    expect((editResult?.data as { meta?: { diffs?: unknown[] } })?.meta?.diffs).toHaveLength(2)
  })
})
