import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { access, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { describe, expect, it, vi } from 'vitest'
import type { AcpCatalogBackend } from '../src/acp/virtual-catalog.js'
import { turnOutcome } from '../src/acp/acp-ledger-db.js'
import type { AcpSessionState, PiTurnOutcome } from '../src/acp/virtual-contract.js'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

function seedTurnReceipt(harness: AcpVirtualHarness, session: AcpSessionState, turn: number, receipt: {outcome: PiTurnOutcome; completed: boolean}) {
  const writer = harness as unknown as {recordTurnReceipt(s: AcpSessionState, t: number, o: PiTurnOutcome, c: boolean): void}
  writer.recordTurnReceipt(session, turn, receipt.outcome, receipt.completed)
}

function setTestExecutorQueue(
  harness: AcpVirtualHarness,
  session: AcpSessionState,
  items: Array<{ id: string; requestId?: string; text: string }>,
) {
  const internal = harness as unknown as {
    backend: string
    getEmbeddedExecutor(): {
      getSnapshot(sid: string, opts?: Record<string, unknown>): { queue?: Array<{ itemId: string; version: number; state: string }> }
      operate(req: Record<string, unknown>): unknown
      enqueue(req: Record<string, unknown>): unknown
    }
  }
  const exec = internal.getEmbeddedExecutor()
  const execKey = internal.backend === 'antigravity' ? session.acpSessionId : `${internal.backend}:${session.acpSessionId}`
  const snap = exec.getSnapshot(execKey, { nativeSessionId: session.acpSessionId, engineKey: internal.backend })
  for (const row of snap.queue ?? []) {
    if (row.state === 'queued') {
      exec.operate({
        operationId: `test-clear:${row.itemId}:${Date.now()}:${Math.random()}`,
        sessionId: execKey,
        nativeSessionId: session.acpSessionId,
        action: 'remove',
        itemId: row.itemId,
        expectedVersion: row.version,
      })
    }
  }
  for (const item of items) {
    const opId = item.requestId ?? item.id
    exec.enqueue({
      operationId: `${opId}:${Date.now()}:${Math.random()}`,
      itemId: item.id,
      sessionId: execKey,
      nativeSessionId: session.acpSessionId,
      engineKey: internal.backend,
      holdInQueue: true,
      payload: {
        prompt: [{ type: 'text', text: item.text }],
        text: item.text,
      },
    })
  }
}

function createServicesFixture(backend: AcpCatalogBackend = 'claude', cwd = '/mnt/cache/src') {
  let onFrame: ((frame: AgentAcpFrameData) => void) | undefined
  const signal = new AbortController().signal
  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'conv-svc' }),
    listWorkspaces: async () => [{ path: cwd }],
    listSessions: async () => [{ conversationId: 'conv-svc', title: 'Services Test', createdAt: 1000, updatedAt: 2000 }],
    loadSessionHistory: async () => [
      { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 1, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 2, type: 'user/message', time: 1000, data: { id: 'item-u1', role: 'user', content: [{ type: 'image' }, { type: 'text', text: 'Searchable Needle Prompt' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1001, data: { turn: 1, step: 1, message: { id: 'item-a1', role: 'assistant', content: [{ type: 'text', text: 'Found the needle in haystack' }], source: { kind: 'model', provider: 'antigravity', model: 'gemini' } } } } },
      { type: 'event', event: { seq: 4, type: 'step/end', time: 1002, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 5, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } },
      { type: 'event', event: { seq: 6, type: 'turn/start', time: 1003, data: { turn: 2 } } },
      { type: 'event', event: { seq: 7, type: 'user/message', time: 1003, data: { turn: 2, content: [{ type: 'file', name: 'notes.txt' }] } } },
      { type: 'event', event: { seq: 8, type: 'turn/end', time: 1004, data: { turn: 2 } } },
    ],
    openStream: async (_id, handler) => { onFrame = handler; return { close: async () => {} } },
    prompt: async () => ({ accepted: true }),
    cancel: async () => ({ cancelled: true }),
    listDirectory: async () => ({}),
    respond: async () => ({}),
  }, { deviceId: 'host-1', name: 'Host' }, backend)

  const emit = (update: Record<string, unknown>) => onFrame?.({ frame: {
    method: 'session/update', params: { sessionId: 'conv-svc', update },
  } } as AgentAcpFrameData)
  return { harness, signal, emit }
}

describe('ACP Primitives — Domain 4: Goals, History Inspection, Skills, Memory & Services (19 primitives)', () => {
  it('supports persistent thread/goal/get, thread/goal/set, and thread/goal/clear primitives', async () => {
    const { harness, signal } = createServicesFixture()
    try {
      await harness.sourceCatalog()
      expect(await harness.sourceCall('conv-svc', 'thread/goal/get', {}, signal)).toEqual({ goal: null })

      await harness.sourceCall('conv-svc', 'thread/turns/list', {}, signal)
      const created = await harness.sourceCall(
        'conv-svc',
        'thread/goal/set',
        { objective: 'Find 100 real bugs', tokenBudget: 50000, autoDispatch: false },
        signal,
      ) as { goal: Record<string, unknown> }
      expect(created.goal).toMatchObject({
        threadId: 'conv-svc',
        objective: 'Find 100 real bugs',
        status: 'active',
        tokensUsed: 0, revision: 1, tokenBudget: 50000, roundsStarted: 0,
      })

      const fetched = await harness.sourceCall('conv-svc', 'thread/goal/get', {}, signal) as { goal: Record<string, unknown> }
      expect(fetched.goal).toMatchObject({
        threadId: 'conv-svc',
        objective: 'Find 100 real bugs',
        status: 'active',
        tokenBudget: 50000,
        roundsStarted: 0,
      })

      const paused = await harness.sourceCall(
        'conv-svc',
        'thread/goal/set',
        { objective: 'Find 100 real bugs', tokenBudget: 50000, status: 'paused', autoDispatch: false },
        signal,
      ) as { goal: Record<string, unknown> }
      expect(paused.goal).toMatchObject({ status: 'paused', revision: 2 })
      await expect(harness.sourceCall('conv-svc', 'thread/goal/set', { objective: 'replace', expectedRevision: 1 }, signal))
        .rejects.toThrow(/revision conflict/i)

      expect(await harness.sourceCall('conv-svc', 'thread/goal/clear', {}, signal)).toEqual({ goal: null })
      expect(await harness.sourceCall('conv-svc', 'thread/goal/get', {}, signal)).toEqual({ goal: null })
    } finally {
      await harness.close()
    }
  })

  it('charges the completed goal turn and starts a replacement objective at zero', async () => {
    const { harness, signal, emit } = createServicesFixture()
    const call = (method: string, args = {}) => harness.sourceCall('conv-svc', method, args, signal)
    try {
      await harness.sourceCatalog()
      await call('thread/turns/list')
      await call('thread/goal/set', { objective: 'first', tokenBudget: 2, autoDispatch: false })
      await call('turn/start', { input: [{ type: 'text', text: 'ping' }] })
      emit({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'pong' } })
      emit({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })
      expect(await call('thread/goal/get')).toMatchObject({ goal: { tokensUsed: 2, status: 'budgetLimited', roundsStarted: 0 } })
      expect(await call('thread/goal/set', { objective: 'second', expectedRevision: 1, autoDispatch: false }))
        .toMatchObject({ goal: { tokensUsed: 0, revision: 2, roundsStarted: 0 } })
      await call('turn/start', { input: [{ type: 'text', text: 'step 1' }] })
      emit({ sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'working' } })
      emit({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })
      // Server-queued ACP engines (e.g. claude) auto-advance goal rounds on turn completion.
      expect(await call('thread/goal/get')).toMatchObject({ goal: { status: 'active', roundsStarted: 1 } })
    } finally { await harness.close() }
  })

  it('supports thread/turns/list, thread/items/list, thread/items/read, thread/timeline/list, thread/search, and thread/searchOccurrences', async () => {
    const { harness, signal } = createServicesFixture()
    try {
      await harness.sourceCatalog()

      const turns = await harness.sourceCall('conv-svc', 'thread/turns/list', {}, signal) as { data: Array<{ id: string; items: unknown[] }> }
      expect(turns.data).toHaveLength(2)
      expect(turns.data[0]?.id).toBe('turn:1')

      const items = await harness.sourceCall('conv-svc', 'thread/items/list', { turnId: 'turn:1' }, signal) as { data: Array<{ id: string }> }
      expect(items.data.map(i => i.id)).toEqual(['item-u1', 'item-a1'])

      const latest = await harness.sourceCall('conv-svc', 'thread/items/list', { turnId: 'turn:1', limit: 1 }, signal) as { nextCursor: string }
      expect(latest).toMatchObject({ data: [{ id: 'item-a1' }], nextCursor: expect.any(String) })
      expect(await harness.sourceCall('conv-svc', 'thread/items/list', { turnId: 'turn:1', limit: 1, cursor: latest.nextCursor }, signal))
        .toMatchObject({ data: [{ id: 'item-u1' }], nextCursor: null })

      const readItem = await harness.sourceCall('conv-svc', 'thread/items/read', { itemId: 'item-a1' }, signal) as { item: { id: string } }
      expect(readItem.item.id).toBe('item-a1')

      const timeline = await harness.sourceCall('conv-svc', 'thread/timeline/list', {}, signal) as { data: Array<{ turnId: string; itemCount: number }> }
      expect(timeline.data).toMatchObject([
        { turnId: 'turn:1', itemCount: 2, summary: 'Searchable Needle Prompt' },
        { turnId: 'turn:2', summary: '[File: notes.txt]' },
      ])
      for (const method of ['thread/turns/list', 'thread/timeline/list']) {
        const page = await harness.sourceCall('conv-svc', method, { limit: 1 }, signal) as { nextCursor: string }
        expect(page).toMatchObject({ data: [{ turnNumber: 2 }], nextCursor: expect.any(String) })
        expect(await harness.sourceCall('conv-svc', method, { cursor: page.nextCursor, limit: 1 }, signal))
          .toMatchObject({ data: [{ turnNumber: 1 }], nextCursor: null })
      }

      const search = await harness.sourceCall('conv-svc', 'thread/search', { query: 'needle' }, signal) as { data: Array<{ thread: { id: string } }> }
      expect(search.data).toMatchObject([{ snippet: 'Searchable Needle Prompt' }])
      expect(search.data[0]?.thread.id).toBe('conv-svc')

      const occurrences = await harness.sourceCall('conv-svc', 'thread/searchOccurrences', { query: 'needle' }, signal) as { data: Array<{ seq: number }> }
      expect(occurrences.data).toMatchObject([{ snippet: 'Searchable Needle Prompt' }, { snippet: 'Found the needle in haystack' }])
      expect(occurrences.data.map(o => o.seq)).toEqual([2, 3])
    } finally {
      await harness.close()
    }
  })

  it('discovers scoped ecosystem and memory files and manages real Antigravity background terminals', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ahp-ecosystem-'))
    const homeDir = root
    const cwd = join(root, 'workspace', 'nested')
    const plugin = join(homeDir, '.gemini', 'config', 'plugins', 'sample')
    const tasks = join(homeDir, '.gemini', 'antigravity-cli', 'brain', 'conv-svc', '.system_generated', 'tasks')
    const agy = createServicesFixture('antigravity', cwd)
    const workers: Array<{ child: ReturnType<typeof spawn>; exited: Promise<unknown[]> }> = []
    const write = async (path: string, content: string | Record<string, unknown>) => {
      await mkdir(dirname(path), { recursive: true })
      await writeFile(path, typeof content === 'string' ? content : JSON.stringify(content))
    }
    const startLogHolder = async (path: string) => {
      // Open the log in the child so the test process never holds it open.
      const script = "const fs = require('node:fs'); fs.writeSync(fs.openSync(process.argv[1], 'a'), 'fixture-ready'); setTimeout(() => {}, 30000)"
      const child = spawn(process.execPath, ['-e', script, path], { stdio: 'ignore' })
      const exited = once(child, 'exit')
      workers.push({ child, exited })
      await vi.waitFor(async () => {
        expect(await readFile(path, 'utf8')).toContain('fixture-ready')
      }, { timeout: 1000, interval: 20 })
      return { child, exited }
    }
    try {
      agy.harness.setPathOverrides({ homeDir })
      await agy.harness.sourceCatalog()

      await write(join(cwd, '.agents', 'skills', 'shared', 'SKILL.md'), '---\nname: shared\ndescription: Workspace version\n---\n')
      await write(join(homeDir, '.gemini', 'antigravity-cli', 'builtin', 'skills', 'shared', 'SKILL.md'), '---\nname: shared\ndescription: Builtin version\n---\n')
      await write(join(plugin, 'skills', 'plugin-skill', 'SKILL.md'), '# Plugin skill')
      await write(join(cwd, '.agents', 'plugins', 'work', 'plugin.json'), { name: 'workspace-plugin' })
      await write(join(cwd, 'plugins.json'), { plugins: { 'listed-plugin': { enabled: false } } })
      await write(join(cwd, '.agents', 'hooks.json'), {
        hooks: { PreToolUse: [{ matcher: 'Write', hooks: [{ type: 'command', command: '/scripts/check --token hidden-hook' }] }] },
      })
      await write(join(plugin, 'hooks', 'hooks.json'), { hooks: { Stop: [{ command: 'finished' }] } })
      await write(join(homeDir, '.gemini', 'config', 'mcp_config.json'), {
        mcpServers: { dsh_cua: { command: 'node', args: ['hidden-arg'], env: { KEY: 'hidden-env' } } },
      })
      await write(join(homeDir, '.gemini', 'antigravity-cli', 'settings.json'), {
        mcpServers: { dsh_cua: { command: 'obsolete', disabled: true } },
      })
      await write(join(cwd, '.mcp.json'), {
        mcpServers: {
          local: { command: 'node', args: ['hidden-arg'], env: { KEY: 'hidden-env' }, apiKey: 'hidden-key' },
          remote: { type: 'sse', url: 'https://user:hidden-password@example.invalid/events?token=hidden-query', headers: { Authorization: 'hidden-header' }, token: 'hidden-token' },
        },
      })
      await write(join(plugin, 'mcp.json'), { mcpServers: { plugin: { type: 'http', url: 'https://example.invalid/mcp' } } })
      await write(join(dirname(cwd), 'AGENTS.md'), 'Follow the workspace instructions.')
      await write(join(plugin, 'rules', 'plugin.md'), 'Plugin memory.')

      const callAgy = (method: string, args = {}) => agy.harness.sourceCall('conv-svc', method, args, agy.signal)
      const skills = await callAgy('skills/list')
      expect(skills).toMatchObject({ data: [{ cwd, skills: [
        { name: 'shared', description: 'Workspace version' }, { name: 'plugin-skill' },
      ] }] })
      expect(await callAgy('plugin/installed')).toMatchObject({
        marketplaces: [
          {
            id: 'antigravity-global',
            name: 'antigravity-global',
            plugins: [{ id: 'sample', name: 'sample', installed: true, enabled: true, availability: 'AVAILABLE' }],
          },
          {
            id: 'antigravity-workspace',
            name: 'antigravity-workspace',
            plugins: [
              { id: 'workspace-plugin', name: 'workspace-plugin', installed: true, enabled: true, availability: 'AVAILABLE' },
              { id: 'listed-plugin', name: 'listed-plugin', installed: true, enabled: false, availability: 'AVAILABLE', disabledReason: 'disabled' },
            ],
          },
        ],
        data: [
          { id: 'sample', path: plugin, scope: 'global' },
          { id: 'workspace-plugin', scope: 'workspace' },
          { id: 'listed-plugin', enabled: false },
        ],
      })
      const hooks = await callAgy('hooks/list')
      expect(hooks).toMatchObject({ data: [
        { scope: 'workspace', events: ['PreToolUse'], matcher: 'Write', command: 'check' },
        { name: 'sample', scope: 'plugin', events: ['Stop'] },
      ] })
      expect(JSON.stringify(hooks)).not.toContain('hidden-hook')

      const mcp = await callAgy('mcpServerStatus/list')
      expect(mcp).toEqual({ data: [
        { name: 'dsh_cua', scope: 'global', transport: 'stdio', commandOrUrl: 'node', enabled: true, status: 'configured', configuredOnly: true, executableAvailable: true, authStatus: 'unknown', tools: {}, runtimeStatus: null },
        { name: 'plugin', scope: 'plugin', transport: 'http', commandOrUrl: 'https://example.invalid/mcp', enabled: true, status: 'configured', configuredOnly: true, authStatus: 'unknown', tools: {}, runtimeStatus: null },
        { name: 'local', scope: 'workspace', transport: 'stdio', commandOrUrl: 'node', enabled: true, status: 'configured', configuredOnly: true, executableAvailable: true, authStatus: 'unknown', tools: {}, runtimeStatus: null },
        { name: 'remote', scope: 'workspace', transport: 'sse', commandOrUrl: 'https://example.invalid/events', enabled: true, status: 'configured', configuredOnly: true, authStatus: 'unknown', tools: {}, runtimeStatus: null },
      ], nextCursor: null })

      await expect(callAgy('thread/memoryMode/set', { mode: 'readonly' })).rejects.toMatchObject({ code: 'method-unavailable' })
      expect(await callAgy('memory/status')).toMatchObject({ mode: 'enabled', enabled: true })
      expect(await callAgy('thread/memory/read')).toMatchObject({ mode: 'enabled', entries: [
        { name: 'AGENTS.md', preview: 'Follow the workspace instructions.', scope: 'workspace' },
        { name: 'plugin.md', preview: 'Plugin memory.', scope: 'plugin' },
      ] })

      const log = join(tasks, 'live.log')
      await write(log, 'background work\n')
      const active = process.platform === 'linux' ? await startLogHolder(log) : undefined
      expect(await callAgy('thread/backgroundTerminals/list')).toMatchObject({ data: [
        { processId: 'live', osPid: active?.child.pid ?? null, rssKb: active ? expect.any(Number) : null },
      ] })
      // Antigravity background terminals are read-only history under terminal automation.
      await expect(callAgy('thread/backgroundTerminals/terminate', { processId: 'live' }))
        .rejects.toThrow(/read-only history/)
      await expect(callAgy('thread/backgroundTerminals/clean'))
        .rejects.toThrow(/read-only history/)
      if (active) { active.child.kill('SIGTERM'); await active.exited }
      await rm(log, { force: true })

      // Verify Antigravity transcript.jsonl lifecycle filtering: finished historical tasks excluded, active task enriched with title + command + logTail
      const transcriptPath = join(dirname(tasks), 'logs', 'transcript.jsonl')
      const oldTaskLog = join(tasks, 'task-100.log')
      const activeTaskLog = join(tasks, 'task-200.log')
      await write(oldTaskLog, 'finished old output\n')
      await write(activeTaskLog, 'step 1 done\nstep 2 running\n')
      const nowIso = new Date().toISOString()
      const transcriptLines = [
        JSON.stringify({
          step_index: 100, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: nowIso,
          tool_calls: [{ name: 'run_command', args: { CommandLine: '"echo old"', toolSummary: '"Old finished job"' } }],
        }),
        JSON.stringify({
          step_index: 101, source: 'MODEL', type: 'GENERIC', status: 'RUNNING', created_at: nowIso,
          content: `Tool is running as a background task with task id: conv-svc/task-100\nTask Description: echo old\nTask logs are available at: file://${oldTaskLog}`,
        }),
        JSON.stringify({
          step_index: 102, source: 'SYSTEM', type: 'SYSTEM_MESSAGE', status: 'DONE', created_at: nowIso,
          content: `Task id "conv-svc/task-100" finished with result:\nCommand exited with code 0.`,
        }),
        JSON.stringify({
          step_index: 200, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: nowIso,
          tool_calls: [{ name: 'run_command', args: { CommandLine: JSON.stringify('set -euo pipefail\npython3 crawl.py\necho done'), toolSummary: '"Run UTG crawler"' } }],
        }),
        JSON.stringify({
          step_index: 201, source: 'MODEL', type: 'GENERIC', status: 'RUNNING', created_at: nowIso,
          content: `Tool is running as a background task with task id: conv-svc/task-200\nTask Description: set -euo pipefail\npython3 crawl.py\necho done\nTask logs are available at: file://${activeTaskLog}`,
        }),
      ].join('\n') + '\n'
      await write(transcriptPath, transcriptLines)

      const listed = await callAgy('thread/backgroundTerminals/list') as { data: Array<Record<string, unknown>> }
      expect(listed.data).toHaveLength(1)
      expect(listed.data[0]).toMatchObject({
        processId: 'task-200',
        title: 'Run UTG crawler',
        command: 'set -euo pipefail\npython3 crawl.py\necho done',
        status: 'running',
        logTail: expect.stringContaining('step 1 done\nstep 2 running'),
      })
      await expect(callAgy('thread/backgroundTerminals/terminate', { processId: 'task-200' }))
        .rejects.toThrow(/read-only history/)

      // Also verify canceled / server-restart interrupted tasks and timers surface cleanly (never silently dropped)
      const interruptedTranscript = transcriptLines + [
        JSON.stringify({
          step_index: 202, source: 'SYSTEM', type: 'SYSTEM_MESSAGE', status: 'DONE', created_at: nowIso,
          content: '[Message] timestamp=2026-11-30T11:58:04Z sender=conv-svc/task-200 priority=MESSAGE_PRIORITY_LOW content=Task id "conv-svc/task-200" was canceled with result:\nTool execution was canceled',
        }),
        JSON.stringify({
          step_index: 203, source: 'SYSTEM', type: 'SYSTEM_MESSAGE', status: 'DONE', created_at: nowIso,
          content: '[Message] timestamp=2026-11-30T13:50:16Z sender=system priority=MESSAGE_PRIORITY_LOW content=[Notice] All your subagents and background tasks have been stopped due to server restart.',
        }),
      ].join('\n') + '\n'
      await write(transcriptPath, interruptedTranscript)
      const afterRestart = await callAgy('thread/backgroundTerminals/list') as { data: Array<Record<string, unknown>> }
      expect(afterRestart.data).toHaveLength(1)
      expect(afterRestart.data[0]).toMatchObject({
        processId: 'task-200',
        title: 'Run UTG crawler',
        status: 'interrupted',
        reason: 'server_restart',
        autoWakeup: false,
      })
    } finally {
      for (const { child, exited } of workers) {
        if (child.exitCode === null && child.signalCode === null) child.kill()
        await exited
      }
      await agy.harness.close()
      await rm(root, { recursive: true, force: true })
    }
  }, 30_000)

  it('persists durable state across Host restarts (AcpDurableStateStore)', async () => {
    const { mkdtempSync, rmSync } = await import('node:fs')
    const { join } = await import('node:path')
    const { tmpdir } = await import('node:os')
    const dir = mkdtempSync(join(tmpdir(), 'ahp-durable-test-'))
    const stateFile = join(dir, 'virtual-state.json')
    const signal = new AbortController().signal
    const prompted: string[] = []

    const makeClient = () => ({
      createSession: async () => ({ sessionId: 'conv-dur' }),
      listWorkspaces: async () => [{ path: '/mnt/cache/src' }],
      listSessions: async () => [{ conversationId: 'conv-dur', title: 'Initial Title', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => [],
      sessionModels: async () => ({
        current: { provider: 'antigravity', model: 'gemini-4-argon-high', reasoningEffort: 'high' },
        routable: true,
        groups: [{
          id: 'antigravity',
          name: 'Antigravity',
          models: [
            { id: 'gemini-4-argon-high', name: 'Argon High', reasoning: { efforts: [{ id: 'high', name: 'High' }], defaultEffort: 'high' } },
            { id: 'gemini-4-carbon-high', name: 'Carbon High', reasoning: { efforts: [{ id: 'high', name: 'High' }], defaultEffort: 'high' } },
          ],
        }],
        failures: [],
      }),
      selectModel: async (_id: string, _b: string, sel: { provider: string; model: string; reasoningEffort?: string }) => sel,
      openStream: async () => ({ close: async () => {} }),
      prompt: async (_id: string, text: string) => {
        prompted.push(text)
        return { accepted: true }
      },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    })

    const harness1 = new AcpVirtualHarness(makeClient(), { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)
    try {
      await harness1.sourceCatalog()
      await harness1.sourceCall('conv-dur', 'thread/name/set', { name: 'Durable Custom Title' }, signal)
      await harness1.sourceCall('conv-dur', 'session/selectModel', { provider: 'antigravity', model: 'gemini-4-carbon-high', reasoningEffort: 'high' }, signal)
      await harness1.sourceCall('conv-dur', 'thread/queue/add', {
        clientUserMessageId: 'q-dur-1',
        input: [{ type: 'text', text: 'Queued before restart' }],
      }, signal)
      await harness1.close()

      const harness2 = new AcpVirtualHarness(makeClient(), { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)
      try {
        await harness2.sourceCatalog()
        const meta = await harness2.sourceMetadata('conv-dur')
        expect(meta?.title).toBe('Durable Custom Title')
        expect(meta?.selection).toMatchObject({ model: 'gemini-4-carbon-high', reasoningEffort: 'high' })

        const restoredQueue = await harness2.sourceCall('conv-dur', 'thread/queue/list', {}, signal) as { data: Array<{ clientUserMessageId: string }> }
        expect(restoredQueue.data.map(q => q.clientUserMessageId)).toEqual(['q-dur-1'])
      } finally {
        await harness2.close()
      }
    } finally {
      rmSync(dir, { recursive: true, force: true })
    }
  })

  it('loads antigravity skills.json entries, global ~/.agents/skills, parses multiline descriptions, and filters hidden or slash-disabled skills', async () => {
    const homeDir = await mkdtemp(join(tmpdir(), 'acp-skills-json-'))
    const cwd = join(homeDir, 'workspace')
    const agy = createServicesFixture('antigravity', cwd)
    const write = async (path: string, content: string | Record<string, unknown>) => {
      await mkdir(dirname(path), { recursive: true })
      await writeFile(path, typeof content === 'string' ? content : JSON.stringify(content))
    }
    try {
      agy.harness.setPathOverrides({ homeDir })
      await write(join(homeDir, '.gemini', 'antigravity-cli', 'builtin', 'skills', 'swarm_monitor', 'SKILL.md'),
        '---\nname: swarm_monitor\ndescription: >-\n  Internal stall monitor.\ndisable-slash-command: true\n---\n')
      await write(join(homeDir, '.gemini', 'antigravity-cli', 'builtin', 'skills', 'run-workflow', 'SKILL.md'),
        '---\nname: run-workflow\ndescription: >-\n  Run a dynamic\n  Python workflow.\n---\n')
      await write(join(homeDir, '.gemini', 'antigravity-cli', 'builtin', 'skills', 'native_swarm', 'SKILL.md'),
        '---\nname: native_swarm\ndescription: User-only swarm\ndisable-model-invocation: true\n---\n')
      await write(join(homeDir, '.agents', 'skills', '.trash', 'deleted-skill', 'SKILL.md'),
        '---\nname: deleted-skill\ndescription: Should be ignored\n---\n')
      await write(join(homeDir, '.agents', 'skills', 'humanizer-zh', 'SKILL.md'),
        '---\nname: humanizer-zh\ndescription: |\n  去除 AI 痕迹。\n  更自然。\n---\n')
      await write(join(homeDir, '.codex', 'skills', '.system', 'sys-skill', 'SKILL.md'),
        '---\nname: sys-skill\ndescription: System hidden\n---\n')
      await write(join(homeDir, '.codex', 'skills', 'webshot', 'SKILL.md'),
        '---\nname: webshot\ndescription: Take a screenshot\n---\n')
      await write(join(homeDir, '.agents', 'skills', 'no-slash', 'SKILL.md'),
        '---\nname: no-slash\ndescription: Not user invocable\nuser-invocable: false\n---\n')
      await write(join(homeDir, '.gemini', 'config', 'skills.json'), {
        entries: [
          { path: join(homeDir, '.agents', 'skills'), exclude: ['\\.trash'] },
          { path: join(homeDir, '.codex', 'skills'), exclude: ['\\.system'] },
        ],
      })
      await agy.harness.sourceCatalog()
      const res = await agy.harness.sourceCall('conv-svc', 'skills/list', {}, agy.signal) as {
        data: Array<{ cwd: string; skills: Array<{ name: string; description: string; modelInvocable: boolean }> }>
        skills: Array<{ name: string }>
      }
      const list = res.data[0]!.skills
      const names = list.map(s => s.name)
      expect(names).toEqual(expect.arrayContaining(['run-workflow', 'native_swarm', 'humanizer-zh', 'webshot']))
      expect(names).not.toContain('swarm_monitor')
      expect(names).not.toContain('deleted-skill')
      expect(names).not.toContain('sys-skill')
      expect(names).not.toContain('no-slash')
      expect(list.find(s => s.name === 'run-workflow')?.description).toBe('Run a dynamic Python workflow.')
      expect(list.find(s => s.name === 'humanizer-zh')?.description).toBe('去除 AI 痕迹。 更自然。')
      expect(list.find(s => s.name === 'native_swarm')?.modelInvocable).toBe(false)
      expect(res.skills.map(s => s.name)).toEqual(names)
    } finally {
      await agy.harness.close()
      await rm(homeDir, { recursive: true, force: true })
    }
  })

  it('enforces goal expectedRevision on clear, avoids Antigravity double revision bump, prevents cleared/completed goal resurrection, and honors maxGoalRounds', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'ahp-goal-tombstone-'))
    const stateFile = join(dir, 'state.json')
    const signal = new AbortController().signal
    const transcriptEvents: Array<{ type: 'event'; event: Record<string, unknown> }> = [
      { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 1, type: 'user/message', time: 1001, data: { id: 'u-goal', role: 'user', content: [{ type: 'text', text: '/goal Ship release' }], source: { kind: 'user' } } } },
      { type: 'event', event: { seq: 2, type: 'assistant/message', time: 1002, data: { turn: 1, step: 1, message: { id: 'a-1', role: 'assistant', content: [{ type: 'text', text: 'Working...' }] } } } },
      { type: 'event', event: { seq: 3, type: 'turn/end', time: 1003, data: { turn: 1, reason: { kind: 'completed' } } } },
    ]
    const makeAgy = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-goal' }),
      listWorkspaces: async () => [{ path: '/repo' }],
      listSessions: async () => [{ conversationId: 'conv-goal', title: 'Goal Test', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => structuredClone(transcriptEvents),
      openStream: async () => ({ close: async () => {} }),
      call: async (method: string) => method === 'session/prompt'
        ? { accepted: true, runtimeState: { phase: 'idle', revision: 1, runtimeEpoch: 'goal-e1' } }
        : method === 'dsh/sessionResolve'
          ? { found: true, source: 'cli' }
          : {},
      prompt: async () => ({ accepted: true, stopReason: 'end_turn' }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)

    const h1 = makeAgy()
    try {
      await h1.sourceCatalog()
      // autoDispatch=true must NOT double-increment revision (stays 1, not 2)
      const created = await h1.sourceCall('conv-goal', 'thread/goal/set', {
        objective: 'Ship release',
        tokenBudget: 1000,
      }, signal) as { goal: { revision: number } }
      expect(created.goal.revision).toBe(1)
      await new Promise(resolve => setTimeout(resolve, 20))
      const afterKickoff = await h1.sourceCall('conv-goal', 'thread/goal/get', {}, signal) as { goal: { revision: number } }
      expect(afterKickoff.goal.revision).toBe(1)

      // Stale expectedRevision on clear MUST reject with conflict and keep goal intact
      await expect(h1.sourceCall('conv-goal', 'thread/goal/clear', { expectedRevision: 99 }, signal))
        .rejects.toMatchObject({ code: 'conflict' })
      expect((await h1.sourceCall('conv-goal', 'thread/goal/get', {}, signal) as { goal: unknown }).goal).not.toBeNull()

      // Clear with matching expectedRevision succeeds and records tombstone
      await h1.sourceCall('conv-goal', 'thread/goal/clear', { expectedRevision: 1 }, signal)
      expect(await h1.sourceCall('conv-goal', 'thread/goal/get', {}, signal)).toEqual({ goal: null })
    } finally {
      await h1.close()
    }

    // Cold reopen + transcript re-hydration MUST NOT resurrect the cleared `/goal`
    const h2 = makeAgy()
    try {
      await h2.sourceCatalog()
      await h2.sourceSnapshot('conv-goal')
      expect(await h2.sourceCall('conv-goal', 'thread/goal/get', {}, signal)).toEqual({ goal: null })
    } finally {
      await h2.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('supports Web-compatible search/occurrences pagination, session/search delegation, real turn/end statuses, global hooks, cursor-only MCP scan exclusion, memory/status accuracy, and safe terminal terminate', async () => {
    const root = await mkdtemp(join(tmpdir(), 'ahp-parity-svc-'))
    const cwd = join(root, 'repo')
    const signal = new AbortController().signal
    const write = async (path: string, content: string | Record<string, unknown>) => {
      await mkdir(dirname(path), { recursive: true })
      await writeFile(path, typeof content === 'string' ? content : JSON.stringify(content))
    }
    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-s1' }),
      listWorkspaces: async () => [{ path: cwd }],
      listSessions: async () => [
        { conversationId: 'conv-s1', title: 'Alpha thread', createdAt: 1000, updatedAt: 3000 },
        { conversationId: 'conv-s2', title: 'Beta thread', createdAt: 1000, updatedAt: 2000 },
      ],
      loadSessionHistory: async id => id.endsWith('conv-s1')
        ? [
            { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
            { type: 'event', event: { seq: 1, type: 'user/message', time: 1001, data: { id: 'u1', role: 'user', content: [{ type: 'text', text: 'Find alpha token' }] } } },
            { type: 'event', event: { seq: 2, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'error', error: { code: 'E', message: 'boom' } } } } },
            { type: 'event', event: { seq: 3, type: 'turn/start', time: 1003, data: { turn: 2 } } },
            { type: 'event', event: { seq: 4, type: 'assistant/message', time: 1004, data: { turn: 2, step: 1, message: { id: 'a2', role: 'assistant', content: [{ type: 'text', text: 'Second alpha hit' }] } } } },
            { type: 'event', event: { seq: 5, type: 'turn/end', time: 1005, data: { turn: 2, reason: { kind: 'aborted', reason: { kind: 'user' } } } } },
          ]
        : [
            { type: 'event', event: { seq: 0, type: 'turn/start', time: 1000, data: { turn: 1 } } },
            { type: 'event', event: { seq: 1, type: 'user/message', time: 1001, data: { id: 'u-b', role: 'user', content: [{ type: 'text', text: 'Beta alpha note' }] } } },
            { type: 'event', event: { seq: 2, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } } },
          ],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')
    try {
      harness.setPathOverrides({ homeDir: root })
      await harness.sourceCatalog()

      // memory/status reports unavailable when no memory files exist
      expect(await harness.sourceCall('conv-s1', 'memory/status', {}, signal)).toMatchObject({
        enabled: false,
        available: false,
        mode: 'unavailable',
        entryCount: 0,
      })

      // Real turn/end statuses preserved
      const turns = await harness.sourceCall('conv-s1', 'thread/turns/list', {}, signal) as { data: Array<{ id: string; status: string }> }
      expect(turns.data.map(t => ({ id: t.id, status: t.status }))).toEqual([
        { id: 'turn:1', status: 'failed' },
        { id: 'turn:2', status: 'interrupted' },
      ])

      // thread/search supports searchTerm, pagination (nextCursor), includeArchived, and occurrence fields
      const page1 = await harness.sourceCall('', 'thread/search', { searchTerm: 'alpha', limit: 1 }, signal) as { data: Array<Record<string, unknown>>; nextCursor: string | null }
      expect(page1.data).toHaveLength(1)
      expect(page1.data[0]).toMatchObject({
        threadId: 'conv-s1',
        turnId: 'turn:1',
        messageId: 'u1',
        seq: 1,
        type: 'user/message',
        turn: 1,
        matchStart: expect.any(Number),
        matchEnd: expect.any(Number),
      })
      expect(page1.nextCursor).toBe('1')
      const page2 = await harness.sourceCall('', 'thread/search', { searchTerm: 'alpha', limit: 1, cursor: page1.nextCursor }, signal) as { data: Array<Record<string, unknown>>; nextCursor: string | null }
      expect(page2.data.map(r => r.threadId)).toEqual(['conv-s2'])
      expect(page2.nextCursor).toBeNull()

      // session/search delegates to real search
      const sessSearch = await harness.sourceCall('conv-s1', 'session/search', { searchTerm: 'alpha' }, signal) as { items: Array<Record<string, unknown>>; hasMore: boolean }
      expect(sessSearch.items.length).toBeGreaterThanOrEqual(2)
      expect(sessSearch.hasMore).toBe(false)

      // thread/searchOccurrences supports searchTerm + Web occurrence shape + cursor pagination
      const occ1 = await harness.sourceCall('conv-s1', 'thread/searchOccurrences', { searchTerm: 'alpha', limit: 1 }, signal) as { data: Array<Record<string, unknown>>; nextCursor: string | null }
      expect(occ1.data[0]).toMatchObject({
        id: 'conv-s1:1',
        threadId: 'conv-s1',
        turnId: 'turn:1',
        itemId: 'u1',
        messageId: 'u1',
        turnCursor: 'turn:1',
        snippetMatchRange: { start: expect.any(Number), end: expect.any(Number) },
      })
      expect(occ1.nextCursor).toBe('1')
      const occ2 = await harness.sourceCall('conv-s1', 'thread/searchOccurrences', { searchTerm: 'alpha', limit: 1, cursor: occ1.nextCursor }, signal) as { data: Array<Record<string, unknown>>; nextCursor: string | null }
      expect(occ2.data[0]).toMatchObject({ itemId: 'a2', turnId: 'turn:2' })
      expect(occ2.nextCursor).toBeNull()

      // Global Antigravity hooks and .cursor/mcp.json scoping exclusion
      await write(join(root, '.gemini', 'antigravity-cli', 'hooks.json'), { hooks: { PreToolUse: [{ command: 'agy-global-guard' }] } })
      await write(join(cwd, '.cursor', 'mcp.json'), { mcpServers: { cursorOnly: { command: 'cursor-mcp' } } })

      const agyHooks = await harness.sourceCall('conv-s1', 'hooks/list', {}, signal) as { data: Array<Record<string, unknown>> }
      expect(agyHooks.data).toEqual(expect.arrayContaining([
        expect.objectContaining({ scope: 'global', command: 'agy-global-guard' }),
      ]))
      // Antigravity must NOT scan .cursor/mcp.json
      const agyMcp = await harness.sourceCall('conv-s1', 'mcpServerStatus/list', {}, signal) as { data: Array<{ name: string }> }
      expect(agyMcp.data.map(m => m.name)).not.toContain('cursorOnly')

      // terminateBackgroundTerminal must NOT return terminated: true AND must NOT write/rename .terminated when no process was signalled
      const bgTaskDir = join(root, '.gemini', 'antigravity-cli', 'brain', 'conv-s1', '.system_generated', 'tasks')
      const orphanLog = join(bgTaskDir, 'orphan-task.log')
      await write(orphanLog, 'still listed on reread\n')
      const transcriptPath = join(root, '.gemini', 'antigravity-cli', 'brain', 'conv-s1', '.system_generated', 'logs', 'transcript.jsonl')
      const nowIso = new Date().toISOString()
      await write(transcriptPath, [
        JSON.stringify({
          step_index: 10, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: nowIso,
          tool_calls: [{ name: 'run_command', args: { CommandLine: '"nonexistent-bg-cmd-xyz-99999"', toolSummary: '"Dead job"' } }],
        }),
        JSON.stringify({
          step_index: 11, source: 'MODEL', type: 'GENERIC', status: 'RUNNING', created_at: nowIso,
          content: `Tool is running as a background task with task id: conv-s1/orphan-task\nTask Description: nonexistent-bg-cmd-xyz-99999\nTask logs are available at: file://${orphanLog}`,
        }),
      ].join('\n') + '\n')
      await expect(harness.sourceCall('conv-s1', 'thread/backgroundTerminals/terminate', { processId: 'orphan-task' }, signal))
        .rejects.toThrow(/read-only history/)
      // Neither renamed nor sidecar .terminated marker should exist, and the task stays visible on reread!
      await expect(access(orphanLog)).resolves.toBeUndefined()
      await expect(access(`${orphanLog}.terminated`)).rejects.toMatchObject({ code: 'ENOENT' })
      const bgAfterFailedTerm = await harness.sourceCall('conv-s1', 'thread/backgroundTerminals/list', {}, signal) as { data: Array<{ processId: string }> }
      expect(bgAfterFailedTerm.data.map(t => t.processId)).toContain('orphan-task')
    } finally {
      await harness.close()
      await rm(root, { recursive: true, force: true })
    }
  })

  it.each(['antigravity'] as const)('persists %s rename and archive durably and loads overrides on fresh harnesses', async backend => {
    const dir = await mkdtemp(join(tmpdir(), `acp-durable-life-${backend}-`))
    const stateFile = join(dir, 'durable.json')
    const signal = new AbortController().signal
    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-created' }),
      listWorkspaces: async () => [{ path: dir }],
      listSessions: async () => [
        { conversationId: 'conv-1', title: 'Native Title 1', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'conv-2', title: 'Native Title 2', createdAt: 1000, updatedAt: 2001 },
      ],
      loadSessionHistory: async () => [],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, backend, undefined, undefined, stateFile)

    const h1 = makeHarness()
    const h2 = makeHarness()
    try {
      await h1.sourceCatalog()
      const renameRes = await h1.sourceCall('conv-1', 'thread/name/set', { name: `Durable ${backend} Name` }, signal) as {
        persistedNatively: boolean
        thread: { title: string }
      }
      expect(renameRes.persistedNatively).toBe(false)
      expect(renameRes.thread.title).toBe(`Durable ${backend} Name`)

      const archRes = await h1.sourceCall('conv-2', 'thread/archive', {}, signal) as {
        archived: boolean
        persistedNatively: boolean
      }
      expect(archRes).toMatchObject({ archived: true, persistedNatively: false })

      // Fresh harness created BEFORE h1 writes picks up durable overrides on read!
      const catalog2 = await h2.sourceCatalog()
      expect(catalog2.map(s => s.nativeId)).toEqual(['conv-1'])
      expect(catalog2[0]?.title).toBe(`Durable ${backend} Name`)
      const archivedList2 = await h2.sourceCall('', 'thread/list', { archived: true }, signal) as { data: Array<{ id: string }> }
      expect(archivedList2.data.map(t => t.id)).toEqual(['conv-2'])

      // Brand-new harness constructed AFTER h1 closes also loads rename & archive cleanly (without attaching archived to workspaces)!
      await h1.close()
      const h3 = makeHarness()
      try {
        const ws3 = await h3.workspaces()
        expect(ws3.flatMap(w => w.sessionIds)).not.toContain(`${backend === 'antigravity' ? 'acp' : backend}:conv-2`)
        const catalog3 = await h3.sourceCatalog()
        expect(catalog3.map(s => s.nativeId)).toEqual(['conv-1'])
        expect(catalog3[0]?.title).toBe(`Durable ${backend} Name`)
      } finally {
        await h3.close()
      }
    } finally {
      await h1.close()
      await h2.close()
      await rm(dir, { recursive: true, force: true })
    }
  })

  it('aligns synthetic item:<N> search navigation IDs with 1-based SourceEventIndex rows even for 0-based ID-less replays', async () => {
    const { acpHistoryEvents } = await import('../src/acp/history-events.js')
    const signal = new AbortController().signal

    // 1) acpHistoryEvents emits monotonic 0-based seq
    const replayedEvents = acpHistoryEvents([
      { kind: 'notification', method: 'session/update', params: { sessionId: 'c1', update: { sessionUpdate: 'user_message_chunk', content: { type: 'text', text: 'hello' } } } },
      { kind: 'notification', method: 'session/update', params: { sessionId: 'c1', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'world' } } } },
      { kind: 'notification', method: 'session/update', params: { sessionId: 'c1', update: { sessionUpdate: 'prompt_completed', stopReason: 'end_turn' } } },
    ], 'c1', 'antigravity') as Array<{ type: 'event'; event: { seq: number } }>
    expect(replayedEvents.map(e => e.event.seq)).toEqual(replayedEvents.map((_e, i) => i))

    // 2) Zero-based ID-less replay (seq: 0, 1, 2) MUST produce 1-based synthetic item:<index+1> in search & items/list
    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-z' }),
      listWorkspaces: async () => [{ path: '/work/repo' }],
      listSessions: async () => [{ conversationId: 'conv-z', title: 'Zero Based', createdAt: 1, updatedAt: 2 }],
      loadSessionHistory: async () => [
        { type: 'event', event: { seq: 0, type: 'user/message', time: 1, data: { role: 'user', content: [{ type: 'text', text: 'needle at index zero' }], source: { kind: 'user' } } } },
        { type: 'event', event: { seq: 1, type: 'assistant/message', time: 2, data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'needle at index one' }], source: { kind: 'model', provider: 'antigravity', model: '' } }, stream: [] } } },
      ],
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'antigravity')

    try {
      await harness.sourceCatalog()
      const occ = await harness.sourceCall('conv-z', 'thread/searchOccurrences', { query: 'needle' }, signal) as {
        data: Array<{ itemId: string; turnId: string; snippet: string }>
      }
      expect(occ.data.map(o => ({ turnId: o.turnId, itemId: o.itemId }))).toEqual([
        { turnId: 'turn:1', itemId: 'item:1' },
        { turnId: 'turn:1', itemId: 'item:2' },
      ])
      const items = await harness.sourceCall('conv-z', 'thread/items/list', { turnId: 'turn:1' }, signal) as {
        data: Array<{ id: string }>
      }
      expect(items.data.map(i => i.id)).toEqual(['item:1', 'item:2'])
      const readFirst = await harness.sourceCall('conv-z', 'thread/items/read', { itemId: 'item:1' }, signal) as { item: { id: string } }
      expect(readFirst.item.id).toBe('item:1')
    } finally {
      await harness.close()
    }
  })

  it('Round 17 F2: idle session/follow peer-disconnected NEVER mutates completed history into aborted', async () => {
    const tmpDir = await mkdtemp(join(tmpdir(), 'acp-r17-f2-'))
    const stateFile = join(tmpDir, 'durable.json')
    let onStreamClosed: ((closed: { reason: 'completed' | 'cancelled' | 'failed' | 'peer-disconnected' }) => void) | undefined
    const diskHistory = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'assistant/message', time: 1005, data: { message: { role: 'assistant', content: [{ type: 'text', text: 'Done!' }] } } } },
      { type: 'event', event: { seq: 3, type: 'turn/end', time: 1010, data: { turn: 1, reason: { kind: 'completed' } } } },
    ]
    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-f2' }),
      listWorkspaces: async () => [{ path: tmpDir }],
      listSessions: async () => [{ conversationId: 'conv-f2', cwd: tmpDir, title: 'Completed History', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => structuredClone(diskHistory),
      openStream: async (_sid, _onFrame, onClosed) => {
        onStreamClosed = onClosed as typeof onStreamClosed
        return { close: async () => {} }
      },
      prompt: async () => { throw new Error('0 prompts should be sent in idle follow test!') },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    } as never, { deviceId: 'host-f2', name: 'Host' }, 'antigravity', undefined, undefined, stateFile)
    try {
      harness.setPathOverrides({ homeDir: tmpDir })
      await harness.sourceCatalog()
      const ac = new AbortController()
      const live = (harness as unknown as { live: { sessionFollow: (req: Record<string, unknown>, sig: AbortSignal) => Promise<AsyncIterable<unknown>> } }).live
      const iter = (await live.sessionFollow({ sessionId: 'acp:conv-f2', maxMessages: 50 }, ac.signal))[Symbol.asyncIterator]()
      const snap = await iter.next()
      expect((snap.value as { type: string }).type).toBe('snapshot')
      // Transport disconnects while idle (0 prompts ever sent!):
      onStreamClosed?.({ reason: 'peer-disconnected' })
      await new Promise(r => setTimeout(r, 20))
      const s = (harness as unknown as { sessions: Map<string, any> }).sessions.get('acp:conv-f2')
      expect(s.turnOutcomes).toBeUndefined()
      expect(s.events).toEqual([])
      expect((snap.value as { records: any[] }).records.find((e: any) => e.event.type === 'turn/end')?.event.data.reason.kind).toBe('completed')
      // Reopen via sourceSnapshot -> MUST still be 'completed'!
      const snapF2 = await harness.sourceSnapshot('conv-f2')
      expect((snapF2.entries.find((e: any) => e.event.type === 'turn/end')?.event.data as any).reason.kind).toBe('completed')
      ac.abort()
    } finally {
      await harness.close()
      await rm(tmpDir, { recursive: true, force: true })
    }
  })

  it('Round 21: Astra R20 all 5 blockers (empty-disk T1, fork wakeup prefix + snapshot, turnOutcomes across restart, bgWait error/cancel promotion & premature disk end suppression, out-of-order engine_exited & mixed unnumbered queue guard) + O(N+K) single batch persist', async () => {
    const tmpDir = await mkdtemp(join(tmpdir(), 'acp-r21-all6-'))
    const stateFile = join(tmpDir, 'durable.json')
    let mockDiskHistory: any[] = []
    let parentHistory: any[] = []
    let onFrame: ((frame: any) => void) | undefined
    const sentPrompts: string[] = []
    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-r21' }),
      listWorkspaces: async () => [{ path: tmpDir }],
      listSessions: async () => [
        { conversationId: 'conv-r21', cwd: tmpDir, title: 'R21', createdAt: 1000, updatedAt: 2000 },
        { conversationId: 'parent-r21', cwd: tmpDir, title: 'Parent', createdAt: 1000, updatedAt: 2000 },
      ],
      loadSessionHistory: async (sid: string) => structuredClone(sid.endsWith('parent-r21') ? parentHistory : mockDiskHistory),
      openStream: async (_sid, f) => { onFrame = f; return { close: async () => {} } },
      prompt: async (_sid, text) => {
        sentPrompts.push(Array.isArray(text) ? text.map((p: any) => p.text ?? '').join('') : String(text ?? ''))
        return { accepted: true, stopReason: 'in_progress' }
      },
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    } as never, { deviceId: 'host-r21', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    const harness = makeHarness()
    try {
      harness.setPathOverrides({ homeDir: tmpDir })
      await harness.sourceCatalog()
      const s = (harness as unknown as { sessions: Map<string, any> }).sessions.get('claude:conv-r21')
      const live = (harness as unknown as { live: any }).live
      const hydrateOnce = (harness as unknown as { hydrateSessionOnce: (sess: any, allow: boolean, outOfTurn?: boolean) => Promise<void> }).hydrateSessionOnce.bind(harness)
      const signal = new AbortController().signal

      // 1. Brand-new Turn 1 completed live, disk still returns [] -> sourceSnapshot MUST keep all 6 events!
      mockDiskHistory = []
      s.events = []
      s.turnCounter = 0
      await harness.sourceCall('conv-r21', 'turn/start', { input: [{ type: 'text', text: 'FIRST' }] }, signal)
      onFrame?.({ frame: { method: 'session/update', params: { sessionId: 'conv-r21', update: { sessionUpdate: 'agent_message_chunk', content: { type: 'text', text: 'FINAL1' } } } } })
      onFrame?.({ frame: { method: 'session/update', params: { sessionId: 'conv-r21', update: { sessionUpdate: 'prompt_completed', turn: 1, stopReason: 'end_turn' } } } })
      await new Promise(r => setTimeout(r, 20))
      expect(s.running).toBe(false)
      expect(s.events.length).toBeGreaterThanOrEqual(6)
      const t1Count = s.events.length
      await harness.sourceSnapshot('conv-r21')
      expect(s.events.length).toBe(t1Count)
      expect(s.events.some((e: any) => JSON.stringify(e.event.data).includes('FINAL1'))).toBe(true)

      // 2. Truncated fork wakeup recovery (out_of_turn_activity) MUST restore #1..#4 in order & publish snapshot!
      s.running = false
      s.forkedFromNativeId = 'parent-r21'
      s.forkBoundaryTurn = 1
      s.forkedEventsTruncated = true
      s.forkedEventsTotalCount = 4
      s.forkedFirstEventSeq = 1
      s.forkedEvents = [
        { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { content: [{ type: 'text', text: 'u1' }] } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1002, data: { message: { role: 'assistant', content: [{ type: 'text', text: 'a1' }] } } } },
        { type: 'event', event: { seq: 4, type: 'turn/end', time: 1003, data: { turn: 1, reason: { kind: 'completed' } } } },
      ]
      s.events = structuredClone(s.forkedEvents)
      parentHistory = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
        ...structuredClone(s.forkedEvents),
      ]
      mockDiskHistory = []
      const acFork = new AbortController()
      const iterFork = (await live.sessionFollow({ sessionId: 'claude:conv-r21', maxMessages: 50 }, acFork.signal))[Symbol.asyncIterator]()
      expect((await iterFork.next()).value.type).toBe('snapshot')
      // Re-mark truncated to exercise wakeup path directly with live subscriber open
      s.forkedEventsTruncated = true
      s.forkedEvents = [
        { type: 'event', event: { seq: 2, type: 'user/message', time: 1001, data: { content: [{ type: 'text', text: 'u1' }] } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1002, data: { message: { role: 'assistant', content: [{ type: 'text', text: 'a1' }] } } } },
        { type: 'event', event: { seq: 4, type: 'turn/end', time: 1003, data: { turn: 1, reason: { kind: 'completed' } } } },
      ]
      s.events = structuredClone(s.forkedEvents)
      const hydFork = (await hydrateOnce(s, true, true)) as unknown as any[]
      expect(s.forkedEventsTruncated).toBeUndefined()
      expect(hydFork.map((e: any) => `${e.event.type}#${e.event.seq}`)).toEqual([
        'turn/start#1', 'user/message#2', 'assistant/message#3', 'turn/end#4',
      ])
      const forkFrame = (await iterFork.next()).value
      expect(forkFrame.type).toBe('snapshot')
      expect(forkFrame.records.map((e: any) => `${e.event.type}#${e.event.seq}`)).toEqual([
        'turn/start#1', 'user/message#2', 'assistant/message#3', 'turn/end#4',
      ])
      acFork.abort()
      delete s.forkedFromNativeId
      delete s.forkBoundaryTurn
      delete s.forkedEvents

      // 4a. Early E503 / canceled receipt with active backgroundWait j1 MUST promote j1 to interruptedBackground!
      for (const [outcome, expectedCause] of [
        [{ kind: 'error', error: { code: 'E503', message: 'fail' } }, 'provider_error'],
        [{ kind: 'aborted', reason: { kind: 'user' } }, 'user_canceled'],
      ] as const) {
        s.running = true
        delete s.interruptedBackground
        delete s.pendingEndTurnOnBackgroundDrain
        s.turnOutcomes = {}
        s.backgroundWait = { turn: 2, tasks: [{ processId: 'j1', kind: 'command', summary: 'cmd', startedAt: 2000, autoWakeup: true }] }
        seedTurnReceipt(harness, s, 2, { outcome, completed: false })
        s.events = [
          { type: 'event', event: { seq: 1, type: 'turn/start', time: 2000, data: { turn: 1 } } },
          { type: 'event', event: { seq: 2, type: 'turn/end', time: 2001, data: { turn: 1, reason: { kind: 'completed' } } } },
        ]
        mockDiskHistory = [...structuredClone(s.events), { type: 'event', event: { seq: 3, type: 'turn/start', time: 2002, data: { turn: 2 } } }]
        await hydrateOnce(s, true, true)
        expect(s.backgroundWait).toBeUndefined()
        expect(s.interruptedBackground?.cause).toBe(expectedCause)
        expect(s.interruptedBackground?.tasks).toHaveLength(1)
        const snapBg = await harness.sourceSnapshot('conv-r21')
        expect(snapBg.backgroundActivity?.awaitingWakeup).toBe(false)
        expect(snapBg.backgroundActivity?.runningCount).toBe(0)
        expect(snapBg.backgroundActivity?.interruptedCount).toBe(1)
      }

      // 4b. Unsettled j1 + early end_turn + disk delivers [T2 start, T2 turn/end(completed)] -> MUST suppress premature completed from events & subscriber!
      delete s.interruptedBackground


      s.turnOutcomes = {}
      s.running = true
      s.backgroundWait = { turn: 2, tasks: [{ processId: 'j1', kind: 'command', summary: 'cmd', startedAt: 3000, autoWakeup: true }] }
      seedTurnReceipt(harness, s, 2, { outcome: { kind: 'completed' }, completed: true })
      s.events = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 3000, data: { turn: 1 } } },
        { type: 'event', event: { seq: 2, type: 'turn/end', time: 3001, data: { turn: 1, reason: { kind: 'completed' } } } },
      ]
      mockDiskHistory = structuredClone(s.events)
      const ac4b = new AbortController()
      const iter4b = (await live.sessionFollow({ sessionId: 'claude:conv-r21', maxMessages: 50 }, ac4b.signal))[Symbol.asyncIterator]()
      expect((await iter4b.next()).value.type).toBe('snapshot')
      mockDiskHistory = [
        ...structuredClone(s.events),
        { type: 'event', event: { seq: 3, type: 'turn/start', time: 3002, data: { turn: 2 } } },
        { type: 'event', event: { seq: 4, type: 'turn/end', time: 3003, data: { turn: 2, reason: { kind: 'completed' } } } },
      ]
      await hydrateOnce(s, true, true)
      expect(s.running).toBe(true)
      expect(s.pendingEndTurnOnBackgroundDrain).toBe(true)
      expect(s.events.some((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 2)).toBe(false)
      const pushed4b = (await iter4b.next()).value
      expect(pushed4b.event.type).toBe('turn/start')
      ac4b.abort()

      // 5a. Out-of-order [T1 completed, T3 open with bgWait, T2 started+completed] + engine_exited -> closes T3, NEVER double-ends T2!
      delete s.pendingEndTurnOnBackgroundDrain

      s.turnOutcomes = {}
      s.running = true
      s.backgroundWait = { turn: 3, engineGeneration: 'gen-x', tasks: [{ processId: 'j3', kind: 'command', summary: 'bg3', startedAt: 4000, autoWakeup: true }] }
      s.events = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 4000, data: { turn: 1 } } },
        { type: 'event', event: { seq: 2, type: 'turn/end', time: 4001, data: { turn: 1, reason: { kind: 'completed' } } } },
        { type: 'event', event: { seq: 3, type: 'turn/start', time: 4002, data: { turn: 3 } } },
        { type: 'event', event: { seq: 4, type: 'turn/start', time: 4003, data: { turn: 2 } } },
        { type: 'event', event: { seq: 5, type: 'turn/end', time: 4004, data: { turn: 2, reason: { kind: 'completed' } } } },
      ]
      ;(harness as unknown as { handleEngineLifecycleUpdate: (sid: string, k: string, u: any) => void }).handleEngineLifecycleUpdate(
        'claude:conv-r21',
        'engine_exited',
        { engineGeneration: 'gen-x', inFlightSessionIds: ['conv-r21'] },
      )
      expect(s.events.filter((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 2)).toHaveLength(1)
      expect(s.events.find((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 3)?.event.data.reason.kind).toBe('interrupted')

      // 5b. Mixed [start(1), end(1, completed), start(unnumbered)] + Q1 -> sourceSnapshot MUST NOT dispatch Q1!
      delete s.backgroundWait
      delete s.interruptedBackground
      delete s.autoDrainPaused

      s.turnOutcomes = {}
      s.running = false
      s.events = []
      setTestExecutorQueue(harness, s, [{ id: 'q-mix', requestId: 'q-mix', text: 'SHOULD_NOT_SEND' }])
      const now = Date.now()
      mockDiskHistory = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: now - 300, data: { turn: 1 } } },
        { type: 'event', event: { seq: 2, type: 'turn/end', time: now - 200, data: { turn: 1, reason: { kind: 'completed' } } } },
        { type: 'event', event: { seq: 3, type: 'turn/start', time: now - 100, data: {} } },
      ]
      sentPrompts.length = 0
      await harness.sourceSnapshot('conv-r21')
      await new Promise(r => setTimeout(r, 30))
      expect(sentPrompts).toEqual([])

      // 6. Batch complexity O(N+K): 64 failed pendingTurnReceipts -> projection does not write to the durable store.
      setTestExecutorQueue(harness, s, [])
      s.turnOutcomes = {}
      s.events = []
      for (let t = 1; t <= 64; t++) {
        s.events.push({ type: 'event', event: { seq: t, type: 'turn/start', time: 5000 + t, data: { turn: t } } })
        seedTurnReceipt(harness, s, t, { outcome: { kind: 'error', error: { code: `E${t}`, message: `fail-${t}` } }, completed: false })
      }
      const durableStore = (harness as unknown as { durableStore: { save: (d: any) => void } }).durableStore
      const origSave = durableStore.save.bind(durableStore)
      let saveCalls = 0
      durableStore.save = (d: any) => { saveCalls++; return origSave(d) }
      try {
        ;(harness as unknown as { refreshTurnProjection: (sess: any) => void }).refreshTurnProjection(s)
      } finally {
        durableStore.save = origSave
      }
      expect(saveCalls).toBe(0)
      expect(Object.keys(s.turnOutcomes)).toHaveLength(64)

      // 3. Settled early receipt (BOTH completed AND E503) survives Host restart BEFORE disk writes turn/end!
      for (const [kind, completed] of [['completed', true], ['error', false]] as const) {
        s.running = false
        s.turnOutcomes = {}

        delete s.autoDrainPaused
        seedTurnReceipt(harness, s, 2, {
            outcome: completed ? { kind: 'completed' } : { kind: 'error', error: { code: 'E503', message: 'r21' } },
            completed,
        })
        s.events = [
          { type: 'event', event: { seq: 1, type: 'turn/start', time: 6000, data: { turn: 1 } } },
          { type: 'event', event: { seq: 2, type: 'turn/end', time: 6001, data: { turn: 1, reason: { kind: 'completed' } } } },
        ]
        mockDiskHistory = [
          ...structuredClone(s.events),
          { type: 'event', event: { seq: 3, type: 'turn/start', time: 6002, data: { turn: 2 } } },
        ]
        const hyd21_3 = (await hydrateOnce(s, true, true)) as unknown as any[]
        expect(hyd21_3.find((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 2)?.event.data.reason.kind).toBe(kind)
        expect(s.turnOutcomes?.[2]?.completed).toBe(completed)

        // Restart Host BEFORE disk writes turn/end(2)!
        const restarted = makeHarness()
        try {
          restarted.setPathOverrides({ homeDir: tmpDir })
          await restarted.sourceCatalog()
          const snap21_r1 = await restarted.sourceSnapshot('conv-r21')
          const sr = (restarted as unknown as { sessions: Map<string, any> }).sessions.get('claude:conv-r21')
          expect((snap21_r1.entries.find((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 2)?.event.data as any).reason.kind).toBe(kind)
          // Once disk flushes turn/end(2), the ledger retains its terminal outcome.
          mockDiskHistory = [
            ...mockDiskHistory,
            { type: 'event', event: { seq: 4, type: 'turn/end', time: 6003, data: { turn: 2, reason: { kind: 'completed' } } } },
          ]
          const snap21_r2 = await restarted.sourceSnapshot('conv-r21')
          expect(sr.turnOutcomes?.[2]?.kind).toBe(kind)
          expect((snap21_r2.entries.find((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 2)?.event.data as any).reason.kind).toBe(kind)
        } finally {
          await restarted.close()
        }
      }
    } finally {
      await harness.close()
      await rm(tmpDir, { recursive: true, force: true })
    }
  })

  it('Per-turn single authoritative source: real 14-step live vs 17-step disk Antigravity Turn 165 across all 6 timings + receipt placement', async () => {
    const tmpDir = await mkdtemp(join(tmpdir(), 'acp-per-turn-auth-'))
    let mockDiskHistory: any[] = []
    let seqId = 1
    const makeEv = (type: string, time: number, data: unknown, live = false) => ({
      type: 'event' as const,
      event: {
        seq: seqId++,
        type,
        time,
        data,
        ...(live ? { [Symbol.for('test')]: 1 } : {}),
      },
    })
    // Build realistic 14-step live Turn 165 (call_... wire callIds, leading \n\n on final answer, no deliverables/presented)
    const buildLiveTurn165 = () => {
      const out: any[] = []
      let s = 1
      out.push({ type: 'event', event: { seq: s++, type: 'turn/start', time: 1796094942645, data: { turn: 165 } } })
      out.push({ type: 'event', event: { seq: s++, type: 'step/start', time: 1796094942645, data: { turn: 165, step: 1 } } })
      out.push({ type: 'event', event: { seq: s++, type: 'user/message', time: 1796094942645, data: { id: 'user:1796094942645', role: 'user', content: [{ type: 'text', text: 'check dsh-v0.2.3-alpha.3' }] } } })
      for (let step = 1; step <= 13; step++) {
        out.push({ type: 'event', event: { seq: s++, type: 'step/start', time: 1796094943000 + step * 1000, data: { turn: 165, step } } })
        const content: any[] = [{ type: 'reasoning', text: `live thought ${step}` }]
        if (step === 10) content.push({ type: 'text', text: '正在整理上游 0.2.2-rc.1...' })
        if (step === 11) content.push({ type: 'text', text: '\n\n离线差异材料已整理完毕...' })
        out.push({ type: 'event', event: { seq: s++, type: 'assistant/message', time: 1796094943000 + step * 1000, data: { turn: 165, step, message: { id: `acp:conv-165:165:${step}`, role: 'assistant', content } } } })
        out.push({ type: 'event', event: { seq: s++, type: 'tool/call', time: 1796094943100 + step * 1000, data: { turn: 165, step, callId: `call_wire_${step}`, name: 'run_command', status: 'finished' } } })
        out.push({ type: 'event', event: { seq: s++, type: 'tool/result', time: 1796094943200 + step * 1000, data: { turn: 165, step, message: { id: `call_wire_${step}:result`, role: 'user', content: [{ type: 'tool-result', toolCallId: `call_wire_${step}`, content: [{ type: 'text', text: `ok ${step}` }] }], source: { kind: 'tool', callId: `call_wire_${step}` } } } } })
        out.push({ type: 'event', event: { seq: s++, type: 'step/end', time: 1796094943300 + step * 1000, data: { turn: 165, step } } })
      }
      out.push({ type: 'event', event: { seq: s++, type: 'step/start', time: 1796096552819, data: { turn: 165, step: 14 } } })
      out.push({ type: 'event', event: { seq: s++, type: 'assistant/message', time: 1796096561779, data: { turn: 165, step: 14, message: { id: 'acp:conv-165:165:14', role: 'assistant', content: [{ type: 'text', text: '\n\nAstra 已完成我们当前基线 0.2.2-rc.1 的全量核查。' }] } } } })
      out.push({ type: 'event', event: { seq: s++, type: 'step/end', time: 1796096561779, data: { turn: 165, step: 14 } } })
      out.push({ type: 'event', event: { seq: s++, type: 'turn/end', time: 1796096561779, data: { turn: 165, reason: { kind: 'completed' } } } })
      return out
    }
    // Build realistic 17-step disk Turn 165 (13700:* transcript callIds, trimmed texts, deliverables/presented)
    const buildDiskTurn165 = (includeFinal: boolean) => {
      const out: any[] = []
      let s = 1
      out.push({ type: 'event', event: { seq: s++, type: 'turn/start', time: 1796094942645, data: { turn: 165 } } })
      out.push({ type: 'event', event: { seq: s++, type: 'step/start', time: 1796094942645, data: { turn: 165, step: 1 } } })
      out.push({ type: 'event', event: { seq: s++, type: 'user/message', time: 1796094942645, data: { id: 'user:1796094942645', role: 'user', content: [{ type: 'text', text: 'check dsh-v0.2.3-alpha.3' }] } } })
      const maxStep = includeFinal ? 16 : 10
      for (let step = 1; step <= maxStep; step++) {
        out.push({ type: 'event', event: { seq: s++, type: 'step/start', time: 1796094943000 + step * 1000, data: { turn: 165, step } } })
        const content: any[] = [{ type: 'reasoning', text: `disk thought ${step}` }]
        if (step === 10) content.push({ type: 'text', text: '正在整理上游 0.2.2-rc.1...' })
        if (step === 12) content.push({ type: 'text', text: '离线差异材料已整理完毕...' })
        out.push({ type: 'event', event: { seq: s++, type: 'assistant/message', time: 1796094943000 + step * 1000, data: { turn: 165, step, message: { id: `acp:conv-165:${13700 + step}`, role: 'assistant', content } } } })
        out.push({ type: 'event', event: { seq: s++, type: 'tool/call', time: 1796094943000 + step * 1000, data: { turn: 165, step, callId: `${13700 + step}:run_command`, name: 'run_command', status: 'finished' } } })
        if (step === 16) {
          out.push({ type: 'event', event: { seq: s++, type: 'deliverables/presented', time: 1796096487000, data: { turn: 165, id: '13743:write_file', deliverables: [{ path: '/tmp/audit.md' }] } } })
        }
        out.push({ type: 'event', event: { seq: s++, type: 'tool/result', time: 1796094943500 + step * 1000, data: { turn: 165, step, message: { id: `${13700 + step}:run_command:result`, role: 'user', content: [{ type: 'tool-result', toolCallId: `${13700 + step}:run_command`, content: [{ type: 'text', text: `ok ${step}` }] }], source: { kind: 'tool', callId: `${13700 + step}:run_command` } } } } })
        out.push({ type: 'event', event: { seq: s++, type: 'step/end', time: 1796094943600 + step * 1000, data: { turn: 165, step } } })
      }
      if (includeFinal) {
        out.push({ type: 'event', event: { seq: s++, type: 'step/start', time: 1796096543000, data: { turn: 165, step: 17 } } })
        out.push({ type: 'event', event: { seq: s++, type: 'assistant/message', time: 1796096543000, data: { turn: 165, step: 17, message: { id: 'acp:conv-165:13745', role: 'assistant', content: [{ type: 'text', text: 'Astra 已完成我们当前基线 0.2.2-rc.1 的全量核查。' }] } } } })
        out.push({ type: 'event', event: { seq: s++, type: 'step/end', time: 1796096543000, data: { turn: 165, step: 17 } } })
      }
      out.push({ type: 'event', event: { seq: s++, type: 'turn/end', time: 1796096543000, data: { turn: 165, reason: { kind: 'completed' } } } })
      return out
    }
    const buildTurn166 = (startSeq: number) => [
      { type: 'event', event: { seq: startSeq, type: 'turn/start', time: 1796103595778, data: { turn: 166 } } },
      { type: 'event', event: { seq: startSeq + 1, type: 'step/start', time: 1796103595778, data: { turn: 166, step: 1 } } },
      { type: 'event', event: { seq: startSeq + 2, type: 'user/message', time: 1796103595778, data: { id: 'user:1796103595778', role: 'user', content: [{ type: 'text', text: '强切一下' }] } } },
    ]

    const makeHarness = () => new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-165' }),
      listWorkspaces: async () => [{ path: tmpDir }],
      listSessions: async () => [{ conversationId: 'conv-165', cwd: tmpDir, title: 'Turn 165 Repro', createdAt: 1000, updatedAt: 2000 }],
      loadSessionHistory: async () => structuredClone(mockDiskHistory),
      openStream: async () => ({ close: async () => {} }),
      prompt: async () => ({ accepted: true, stopReason: 'in_progress' }),
      cancel: async () => ({ cancelled: true }),
      call: async (method: string) => (method === 'dsh/sessionResolve'
        ? { found: true, dbRunning: false, dbNotFullyIdle: false, inFlight: false }
        : {}),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    } as never, { deviceId: 'host-165', name: 'Host' }, 'antigravity', undefined, undefined, join(tmpDir, 'state.json'))
    const harness = makeHarness()
    try {
      harness.setPathOverrides({ homeDir: tmpDir })
      await harness.sourceCatalog()
      const s = (harness as unknown as { sessions: Map<string, any> }).sessions.get('acp:conv-165')
      const live = (harness as unknown as { live: any }).live
      const hydrateOnce = (harness as unknown as { hydrateSessionOnce: (sess: any, allow: boolean, outOfTurn?: boolean) => Promise<void> }).hydrateSessionOnce.bind(harness)
      const countFinal = (evts: any[]) => evts.filter(e => e.event.type === 'assistant/message' && JSON.stringify(e.event.data).includes('Astra 已完成')).length
      const hasPostTurnEnd165 = (evts: any[]) => {
        const endIdx = evts.findIndex(e => e.event.type === 'turn/end' && e.event.data?.turn === 165)
        if (endIdx < 0) return false
        return evts.slice(endIdx + 1).some(e => e.event.data?.turn === 165)
      }

      // Timing 1: Empty disk on idle reopen -> settled live 14-step Turn 165 preserved intact!
      s.running = false
      s.events = buildLiveTurn165()
      mockDiskHistory = []
      await harness.sourceSnapshot('conv-165')
      expect(countFinal(s.events)).toBe(1)
      expect(hasPostTurnEnd165(s.events)).toBe(false)

      // Timing 2: Partial disk (missing final text, even with turn/end) -> live 14-step Turn 165 preserved intact, ZERO splicing!
      mockDiskHistory = buildDiskTurn165(false)
      await harness.sourceSnapshot('conv-165')
      expect(countFinal(s.events)).toBe(1)
      expect(hasPostTurnEnd165(s.events)).toBe(false)
      expect(s.events.some((e: any) => String(e.event.data?.callId ?? '').startsWith('137'))).toBe(false)

      // Timing 3: Full 17-step disk catch-up -> atomic whole-turn replacement: EXACTLY 1 final answer, ONLY disk callIds, deliverables present, ZERO events after turn/end!
      const ac = new AbortController()
      const iter = (await live.sessionFollow({ sessionId: 'acp:conv-165', maxMessages: 200 }, ac.signal))[Symbol.asyncIterator]()
      expect((await iter.next()).value.type).toBe('snapshot')
      const revBefore = s.historyRevision ?? 0
      mockDiskHistory = buildDiskTurn165(true)
      const snapFull = await harness.sourceSnapshot('conv-165')
      expect(s.events).toEqual([])
      expect(countFinal(snapFull.entries)).toBe(1)
      expect(hasPostTurnEnd165(snapFull.entries)).toBe(false)
      expect(snapFull.entries.some((e: any) => e.event.type === 'deliverables/presented')).toBe(true)
      expect(snapFull.entries.some((e: any) => String(e.event.data?.callId ?? '').startsWith('call_wire_'))).toBe(false)
      expect(snapFull.entries.some((e: any) => String(e.event.data?.callId ?? '').startsWith('137'))).toBe(true)
      expect(snapFull.historyRevision).toBeGreaterThan(revBefore)
      expect((await iter.next()).value.type).toBe('snapshot')

      // Timing 4: Repeated wakeups + idle reopens -> strictly idempotent, ZERO duplicates, stable historyRevision!
      const stableLen = snapFull.entries.length
      const stableRev = s.historyRevision
      let snapRepeated = snapFull
      for (let i = 0; i < 3; i++) {
        await hydrateOnce(s, true, true)
        snapRepeated = await harness.sourceSnapshot('conv-165')
      }
      expect(s.events).toEqual([])
      expect(snapRepeated.entries.length).toBe(stableLen)
      expect(s.historyRevision).toBe(stableRev)
      expect(countFinal(snapRepeated.entries)).toBe(1)
      ac.abort()

      // Timing 5: Next turn (166) ALREADY started while Turn 165 transitions from partial live -> full disk -> Turn 165 stays strictly before Turn 166!
      s.events = [...buildLiveTurn165(), ...buildTurn166(100)]
      mockDiskHistory = [...buildDiskTurn165(false), ...buildTurn166(200)]
      const snapT5a = await harness.sourceSnapshot('conv-165')
      expect(countFinal(snapT5a.entries)).toBe(1)
      expect(hasPostTurnEnd165(snapT5a.entries)).toBe(false)
      const t166IdxPartial = snapT5a.entries.findIndex((e: any) => e.event.type === 'turn/start' && e.event.data?.turn === 166)
      expect(t166IdxPartial).toBeGreaterThan(0)
      mockDiskHistory = [...buildDiskTurn165(true), ...buildTurn166(200)]
      const snapT5b = await harness.sourceSnapshot('conv-165')
      expect(countFinal(snapT5b.entries)).toBe(1)
      expect(hasPostTurnEnd165(snapT5b.entries)).toBe(false)
      const t165EndIdx = snapT5b.entries.findIndex((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 165)
      const t166StartIdx = snapT5b.entries.findIndex((e: any) => e.event.type === 'turn/start' && e.event.data?.turn === 166)
      expect(t165EndIdx).toBeGreaterThan(0)
      expect(t166StartIdx).toBe(t165EndIdx + 1)
      expect(snapT5b.entries.slice(t166StartIdx).some((e: any) => e.event.data?.turn === 165)).toBe(false)

      // Timing 6: Cold restart + settled turn receipt for T165 when T166 already started -> inserts T165 turn/end strictly BEFORE T166!
      const disk165Open = buildDiskTurn165(true).filter(e => e.event.type !== 'turn/end')
      mockDiskHistory = [...disk165Open, ...buildTurn166(300)]
      s.turnOutcomes = { 165: turnOutcome({kind: 'completed'}, Date.now(), {kind: 'completed'}) }
      s.events = []
      const snapT6 = await harness.sourceSnapshot('conv-165')
      const end165Cold = snapT6.entries.findIndex((e: any) => e.event.type === 'turn/end' && e.event.data?.turn === 165)
      const start166Cold = snapT6.entries.findIndex((e: any) => e.event.type === 'turn/start' && e.event.data?.turn === 166)
      expect(end165Cold).toBeGreaterThan(0)
      expect(start166Cold).toBe(end165Cold + 1)
      expect(snapT6.entries.at(-1)!.event.type).toBe('user/message')
      void makeEv
    } finally {
      await harness.close()
      await rm(tmpDir, { recursive: true, force: true })
    }
  })

  it('ignores quoted "Tool is running as a background task with task id:" strings inside synchronous run_command stdout', async () => {
    const tmpDir = await mkdtemp(join(tmpdir(), 'acp-quoted-bg-'))
    const stateFile = join(tmpDir, 'durable.json')
    const signal = new AbortController().signal
    let onFrame: ((frame: AgentAcpFrameData) => void) | undefined
    const emitUpdate = (u: Record<string, unknown>) => {
      onFrame?.({ frame: { method: 'session/update', params: { sessionId: 'conv-quoted-bg', update: u } } } as AgentAcpFrameData)
    }
    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-quoted-bg' }),
      listWorkspaces: async () => [{ path: tmpDir }],
      listSessions: async () => [{
        conversationId: 'conv-quoted-bg',
        cwd: tmpDir,
        title: 'Quoted BG Test',
        createdAt: 1000,
        updatedAt: 1000,
      }],
      loadSessionHistory: async () => [],
      openStream: async (_sid: string, cb: (frame: AgentAcpFrameData) => void) => {
        onFrame = cb
        return { close: async () => {} }
      },
      call: async (method: string) => (method.startsWith('dsh/executor') ? { ok: false, brokerAvailable: false } : {}),
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    try {
      await harness.sourceCatalog()
      await harness.sourceCall('conv-quoted-bg', 'turn/start', { input: [{ type: 'text', text: 'inspect log' }] }, signal)
      emitUpdate({ sessionUpdate: 'tool_call', toolCallId: 'tc-log', title: 'run_command', rawInput: { CommandLine: 'cat log.json' } })
      emitUpdate({
        sessionUpdate: 'tool_call_update',
        toolCallId: 'tc-log',
        status: 'completed',
        rawOutput: 'Command exited with code 0.\n\nCommand output:\n{\n  "preview": [\n    "2301 Tool is running as a background task with task id: 422f0f07-7646-42ff-b50e-272bb08\\",\\r\\n"\n  ]\n}',
      })
      const s = (harness as unknown as { sessions: Map<string, any> }).sessions.get('claude:conv-quoted-bg')
      expect(s.backgroundWait).toBeUndefined()
      expect(s.interruptedBackground).toBeUndefined()
    } finally {
      await harness.close()
      await rm(tmpDir, { recursive: true, force: true })
    }
  })

  it('Turn 193 regression + P0 interruption trace: self-heals premature truncated interrupted turn when disk progresses, settles non-zero bg exit with foreground continuation, and records unexpected interruptions as P0 JSONL + sink', async () => {
    const {
      clearP0InterruptionDedupeForTests,
      registerP0InterruptionSink,
    } = await import('../src/acp/p0-interruption-trace.js')
    const { readFile } = await import('node:fs/promises')
    const tmpDir = await mkdtemp(join(tmpdir(), 'acp-turn193-p0-'))
    const stateFile = join(tmpDir, 'durable.json')
    const p0LogFile = join(tmpDir, 'p0-session-interruptions.jsonl')
    const prevP0Env = process.env.HAPI_DSH_P0_LOG_PATH
    process.env.HAPI_DSH_P0_LOG_PATH = p0LogFile
    clearP0InterruptionDedupeForTests()
    const capturedIncidents: Array<Record<string, any>> = []
    const unsubSink = registerP0InterruptionSink(inc => { capturedIncidents.push(inc as unknown as Record<string, any>) })
    const signal = new AbortController().signal
    let onFrame: ((frame: AgentAcpFrameData) => void) | undefined
    let mockDiskHistory: Array<{ type: 'event'; event: { seq: number; type: string; time: number; data: Record<string, unknown> } }> = [
      { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
      { type: 'event', event: { seq: 2, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1010, data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'Deploying in background...' }] } } } },
      { type: 'event', event: { seq: 4, type: 'step/end', time: 1010, data: { turn: 1, step: 1 } } },
      { type: 'event', event: { seq: 5, type: 'turn/end', time: 1010, data: { turn: 1, reason: { kind: 'interrupted' } } } },
    ]
    const emitUpdate = (u: Record<string, unknown>) => {
      onFrame?.({ frame: { method: 'session/update', params: { sessionId: 'conv-t193', update: u } } } as AgentAcpFrameData)
    }

    const harness = new AcpVirtualHarness({
      createSession: async () => ({ sessionId: 'conv-t193' }),
      listWorkspaces: async () => [{ path: tmpDir }],
      listSessions: async () => [{
        conversationId: 'conv-t193',
        cwd: tmpDir,
        title: 'Turn 193 Self-Heal + P0',
        createdAt: 1000,
        updatedAt: 2000,
      }],
      loadSessionHistory: async () => mockDiskHistory,
      openStream: async (_sid: string, cb: (frame: AgentAcpFrameData) => void) => {
        onFrame = cb
        return { close: async () => {} }
      },
      call: async (method: string) => (method.startsWith('dsh/executor') ? { ok: false, brokerAvailable: false } : {}),
      prompt: async () => ({ accepted: true }),
      cancel: async () => ({ cancelled: true }),
      listDirectory: async () => ({}),
      respond: async () => ({}),
    }, { deviceId: 'host-1', name: 'Host' }, 'claude', undefined, undefined, stateFile)

    try {
      await harness.sourceCatalog()
      // 1) Initial load sees premature truncated interrupted Turn 1 (5 events) without writing an outcome
      const snapPremature = await harness.sourceSnapshot('conv-t193')
      expect(snapPremature.entries.at(-1)?.event).toMatchObject({ type: 'turn/end', data: { turn: 1, reason: { kind: 'interrupted' } } })
      const s = (harness as unknown as { sessions: Map<string, any> }).sessions.get('claude:conv-t193')
      expect(s.turnOutcomes?.[1]).toBeUndefined()

      // 2) Disk Turn 1 resumes and finishes cleanly with MORE events (final reply!) -> MUST self-heal (NOT stay truncated!)
      mockDiskHistory = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
        { type: 'event', event: { seq: 2, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1010, data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'Deploying in background...' }] } } } },
        { type: 'event', event: { seq: 4, type: 'step/end', time: 1010, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 5, type: 'step/start', time: 2000, data: { turn: 1, step: 2 } } },
        { type: 'event', event: { seq: 6, type: 'assistant/message', time: 2050, data: { turn: 1, step: 2, message: { role: 'assistant', content: [{ type: 'text', text: 'Deploy verified cleanly.' }] } } } },
        { type: 'event', event: { seq: 7, type: 'step/end', time: 2050, data: { turn: 1, step: 2 } } },
        { type: 'event', event: { seq: 8, type: 'turn/end', time: 2050, data: { turn: 1, reason: { kind: 'completed' } } } },
      ]
      s.staleHistory = true
      const snapHealed = await harness.sourceSnapshot('conv-t193')
      expect(snapHealed.entries).toHaveLength(8)
      expect(snapHealed.entries.at(-1)?.event).toMatchObject({ type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } })
      expect(Object.values(s.turnOutcomes ?? {}).some((row: any) => row.kind === 'interrupted')).toBe(false)

      // 3) Background command exits with code 1 while foreground is active and continues -> settles cleanly without interrupted!
      s.backgroundWait = {
        turn: 2,
        updatedAt: 3000,
        tasks: [{ processId: 'task-vitest', kind: 'command', command: 'vitest', startedAt: 2900, autoWakeup: true }],
      }
      s.events = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 2900, data: { turn: 2 } } },
        { type: 'event', event: { seq: 2, type: 'system', time: 3000, data: { text: 'Task id "conv-t193/task-vitest" finished with result:\nCommand exited with code 1' } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: 3100, data: { turn: 2, message: { role: 'assistant', content: [{ type: 'text', text: 'Fixing the failing test now.' }] } } } },
      ]
      ;(harness as unknown as { pruneSettledBackgroundWaitFromEvents: (sess: any) => boolean }).pruneSettledBackgroundWaitFromEvents(s)
      expect(s.backgroundWait).toBeUndefined()
      expect(s.interruptedBackground).toBeUndefined()
      expect(Object.values(s.turnOutcomes ?? {}).some((row: any) => row.kind === 'interrupted')).toBe(false)

      // 4) Real unexpected engine_exited while waiting on background task MUST record P0 incident to sink AND JSONL!
      await harness.sourceCall('conv-t193', 'turn/start', { input: [{ type: 'text', text: 'Run job' }] }, signal)
      emitUpdate({ sessionUpdate: 'engine_identity', key: 'claude', engineGeneration: 'gen-p0-1' })
      emitUpdate({ sessionUpdate: 'tool_call', toolCallId: 'tc-p0', title: 'run_command', rawInput: { CommandLine: 'long.sh', toolSummary: 'Long job' } })
      emitUpdate({ sessionUpdate: 'tool_call_update', toolCallId: 'tc-p0', status: 'completed', rawOutput: 'Tool is running as a background task with task id: conv-t193/task-p0\nTask Description: Long job' })
      emitUpdate({ sessionUpdate: 'engine_exited', key: 'claude', engineGeneration: 'gen-p0-1', inFlightSessionIds: ['conv-t193'] })

      const engineExitP0 = capturedIncidents.find(i => i.site === 'engine_exited_in_flight' && i.nativeId === 'conv-t193')
      expect(engineExitP0).toBeDefined()
      expect(engineExitP0).toMatchObject({
        severity: 'P0',
        reasonKind: 'interrupted',
        cause: 'engine_restarted',
      })
      const persistedLines = (await readFile(p0LogFile, 'utf8')).trim().split('\n').map(l => JSON.parse(l))
      expect(persistedLines.some(l => l.severity === 'P0' && l.site === 'engine_exited_in_flight' && l.nativeId === 'conv-t193')).toBe(true)

      // 5) Premature completed Turn 1 (e.g. external Desktop session mid-turn pause) MUST adopt progressed open disk Turn 1!
      const sPrem = (harness as unknown as { sessions: Map<string, any> }).sessions.get('claude:conv-t193')
      sPrem.running = false
      delete sPrem.turnOutcomes

      delete sPrem.interruptedBackground
      delete sPrem.backgroundWait
      sPrem.events = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
        { type: 'event', event: { seq: 2, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1010, data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'Prepared briefs.' }] } } } },
        { type: 'event', event: { seq: 4, type: 'step/end', time: 1010, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 5, type: 'turn/end', time: 1010, data: { turn: 1, reason: { kind: 'completed' } } } },
      ]
      mockDiskHistory = [
        { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } } },
        { type: 'event', event: { seq: 2, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 3, type: 'assistant/message', time: 1010, data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'Prepared briefs.' }] } } } },
        { type: 'event', event: { seq: 4, type: 'step/end', time: 1010, data: { turn: 1, step: 1 } } },
        { type: 'event', event: { seq: 5, type: 'step/start', time: 2000, data: { turn: 1, step: 2 } } },
        { type: 'event', event: { seq: 6, type: 'assistant/message', time: 2050, data: { turn: 1, step: 2, message: { role: 'assistant', content: [{ type: 'text', text: 'Launched 7 Codex Astra workers.' }] } } } },
      ]
      sPrem.staleHistory = true
      const snapProgressedOpen = await harness.sourceSnapshot('conv-t193')
      expect(snapProgressedOpen.entries).toHaveLength(6)
      expect(snapProgressedOpen.entries.at(-1)?.event.type).toBe('assistant/message')
    } finally {
      unsubSink()
      if (prevP0Env === undefined) delete process.env.HAPI_DSH_P0_LOG_PATH
      else process.env.HAPI_DSH_P0_LOG_PATH = prevP0Env
      await harness.close()
      await rm(tmpDir, { recursive: true, force: true })
    }
  })
})

