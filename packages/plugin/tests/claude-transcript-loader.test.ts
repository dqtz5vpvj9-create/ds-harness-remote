import { externalTranscript } from './fixtures/external-transcript.js'
import { EventEmitter } from 'node:events'
import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { promises as fs } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { PassThrough } from 'node:stream'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { ClaudeCliAcpClient } from '../src/acp/adapters/claude-cli-process.js'
import { discoverClaudeSessions, discoverClaudeWorkspaces, loadClaudeTranscriptEvents } from '../src/acp/adapters/claude/transcript-loader.js'
import { createAcpSourcePort } from '../src/acp/source-port.js'
import { SafeLogger } from '../src/logging.js'
import { AcpRemoteGateway } from '../src/acp/gateway.js'

let home: string, projects: string, slug: string
beforeEach(async () => {
  home = await fs.realpath(await fs.mkdtemp(join(tmpdir(), 'claude-history-')))
  projects = join(home, '.claude', 'projects')
  slug = join(projects, 'workspace-slug')
  await fs.mkdir(slug, { recursive: true })
})
afterEach(async () => { vi.unstubAllEnvs(); vi.restoreAllMocks(); await fs.rm(home, { recursive: true, force: true }) })
const line = (value: unknown) => JSON.stringify(value) + '\n'
const user = (content: unknown) => ({ type: 'user', message: { role: 'user', content } })
const assistant = (...content: unknown[]) => ({ type: 'assistant', message: { role: 'assistant', model: 'sonnet', content } })

it.each(['reply', 'expiry'])('keeps an external Claude tool turn open until %s', async finish => {
  let now = Date.now()
  vi.spyOn(Date, 'now').mockImplementation(() => now)
  const path = join(slug, 'external.jsonl')
  const append = (message: ReturnType<typeof user> | ReturnType<typeof assistant>) =>
    fs.appendFile(path, line({ ...message, timestamp: new Date(now).toISOString() }))
  await append(user('Run a tool'))
  const facade = externalTranscript('claude', id => loadClaudeTranscriptEvents('external', id, projects))
  const snapshot = () => facade.sourceSnapshot('external')
  try {
    const prompt = await snapshot()
    expect(prompt).toMatchObject({ running: true, updatedAt: now })
    expect(prompt.entries.at(-1)?.event.type).toBe('user/message')
    now += 1000
    await append(assistant({ type: 'tool_use', id: 'tool', name: 'Read', input: {} }))
    const calling = await snapshot()
    expect(calling.running).toBe(true)
    expect(calling.entries.at(-1)?.event.type).toBe('tool/call')
    expect(calling.entries.some(({ event }) => event.type === 'step/end')).toBe(false)
    now += 1000
    await append(user([{ type: 'tool_result', tool_use_id: 'tool', content: 'value' }]))
    const returned = await snapshot()
    expect(returned).toMatchObject({ running: true, updatedAt: now })
    expect(returned.entries.slice(-2).map(({ event }) => event.type)).toEqual(['tool/result', 'step/end'])
    expect(returned.entries.some(({ event }) => event.type === 'turn/end')).toBe(false)
    if (finish === 'reply') {
      now += 1000
      await append(assistant({ type: 'text', text: 'Finished' }))
    } else {
      now += 15 * 60_000 - 1
      expect((await snapshot()).running).toBe(true)
      now++
    }
    const settled = await snapshot()
    expect(settled.running).toBe(false)
    expect(settled.entries.at(-1)?.event).toMatchObject({ type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } })
    if (finish === 'reply') expect(settled.entries.at(-3)?.event.type).toBe('assistant/message')
  } finally { await facade.close() }
})

it('discovers real workspaces, titles, subagent metadata and newest sessions without starting Claude', async () => {
  const childDir = join(slug, 'parent', 'subagents')
  await fs.mkdir(childDir, { recursive: true })
  await fs.writeFile(join(slug, 'parent.jsonl'), [
    { type: 'attachment', timestamp: '2026-01-01T00:00:00Z', attachment: { snapshot: { workingDirectory: home } } },
    user('first prompt'), { type: 'ai-title', aiTitle: 'Session title' },
  ].map(line).join(''))
  await fs.writeFile(join(slug, 'invalid.jsonl'), line({ ...user('ignore'), cwd: 'relative/path' }))
  const child = join(childDir, 'agent-1.jsonl')
  await fs.writeFile(child, [user('<command-name>/resume'), user('<local-command-caveat>ignored'), user('<local-command-stdout>ignored'),
    { ...user('metadata'), isMeta: true }, user([{ type: 'text', text: 'Review the change' }])].map(line).join(''))
  await fs.writeFile(join(childDir, 'agent-1.meta.json'), JSON.stringify({ name: 'Reviewer', agentType: 'research', description: 'Review' }))
  await fs.utimes(child, new Date('2030-01-01'), new Date('2030-01-01'))
  expect(await discoverClaudeWorkspaces(projects)).toEqual([{ path: home, title: home.split(/[\\/]/).at(-1), sessionCount: 1 }])
  expect(await discoverClaudeSessions(home, 100, projects)).toMatchObject([
    { conversationId: 'agent-1', parentNativeId: 'parent', agentRole: 'Reviewer', title: 'Review the change', cwd: home },
    { conversationId: 'parent', title: 'Session title', createdAt: Date.parse('2026-01-01T00:00:00Z') },
  ])
  expect(await discoverClaudeSessions(slug, 1, projects)).toEqual([])
})

it('hydrates DSH turns, reads only appended bytes, retains immutable prefix identities and recovers after rotation', async () => {
  const path = join(slug, 'saved.jsonl')
  const initial = [{ ...user('Question'), cwd: home, timestamp: '2026-01-01T00:00:00Z' },
    assistant({ type: 'thinking', thinking: 'Plan' }, { type: 'text', text: 'Reply' },
      { type: 'tool_use', id: 'call', name: 'Read', input: { file: 'readme' } }),
    user([{ type: 'tool_result', tool_use_id: 'call', content: [{ type: 'text', text: 'missing' }], is_error: true }])].map(line).join('')
  await fs.writeFile(path, initial)
  const load = () => loadClaudeTranscriptEvents('saved', 'claude:saved', projects)
  const first = (await load()).map(row => row.event)
  const surface = await import('@deepseek-ai/dsh-session/surface')
  for (const event of first) {
    surface.validateSessionEventData(event as Parameters<typeof surface.validateSessionEventData>[0], 'Claude JSONL')
    surface.validateSurfaceMetadata(event as Parameters<typeof surface.validateSurfaceMetadata>[0])
  }
  expect(first.map(e => e.type)).toEqual(['turn/start', 'user/message', 'step/start', 'assistant/message', 'step/end',
    'step/start', 'assistant/message', 'step/end', 'step/start', 'assistant/message', 'tool/call', 'tool/result', 'step/end', 'turn/end'])
  expect(first.map(e => e.seq)).toEqual(first.map((_, i) => i))
  expect(first[0]!.time).toBe(Date.parse('2026-01-01T00:00:00Z'))
  expect(first[3]!.data).toMatchObject({ message: { content: [{ type: 'reasoning', text: 'Plan' }] } })
  expect(first[9]!.data).toMatchObject({ message: { content: [{ type: 'tool-call', id: 'call', name: 'Read', arguments: '{"file":"readme"}' }] } })
  expect(first[11]!.data).toMatchObject({ message: { role: 'user', content: [{ type: 'tool-result', toolCallId: 'call', isError: true, content: [{ type: 'text', text: 'missing' }] }] } })
  const handle = await fs.open(path, 'r')
  const read = vi.spyOn(Object.getPrototypeOf(handle), 'read')
  await handle.close()
  expect((await load())[3]!.event).toBe(first[3])
  expect(read).not.toHaveBeenCalled()
  await fs.appendFile(path, line(user('Follow up')))
  const second = await load()
  expect(read.mock.calls[0]?.[3]).toBe(Buffer.byteLength(initial))
  expect(second[0]!.event).toBe(first[0])
  expect(Object.isFrozen(second[3]!.event.data)).toBe(true)
  expect(second.slice(-3).map(x => x.event.type)).toEqual(['turn/start', 'user/message', 'turn/end'])
  const suffix = line(assistant({ type: 'text', text: 'Finished' }))
  await fs.appendFile(path, suffix.slice(0, -4))
  expect(await load()).toEqual(second)
  await fs.appendFile(path, suffix.slice(-4))
  expect((await load()).at(-3)?.event.data).toMatchObject({ message: { content: [{ text: 'Finished' }] } })
  await fs.rename(path, path + '.old')
  await fs.writeFile(path, line(user('Replacement')))
  expect((await load())[1]?.event.data).toMatchObject({ content: [{ text: 'Replacement' }] })
})

it('uses the native gateway factory for filesystem history, model selection and empty new sessions', async () => {
  vi.stubEnv('HOME', home); vi.stubEnv('USERPROFILE', home)
  const binary = join(home, process.platform === 'win32' ? 'claude.exe' : 'claude')
  // Empty executable: any attempt to start an ACP process here would fail.
  await fs.writeFile(binary, '', { mode: 0o700 })
  await fs.writeFile(join(slug, 'saved.jsonl'), line({ ...user('Saved'), cwd: home }))
  const logger = new SafeLogger({ info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() })
  const gateway = new AcpRemoteGateway({ enabled: true, backends: [{ id: 'claude', enabled: true, command: binary, args: [] }] }, logger)
  try {
    await gateway.start()
    gateway.createPeer({ connectionId: 'reader', peerDeviceId: 'test' } as never, async () => {})
    const call = (method: string, params: Record<string, unknown>) => gateway.call('reader', { method, params: { backend: 'claude', ...params } })
    expect(await call('dsh/workspaceList', {})).toMatchObject([{ path: home }])
    expect(await call('dsh/sessionList', { path: home })).toMatchObject({ items: [{ conversationId: 'saved' }] })
    expect(await call('dsh/sessionHistory', { sessionId: 'claude:saved' })).toMatchObject({ events: expect.any(Array) })
    const subagents = join(slug, 'saved', 'subagents')
    await fs.mkdir(subagents, { recursive: true })
    await fs.writeFile(join(subagents, 'agent-review.jsonl'), line(user('Child')))
    await fs.writeFile(join(subagents, 'agent-review.meta.json'), JSON.stringify({ agentType: 'reviewer' }))
    const port = createAcpSourcePort(publish => gateway.createPeer({ connectionId: 'source', peerDeviceId: 'local' } as never, publish)!,
      { deviceId: 'host', name: 'Host' }, 'claude')
    try {
      expect(await port.list()).toContainEqual(expect.objectContaining({ nativeId: 'agent-review', parentNativeId: 'saved', agentRole: 'reviewer' }))
      const snapshot = await port.read('agent-review')
      expect(snapshot.entries[0]!.event).toBe((await port.read('agent-review')).entries[0]!.event)
    } finally { await port.close() }
    const { sessionId } = await call('session/new', { cwd: home }) as { sessionId: string }
    expect(await call('dsh/sessionHistory', { sessionId })).toEqual({ events: [] })
    expect(await call('dsh/sessionModels', { sessionId })).toMatchObject({ routable: true })
    expect(await call('dsh/selectModel', { sessionId, model: 'sonnet', reasoningEffort: 'high' })).toMatchObject({ selected: { provider: 'claude', model: 'sonnet', reasoningEffort: 'high' } })
  } finally { await gateway.close() }
})

it('spawns only for prompts, streams each block once, reuses idle workers and resumes after external edits', async () => {
  const children: Array<{ args: string[]; stdin: PassThrough; stdout: PassThrough; child: ChildProcessWithoutNullStreams }> = []
  const client = new ClaudeCliAcpClient('claude', { projectsDir: projects, idleMs: 300, spawn: (_binary, args) => {
    const stdin = new PassThrough(), stdout = new PassThrough(), stderr = new PassThrough()
    const child = Object.assign(new EventEmitter(), { stdin, stdout, stderr, kill: vi.fn(() => { setImmediate(() => child.emit('close')); return true }) })
    children.push({ args, stdin, stdout, child: child as unknown as ChildProcessWithoutNullStreams })
    return child as unknown as ChildProcessWithoutNullStreams
  } })
  try {
    const inbound = vi.fn(); client.onInbound(inbound)
    await client.start()
    const { sessionId } = await client.call('session/new', { cwd: home }) as { sessionId: string }
    await client.call('session/models', { sessionId })
    await client.call('session/selectModel', { sessionId, model: 'opus', reasoningEffort: 'max' })
    expect(children).toHaveLength(0)
    const prompt = (timeoutMs?: number) => client.call('session/prompt', { sessionId, prompt: [{ type: 'text', text: 'hello' }] }, timeoutMs)
    const first = prompt()
    await vi.waitFor(() => expect(children[0]?.stdin.readableLength).toBeGreaterThan(0))
    const worker = children[0]!
    expect(worker.args).toEqual(['--print', '--input-format', 'stream-json', '--output-format', 'stream-json', '--verbose', '--include-partial-messages',
      '--session-id', sessionId, '--model', 'opus', '--effort', 'max', '--permission-mode', 'acceptEdits'])
    expect(JSON.parse(String(worker.stdin.read()))).toMatchObject({ type: 'user', session_id: sessionId, message: { role: 'user', content: [{ text: 'hello' }] } })
    const result = { type: 'result', subtype: 'success', session_id: sessionId }
    const file = join(slug, sessionId + '.jsonl')
    await fs.writeFile(file, line({ ...user('hello'), cwd: home }))
    worker.stdout.write([{ type: 'stream_event', event: { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'OK' } } },
      { type: 'stream_event', event: { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', name: 'Read', id: 'tool' } } },
      { type: 'stream_event', event: { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{"path":' } } },
      { type: 'stream_event', event: { type: 'content_block_stop', index: 1 } },
      assistant({ type: 'text', text: 'OK' }, { type: 'tool_use', name: 'Read', id: 'tool', input: {} }),
      user([{ type: 'tool_result', tool_use_id: 'tool', content: 'value' }]), result].map(line).join(''))
    expect(await first).toEqual({ stopReason: 'end_turn' })
    expect(inbound.mock.calls.map(([frame]) => frame.params.update.sessionUpdate)).toEqual(['agent_message_chunk', 'tool_call', 'tool_call_update'])
    expect(inbound.mock.calls[1]![0].params.update.rawInput).toEqual({})
    const mtime = (await fs.stat(file)).mtimeMs / 1000
    await fs.utimes(file, mtime, mtime + 0.025)
    const second = prompt()
    await vi.waitFor(() => expect(worker.stdin.readableLength).toBeGreaterThan(0))
    worker.stdout.write(line(result))
    await second
    expect(children).toHaveLength(1)
    await fs.utimes(file, Date.now() / 1000 + 10, Date.now() / 1000 + 10)
    const third = prompt()
    await vi.waitFor(() => expect(children[1]?.stdin.readableLength).toBeGreaterThan(0))
    expect(children[1]!.args).toContain('--resume')
    expect(worker.child.kill).toHaveBeenCalled()
    await client.call('session/cancel', { sessionId })
    expect(await third).toEqual({ stopReason: 'cancelled' })
    const last = prompt()
    await vi.waitFor(() => expect(children[2]?.stdin.readableLength).toBeGreaterThan(0))
    children[2]!.stdout.write(line(result))
    await last
    await vi.waitFor(() => expect(children[2]!.child.kill).toHaveBeenCalled())
    await expect(prompt(10)).rejects.toMatchObject({ code: 'ACP_TIMEOUT' })
  } finally { await client.close() }
})
