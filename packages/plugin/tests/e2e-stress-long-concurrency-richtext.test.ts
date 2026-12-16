import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest'
import { appendFile, mkdir, mkdtemp, open, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { randomUUID } from 'node:crypto'
import { join, dirname } from 'node:path'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'
import { monitorEventLoopDelay } from 'node:perf_hooks'
import { setTimeout as delay } from 'node:timers/promises'
import { MAX_AGENT_ACP_TRANSFER_BYTES } from '@dsh-remote/protocol'
import { SafeLogger } from '../src/logging.js'
import type { createAcpSourcePort } from '../src/acp/source-port.js'

const here = dirname(fileURLToPath(import.meta.url))
const actor = join(here, 'support/real-acp-wire-actor.mjs')
const requireNative = createRequire(join(here, '../../native-runtime/package.json'))
const { require: load } = requireNative('tsx/cjs/api')
const { DirectAcpAdapter } = load('../../native-runtime/src/remote/acp-adapter.ts', import.meta.url) as typeof import('../../native-runtime/src/remote/acp-adapter.ts')
const { DirectCodexAdapter } = load('../../native-runtime/src/remote/codex-adapter.ts', import.meta.url) as typeof import('../../native-runtime/src/remote/codex-adapter.ts')
const png = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR42mNgYGAAAAAEAAHI6uv5AAAAAElFTkSuQmCC'
const signal = () => AbortSignal.timeout(30000)
const wait = <T>(check: () => T | Promise<T>) => vi.waitFor(check, { timeout: 10000, interval: 40 })
const noop = () => {}
let suite: string, home: string, brain: string, root: string
let port: ReturnType<typeof createAcpSourcePort>
let adapter: InstanceType<typeof DirectAcpAdapter>
let acp: import('../src/acp/gateway.js').AcpRemoteGateway

vi.setConfig({ testTimeout: 60000 })
beforeAll(async () => { suite = await mkdtemp(join(tmpdir(), 'acp-stress-')) })
afterAll(async () => { await rm(suite, { recursive: true, force: true }) })
beforeEach(async () => {
  home = await mkdtemp(join(suite, 'home-'))
  root = join(home, 'workspace')
  brain = join(home, '.gemini/antigravity-cli/brain')
  await mkdir(root)
  await mkdir(brain, { recursive: true })
  vi.stubEnv('HOME', home)
  vi.stubEnv('TMPDIR', suite)
})
afterEach(async () => {
  try { await adapter?.dispose(); await acp?.close() }
  finally { vi.unstubAllEnvs(); await rm(home, { recursive: true, force: true }) }
})
async function startOpenCode(onCompleted?: (id: string) => Promise<void>) {
  const engine = 'opencode'
  vi.stubEnv('ACP_WIRE_ACTOR_BACKEND', engine)
  const { AcpRemoteGateway } = await import('../src/acp/gateway.js')
  const { createAcpSourcePort } = await import('../src/acp/source-port.js')
  acp = new AcpRemoteGateway({ enabled: true, backends: [{ id: engine, command: actor, enabled: true, args: [], cwd: root }] },
    new SafeLogger({ debug: noop, warn: noop, info: noop, error: noop }))
  await acp.start()
  expect(acp.availableBackends()).toContain(engine)
  port = createAcpSourcePort(binding => {
    const client = acp.createPeer({ connectionId: 'stress', peerDeviceId: 'fixture' }, binding)
    const publish = client.publishInbound.bind(client)
    client.publishInbound = async (id, frame) => {
      await publish(id, frame)
      const params = frame.params as { update?: { sessionUpdate?: string } }
      if (params.update?.sessionUpdate === 'prompt_completed') await onCompleted?.(id)
    }
    return client
  },
    { deviceId: 'fixture', name: 'stress' }, engine, join(home, 'facade'))
  adapter = new DirectAcpAdapter({ id: engine, engine, machineId: 'fixture' }, join(home, 'index'), () => port, true)
  await adapter.nativeAccess.capabilities() // acquire the port under adapter ownership
}
async function create() {
  const result = await adapter.create({ sourceId: adapter.id, operationId: randomUUID(), cwd: root })
  expect(result.status, result.message).toBe('accepted')
  return result.session!
}
function dispatch(id: string, method: string, args: Record<string, unknown> = {}) {
  return port.call(id, method, args, signal())
}
const prompt = (id: string, text: string) => dispatch(id, 'session/prompt', { requestId: randomUUID(), content: [{ type: 'text', text }] })
const logs = (id: string) => join(brain, id, '.system_generated/logs')
const messages = (page: Awaited<ReturnType<typeof adapter.read>>, type: string) => page.entries.filter(e => e.event.type === type)
  .flatMap(({ event }) => {
    type Block = { type: string; text?: string }
    const data = event.data as { content?: Block[]; message?: { content: Block[] } }
    return (data.message?.content ?? data.content ?? []).flatMap(part => part.type === 'text' && typeof part.text === 'string' ? [part.text] : [])
  })

async function openTranscriptHistory(id: string, steps: number) {
  const { AntigravityEngineHost } = await import('../src/acp/antigravity-engine-host.js')
  const { createAcpSourcePort } = await import('../src/acp/source-port.js')
  indexSession(id, steps)
  const host = new AntigravityEngineHost({
    enabled: true, backends: [{ id: 'antigravity', command: 'agy', enabled: true, args: [], cwd: root }],
  }, new SafeLogger({ debug: noop, warn: noop, info: noop, error: noop }))
  port = createAcpSourcePort(host, { deviceId: 'fixture', name: 'stress' }, 'antigravity', join(home, 'facade'))
  adapter = new DirectAcpAdapter({ id: 'antigravity', engine: 'antigravity', machineId: 'fixture' }, join(home, 'index'), () => port, true)
  const session = (await adapter.list()).find(item => item.nativeId === id)
  if (!session) throw new Error('Transcript fixture missing from the session catalog')
  return session
}

it('pages 500 disk turns with an oversized full transcript and a 512 KiB tool result', async () => {
  const id = randomUUID(), records: object[] = []
  await mkdir(logs(id), { recursive: true })
  const toolText = '界'.repeat(174762) + 'OK'
  for (let i = 0; i < 500; i++) {
    records.push({ type: 'USER_INPUT', content: 'prompt ' + i, workspace_uris: ['file://' + root] },
      { type: 'PLANNER_RESPONSE', content: 'answer ' + i, thinking: 'compact', truncated_fields: ['thinking'],
        ...(i === 99 ? { tool_calls: [{ name: 'giant', args: {}, result: toolText }] } : {}) })
  }
  const compact = records.map((r, step_index) => JSON.stringify({ ...r, step_index, status: 'DONE', created_at: '2025-01-01T00:00:00Z' })).join('\n') + '\n'
  await writeFile(join(logs(id), 'transcript.jsonl'), compact)
  const fullPath = join(logs(id), 'transcript_full.jsonl')
  const full = await open(fullPath, 'w')
  try {
    // Large but valid JSONL, with the same timestamp and step identity as its compact counterpart.
    const block = Buffer.from(JSON.stringify({ type: 'GENERIC', content: 'x'.repeat(1024 * 1024) }) + '\n')
    for (let n = 0; n <= MAX_AGENT_ACP_TRANSFER_BYTES; n += block.length) await full.writeFile(block)
    await full.writeFile(compact)
  } finally { await full.close() }
  const prefix = await stat(fullPath)
  expect(prefix.size).toBeGreaterThan(MAX_AGENT_ACP_TRANSFER_BYTES)
  const footer = { type: 'GENERIC', step_index: records.length, content: 'incremental tail' }
  await appendFile(fullPath, JSON.stringify(footer) + '\n')
  const { readDelta } = await import('../src/acp/adapters/transcript-jsonl.js')
  const tail = await readDelta(fullPath, await stat(fullPath), { ino: prefix.ino, size: prefix.size,
    mtimeMs: prefix.mtimeMs, byteOffset: prefix.size, needsNewline: false })
  expect(tail.records).toEqual([footer])
  expect(tail.cursor.byteOffset).toBe(tail.cursor.size)
  const s = await openTranscriptHistory(id, records.length)
  const lag = monitorEventLoopDelay({ resolution: 10 })
  lag.enable()
  try {
    await delay(20)
    const startedAt = performance.now()
    const seqs: number[] = [], users: string[] = []
    let giantSeen = false
    let page = await adapter.read({ sessionId: s.id, limit: 127 })
    for (;;) {
      const body = page.entries.filter(e => !page.context.includes(e.event.seq))
      seqs.unshift(...body.map(e => e.event.seq))
      users.unshift(...messages({ ...page, entries: body }, 'user/message').map(String))
      if (body.some(e => e.event.type === 'tool/result' && JSON.stringify(e.event.data).includes(toolText))) giantSeen = true
      if (!page.hasBefore) break
      const before = page.before!
      page = await adapter.read({ sessionId: s.id, before, epoch: page.epoch, limit: 127 })
      expect(page.before === null || page.before < before).toBe(true)
    }
    expect(giantSeen).toBe(true)
    expect(users).toEqual(Array.from({ length: 500 }, (_, i) => 'prompt ' + i))
    expect(seqs).toHaveLength((await port.read(s.nativeId)).entries.length)
    expect(seqs.every((n, i) => !i || n === seqs[i - 1]! + 1)).toBe(true)
    await delay(20)
    expect(performance.now() - startedAt).toBeLessThan(12000)
    expect(lag.max / 1e6).toBeLessThan(1000)
  } finally { lag.disable() }
})
function indexSession(id: string, steps: number) {
  const { DatabaseSync } = requireNative('node:sqlite') as typeof import('node:sqlite')
  const db = new DatabaseSync(join(dirname(brain), 'conversation_summaries.db'))
  try {
    db.exec('CREATE TABLE IF NOT EXISTS conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT)')
    db.prepare('INSERT OR REPLACE INTO conversation_summaries VALUES (?,?,?,?,?)').run(id, 'Stress session', JSON.stringify(['file://' + root]), steps, new Date().toISOString())
  } finally { db.close() }
}

it('reloads a truncated transcript and restores reasoning from its full companion', async () => {
  const { loadTranscriptEvents } = await import('../src/acp/adapters/antigravity/transcript-loader.js')
  const id = randomUUID(), dir = logs(id)
  await mkdir(dir, { recursive: true })
  const planner = { type: 'PLANNER_RESPONSE', step_index: 1, created_at: '2025-01-01T00:00:00Z',
    content: 'first answer', thinking: 'full reasoning', status: 'DONE' }
  const path = join(dir, 'transcript.jsonl')
  await writeFile(join(dir, 'transcript_full.jsonl'), JSON.stringify(planner) + '\n')
  await writeFile(path, JSON.stringify({ ...planner, thinking: '…', truncated_fields: ['thinking'] }) + '\n')
  const read = () => loadTranscriptEvents(id, id, brain)
  expect(JSON.stringify(await read())).toContain('full reasoning')
  await writeFile(path, JSON.stringify({ ...planner, content: 'new generation', thinking: '' }) + '\n')
  const replaced = JSON.stringify(await read())
  expect(replaced).toContain('new generation')
  expect(replaced).not.toContain('first answer')
})

it('coalesces ten simultaneous cold loads into one real worker', async () => {
  const { CursorAcpClient } = await import('../src/acp/adapters/cursor-process.js')
  const { IsolatedAcpClient } = await import('../src/acp/adapters/isolated-process.js')
  const { spawn } = await import('node:child_process')
  const pids: number[] = []
  const isolated = new IsolatedAcpClient(actor, undefined, { backend: 'pi' }, () => new CursorAcpClient(actor, undefined, bin => {
    const child = spawn(bin, [], { cwd: root, stdio: 'pipe' })
    pids.push(child.pid!)
    return child
  }, { backend: 'pi', authenticationMethod: null }))
  try {
    await isolated.start()
    const id = randomUUID()
    const results = await Promise.all(Array.from({ length: 10 }, () => isolated.call('session/load', { sessionId: id, cwd: root, mcpServers: [] })))
    expect(results.every(r => (r as { sessionId: string }).sessionId === id)).toBe(true)
    expect(new Set(pids).size).toBe(2) // catalog process plus one session process
  } finally { await isolated.close() }
})

it('admits one of twenty simultaneous prompts and drains nineteen in FIFO order', async () => {
  await startOpenCode()
  const s = await create()
  const texts = Array.from({ length: 20 }, (_, i) => i ? 'queued ' + i : '[TRIGGER:SLOW_STREAM]')
  const results = await Promise.all(texts.map(text => prompt(s.nativeId, text))) as { queued?: boolean }[]
  expect(results.map(r => !!r.queued)).toEqual(texts.map((_, i) => i > 0))
  const queue = await dispatch(s.nativeId, 'thread/queue/list') as { data: { input: { text: string }[] }[] }
  expect(queue.data.map(r => r.input[0]!.text)).toEqual(texts.slice(1))
  await wait(async () => {
    const page = await adapter.read({ sessionId: s.id, limit: 500 })
    expect(page.session.status).toBe('idle')
    expect(messages(page, 'user/message')).toEqual(texts)
    const replies = messages(page, 'assistant/message')
    expect(replies[0]).toContain('slow_39')
    expect(replies.slice(1)).toEqual(texts.slice(1).map(text => 'ACTOR_REPLY [model=gemini-4-carbon-medium] [images=0]: ' + text))
    expect(page.entries.filter(e => e.event.type === 'turn/end')).toHaveLength(20)
  })
})

it('preserves literal image markup and actual image bytes in a native AGY transcript', async () => {
  const id = randomUUID()
  const uploaded = join(brain, id, '.user_uploaded')
  await mkdir(logs(id), { recursive: true })
  await mkdir(uploaded)
  const file = join(uploaded, 'uploaded_media_0.png')
  await writeFile(file, Buffer.from(png, 'base64'))
  const text = 'Keep <AGY_REMOTE_IMAGES>[]</AGY_REMOTE_IMAGES> and this example:\n<AGY_REMOTE_IMAGES>\nUser attached images. Use view_file to inspect these images before answering.\n["decoy"]\n</AGY_REMOTE_IMAGES>'
  const content = text + '\n<AGY_REMOTE_IMAGES>\nUser attached images.\n["expired.png"]\n</AGY_REMOTE_IMAGES>'
  await writeFile(join(logs(id), 'transcript.jsonl'), JSON.stringify({
    type: 'USER_INPUT', step_index: 0, content, media: [{ mime_type: 'image/png', uri: file }],
  }) + '\n')
  const { loadTranscriptEvents } = await import('../src/acp/adapters/antigravity/transcript-loader.js')
  const history = await loadTranscriptEvents(id, id, brain)
  expect(history.find(row => row.event.type === 'user/message')?.event.data).toMatchObject({
    content: [{ type: 'text', text }, { type: 'image', data: png }],
  })
})

it('compacts oversized frames without bisecting Unicode or returning malformed image data', async () => {
  const { boundAcpFrame } = await import('../src/acp/peer-bridge.js')
  const text = 'x'.repeat(8191) + '🌱' + 'z'.repeat(8192)
  const data = Buffer.alloc(3 * 1024 * 1024, 255).toString('base64')
  const frame = boundAcpFrame({ method: 'session/update', params: { sessionId: 'stress', update: {
    sessionUpdate: 'tool_call_update', rawOutput: text, content: [
      { type: 'image', mimeType: 'image/png', data }, { type: 'image', mimeType: 'image/png', data: png },
    ],
  } } })
  const update = (frame.params as { update: { rawOutput: string; content: unknown[] } }).update
  expect(update.rawOutput).toBe('x'.repeat(8191) + '[Live output truncated]')
  expect(update.content).toEqual([{ type: 'text', text: '[Live image omitted]' }, { type: 'image', mimeType: 'image/png', data: png }])
})

it('transfers 0 to 8 MiB through the native Codex file API with opaque safe destinations', async () => {
  await writeFile(join(home, 'config.toml'), '[features]\nplugins = false\n')
  const source = new DirectCodexAdapter({ id: 'stress', machineId: 'host', engine: 'codex', command: process.env.HHPI_CODEX_TEST_COMMAND ?? '/home/chris/.local/bin/codex',
    args: ['app-server'], cwd: root, codexHome: home, ownership: 'exclusive' }, join(home, 'codex-index'))
  try {
    const { session } = await source.create({ sourceId: source.id, operationId: randomUUID(), cwd: root })
    expect(session).toBeDefined()
    const send = (bytes: Buffer, name: string, operationId: string) => source.upload({ sessionId: session!.id, operationId, name, data: bytes.toString('base64') })
    for (const [size, name] of [[0, '空 白#%.txt'], [6.5 * 1024 * 1024, '../文 "quoted"#%.bin'], [8 * 1024 * 1024, 'boundary.bin']] as const) {
      const bytes = Buffer.alloc(size, 0xff), id = randomUUID()
      const result = await send(bytes, name, id)
      expect(result.file.bytes).toBe(size)
      const target = join(root, '.hhpi/uploads', id, 'attachment-' + result.file.name)
      expect(dirname(target)).toBe(join(root, '.hhpi/uploads', id))
      expect((await readFile(target)).equals(bytes)).toBe(true)
    }
    const binary = Buffer.from([0xff, 0xfe, 0x00, 0xc0, 0x81]), id = randomUUID()
    const saved = await send(binary, 'non utf8.bin', id)
    const path = join(root, '.hhpi/uploads', id, 'attachment-' + saved.file.name)
    const read = await source.nativeAccess.call({ sourceId: source.id, method: 'fs/readFile', params: { path } })
    expect(read).toMatchObject({ status: 'accepted', result: { dataBase64: binary.toString('base64') } })
    await expect(send(Buffer.alloc(8 * 1024 * 1024 + 1), 'overflow', randomUUID())).rejects.toMatchObject({ code: 'INVALID_REQUEST' })
  } finally { await source.dispose() }
})

it('round-trips rich text and split UTF-8 tool output through the SQLite source index', async () => {
  await startOpenCode()
  const s = await create()
  expect(await dispatch(s.nativeId, 'session/models')).toMatchObject({ current: { model: 'gemini-4-carbon-medium' }, routable: false, groups: [] })
  const docs = ['| Name | Value |', '| --- | --- |', '| 界 | 🌱 |', '```mermaid', 'graph TD', 'A --> B', '```',
    String.raw`\[x = \frac{α}{β}\]`, '<script>fixture()</script>', '[文](<file:///a b/(c)%23.md#L2>)'].join('\n')
  await prompt(s.nativeId, '[TRIGGER:RICH_PAYLOAD]\n' + docs)
  await wait(async () => {
    const page = await adapter.read({ sessionId: s.id })
    expect(page.session.status).toBe('idle')
    expect(messages(page, 'assistant/message')).toContain(docs)
    expect(page.entries.find(e => e.event.type === 'tool/result')?.event.data).toMatchObject({
      message: { role: 'tool', content: [{ type: 'text', text: docs }] },
    })
  })
})

it('preserves seeded combinations of Unicode, markup and file links across successive actor turns', async () => {
  await startOpenCode()
  const session = await create()
  const atoms = ['界', '🌱', 'e\u0301', '\n| cell |', '<script></script>', '[x](<a b/(c)#%25>)',
    '\\"quoted\\"', '<AGY_REMOTE_IMAGES>[]</AGY_REMOTE_IMAGES>', '\n', '$x^2$', '\t', '👩‍💻']
  let seed = 0x4d5347
  const next = () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0
    return seed
  }
  const expected: string[] = []
  for (let i = 0; i < 8; i++) {
    const rich = '界 ' + i + ' ' + Array.from({ length: 12 + next() % 64 }, () => atoms[next() % atoms.length]).join('') + ' end'
    expected.push(rich)
    await prompt(session.nativeId, '[TRIGGER:RICH_PAYLOAD]\n' + rich)
  }
  await wait(async () => {
    const page = await adapter.read({ sessionId: session.id, limit: 400 })
    expect(page.session.status).toBe('idle')
    expect(messages(page, 'assistant/message')).toEqual(expected)
    const results = page.entries.filter(entry => entry.event.type === 'tool/result')
    expect(results).toHaveLength(expected.length)
    for (const [i, { event }] of results.entries()) {
      expect(event.data).toMatchObject({ message: { role: 'tool', content: [{ type: 'text', text: expected[i] }] } })
    }
  })
})

it('handles twelve shared-worker sessions with overlapping approvals, steering, queue edits and model selection', async () => {
  vi.stubEnv('ACP_WIRE_SELECTABLE_MODELS', '1')
  await startOpenCode()
  const sessions = await Promise.all(Array.from({ length: 12 }, create))
  expect(new Set(sessions.map(s => s.nativeId)).size).toBe(12)
  await Promise.all(sessions.map((s, i) => prompt(s.nativeId, i % 4 === 0 ? '[TRIGGER:APPROVAL]' : '[TRIGGER:SLOW_STREAM]')))
  await Promise.all(sessions.map(async (s, i) => {
    const id = s.nativeId
    if (i % 4 === 0) {
      const pending = await wait(async () => {
        const snap = await port.resolve(id)
        expect(snap?.pendingRequests).toHaveLength(1)
        return snap!.pendingRequests![0]!
      })
      await port.approve(id, pending.id, i === 4 ? 'decline' : 'accept', signal())
    } else if (i % 4 === 1) {
      await dispatch(id, 'session/prompt', { steer: true, requestId: randomUUID(), content: [{ type: 'text', text: 'steered ' + i }] })
    } else if (i % 4 === 2) {
      const ids: string[] = []
      for (const text of ['a', 'b']) {
        const result = await dispatch(id, 'thread/queue/add', { clientUserMessageId: randomUUID(), input: [{ type: 'text', text }] }) as { queuedSubmission: { id: string } }
        ids.push(result.queuedSubmission.id)
      }
      await dispatch(id, 'thread/queue/reorder', { queuedSubmissionIds: [...ids].reverse() })
      expect((await dispatch(id, 'thread/queue/list') as { data: { id: string }[] }).data.map(r => r.id)).toEqual([...ids].reverse())
      for (const queuedSubmissionId of ids) await dispatch(id, 'thread/queue/delete', { queuedSubmissionId })
      await dispatch(id, 'session/cancel')
    } else {
      expect(await dispatch(id, 'session/selectModel', { model: 'actor-pro', provider: 'opencode' })).toMatchObject({ selected: { model: 'actor-pro' } })
    }
  }))
  await Promise.all(sessions.map(async (s, i) => {
    await wait(async () => {
      const page = await adapter.read({ sessionId: s.id })
      expect(page.session.status).toBe('idle')
      const replies = messages(page, 'assistant/message').join('')
      if (i % 4 === 0) expect(replies).toContain(i === 4 ? 'APPROVAL_DECLINED_OK' : 'APPROVAL_GRANTED_OK')
      if (i % 4 === 1) expect(replies).toContain('steered ' + i)
    })
    if (i % 4 === 3) {
      await prompt(s.nativeId, 'confirm selection')
      await wait(async () => {
        const page = await adapter.read({ sessionId: s.id })
        expect(page.session.status).toBe('idle')
        expect(messages(page, 'assistant/message').at(-1)).toContain('[model=actor-pro]')
      })
    }
  }))
})

it('accepts the next approval after cancellation during the previous completion publication', async () => {
  const reached = Promise.withResolvers<void>(), release = Promise.withResolvers<void>()
  let first = true
  await startOpenCode(async () => {
    if (first) { first = false; reached.resolve(); await release.promise }
  })
  const s = await create()
  try {
    await prompt(s.nativeId, 'first turn')
    await reached.promise
    await dispatch(s.nativeId, 'session/cancel')
  } finally { release.resolve() }
  await wait(() => {
    expect(Reflect.get(acp, 'promptsInProgress').has(s.nativeId)).toBe(false)
    expect(Reflect.get(acp, 'cancelledSessions').has(s.nativeId)).toBe(false)
  })
  await prompt(s.nativeId, '[TRIGGER:APPROVAL]')
  const req = await wait(async () => {
    const snap = await port.resolve(s.nativeId)
    expect(snap?.pendingRequests).toHaveLength(1)
    return snap!.pendingRequests![0]!
  })
  await port.approve(s.nativeId, req.id, 'accept', signal())
  await wait(async () => expect(messages(await adapter.read({ sessionId: s.id }), 'assistant/message')).toContain('APPROVAL_GRANTED_OK'))
})

it('pages more than 140,000 native events beyond the V8 spread argument limit', async () => {
  const id = randomUUID()
  await mkdir(logs(id), { recursive: true })
  const count = 24000
  const records: string[] = []
  for (let turn = 0; turn < count; turn++) {
    for (const [i, type] of ['USER_INPUT', 'PLANNER_RESPONSE'].entries()) {
      records.push(JSON.stringify({ type, step_index: 2 * turn + i, content: String(turn), status: 'DONE', created_at: '2025-01-01T00:00:00Z' }))
    }
  }
  await writeFile(join(logs(id), 'transcript.jsonl'), records.join('\n') + '\n')
  const session = await openTranscriptHistory(id, count * 2)
  const history = await port.read(session.nativeId)
  expect(history.entries.length).toBeGreaterThan(140000)
  const firstSeq = history.entries[0]!.event.seq
  let end = history.entries.at(-1)!.event.seq + 1
  const startedAt = performance.now()
  while (end > firstSeq) {
    const page = await dispatch(session.nativeId, 'session/page', { limit: 401, beforeSeq: end }) as {
      records: { event: { seq: number } }[]; hasMore: boolean
    }
    const begin = Math.max(firstSeq, end - 401)
    expect(page.records.map(row => row.event.seq)).toEqual(Array.from({ length: end - begin }, (_, i) => begin + i))
    expect(page.hasMore).toBe(begin > firstSeq)
    end = begin
  }
  expect(performance.now() - startedAt).toBeLessThan(5000)
})

it.each(['opencode', 'cursor'] as const)('%s limits individual stdout lines across coalesced and fragmented reads', async backend => {
  const { AcpJsonLines } = await import('../src/acp/adapters/acp-json-lines.js')
  const { OpencodeAcpClient } = await import('../src/acp/adapters/opencode-process.js')
  const { CursorAcpClient } = await import('../src/acp/adapters/cursor-process.js')
  const make = () => backend === 'opencode' ? new OpencodeAcpClient(actor, undefined, undefined, { cwd: root })
    : new CursorAcpClient(actor, undefined, undefined, { cwd: root, authenticationMethod: null })
  const line = Buffer.from(JSON.stringify({ method: 'test/progress', params: { text: '界' } }))
  for (const terminated of [true, false]) {
    const client = make(), seen: unknown[] = [], failures: string[] = []
    try {
      await client.start()
      client.onInbound(frame => { if (frame.method === 'test/progress') seen.push(frame.params) })
      client.onUnavailable(code => failures.push(code))
      // Exercise the real process parser with deterministic OS read boundaries at a scaled limit.
      client['stdoutLines'] = new AcpJsonLines(line.length)
      const split = line.indexOf(Buffer.from('界')) + 1
      client['consumeStdout'](line.subarray(0, split))
      client['consumeStdout'](Buffer.concat([line.subarray(split), Buffer.from('\n\n'), line, Buffer.from('\n'), line]))
      expect(seen).toEqual([{ text: '界' }, { text: '界' }])
      expect(client.isReady()).toBe(true)
      client['consumeStdout'](Buffer.from('\n'))
      expect(seen).toHaveLength(3)
      client['consumeStdout'](Buffer.concat([line, Buffer.from(terminated ? ' \n' : ' ')]))
      expect(client.isReady()).toBe(false)
      expect(failures).toEqual([expect.stringMatching(/RESPONSE_TOO_LARGE$/)])
    } finally { await client.close() }
  }
})

it.each(['count', 'bytes'])('stops the isolated history worker immediately at the %s limit', async limit => {
  const { CursorAcpClient } = await import('../src/acp/adapters/cursor-process.js')
  const { IsolatedAcpClient } = await import('../src/acp/adapters/isolated-process.js')
  const { spawn } = await import('node:child_process')
  const id = 'overflow-' + limit
  vi.stubEnv('ACP_WIRE_HISTORY_OVERFLOW', id)
  const children: import('node:child_process').ChildProcess[] = []
  const isolated = new IsolatedAcpClient(actor, undefined, { backend: 'pi' }, () => new CursorAcpClient(actor, undefined, bin => {
    const child = spawn(bin, [], { cwd: root, stdio: 'pipe' })
    children.push(child)
    return child
  }, { backend: 'pi', authenticationMethod: null }))
  try {
    await isolated.start()
    const outcome = isolated.history(id, root).catch(error => error)
    await wait(() => expect(children[1]?.signalCode).toBe('SIGTERM'))
    expect(await outcome).toMatchObject({ code: 'ACP_HISTORY_TOO_LARGE' })
    expect(await isolated.history('small-history', root)).toEqual([])
    expect(isolated.isReady()).toBe(true)
  } finally { await isolated.close() }
})

it('releases the isolated process slot when closing the history worker rejects', async () => {
  const { CursorAcpClient } = await import('../src/acp/adapters/cursor-process.js')
  const { IsolatedAcpClient } = await import('../src/acp/adapters/isolated-process.js')
  class FailedClose extends CursorAcpClient {
    override async close() { await super.close(); throw new Error('history shutdown failed') }
  }
  let made = 0
  const isolated = new IsolatedAcpClient(actor, undefined, { backend: 'pi' }, () => {
    const Client = ++made === 2 ? FailedClose : CursorAcpClient
    return new Client(actor, undefined, undefined, { cwd: root, backend: 'pi', authenticationMethod: null })
  })
  try {
    await isolated.start()
    await expect(isolated.history('first', root)).rejects.toThrow('history shutdown failed')
    expect(isolated['all'].size).toBe(1)
    expect(await isolated.history('second', root)).toEqual([])
  } finally { await isolated.close() }
})

it('retains Codex startup events and starts a fresh notification buffer after a native process disconnect', async () => {
  const { CodexRpc } = load('../../native-runtime/src/remote/codex-rpc.ts', import.meta.url) as typeof import('../../native-runtime/src/remote/codex-rpc.ts')
  await writeFile(join(home, 'config.toml'), '[features]\nplugins = false\n')
  const config = { id: 'stress', machineId: 'host', engine: 'codex' as const, command: process.env.HHPI_CODEX_TEST_COMMAND ?? '/home/chris/.local/bin/codex',
    args: ['app-server'], cwd: root, codexHome: home, ownership: 'exclusive' as const }
  const rpc = new CodexRpc(config)
  const source = new DirectCodexAdapter(config, join(home, 'codex-index'), { rpc })
  const started: import('../../native-runtime/src/remote/codex-rpc.ts').NativeNotification[] = []
  rpc.onNotification(frame => { if (frame.method === 'thread/started') started.push(frame) })
  try {
    const created = await source.create({ sourceId: source.id, operationId: randomUUID(), cwd: root })
    expect(created.status).toBe('accepted')
    await wait(() => expect(started).toHaveLength(1))
    const generation = rpc.currentGeneration
    const events = source.nativeAccess.readEvents({ sourceId: source.id, generation, after: 0 })
    expect(events.reset).toBe(false)
    expect(events.events).toContainEqual(expect.objectContaining(started[0]!))

    // Replay the observed startup notification at the snapshot-preparation boundary.
    const owner = source['threads'].get(created.session!.nativeId)!
    owner.preparing = Promise.resolve()
    const frame = started[0]!
    for (let i = 0; i <= 2048; i++) source['notification'](frame)
    expect(owner.pendingOverflow).toBe(true)
    const disconnected = Promise.withResolvers<void>()
    rpc.onDisconnect(disconnected.resolve)
    expect(rpc['connection']!.child!.kill('SIGTERM')).toBe(true)
    await disconnected.promise
    expect(owner.pending).toEqual([])
    expect(owner.pendingBytes).toBe(0)
    expect(owner.pendingOverflow).toBe(false)
    await rpc.connect()
    expect(rpc.currentGeneration).toBeGreaterThan(generation)
    source['notification'](frame)
    expect(owner.pending).toEqual([frame])
    owner.preparing = undefined
  } finally { await source.dispose() }
})

const workspaceBinding = () => ({ target: { hostId: 'local', sessionId: 'session' }, machineId: 'host', workspaceId: 'workspace', root, pathStyle: 'posix' as const })
const workspaceAccess = () => ({ scope: 'session', signal: signal(), assertAllowed: noop })

it('discards finished upload bytes after a thrown commit and replays the receipt across restart', async () => {
  const { SourceUploads } = load('../../native-runtime/src/workspace/source-uploads.ts', import.meta.url) as typeof import('../../native-runtime/src/workspace/source-uploads.ts')
  const binding = workspaceBinding(), access = workspaceAccess(), directory = join(home, 'staging')
  let commits = 0
  const options = { directory, signal: access.signal, commit: async () => { commits++; throw new Error('commit reply lost') } }
  let owner = new SourceUploads(options)
  try {
    const service = owner.workspace(binding)
    const operationId = randomUUID()
    const transfer = await service.begin({ target: binding.target, operationId, bytes: 3, mimeType: 'application/octet-stream',
      destination: { kind: 'file', path: 'payload.bin', baseline: { kind: 'absent' } } }, access)
    const ref = { target: binding.target, uploadId: transfer.uploadId }
    await service.append({ ...ref, offset: 0, data: Buffer.from('abc') }, access)
    const path = join(directory, transfer.uploadId + '.bin')
    expect(await readFile(path, 'utf8')).toEqual('abc')
    const receipt = await service.finish(ref, access)
    expect(receipt).toEqual({ status: 'indeterminate', operationId })
    await expect(stat(path)).rejects.toMatchObject({ code: 'ENOENT' })
    await owner.close()
    // Previous versions kept the staging file alongside a durable indeterminate receipt.
    await writeFile(path, 'legacy bytes')
    owner = new SourceUploads(options)
    expect(await owner.workspace(binding).status(ref, access)).toEqual({ state: 'finished', result: receipt })
    await expect(stat(path)).rejects.toMatchObject({ code: 'ENOENT' })
    expect(await owner.workspace(binding).finish(ref, access)).toEqual(receipt)
    expect(commits).toBe(1)
  } finally { await owner.close() }
})

it('keeps empty binary formats read-only while an empty text file stays editable', async () => {
  const { LocalSourceFileOwner } = load('../../native-runtime/src/workspace/source-files.ts', import.meta.url) as typeof import('../../native-runtime/src/workspace/source-files.ts')
  const access = workspaceAccess()
  const owner = new LocalSourceFileOwner({ database: join(home, 'files.sqlite'), signal: access.signal })
  try {
    const service = owner.workspace(workspaceBinding())
    for (const ext of ['bin', 'dat', 'so', 'dylib', 'dll', 'exe', 'wasm', 'o', 'a', 'class', 'PYC', 'txt']) {
      const path = 'empty.' + ext
      await writeFile(join(root, path), '')
      expect(await service.documents.open({ kind: 'file', path }, access)).toMatchObject({
        bytes: 0, writable: ext === 'txt', text: ext === 'txt' ? '' : null,
      })
    }
  } finally { await owner.close() }
})

it.each(['copy', 'move'] as const)('checks nested symlinks at both ends of a directory %s', async action => {
  const { LocalSourceFileOwner } = load('../../native-runtime/src/workspace/source-files.ts', import.meta.url) as typeof import('../../native-runtime/src/workspace/source-files.ts')
  const { readlink, symlink, lstat } = await import('node:fs/promises')
  const binding = workspaceBinding(), access = workspaceAccess()
  const owner = new LocalSourceFileOwner({ database: join(home, 'files.sqlite'), signal: access.signal })
  try {
    const service = owner.workspace(binding)
    const manage = async (path: string, destination: string) => {
      const entry = await service.documents.inspect(path, access)
      return service.mutations!.manage({ target: binding.target, operationId: randomUUID(), operation: { action, path, destination, expectedVersion: entry!.version } }, access)
    }
    await mkdir(join(root, 'deep/valid'), { recursive: true })
    await writeFile(join(root, 'deep/valid/note'), 'workspace document')
    await symlink('note', join(root, 'deep/valid/link'))
    await symlink('link', join(root, 'deep/valid/alias'))
    await symlink('future-note', join(root, 'deep/valid/pending'))
    expect((await manage('deep/valid', 'valid-copy')).status).toBe('applied')
    expect(await readlink(join(root, 'valid-copy/link'))).toBe('note')
    expect(await readFile(join(root, 'valid-copy/alias'), 'utf8')).toBe('workspace document')
    expect(await readlink(join(root, 'valid-copy/pending'))).toBe('future-note')

    await writeFile(join(root, 'note'), 'in workspace')
    for (const [name, target] of [['foreign', home], ['relocated', '../../note']] as const) {
      const from = 'deep/' + name
      await mkdir(join(root, from))
      await symlink(target, join(root, from, 'link'))
      const result = await manage(from, name)
      expect(result).toMatchObject({ status: 'rejected', code: 'denied' })
      await expect(lstat(join(root, name))).rejects.toMatchObject({ code: 'ENOENT' })
      expect(await readlink(join(root, from, 'link'))).toBe(target)
    }
  } finally { await owner.close() }
})
