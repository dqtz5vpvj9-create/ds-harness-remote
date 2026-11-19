import { EventEmitter } from 'node:events'
import { PassThrough } from 'node:stream'
import type { ChildProcessWithoutNullStreams } from 'node:child_process'
import { describe, expect, it, vi } from 'vitest'
import { AntigravityAcpClient } from '../src/acp/adapters/antigravity-process.js'
import { parseAgyModels } from '../src/acp/adapters/antigravity/models.js'
import { createAntigravityAcpAdapter } from '../src/acp/adapters/antigravity.js'
import { cursorBinaryCandidates } from '../src/acp/gateway.js'
import type { SafeLogger } from '../src/logging.js'

describe('AntigravityAcpClient', () => {
  it('rejects unsupported approval responses instead of acknowledging a no-op', async () => {
    const client = new AntigravityAcpClient('agy', logger())
    await expect(client.respond('request', { decision: 'allow' })).rejects.toMatchObject({ code: 'METHOD_NOT_SUPPORTED' })
    await expect(client.respondError('request', -32000, 'cancelled')).rejects.toMatchObject({ code: 'METHOD_NOT_SUPPORTED' })
    await client.close()
  })
  it('handles stream-json init, prompt and step_updates', async () => {
    const fake = fakeProcess()
    const outbound: Array<Record<string, unknown>> = []

    fake.child.stdin.on('data', chunk => {
      for (const line of String(chunk).trim().split('\n')) {
        if (!line.trim()) continue
        const message = JSON.parse(line) as Record<string, unknown>
        outbound.push(message)
        if (message.event === 'user') {
          // Emit step updates and result
          fake.stdout.write(`${JSON.stringify({
            event: 'step_update',
            step_update: {
              conversation_id: 'conv_123',
              step_index: 0,
              state: 'ACTIVE',
              step_type: 'thought',
              text_delta: 'thinking deep thoughts',
            },
          })}\n`)

          fake.stdout.write(`${JSON.stringify({
            event: 'step_update',
            step_update: {
              conversation_id: 'conv_123',
              step_index: 1,
              state: 'ACTIVE',
              step_type: 'agent_response',
              text_delta: 'hello from antigravity',
            },
          })}\n`)

          fake.stdout.write(`${JSON.stringify({
            event: 'step_update',
            step_update: {
              conversation_id: 'conv_123',
              step_index: 2,
              state: 'ACTIVE',
              step_type: 'tool',
              tool_name: 'test_tool',
              tool_info: { name: 'test_tool', parameters: { a: 1 } },
            },
          })}\n`)

          fake.stdout.write(`${JSON.stringify({
            event: 'step_update',
            step_update: {
              conversation_id: 'conv_123',
              step_index: 2,
              state: 'DONE',
              step_type: 'tool',
              tool_name: 'test_tool',
              tool_info: { name: 'test_tool', output: 'ok' },
            },
          })}\n`)

          fake.stdout.write(`${JSON.stringify({
            event: 'result',
            result: {
              conversation_id: 'conv_123',
              status: 'SUCCESS',
              response: 'hello from antigravity',
            },
          })}\n`)
        }
      }
    })

    const client = new AntigravityAcpClient('agy-custom', logger(), (bin, args) => {
      expect(bin).toBe('agy-custom')
      expect(args).toEqual(['--input-format', 'stream-json', '--output-format', 'stream-json', '--add-dir', expect.any(String)])
      // Emit init event from agy
      setTimeout(() => {
        fake.stdout.write(`${JSON.stringify({
          event: 'init',
          conversation_id: 'conv_123',
          init: { cwd: '/test' },
        })}\n`)
      }, 10)
      return fake.child
    }, { cwd: '/test' })

    const inbound = vi.fn()
    client.onInbound(inbound)

    await client.start()
    expect(client.isReady()).toBe(true)

    const initResult = await client.call('initialize', {})
    expect(initResult).toHaveProperty('agentInfo.name', 'antigravity')

    const newSession = await client.call('session/new', { cwd: '/test' })
    expect(newSession).toEqual({ sessionId: 'conv_123' })

    const promptPromise = client.call('session/prompt', {
      sessionId: 'conv_123',
      prompt: [{ type: 'text', text: 'hi' }],
    })

    const result = await promptPromise
    expect(result).toHaveProperty('stopReason', 'end_turn')
    expect(outbound[0]).toEqual({
      event: 'user',
      message: { content: 'hi' },
    })

    // Verify notifications were delivered to inbound
    expect(inbound).toHaveBeenCalledWith({
      kind: 'notification',
      method: 'session/update',
      params: {
        sessionId: 'conv_123',
        update: {
          sessionUpdate: 'agent_thought_chunk',
          text: 'thinking deep thoughts',
        },
      },
    })

    expect(inbound).toHaveBeenCalledWith({
      kind: 'notification',
      method: 'session/update',
      params: {
        sessionId: 'conv_123',
        update: {
          sessionUpdate: 'agent_message_chunk',
          text: 'hello from antigravity',
        },
      },
    })

    expect(inbound).toHaveBeenCalledWith({
      kind: 'notification',
      method: 'session/update',
      params: {
        sessionId: 'conv_123',
        update: {
          sessionUpdate: 'tool_call',
          callId: '2',
          name: 'test_tool',
          parameters: { a: 1 },
        },
      },
    })

    expect(inbound).toHaveBeenCalledWith({
      kind: 'notification',
      method: 'session/update',
      params: {
        sessionId: 'conv_123',
        update: {
          sessionUpdate: 'tool_call_update',
          callId: '2',
          status: 'completed',
          output: 'ok',
        },
      },
    })

    await client.close()
    expect(client.isReady()).toBe(false)
  })

  it('uses warmed distinct conversations and routes prompts back to their own process', async () => {
    const processes: ReturnType<typeof fakeProcess>[] = []
    const messages: Array<{ process: number; content: string }> = []
    const client = new AntigravityAcpClient('agy', logger(), (_bin, args, cwd) => {
      const fake = fakeProcess()
      const index = processes.push(fake) - 1
      const id = `conversation-${index}`
      expect(cwd).toBe('/test')
      expect(args).not.toContain('--conversation')
      fake.stdin.on('data', chunk => {
        const payload = JSON.parse(String(chunk))
        messages.push({ process: index, content: payload.message.content })
        fake.stdout.write(JSON.stringify({ event: 'result', result: { conversation_id: id, status: 'SUCCESS' } }) + '\n')
      })
      queueMicrotask(() => fake.stdout.write(JSON.stringify({ event: 'init', conversation_id: id }) + '\n'))
      return fake.child
    }, { cwd: '/test' })
    await client.start()
    const first = await client.call('session/new', { cwd: '/test' }) as { sessionId: string }
    await Promise.resolve()
    const beforeCreate = processes.length
    const second = await client.call('session/new', { cwd: '/test' }) as { sessionId: string }
    expect(first.sessionId).toBe('conversation-0')
    expect(second.sessionId).toBe('conversation-1')
    expect(processes[0]!.child.kill).not.toHaveBeenCalled()
    // The create claims process 1; only the next spare is spawned afterwards.
    expect(processes.length).toBe(beforeCreate + 1)
    await client.call('session/prompt', { sessionId: second.sessionId, prompt: [{ type: 'text', text: 'new' }] })
    await client.call('session/prompt', { sessionId: first.sessionId, prompt: [{ type: 'text', text: 'old' }] })
    expect(messages).toEqual([{ process: 1, content: 'new' }, { process: 0, content: 'old' }])
    await client.close()
    expect(processes[0]!.child.kill).toHaveBeenCalled()
    expect(processes[1]!.child.kill).toHaveBeenCalled()
  })

  it.each(['token refresh', '401'] as const)('resumes the same conversation on a fresh worker after %s', async reason => {
    const { mkdtemp, rm, utimes, writeFile } = await import('node:fs/promises')
    const { tmpdir } = await import('node:os')
    const { join } = await import('node:path')
    const root = await mkdtemp(join(tmpdir(), 'agy-auth-'))
    const token = join(root, 'antigravity-oauth-token')
    const children: ReturnType<typeof fakeProcess>[] = []
    const writes: Array<[number, string]> = []
    const client = new AntigravityAcpClient('agy', logger(), (_bin, args) => {
      const child = fakeProcess()
      const index = children.push(child) - 1
      const id = args.includes('--conversation') ? args[args.indexOf('--conversation') + 1] : `new-${index}`
      child.stdin.on('data', chunk => {
        const text = JSON.parse(String(chunk)).message.content
        writes.push([index, text])
        const result = text === 'expired' ? { status: 'ERROR', error: 'UNAUTHENTICATED (code 401)' } : { status: 'SUCCESS', response: id }
        child.stdout.write(JSON.stringify({ event: 'result', result }) + '\n')
      })
      queueMicrotask(() => child.stdout.write(JSON.stringify({ event: 'init', conversation_id: id }) + '\n'))
      return child.child
    }, { brainDir: join(root, 'brain') })
    try {
      const now = Date.now()
      await writeFile(token, '')
      await utimes(token, new Date(now - 10_000), new Date(now - 10_000))
      const clock = vi.spyOn(Date, 'now').mockReturnValue(now - 5_000)
      let sessionId: string
      try {
        await client.start()
        await client.call('session/new', {})
        const created = await client.call('session/new', {}) as { sessionId: string }
        sessionId = created.sessionId
        await client['spare']
      } finally { clock.mockRestore() }

      const send = (text: string) => client.call('session/prompt', { sessionId, prompt: [{ type: 'text', text }] })
      await expect(send('before')).resolves.toMatchObject({ response: sessionId })
      if (reason === 'token refresh') {
        await utimes(token, new Date(now), new Date(now))
      } else {
        await expect(send('expired')).rejects.toThrow('UNAUTHENTICATED')
        expect(children[1]!.child.kill).toHaveBeenCalledWith('SIGTERM')
      }
      await expect(send('after')).resolves.toMatchObject({ response: sessionId })
      await expect(send('again')).resolves.toMatchObject({ response: sessionId })
      expect(writes).toEqual(reason === 'token refresh'
        ? [[1, 'before'], [3, 'after'], [3, 'again']]
        : [[1, 'before'], [1, 'expired'], [3, 'after'], [3, 'again']])
      expect(children[1]!.child.kill).toHaveBeenCalledWith('SIGTERM')
      if (reason === 'token refresh') expect(children[2]!.child.kill).toHaveBeenCalledWith('SIGTERM')
    } finally {
      await client.close()
      await rm(root, { recursive: true, force: true })
    }
  })

  it('prewarms the selected directory once and preserves claimed sessions', async () => {
    const processes: ReturnType<typeof fakeProcess>[] = []
    const directories: string[] = []
    const writes = vi.fn()
    const client = new AntigravityAcpClient('agy', logger(), (_bin, _args, cwd) => {
      const fake = fakeProcess()
      const index = processes.push(fake) - 1
      directories.push(cwd!)
      fake.stdin.on('data', writes)
      queueMicrotask(() => fake.stdout.write(JSON.stringify({ event: 'init', conversation_id: `warm-${index}` }) + '\n'))
      return fake.child
    }, { cwd: '/host' })
    await client.start()
    const first = await client.call('session/new', { cwd: '/host' })
    expect(first).toEqual({ sessionId: 'warm-0' })
    await vi.waitFor(() => expect(directories).toEqual(['/host', '/host']))
    client.prewarmSession('/selected')
    client.prewarmSession('/selected')
    await vi.waitFor(() => expect(directories).toEqual(['/host', '/host', '/selected']))
    await vi.waitFor(() => expect(processes[1]!.child.kill).toHaveBeenCalled())
    expect(processes[0]!.child.kill).not.toHaveBeenCalled()
    expect(writes).not.toHaveBeenCalled()
    expect(await client.call('session/new', { cwd: '/selected' })).toEqual({ sessionId: 'warm-2' })
    expect(processes[2]!.child.kill).not.toHaveBeenCalled()
    await client.close()
    for (const process of processes) expect(process.child.kill).toHaveBeenCalled()
  })

  it.each(['cancel', 'exit', 'close'] as const)('executes follow-ups in FIFO order and clears waiting prompts on %s', async action => {
    const writes: string[] = []
    const children: ReturnType<typeof fakeProcess>[] = []
    const client = new AntigravityAcpClient('agy', logger(), () => {
      const proc = fakeProcess()
      children.push(proc)
      proc.stdin.on('data', chunk => writes.push(JSON.parse(String(chunk)).message.content))
      queueMicrotask(() => proc.stdout.write('{"event":"init","conversation_id":"queue"}\n'))
      return proc.child
    }, { sessionWorker: true })
    try {
      await client.start()
      const send = (text: string) => client.call('session/prompt', { sessionId: 'queue', prompt: [{ type: 'text', text }] })
      const [first, second, third] = ['one', 'two', 'three'].map(send)
      const child = children[0]!
      expect(writes).toEqual(['one'])
      const finish = (response: string) => child.stdout.write(JSON.stringify({ event: 'result', result: { status: 'SUCCESS', response } }) + '\n')
      finish('first result')
      await expect(first).resolves.toMatchObject({ response: 'first result' })
      expect(writes).toEqual(['one', 'two'])
      finish('second result')
      await expect(second).resolves.toMatchObject({ response: 'second result' })
      expect(writes).toEqual(['one', 'two', 'three'])
      const settled = Promise.allSettled([third, send('four'), send('five')])
      if (action === 'cancel') await client.call('session/cancel', { sessionId: 'queue' })
      if (action === 'exit') child.child.emit('exit', 1)
      if (action === 'close') await client.close()
      const code = { cancel: 'ANTIGRAVITY_CANCELLED', exit: 'ANTIGRAVITY_EXITED', close: 'ANTIGRAVITY_CLOSED' }[action]
      const rejected = { status: 'rejected', reason: { code } }
      expect(await settled).toMatchObject([
        action === 'cancel' ? { status: 'fulfilled', value: { stopReason: 'cancelled' } } : rejected, rejected, rejected,
      ])
      expect(writes).toEqual(['one', 'two', 'three'])
    } finally { await client.close() }
  })

  it.each(['deliver', 'cancel'])('handles concurrent prompts during model worker startup (%s)', async action => {
    const children: ReturnType<typeof fakeProcess>[] = []
    let selectedWorker: ReturnType<typeof fakeProcess> | undefined
    const init = (proc: ReturnType<typeof fakeProcess>, id: string) =>
      proc.stdout.write(JSON.stringify({ event: 'init', conversation_id: id }) + '\n')
    const host = new AntigravityAcpClient('agy', logger(), (_binary, args) => {
      const child = fakeProcess()
      children.push(child)
      if (args.includes('--model')) selectedWorker = child
      else queueMicrotask(() => init(child, args.includes('--conversation') ? 'saved' : 'fresh'))
      return child.child
    }, { readModels: async () => parseAgyModels('model-high\tModel (High)') })
    try {
      await host.start()
      const selection = host.call('dsh/selectModel', { sessionId: 'saved', cwd: process.cwd(), model: 'model', reasoningEffort: 'high' })
      await vi.waitFor(() => expect(selectedWorker).toBeDefined())
      const worker = selectedWorker!
      const send = (text: string) => host.call('session/prompt', { sessionId: 'saved', prompt: [{ type: 'text', text }] })
      const first = send('one')
      const second = send('two')
      expect(worker.stdin.readableLength).toBe(0)
      if (action === 'cancel') {
        await expect(host.call('session/cancel', { sessionId: 'saved' })).resolves.toEqual({ cancelled: true })
      }
      init(worker, 'saved')
      await expect(selection).resolves.toMatchObject({ selected: { model: 'model' } })
      if (action === 'cancel') {
        expect(await Promise.all([first, second])).toEqual([{ stopReason: 'cancelled' }, { stopReason: 'cancelled' }])
        expect(children.every(child => child.stdin.readableLength === 0)).toBe(true)
        return
      }
      await vi.waitFor(() => expect(worker.stdin.readableLength).toBeGreaterThan(0))
      expect(JSON.parse(String(worker.stdin.read())).message.content).toBe('one')
      await expect(host.call('dsh/selectModel', { sessionId: 'saved', model: 'model' })).resolves.toMatchObject({ selected: { model: 'model' } })
      const result = '{"event":"result","result":{"status":"SUCCESS"}}\n'
      worker.stdout.write(result)
      await first
      expect(JSON.parse(String(worker.stdin.read())).message.content).toBe('two')
      worker.stdout.write(result)
      await second
      expect(children.filter(child => child !== worker).every(child => child.stdin.readableLength === 0)).toBe(true)
    } finally { await host.close() }
  })

  it('cancels pending prompt cleanly', async () => {
    const fake = fakeProcess()
    const client = new AntigravityAcpClient('agy', logger(), () => {
      setTimeout(() => {
        fake.stdout.write(`${JSON.stringify({
          event: 'init',
          conversation_id: 'conv_cancel',
          init: {},
        })}\n`)
      }, 5)
      return fake.child
    })

    await client.start()
    await client.call('session/new', {})

    const promptPromise = client.call('session/prompt', {
      sessionId: 'conv_cancel',
      prompt: [{ type: 'text', text: 'cancel me' }],
    })

    const cancelResult = await client.call('session/cancel', { sessionId: 'conv_cancel' })
    expect(cancelResult).toEqual({ cancelled: true })

    const promptResult = await promptPromise
    expect(promptResult).toEqual({ stopReason: 'cancelled' })

    await client.close()
  })

  it('rejects start when the agy process cannot be spawned', async () => {
    const fake = fakeProcess()
    const client = new AntigravityAcpClient('missing-agy', logger(), () => {
      queueMicrotask(() => fake.child.emit('error', new Error('spawn ENOENT')))
      return fake.child
    })

    await expect(client.start()).rejects.toMatchObject({
      code: 'ANTIGRAVITY_BINARY_UNAVAILABLE',
    })
    expect(client.isReady()).toBe(false)
  })

  it('resolves binary candidates and creates adapter', () => {
    const candidates = cursorBinaryCandidates('agent')
    expect(candidates).not.toContain('agy')
    expect(candidates).toContain('agent')
    expect(cursorBinaryCandidates('agy')).toEqual([expect.stringContaining('agy'), 'agy'])
    expect(cursorBinaryCandidates('opencode')).toEqual([
      expect.stringContaining('.opencode'),
      expect.stringContaining('.local'),
      'opencode',
    ])
    expect(cursorBinaryCandidates('custom-bin')).toEqual(['custom-bin'])
    const adapter = createAntigravityAcpAdapter('agy-test', logger(), () => fakeProcess().child as any)
    expect(adapter.id).toBe('antigravity')
  })

  it('passes skipPermissions and conversationId to agy args', async () => {
    let passedArgs: string[] = []
    const client = new AntigravityAcpClient('agy', logger(), (_bin, args) => {
      passedArgs = args
      const proc = fakeProcess()
      setTimeout(() => {
        proc.stdout.write(Buffer.from(JSON.stringify({ event: 'init', conversation_id: 'conv-opt-1' }) + '\n'))
      }, 10)
      return proc.child
    }, { skipPermissions: true, conversationId: 'conv-opt-1', sessionWorker: true })

    await client.start()
    expect(passedArgs).toContain('--dangerously-skip-permissions')
    expect(passedArgs).toContain('--conversation')
    expect(passedArgs).toContain('conv-opt-1')
    await client.close()
  })

  it('ignores an idle external thought and completes a stdout-initiated wakeup turn', async () => {
    const fs = await import('node:fs/promises')
    const { join } = await import('node:path')
    const { tmpdir } = await import('node:os')
    const root = await fs.mkdtemp(join(tmpdir(), 'agy-idle-watcher-'))
    const sessionId = 'dual-surface'
    const logs = join(root, sessionId, '.system_generated/logs')
    const fake = fakeProcess()
    const stdout = (frame: object) => fake.stdout.write(JSON.stringify(frame) + '\n')
    const client = new AntigravityAcpClient('agy', logger(), () => {
      queueMicrotask(() => stdout({ event: 'init', conversation_id: sessionId, init: { cwd: root } }))
      return fake.child
    }, { cwd: root, brainDir: root, sessionWorker: true })
    const inbound = vi.fn()
    client.onInbound(inbound)
    const updates = () => inbound.mock.calls.map(([frame]) => frame.params.update)
    const appendThought = async (thinking: string) => {
      await fs.appendFile(join(logs, 'transcript.jsonl'), JSON.stringify({ step_index: 7, type: 'PLANNER_RESPONSE', thinking }) + '\n')
      await client['watcher']!.flush()
    }
    try {
      await fs.mkdir(logs, { recursive: true })
      await client.start()
      inbound.mockClear()
      await appendThought('external CLI thought')
      expect(updates()).toEqual([])
      expect(client['unsolicitedTurnActive']).toBe(false)

      stdout({ event: 'step_update', step_update: { conversation_id: sessionId, step_index: 6, step_type: 'agent_response', text_delta: 'awake' } })
      expect(client['unsolicitedTurnActive']).toBe(true)
      await appendThought('worker thought at the same index')
      stdout({ event: 'result', result: { conversation_id: sessionId, status: 'SUCCESS' } })
      await vi.waitFor(() => expect(updates()).toEqual([
        { sessionUpdate: 'agent_message_chunk', text: 'awake' },
        { sessionUpdate: 'agent_thought_chunk', text: 'worker thought at the same index\n\n' },
        { sessionUpdate: 'prompt_completed', stopReason: 'end_turn' },
      ]))
      expect(client['unsolicitedTurnActive']).toBe(false)
    } finally {
      await client.close()
      await fs.rm(root, { recursive: true, force: true })
    }
  })

  it('captures thinking from transcript.jsonl via watcher even if stream-json omits thought', async () => {
    const os = await import('node:os')
    const path = await import('node:path')
    const fs = await import('node:fs/promises')
    const testDir = await fs.mkdtemp(path.join(os.tmpdir(), 'agy-watcher-client-'))
    const brainDir = path.join(testDir, 'conv_watcher_1', '.system_generated/logs')
    await fs.mkdir(brainDir, { recursive: true })
    await fs.writeFile(path.join(brainDir, 'transcript.jsonl'), JSON.stringify({
      step_index: 0, type: 'PLANNER_RESPONSE', thinking: 'Previous turn', truncated_fields: ['thinking'],
    }) + '\n')
    const fake = fakeProcess()

    const client = new AntigravityAcpClient('agy-custom', logger(), (_bin, _args) => {
      setTimeout(() => {
        fake.stdout.write(`${JSON.stringify({
          event: 'init',
          conversation_id: 'conv_watcher_1',
          init: { cwd: '/test' },
        })}\n`)
      }, 10)
      return fake.child
    }, { cwd: '/test', brainDir: testDir, sessionWorker: true })

    const inbound = vi.fn()
    client.onInbound(inbound)

    await client.start()

    fake.child.stdin.on('data', async () => {
      const plannerStep = {
        step_index: 1,
        type: 'PLANNER_RESPONSE',
        status: 'DONE',
        created_at: '2026-10-09T10:00:00Z',
        thinking: 'I need to check the files first.',
        tool_calls: [{ name: 'run_command', args: { CommandLine: 'ls' } }],
      }
      await fs.appendFile(path.join(brainDir, 'transcript.jsonl'), `${JSON.stringify(plannerStep)}\n`)

      fake.stdout.write(`${JSON.stringify({
        event: 'step_update',
        step_update: {
          conversation_id: 'conv_watcher_1',
          step_index: 2,
          state: 'ACTIVE',
          step_type: 'tool',
          tool_name: 'run_command',
          tool_info: { name: 'run_command', parameters: { CommandLine: 'ls' } },
        },
      })}\n`)

      fake.stdout.write(`${JSON.stringify({
        event: 'result',
        result: {
          conversation_id: 'conv_watcher_1',
          status: 'SUCCESS',
          response: 'done',
        },
      })}\n`)
    })

    await client.call('session/prompt', {
      sessionId: 'conv_watcher_1',
      prompt: [{ type: 'text', text: 'check files' }],
    })

    expect(inbound).toHaveBeenCalledWith({
      kind: 'notification',
      method: 'session/update',
      params: {
        sessionId: 'conv_watcher_1',
        update: {
          sessionUpdate: 'agent_thought_chunk',
          text: 'I need to check the files first.\n\n',
        },
      },
    })

    const thoughts = inbound.mock.calls.filter(([frame]) => frame.params?.update?.sessionUpdate === 'agent_thought_chunk')
    expect(thoughts).toHaveLength(1)

    await client.close()
    await fs.rm(testDir, { recursive: true, force: true }).catch(() => undefined)
  })
})

function fakeProcess(): {
  child: ChildProcessWithoutNullStreams
  stdin: PassThrough
  stdout: PassThrough
  stderr: PassThrough
} {
  const stdin = new PassThrough()
  const stdout = new PassThrough()
  const stderr = new PassThrough()
  const emitter = new EventEmitter()
  const kill = vi.fn((signal?: NodeJS.Signals | number) => {
    Object.assign(child, { killed: true })
    emitter.emit('exit', 0, signal ?? 'SIGTERM')
    return true
  })
  const child = Object.assign(emitter, {
    stdin,
    stdout,
    stderr,
    stdio: [stdin, stdout, stderr] as [PassThrough, PassThrough, PassThrough],
    killed: false,
    pid: 1234,
    exitCode: null,
    signalCode: null,
    spawnargs: [],
    spawnfile: 'agy',
    connected: false,
    kill,
    send: vi.fn(),
    disconnect: vi.fn(),
    unref: vi.fn(),
    ref: vi.fn(),
  }) as unknown as ChildProcessWithoutNullStreams
  return { child, stdin, stdout, stderr }
}

function logger(): SafeLogger {
  return {
    debug: vi.fn(),
    info: vi.fn(),
    warn: vi.fn(),
    error: vi.fn(),
  } as unknown as SafeLogger
}

it('resolves the effective AGY model from settings and the most recent session change without selecting a model', async () => {
  const { mkdtemp, mkdir, writeFile, rm } = await import('node:fs/promises')
  const { join } = await import('node:path')
  const { tmpdir } = await import('node:os')
  const { parseAgyModels, resolveAgyDisplayModel } = await import('../src/acp/adapters/antigravity/models.js')
  const { discoverAntigravitySessions } = await import('../src/acp/adapters/antigravity/transcript-loader.js')
  const root = await mkdtemp(join(tmpdir(), 'agy-effective-'))
  const brainDir = join(root, 'brain'), logs = join(brainDir, 'conv-test', '.system_generated', 'logs')
  const catalog = parseAgyModels('gemini-4-carbon-low\tGemini 4 Carbon (Low)\ngemini-4-carbon-medium\tGemini 4 Carbon (Medium)')
  const medium = { provider: 'antigravity', model: 'gemini-4-carbon', reasoningEffort: 'medium' }
  expect(resolveAgyDisplayModel(undefined, 'Gemini 4 Carbon (Medium)')).toEqual({ ...medium, model: 'Gemini 4 Carbon' })
  expect(resolveAgyDisplayModel(catalog, 'GEMINI-4-CARBON-MEDIUM')).toEqual(medium)
  const fake = fakeProcess()
  const client = new AntigravityAcpClient('agy', logger(), () => {
    queueMicrotask(() => fake.stdout.write(JSON.stringify({ event: 'init', conversation_id: 'conv-test' }) + '\n'))
    return fake.child
  }, { brainDir, sessionWorker: true, readModels: async () => catalog })
  const models = () => client.call('dsh/sessionModels', { sessionId: 'conv-test' })
  try {
    await mkdir(logs, { recursive: true })
    await writeFile(join(root, 'settings.json'), JSON.stringify({ model: 'gemini-4-carbon-low' }))
    await expect(models()).resolves.toMatchObject({ current: { ...medium, reasoningEffort: 'low' } })
    const change = (model: string) => ({ type: 'USER_INPUT', content: '<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection` from Previous to ' + model + '.\n</USER_SETTINGS_CHANGE>' })
    await writeFile(join(logs, 'transcript.jsonl'), [change('Gemini 4 Carbon (Low)'), change('Gemini 4 Carbon (Medium)')].map(r => JSON.stringify(r) + '\n').join(''))
    await expect(models()).resolves.toMatchObject({ current: medium })
    expect(await discoverAntigravitySessions('', 10, brainDir, join(root, 'missing.db'))).toMatchObject([{ conversationId: 'conv-test', selection: medium }])
  } finally { await client.close(); await rm(root, { recursive: true, force: true }) }
})

it('projects metadata without history and answers only a matching session permission handle', async () => {
  const { AcpVirtualHarness } = await import('../src/acp/virtual-harness.js')
  type Frame = import('@dsh-remote/protocol').AgentAcpFrameData
  let receive!: (frame: Frame) => void
  const respond = vi.fn(async () => ({}))
  const loadSessionHistory = vi.fn(async () => [])
  const selection = { provider: 'antigravity', model: 'gemini-4-carbon', reasoningEffort: 'medium' }
  const facade = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'new' }), listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'saved', title: 'Original', updatedAt: 1, createdAt: 1, selection }],
    openStream: async (_id, onFrame) => { receive = onFrame; return { close: async () => {} } },
    loadSessionHistory, respond, prompt: async () => ({}), cancel: async () => ({}), listDirectory: async () => ({}),
  }, { deviceId: 'host', name: 'Host' }, 'antigravity')
  const abort = new AbortController()
  try {
    expect((await facade.sourceMetadata('saved'))?.selection).toEqual(selection)
    expect(await facade.sourceMetadata('missing')).toBeUndefined()
    expect(loadSessionHistory).not.toHaveBeenCalled()
    await facade.open('session/follow', { args: { request: { sessionId: 'acp:saved' } } }, abort.signal)
    for (const [id, decision] of [['a', 'accept'], ['b', 'decline']] as const) {
      const params = { requestHandle: id, toolName: 'Edit' }
      receive({ frame: { method: 'session/request_permission', params } } as Frame)
      expect((await facade.sourceMetadata('saved'))?.pendingRequests).toMatchObject([{ id, params }])
      await expect(facade.sourceApprove('other', id, decision)).rejects.toThrow()
      await facade.sourceApprove('saved', id, decision, abort.signal)
      expect(respond).toHaveBeenLastCalledWith(id, decision === 'accept' ? 'allow-once' : 'reject-once', undefined, abort.signal)
      await expect(facade.sourceApprove('saved', id, decision)).rejects.toThrow()
    }
    expect(respond).toHaveBeenCalledTimes(2)
  } finally { abort.abort(); await facade.close() }
})
