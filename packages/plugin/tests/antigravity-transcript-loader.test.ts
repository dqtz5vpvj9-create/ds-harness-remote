import { externalTranscript } from './fixtures/external-transcript.js'
import { runScenarios } from '../../../scripts/test-scenarios.mjs'
import { createRequire } from 'node:module'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { promises as fs } from 'node:fs'
import { appendFile, rename, mkdtemp, mkdir, writeFile, rm, utimes, symlink, truncate } from 'node:fs/promises'
import { MAX_AGENT_ACP_TRANSFER_BYTES } from '@dsh-remote/protocol'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { pathToFileURL } from 'node:url'
import {
  antigravitySessionCwd,
  clearTranscriptLoaderCache,
  discoverAntigravitySessions,
  discoverAntigravityWorkspaces,
  loadTranscriptEvents,
} from '../src/acp/adapters/antigravity/transcript-loader.js'

let base: string

const prepareContract1 = async () => {
  base = await mkdtemp(join(tmpdir(), 'agy-transcript-test-'))
}
beforeEach(prepareContract1)

const cleanupContract2 = async () => {
  vi.restoreAllMocks()
  clearTranscriptLoaderCache()
  await rm(base, { recursive: true, force: true })
}
afterEach(cleanupContract2)

async function writeTranscript(conversationId: string, records: unknown[]): Promise<string> {
  const logs = join(base, conversationId, '.system_generated', 'logs')
  await mkdir(logs, { recursive: true })
  const path = join(logs, 'transcript.jsonl')
  await writeFile(path, records.map(record => JSON.stringify(record)).join('\n') + '\n')
  return path
}

function createDatabase() {
  const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
  const dbPath = join(base, 'summaries.db')
  const db = new DatabaseSync(dbPath)
  db.exec('CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT)')
  return { db, dbPath }
}

const createdAt = '2026-10-07T00:00:00Z'

describe('TranscriptLoader', () => {
  it.each(['reply', 'expiry'])('keeps an external tool turn open until %s', async finish => {
    let now = Date.now()
    vi.spyOn(Date, 'now').mockImplementation(() => now)
    const stamp = () => new Date(now).toISOString()
    const path = await writeTranscript('external', [{ type: 'USER_INPUT', step_index: 0, created_at: stamp(), content: 'Run a tool' }])
    const facade = externalTranscript('antigravity', id => loadTranscriptEvents('external', id, base))
    const snapshot = () => facade.sourceSnapshot('external')
    try {
      const prompt = await snapshot()
      expect(prompt).toMatchObject({ running: true, updatedAt: now })
      expect(prompt.entries.at(-1)?.event.type).toBe('user/message')
      now += 1000
      await appendFile(path, JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 1, created_at: stamp(), status: 'DONE',
        tool_calls: [{ name: 'shell', args: {} }] }) + '\n')
      const calling = await snapshot()
      expect(calling.running).toBe(true)
      expect(calling.entries.at(-1)?.event.type).toBe('tool/call')
      now += 1000
      await appendFile(path, JSON.stringify({ type: 'GENERIC', step_index: 2, created_at: stamp(), status: 'DONE', content: 'result' }) + '\n')
      const returned = await snapshot()
      expect(returned).toMatchObject({ running: true, updatedAt: now })
      expect(returned.entries.at(-1)?.event.type).toBe('tool/result')
      expect(returned.entries.some(({ event }) => event.type === 'turn/end' || event.type === 'step/end')).toBe(false)
      if (finish === 'reply') {
        now += 1000
        await appendFile(path, JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 3, created_at: stamp(), status: 'DONE', content: 'Finished' }) + '\n')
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

  it('hydrates durable timestamps, messages and tool identities', async () => {
    await runScenarios(
      [
        {
          name: 'restores the durable turn end timestamp instead of the history read time',
          run: async () => {
            await writeTranscript('conversation', [
              { type: 'USER_INPUT', step_index: 1, created_at: '2026-09-29T09:10:00Z', content: 'ping' },
              { type: 'PLANNER_RESPONSE', step_index: 2, created_at: '2026-09-29T09:10:04Z', content: 'pong' },
            ])
            const events = await loadTranscriptEvents('conversation', 'acp:conversation', base)
            expect(events.at(-1)?.event).toMatchObject({
              type: 'turn/end',
              time: Date.parse('2026-09-29T09:10:04Z'),
            })
            expect(await loadTranscriptEvents('conversation', 'acp:conversation', base)).toEqual(events)
          },
        },
        {
          name: 'hydrates user and assistant messages from an isolated transcript',
          run: async () => {
            await writeTranscript('fixture-conversation', [
              {
                type: 'USER_INPUT',
                step_index: 1,
                created_at: createdAt,
                content: '<USER_REQUEST>\n这个主机咋样\n</USER_REQUEST>',
              },
              { type: 'PLANNER_RESPONSE', step_index: 2, created_at: createdAt, content: '主机状态正常。' },
            ])
            const events = await loadTranscriptEvents(
              'fixture-conversation',
              'antigravity:fixture-conversation',
              base,
            )
            expect(events.find((e) => e.event.type === 'user/message')?.event.data).toMatchObject({
              content: [{ type: 'text', text: '这个主机咋样' }],
            })
            expect(events.find((e) => e.event.type === 'assistant/message')?.event.data).toMatchObject({
              message: {
                content: [{ type: 'text', text: '主机状态正常。' }],
                source: { kind: 'model', provider: 'antigravity', model: '' },
              },
              stream: [],
            })
          },
        },
        {
          name: 'hydrates tool calls with a valid name and callId, including unnamed tools',
          run: async () => {
            await writeTranscript('tool-conversation', [
              { type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'Run the tool' },
              {
                type: 'PLANNER_RESPONSE',
                step_index: 2,
                created_at: createdAt,
                tool_calls: [{ name: 'view_file', args: { path: 'fixture.txt' } }, { args: {} }],
              },
            ])
            const events = await loadTranscriptEvents(
              'tool-conversation',
              'antigravity:tool-conversation',
              base,
            )
            const toolCalls = events.filter((e) => e.event.type === 'tool/call')
            expect(toolCalls.map((e) => e.event.data)).toMatchObject([
              { name: 'read', callId: '2:view_file', status: 'pending' },
              { name: 'tool', callId: '2:tool', status: 'pending' },
            ])
          },
        },
      ],
      async () => {
        await cleanupContract2()
        await prepareContract1()
      },
    )
  }, 15000)

  it('decodes compact tool arguments in assistant messages and tool events', async () => {
    const path = '/home/user/.gemini/antigravity-cli/brain/conv/walkthrough.md'
    const metadata = { RequestFeedback: false, Summary: 'Summary text', UserFacing: true }
    await writeTranscript('compact-tools', [{
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: createdAt,
      tool_calls: [
        { name: 'edit_file', args: { Path: JSON.stringify(path), ArtifactMetadata: JSON.stringify(metadata) } },
        { name: 'run_command', args: { toolSummary: '"Run checks"', WaitMsBeforeAsync: '5000' } },
      ],
    }])
    const events = await loadTranscriptEvents('compact-tools', 'remote', base)
    const expected = [
      { name: 'edit', arguments: JSON.stringify({ file_path: path }) },
      { name: 'bash', arguments: JSON.stringify({ description: 'Run checks' }) },
    ]
    expect(events.filter(e => e.event.type === 'tool/call').map(e => e.event.data)).toMatchObject(expected)
    expect(events.find(e => e.event.type === 'assistant/message')?.event.data).toMatchObject({
      message: { content: expected.map(call => ({ type: 'tool-call', ...call })) },
    })
  })

  it('preserves every native planner response instead of overwriting one reader step', async () => {
    await writeTranscript('many-steps', [
      { type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'Inspect then explain' },
      { type: 'PLANNER_RESPONSE', step_index: 2, created_at: createdAt, content: 'First finding' },
      { type: 'PLANNER_RESPONSE', step_index: 3, created_at: createdAt,
        tool_calls: [{ name: 'view_file', args: { path: 'fixture.txt' }, result: 'File contents' }] },
      { type: 'PLANNER_RESPONSE', step_index: 4, created_at: createdAt, content: 'Second finding' },
      { type: 'USER_INPUT', step_index: 5, created_at: createdAt, content: 'Continue' },
      { type: 'PLANNER_RESPONSE', step_index: 6, created_at: createdAt, content: 'Final finding' },
    ])
    const events = await loadTranscriptEvents('many-steps', 'acp:many-steps', base)
    const messages = events.filter(e => e.event.type === 'assistant/message').map(e => e.event.data as any)
    expect(messages.filter(m => m.message.content[0].type === 'text').map(m => [m.turn, m.step, m.message.content[0].text])).toEqual([
      [1, 1, 'First finding'], [1, 3, 'Second finding'], [2, 1, 'Final finding'],
    ])
    const tool = events.find(e => e.event.type === 'tool/call')!.event.data as any
    const result = events.find(e => e.event.type === 'tool/result')!.event.data as any
    expect([tool.turn, tool.step, result.turn, result.step]).toEqual([1, 2, 1, 2])
    expect(messages.find(m => m.step === 2)?.message.content).toEqual([{ type: 'tool-call', id: tool.callId, name: tool.name, arguments: tool.arguments }])
    expect(events.filter(e => e.event.type === 'step/start').map(e => e.event.data)).toEqual(
      events.filter(e => e.event.type === 'step/end').map(e => e.event.data),
    )
  })

  it('binds native GENERIC results to the exact planner batch and preserves failures', async () => {
    const planner = { type: 'PLANNER_RESPONSE', step_index: 1, created_at: createdAt,
      tool_calls: [{ name: 'shell', args: {} }, { name: 'view_file', args: {} }] }
    const failed = { type: 'GENERIC', step_index: 2, created_at: createdAt, status: 'DONE',
      content: 'Created At: example\nCompleted At: example\nCommand exited with code -1.\n\nfailure output' }
    const success = { type: 'GENERIC', step_index: 3, created_at: createdAt, status: 'DONE', content: 'complete file contents' }
    await writeTranscript('native-results', [planner, failed, success])
    const events = await loadTranscriptEvents('native-results', 'acp:native-results', base)
    expect(events.filter(e => e.event.type === 'tool/result').map(e => e.event.data)).toMatchObject([
      { message: { content: [{ toolCallId: '1:shell', isError: true, content: [{ text: 'Command exited with code -1.\n\nfailure output' }] }] } },
      { message: { content: [{ toolCallId: '1:view_file', content: [{ text: success.content }] }] } },
    ])
    await writeTranscript('native-results', [planner, failed])
    const partialLive = await loadTranscriptEvents('native-results', 'acp:native-results', base)
    expect(partialLive.filter(e => e.event.type === 'tool/call').map(e => e.event.data)).toMatchObject([
      { callId: '1:shell', status: 'failed' },
      { callId: '1:view_file', status: 'pending' },
    ])
    expect(partialLive.filter(e => e.event.type === 'tool/result')).toHaveLength(1)

    await writeTranscript('native-results', [planner, failed, { type: 'USER_INPUT', step_index: 4, created_at: createdAt, content: 'continue' }])
    const interrupted = await loadTranscriptEvents('native-results', 'acp:native-results', base)
    expect(interrupted.filter(e => e.event.type === 'tool/call').map(e => e.event.data)).toMatchObject([
      { callId: '1:shell', status: 'failed' },
      { callId: '1:view_file', status: 'failed' },
    ])
    expect(interrupted.filter(e => e.event.type === 'tool/result')).toHaveLength(2)
  })

  it('discovers workspace-scoped sessions from isolated durable sources', async () => {
    await runScenarios(
      [
        {
          name: 'recovers workspace-scoped durable conversations with empty AGY summaries',
          run: async () => {
            const workspace = join(base, 'project')
            const other = join(base, 'other')
            const empty = join(base, 'empty')
            for (const path of [workspace, other, empty]) await mkdir(path)
            const { db, dbPath } = createDatabase()
            try {
              const insert = db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)')
              for (const [id, path] of [
                ['stale-session', workspace],
                ['other-session', other],
                ['idle-session', empty],
                ['active-untitled', workspace],
              ]) {
                insert.run(id, '', JSON.stringify([pathToFileURL(path).href]), 0, createdAt)
              }
              db.prepare('UPDATE conversation_summaries SET step_count = 2 WHERE conversation_id = ?').run(
                'active-untitled',
              )
              insert.run(
                'normal-session',
                'Normal',
                JSON.stringify([pathToFileURL(workspace).href]),
                2,
                createdAt,
              )
            } finally {
              db.close()
            }
            for (const id of ['stale-session', 'other-session', 'active-untitled']) {
              await writeTranscript(id, [
                { type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'Durable message' },
              ])
            }
            const sessions = await discoverAntigravitySessions(workspace, 30, base, dbPath)
            expect(sessions.map((session) => session.conversationId).sort()).toEqual([
              'active-untitled',
              'normal-session',
              'stale-session',
            ])
            expect(sessions.find((session) => session.conversationId === 'stale-session')?.title).toBe(
              'Durable message',
            )
            expect(sessions.find((session) => session.conversationId === 'active-untitled')?.title).toBe(
              'Durable message',
            )
            expect((await discoverAntigravityWorkspaces(dbPath, base)).sort()).toEqual(
              [workspace, other].sort(),
            )
          },
        },
        {
          name: 'discovers sessions from an isolated brain directory when the database is missing',
          run: async () => {
            for (const [id, title, time] of [
              ['older-session', 'Older conversation', 1_000],
              ['newer-session', 'Newer conversation', 2_000],
            ] as const) {
              const path = await writeTranscript(id, [
                { type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: title },
              ])
              await utimes(path, time, time)
            }
            const dbPath = join(base, 'missing.db')
            const sessions = await discoverAntigravitySessions('', 10, base, dbPath)
            expect(sessions).toMatchObject([
              { conversationId: 'newer-session', title: 'Newer conversation', updatedAt: 2_000_000 },
              { conversationId: 'older-session', title: 'Older conversation', updatedAt: 1_000_000 },
            ])
            expect(await discoverAntigravitySessions('', 1, base, dbPath)).toEqual(sessions.slice(0, 1))
          },
        },
        {
          name: 'discovers only existing project directories from an isolated database',
          run: async () => {
            const project = join(base, 'project with spaces')
            const file = join(base, 'not-a-directory')
            await mkdir(project)
            await writeFile(file, 'fixture')
            const { db, dbPath } = createDatabase()
            try {
              const insert = db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)')
              insert.run(
                'project-session',
                'Project',
                JSON.stringify([
                  pathToFileURL(project).href,
                  pathToFileURL(project).href,
                  pathToFileURL(file).href,
                  pathToFileURL(join(base, 'missing-project')).href,
                  'https://example.invalid/project',
                ]),
                2,
                createdAt,
              )
              insert.run('malformed-session', 'Malformed', 'not-json', 2, createdAt)
            } finally {
              db.close()
            }
            expect(await discoverAntigravityWorkspaces(dbPath, base)).toEqual([project])
          },
        },
        {
          name: 'matches decoded workspace URIs exactly and applies the limit after scoping',
          run: async () => {
            const project = join(base, '项目 with spaces')
            const other = `${project}-other`
            const { db, dbPath } = createDatabase()
            try {
              const insert = db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)')
              insert.run(
                'foreign-session',
                'Foreign',
                JSON.stringify([pathToFileURL(other).href]),
                2,
                '2026-10-07T00:01:00Z',
              )
              insert.run('local-session', 'Local', JSON.stringify([pathToFileURL(project).href]), 2, createdAt)
              insert.run('malformed-session', 'Malformed', 'not-json', 2, createdAt)
            } finally {
              db.close()
            }
            expect(await discoverAntigravitySessions(project, 1, base, dbPath)).toMatchObject([
              { conversationId: 'local-session', title: 'Local' },
            ])
            expect(await discoverAntigravitySessions(join(base, 'unrelated'), 10, base, dbPath)).toEqual([])
          },
        },
        {
          name: 'does not infer a workspace from unrelated transcripts when the database is missing',
          run: async () => {
            await writeTranscript('foreign-session', [
              { type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'Foreign' },
            ])
            await expect(
              discoverAntigravitySessions(join(base, 'project'), 10, base, join(base, 'missing.db')),
            ).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
          },
        },
      ],
      async () => {
        await cleanupContract2()
        await prepareContract1()
      },
    )
  }, 25000)

  it('rejects traversal and symlinked transcripts outside the AGY brain', async () => {
    await writeTranscript('outside-session', [{ type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'Outside' }])
    const brain = join(base, 'brain')
    await mkdir(brain)
    await symlink(join(base, 'outside-session'), join(brain, 'linked-session'), process.platform === 'win32' ? 'junction' : 'dir')
    await expect(loadTranscriptEvents('../outside-session', 'remote', brain)).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
    await expect(loadTranscriptEvents('..\\outside-session', 'remote', brain)).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
    await expect(loadTranscriptEvents('linked-session', 'remote', brain)).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
    expect(await discoverAntigravitySessions('', 10, brain, join(base, 'missing.db'))).toEqual([])
  })

  it('distinguishes empty history from missing, corrupt, incomplete and oversized history', async () => {
    const path = await writeTranscript('conversation', [])
    expect(await loadTranscriptEvents('conversation', 'remote', base)).toEqual([])
    await expect(loadTranscriptEvents('missing', 'remote', base)).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
    for (const broken of ['{', '{invalid}\n', 'null\n']) {
      await writeFile(path, broken)
      await expect(loadTranscriptEvents('conversation', 'remote', base)).rejects.toMatchObject({ code: 'HISTORY_INCOMPLETE' })
    }
    await truncate(path, MAX_AGENT_ACP_TRANSFER_BYTES + 1)
    await expect(loadTranscriptEvents('conversation', 'remote', base)).rejects.toMatchObject({ code: 'HISTORY_TOO_LARGE' })
  })

  it('preserves tool output and reasoning without text, and distinguishes duplicate tool calls', async () => {
    await writeTranscript('conversation', [{ type: 'PLANNER_RESPONSE', step_index: 2, created_at: createdAt,
      thinking: 'The only recorded content', tool_calls: [
        { name: 'shell', args: { command: 'first' }, result: 'first\noutput', status: 'SUCCESS' },
        { name: 'shell', args: { command: 'second' }, result: { exitCode: 2 }, status: 'ERROR' },
      ],
    }])
    const events = await loadTranscriptEvents('conversation', 'remote', base)
    expect(events.filter(row => row.event.type === 'tool/call').map(row => row.event.data)).toMatchObject([
      { callId: '2:shell' }, { callId: '2:shell:1' },
    ])
    expect(events.filter(row => row.event.type === 'tool/result').map(row => row.event.data)).toMatchObject([
      { message: { content: [{ toolCallId: '2:shell', content: [{ text: 'first\noutput' }] }] } },
      { message: { content: [{ toolCallId: '2:shell:1', isError: true, content: [{ text: '{"exitCode":2}' }] }] } },
    ])
    expect(events.find(row => row.event.type === 'assistant/message')?.event.data).toMatchObject({
      message: { content: [{ type: 'reasoning', text: 'The only recorded content' },
        { type: 'tool-call', id: '2:shell', name: 'shell', arguments: '{"command":"first"}' },
        { type: 'tool-call', id: '2:shell:1', name: 'shell', arguments: '{"command":"second"}' }] },
    })
  })

  it('reports damaged databases and uses the compact tail while the full record is pending', async () => {
    const dbPath = join(base, 'broken.db')
    await writeFile(dbPath, 'not a database')
    await expect(discoverAntigravitySessions('', 30, base, dbPath)).rejects.toMatchObject({ code: 'HISTORY_UNAVAILABLE' })
    await writeTranscript('conversation', [{ type: 'PLANNER_RESPONSE', step_index: 1,
      created_at: createdAt, content: 'partial', truncated_fields: ['content'],
    }])
    expect(JSON.stringify(await loadTranscriptEvents('conversation', 'remote', base))).toContain('partial')
  })

  it('keeps long first prompts in the catalog and surfaces corrupt summaries', async () => {
    const title = 'A very long real first prompt '
    const path = await writeTranscript('long-conversation', [{ type: 'USER_INPUT', step_index: 1,
      created_at: createdAt, content: title + 'x'.repeat(12000),
    }])
    const dbPath = join(base, 'missing.db')
    expect(await discoverAntigravitySessions('', 30, base, dbPath)).toMatchObject([
      { conversationId: 'long-conversation', title: (title + 'x'.repeat(40)).slice(0, 40) },
    ])
    await writeFile(path, '{broken')
    await expect(discoverAntigravitySessions('', 30, base, dbPath)).rejects.toMatchObject({ code: 'HISTORY_INCOMPLETE' })
  })

})

it('recovers the trusted cwd of a saved session from its native workspace URI', async () => {
  const { db, dbPath } = createDatabase()
  const workspace = join(base, 'a b')
  try {
    db.prepare('INSERT INTO conversation_summaries (conversation_id,workspace_uris) VALUES(?,?)')
      .run('saved', JSON.stringify([pathToFileURL(workspace).href]))
  } finally { db.close() }
  expect(await antigravitySessionCwd('saved', dbPath)).toBe(workspace)
  expect(await antigravitySessionCwd('missing', dbPath)).toBeUndefined()
})

it('hydrates subagent opening instructions and preserves an expired image-only prompt', async () => {
  await writeTranscript('child', [{ type: 'SYSTEM_MESSAGE', step_index: 0, content: '<USER_REQUEST>Investigate</USER_REQUEST>' },
    { type: 'PLANNER_RESPONSE', step_index: 1, content: 'Done' }])
  const child = await loadTranscriptEvents('child', 'child', base)
  expect(child.find(row => row.event.type === 'user/message')?.event.data).toMatchObject({ content: [{ text: 'Investigate' }] })
  const text = '<USER_REQUEST></USER_REQUEST>\n<AGY_REMOTE_IMAGES>\nUser attached images.\n["/expired.png"]\n</AGY_REMOTE_IMAGES>'
  await writeTranscript('old', [{ type: 'USER_INPUT', step_index: 1, content: text }])
  const old = await loadTranscriptEvents('old', 'old', base)
  expect(old.find(row => row.event.type === 'user/message')?.event.data).toMatchObject({ content: [{ text: '[Image attachment unavailable]' }] })
  const wrapped = '<USER_REQUEST>\nHello with photo\n<AGY_REMOTE_IMAGES>\nUser attached images. Use view_file to inspect these images before answering.\n["/expired.png"]\n</AGY_REMOTE_IMAGES>\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>'
  await writeTranscript('wrapped-img', [{ type: 'USER_INPUT', step_index: 1, content: wrapped }])
  const wrappedEvents = await loadTranscriptEvents('wrapped-img', 'wrapped-img', base)
  expect(wrappedEvents.find(row => row.event.type === 'user/message')?.event.data).toMatchObject({ content: [{ text: 'Hello with photo' }] })

  // Native CLI media with plain absolute path inside .user_uploaded/ recovers even when staged /tmp ref is missing
  const uploadedDir = join(base, 'native-abs-media', '.user_uploaded')
  await mkdir(uploadedDir, { recursive: true })
  const png1x1 = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l9sAAAAASUVORK5CYII=', 'base64')
  const mediaPaths: string[] = []
  for (let i = 0; i < 6; i++) {
    const p = join(uploadedDir, `uploaded_media_${i}.png`)
    await writeFile(p, png1x1)
    mediaPaths.push(p)
  }
  await writeTranscript('native-abs-media', [{
    type: 'USER_INPUT',
    step_index: 1,
    content: '<USER_REQUEST>\n\n<AGY_REMOTE_IMAGES>\nUser attached images. Use view_file to inspect these images before answering.\n["/expired.png"]\n</AGY_REMOTE_IMAGES>\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nnow\n</ADDITIONAL_METADATA>',
    media: mediaPaths.map(uri => ({ mime_type: 'image/png', uri })),
  }])
  const nativeAbsEvents = await loadTranscriptEvents('native-abs-media', 'native-abs-media', base)
  const nativeMsg = nativeAbsEvents.find(row => row.event.type === 'user/message')?.event.data as { content: Array<{ type: string }> }
  expect(nativeMsg.content.filter(p => p.type === 'image')).toHaveLength(6)
})

it('restores truncated native records from the full companion without losing later messages', async () => {
  const full = { type: 'PLANNER_RESPONSE', step_index: 2, created_at: createdAt,
    content: 'Complete answer '.repeat(1000), thinking: 'Complete reasoning',
    tool_calls: [{ name: 'shell', args: { command: 'printf complete' }, result: 'complete output', status: 'SUCCESS' }] }
  await writeTranscript('conversation', [
    { type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'Read history' },
    { ...full, content: 'Complete…', tool_calls: [], truncated_fields: ['content', 'tool_calls'] },
    { type: 'PLANNER_RESPONSE', step_index: 3, created_at: createdAt, content: 'Newer than full companion' },
  ])
  const path = join(base, 'conversation', '.system_generated', 'logs', 'transcript_full.jsonl')
  await writeFile(path, JSON.stringify(full) + '\n')
  const events = await loadTranscriptEvents('conversation', 'remote', base)
  const messages = events.filter(row => row.event.type === 'assistant/message').map(row => row.event.data)
  expect(messages).toMatchObject([
    { message: { content: [{ type: 'reasoning', text: full.thinking }, { type: 'text', text: full.content },
      { type: 'tool-call', id: '2:shell', name: 'shell', arguments: '{"command":"printf complete"}' }] } },
    { message: { content: [{ type: 'text', text: 'Newer than full companion' }] } },
  ])
  expect(events.find(row => row.event.type === 'tool/result')?.event.data).toMatchObject({
    message: { content: [{ content: [{ text: 'complete output' }] }] },
  })
  for (const wrong of [{ ...full, step_index: 7 }, { ...full, type: 'USER_INPUT' },
    { ...full, created_at: '2026-10-08T00:00:00Z' }, { ...full, truncated_fields: ['content'] },
    { ...full, content: undefined }]) {
    await writeFile(path, JSON.stringify(wrong) + '\n')
    await expect(loadTranscriptEvents('conversation', 'remote', base)).rejects.toMatchObject({ code: 'HISTORY_INCOMPLETE' })
  }
  await writeFile(path, JSON.stringify(full) + '\n{unfinished')
  expect(await loadTranscriptEvents('conversation', 'remote', base)).toEqual(events)
  await truncate(path, MAX_AGENT_ACP_TRANSFER_BYTES + 1)
  const fallbackEvents = await loadTranscriptEvents('conversation', 'remote', base)
  const fallbackMessages = fallbackEvents.filter(row => row.event.type === 'assistant/message').map(row => row.event.data)
  expect(fallbackMessages).toMatchObject([
    { message: { content: [{ type: 'reasoning', text: full.thinking }, { type: 'text', text: 'Complete…' }] } },
    { message: { content: [{ type: 'text', text: 'Newer than full companion' }] } },
  ])
})

it('does not follow a full transcript symlink outside the native conversation', async () => {
  await writeTranscript('conversation', [{ type: 'PLANNER_RESPONSE', step_index: 1, created_at: createdAt,
    content: 'partial', truncated_fields: ['content'] }])
  const outside = join(base, 'outside.jsonl')
  await writeFile(outside, JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 1, created_at: createdAt, content: 'outside' }))
  await symlink(outside, join(base, 'conversation', '.system_generated', 'logs', 'transcript_full.jsonl'))
  await expect(loadTranscriptEvents('conversation', 'remote', base)).rejects.toMatchObject({ code: 'HISTORY_INCOMPLETE' })
})

function traceFileReads() {
  const reads: Array<{ path: string; start: number; length: number }> = []
  const open = fs.open.bind(fs)
  const opens = vi.spyOn(fs, 'open').mockImplementation(async (...args) => {
    const path = String(args[0])
    const handle = await open(...args)
    const read = handle.read.bind(handle)
    vi.spyOn(handle, 'read').mockImplementation(async (...args: Parameters<typeof read>) => {
      const [, , length, position] = args as unknown as [Buffer, number, number, number]
      reads.push({ path, start: position, length })
      return read(...args)
    })
    return handle
  })
  return { reads, opens }
}

it('reuses event identities and reads only validated byte ranges in both JSONL files', async () => {
  const user = { type: 'USER_INPUT', step_index: 0, created_at: createdAt, content: '开始' }
  const planner = { type: 'PLANNER_RESPONSE', step_index: 1, created_at: createdAt, content: '完整' }
  const path = await writeTranscript('incremental', [user, { ...planner, truncated_fields: ['content'] }])
  const fullPath = join(path, '..', 'transcript_full.jsonl')
  await writeFile(fullPath, JSON.stringify(planner) + '\n')
  const { reads, opens } = traceFileReads()
  const load = () => loadTranscriptEvents('incremental', 'session', base)
  const first = await load()
  const initialSizes = new Map(reads.map(read => [read.path, read.length]))
  reads.length = 0
  opens.mockClear()
  const warm = await load()
  expect(opens).not.toHaveBeenCalled()
  expect(warm[0]).not.toBe(first[0])
  expect(warm.every((row, i) => row.event === first[i]!.event)).toBe(true)

  const second = { ...planner, step_index: 2, content: 'later Ω' }
  const compactLine = JSON.stringify({ ...second, content: '…', truncated_fields: ['content'] }) + '\n'
  await appendFile(path, compactLine)
  const partial = await load()
  expect(reads.splice(0)).toEqual([{ path, start: initialSizes.get(path), length: Buffer.byteLength(compactLine) }])
  expect(partial.find(row => row.event.type === 'assistant/message')!.event)
    .toBe(first.find(row => row.event.type === 'assistant/message')!.event)
  expect(JSON.stringify(partial)).toContain('…')

  const fullLine = JSON.stringify(second) + '\n'
  await appendFile(fullPath, fullLine.slice(0, -4))
  expect(await load()).toEqual(partial)
  await appendFile(fullPath, fullLine.slice(-4))
  const complete = await load()
  expect(reads.map(read => [read.path, read.start])).toEqual(Array(2).fill([fullPath, initialSizes.get(fullPath)]))
  expect(JSON.stringify(complete)).toContain('later Ω')
  expect(JSON.stringify(complete)).not.toContain('…')
  expect(complete.slice(0, 5).every((row, i) => row.event === first[i]!.event)).toBe(true)
  const other = await loadTranscriptEvents('incremental', 'other', base)
  expect(JSON.stringify(other)).toContain('other:1')
})

it('recovers partial UTF-8 appends, no-newline records, rotation, truncation and same-size rewrites', async () => {
  const user = (content: string) => ({ type: 'USER_INPUT', step_index: 1, created_at: createdAt, content })
  const path = await writeTranscript('changes', [])
  await writeFile(path, JSON.stringify(user('one')))
  const load = () => loadTranscriptEvents('changes', 's', base)
  await load()
  const { reads } = traceFileReads()
  const start = (await fs.stat(path)).size
  const line = Buffer.from('\n' + JSON.stringify(user('第二')) + '\n')
  const cut = line.indexOf(Buffer.from('二')) + 1
  await appendFile(path, line.subarray(0, cut))
  expect(JSON.stringify(await load())).toContain('one')
  await appendFile(path, line.subarray(cut))
  expect(JSON.stringify(await load())).toContain('第二')
  expect(reads.map(read => read.start)).toEqual([start, start + 1])

  await writeFile(path, JSON.stringify(user('two')))
  expect(JSON.stringify(await load())).toContain('two')
  await writeFile(path, JSON.stringify(user('six')))
  await utimes(path, 1000, 1000)
  expect(JSON.stringify(await load())).toContain('six')
  await appendFile(path, JSON.stringify(user('bad')))
  await expect(load()).rejects.toMatchObject({ code: 'HISTORY_INCOMPLETE' })
  await rename(path, path + '.old')
  await writeFile(path, JSON.stringify(user('replacement')))
  expect(JSON.stringify(await load())).toContain('replacement')
  expect(reads.at(-1)?.start).toBe(0)
})

it('evicts the least recently loaded conversation after 96 entries', async () => {
  const load = (id: string) => loadTranscriptEvents(id, 's', base)
  for (let i = 0; i < 96; i++) {
    await writeTranscript('chat-' + i, [])
    await load('chat-' + i)
  }
  await load('chat-0')
  await writeTranscript('chat-96', [])
  await load('chat-96')
  const open = vi.spyOn(fs, 'open')
  await load('chat-0')
  expect(open).not.toHaveBeenCalled()
  await load('chat-1')
  expect(open).toHaveBeenCalledTimes(1)
})

it('discovers child roles from ordered tool returns, including parents outside the page', async () => {
  const role = 'Frontend & UX Auditor'
  const spawn = (Role: string) => ({ name: 'invoke_subagent', args: { Prompt: 'audit', Role, TypeName: 'reviewer' } })
  const created = (id: string) => ({ type: 'GENERIC', content: 'Created the following subagent:\n{ "conversationId":  "' + id + '" }' })
  const path = await writeTranscript('parent-chat', [
    { type: 'PLANNER_RESPONSE', truncated_fields: ['tool_calls'], tool_calls: [
      { name: 'other' },
      { name: 'invoke_subagent', args: { Role: JSON.stringify(role), TypeName: '"research"', Prompt: '"Audit the frontend...' } },
      spawn('Named child'),
    ] },
    created('unrelated-chat'), { type: 'CHECKPOINT' }, created('child-chat'), created('named-chat'),
    { type: 'PLANNER_RESPONSE', tool_calls: [spawn('Interrupted')] }, { type: 'USER_INPUT' }, created('unrelated-chat'),
  ])
  const { db, dbPath } = createDatabase()
  try {
    const row = db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, 1, ?)')
    for (const [id, title] of [['child-chat', 'Antigravity'], ['named-chat', 'Keep me'], ['unrelated-chat', 'Untitled Session']]) {
      row.run(id!, title!, JSON.stringify([pathToFileURL(base).href]), createdAt)
    }
  } finally { db.close() }
  const discover = () => discoverAntigravitySessions(base, 3, base, dbPath)
  const sessions = await discover()
  expect(sessions.find(s => s.conversationId === 'child-chat')).toMatchObject({ parentNativeId: 'parent-chat', agentRole: role, title: role })
  expect(sessions.find(s => s.conversationId === 'named-chat')).toMatchObject({ parentNativeId: 'parent-chat', agentRole: 'Named child', title: 'Keep me' })
  expect(sessions.find(s => s.conversationId === 'unrelated-chat')).not.toHaveProperty('parentNativeId')
  expect(await discover()).toEqual(sessions)
  await writeFile(path, JSON.stringify({ type: 'SYSTEM' }) + '\n')
  expect((await discover()).every(s => !s.parentNativeId && !s.agentRole)).toBe(true)
})

it('passes stable local history and discovered lineage through the virtual Harness', async () => {
  const { AgentAcpClient } = await import('@dsh-remote/client-core')
  const { AcpVirtualHarness } = await import('../src/acp/virtual-harness.js')
  const path = await writeTranscript('child', [{ type: 'USER_INPUT', step_index: 1, created_at: createdAt, content: 'hello' }])
  let role = 'Frontend & UX Auditor'
  const client = new AgentAcpClient({
    onEvent: () => () => {},
    async rpc<T>(_name: string, input: unknown): Promise<T> {
      const { method } = input as { method: string }
      if (method === 'dsh/workspaceList') return [{ path: base }] as T
      if (method === 'dsh/sessionList') return { items: [
        { conversationId: 'child', title: 'Antigravity', parentNativeId: 'parent', agentRole: role, createdAt: 1, updatedAt: 1 },
      ] } as T
      if (method === 'dsh/sessionHistory') return { events: await loadTranscriptEvents('child', 'acp:child', base) } as T
      if (method === 'dsh/syncKnownRuns') return { synced: 0 } as T
      if (method === 'dsh/executorSnapshot') return { ok: false, brokerAvailable: false } as T
      throw new Error(`Unexpected source method: ${_name} / ${method}`)
    },
  }, [], { directTransfer: true })
  const facade = new AcpVirtualHarness(client, { deviceId: 'host', name: 'Host' }, 'antigravity')
  try {
    expect(await facade.sourceCatalog()).toMatchObject([{ title: role, parentNativeId: 'parent', agentRole: role }])
    const first = await facade.sourceSnapshot('child')
    expect(first.entries[0]?.event.seq).toBe(1)
    expect(first.entries.map(e => e.event.seq)).toEqual(first.entries.map((_, idx) => idx + 1))
    role = 'Second role'
    expect(await facade.sourceCatalog()).toMatchObject([{ title: role, agentRole: role }])
    const warm = await facade.sourceSnapshot('child')
    expect(warm.entries.every((e, i) => e.event === first.entries[i]!.event)).toBe(true)
    await appendFile(path, JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: createdAt, thinking: 'thinking' }) + '\n')
    const live = await facade.sourceSnapshot('child')
    expect(live.entries[2]!.event).toBe(first.entries[2]!.event)
    expect(live.entries.map(e => e.event.seq)).toEqual(live.entries.map((_, idx) => idx + 1))
    expect(JSON.stringify(live.entries)).toContain('thinking')
  } finally { await facade.close() }
})

it('keeps unchanged large transcripts and a 160-session lineage index warm', async () => {
  const planner = { type: 'PLANNER_RESPONSE', created_at: createdAt, content: 'x'.repeat(4096) }
  await writeTranscript('big', Array.from({ length: 1000 }, (_, step_index) => ({ ...planner, step_index })))
  const original = await loadTranscriptEvents('big', 's', base)
  expect(original.length).toBeGreaterThanOrEqual(3000)
  const timings: number[] = []
  for (let i = 0; i < 9; ++i) {
    const start = performance.now()
    const warm = await loadTranscriptEvents('big', 's', base)
    timings.push(performance.now() - start)
    expect(warm[2000]!.event).toBe(original[2000]!.event)
  }
  const brain = join(base, 'catalog')
  for (let i = 0; i < 160; ++i) {
    const dir = join(brain, 'session-' + i, '.system_generated/logs')
    await mkdir(dir, { recursive: true })
    const spawn = [{ type: 'PLANNER_RESPONSE', tool_calls: [{ name: 'invoke_subagent', args: { Role: 'Reviewer' } }] },
      { type: 'GENERIC', content: 'Created the following subagent:\n{"conversationId":"session-1"}' }]
    const content = i === 0 ? spawn.map(row => JSON.stringify(row)).join('\n') : '{"type":"SYSTEM"}'
    await writeFile(join(dir, 'transcript.jsonl'), content + '\n')
  }
  const discover = () => discoverAntigravitySessions('', 160, brain, join(base, 'missing.db'))
  const start = performance.now()
  const cold = await discover()
  const coldMs = performance.now() - start
  expect(cold).toHaveLength(160)
  expect(cold.find(s => s.conversationId === 'session-1')).toMatchObject({ parentNativeId: 'session-0', title: 'Reviewer' })
  const warmTimings: number[] = []
  for (let i = 0; i < 9; ++i) {
    const now = performance.now()
    const warm = await discover()
    warmTimings.push(performance.now() - now)
    expect(warm).toEqual(cold)
  }
  const median = (samples: number[]) => samples.sort((a, b) => a - b)[4]!.toFixed(2)
  console.info(`Transcript warm median ${median(timings)} ms, 160-session discovery cold ${coldMs.toFixed(2)} ms / warm median ${median(warmTimings)} ms`)
})

it('replays a live planner batch when returns settle and an older full record is corrected', async () => {
  const planner = { type: 'PLANNER_RESPONSE', step_index: 1, created_at: createdAt,
    tool_calls: [{ name: 'first', args: {} }, { name: 'second', args: {} }] }
  const returned = { type: 'GENERIC', step_index: 2, created_at: createdAt, content: 'old result' }
  const path = await writeTranscript('batch', [planner])
  const full = join(path, '..', 'transcript_full.jsonl')
  const load = () => loadTranscriptEvents('batch', 's', base)
  const first = await load()
  await writeFile(full, JSON.stringify(returned) + '\n')
  await appendFile(path, JSON.stringify({ ...returned, content: 'old…', truncated_fields: ['content'] }) + '\n')
  const live = await load()
  expect(live.find(e => e.event.type === 'assistant/message')!.event).toBe(first.find(e => e.event.type === 'assistant/message')!.event)
  expect(live.filter(e => e.event.type === 'tool/call').map(e => e.event.data)).toMatchObject([{ status: 'finished' }, { status: 'pending' }])
  await appendFile(path, JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: createdAt, content: 'next step' }) + '\n')
  const settled = await load()
  expect(settled.filter(e => e.event.type === 'tool/call').map(e => e.event.data)).toMatchObject([{ status: 'finished' }, { status: 'failed' }])
  await appendFile(full, JSON.stringify({ ...returned, content: 'corrected result' }) + '\n')
  const revised = await load()
  expect(revised[0]!.event).toBe(first[0]!.event)
  expect(JSON.stringify(revised)).toContain('corrected result')
  expect(JSON.stringify(revised)).not.toContain('old result')
})

it('settles an externally cancelled unanswered user turn immediately when conversation_summaries.db reports IDLE (including WAL updates)', async () => {
  const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
  const brain = join(base, 'brain')
  const dbPath = join(base, 'conversation_summaries.db')
  const logs = join(brain, 'external', '.system_generated', 'logs')
  await mkdir(logs, { recursive: true })
  const now = Date.now()
  const stamp = new Date(now).toISOString()
  await writeFile(join(logs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 10, created_at: stamp, content: '<USER_REQUEST>\n需要\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 11, created_at: stamp, content: '[Notice] server restart' }),
  ].join('\n') + '\n')

  const db = new DatabaseSync(dbPath)
  try {
    db.exec('PRAGMA journal_mode=WAL;')
    db.exec('CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT, status TEXT, not_fully_idle INTEGER)')
    // Stale IDLE row (step_count <= last step_index 11) must NOT prematurely settle the turn.
    db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run('external', 'Test', '[]', 10, stamp, 'CASCADE_RUN_STATUS_IDLE', 0)

    const facade = externalTranscript('antigravity', id => loadTranscriptEvents('external', id, brain))
    try {
      const stale = await facade.sourceSnapshot('external')
      expect(stale.running).toBe(true)
      expect(stale.steerSupported).toBe(false)

      // Update to RUNNING with current step_count 12 -> still running.
      db.prepare('UPDATE conversation_summaries SET step_count = ?, status = ?, not_fully_idle = ? WHERE conversation_id = ?')
        .run(12, 'CASCADE_RUN_STATUS_RUNNING', 1, 'external')
      const running = await facade.sourceSnapshot('external')
      expect(running.running).toBe(true)

      // External CLI cancels before any PLANNER_RESPONSE -> WAL updates status to IDLE without modifying transcript.jsonl.
      db.prepare('UPDATE conversation_summaries SET status = ?, not_fully_idle = ? WHERE conversation_id = ?')
        .run('CASCADE_RUN_STATUS_IDLE', 0, 'external')
      const settled = await facade.sourceSnapshot('external')
      expect(settled.running).toBe(false)
      expect(settled.steerSupported).toBe(true)
      expect(settled.entries.at(-1)?.event).toMatchObject({
        type: 'turn/end',
        data: { reason: { kind: 'aborted', reason: { kind: 'system' } } },
      })
      expect(settled.entries[2]!.event).toBe(running.entries[2]!.event)

      // Trailing SYSTEM_MESSAGE whose step_index == DB step_count must NOT mask IDLE status.
      await writeFile(join(logs, 'transcript.jsonl'), [
        JSON.stringify({ type: 'USER_INPUT', step_index: 1002, created_at: stamp, content: '<USER_REQUEST>\nWhy is it large?\n</USER_REQUEST>' }),
        JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 1003, created_at: stamp, content: '<SYSTEM_MESSAGE>reminder</SYSTEM_MESSAGE>' }),
      ].join('\n') + '\n')
      db.prepare('UPDATE conversation_summaries SET step_count = ?, status = ?, not_fully_idle = ? WHERE conversation_id = ?')
        .run(1003, 'CASCADE_RUN_STATUS_IDLE', 0, 'external')
      const trailingSysSettled = await facade.sourceSnapshot('external')
      expect(trailingSysSettled.running).toBe(false)
      expect(trailingSysSettled.entries.at(-1)?.event).toMatchObject({
        type: 'turn/end',
        data: { reason: { kind: 'aborted', reason: { kind: 'system' } } },
      })
    } finally {
      await facade.close()
    }
  } finally {
    db.close()
  }
})

it('reports ERROR_MESSAGE retries via llm/retry and ends failed turns with reason kind error instead of completed', async () => {
  const brain = join(base, 'brain-err')
  const logs = join(brain, 'err-conv', '.system_generated', 'logs')
  await mkdir(logs, { recursive: true })
  const t0 = new Date(Date.now() - 120_000).toISOString()
  const t1 = new Date(Date.now() - 119_000).toISOString()
  const t2 = new Date(Date.now() - 100_000).toISOString()
  const t3 = new Date(Date.now() - 90_000).toISOString()
  const t4 = new Date(Date.now() - 88_000).toISOString()
  await writeFile(join(logs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: t0, content: '<USER_REQUEST>\nhello\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'ERROR_MESSAGE', step_index: 2, status: 'DONE', created_at: t1, error: 'API error (attempt 1): Post "https://oauth2.googleapis.com/token": EOF' }),
    JSON.stringify({ type: 'ERROR_MESSAGE', step_index: 3, status: 'DONE', created_at: t2, error: 'API error (attempt 2): Post "https://oauth2.googleapis.com/token": EOF' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 4, created_at: t3, content: '<USER_REQUEST>\nretry ok\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'ERROR_MESSAGE', step_index: 5, status: 'DONE', created_at: t3, error: 'API error (attempt 1): temporary blip' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 6, status: 'DONE', created_at: t4, content: 'Recovered!' }),
  ].join('\n') + '\n')

  const events = (await loadTranscriptEvents('err-conv', 'err-conv', brain)).map(e => e.event)
  const retries = events.filter(e => e.type === 'llm/retry')
  expect(retries.length).toBe(3)
  expect(retries[0]!.data).toMatchObject({ turn: 1, retry: 1, failure: { code: 'PROVIDER_ERROR', message: expect.stringContaining('EOF') } })
  expect(retries[1]!.data).toMatchObject({ turn: 1, retry: 2 })

  const turnEnds = events.filter(e => e.type === 'turn/end')
  expect(turnEnds.length).toBe(2)
  expect(turnEnds[0]!.data).toMatchObject({
    turn: 1,
    reason: {
      kind: 'error',
      error: { code: 'PROVIDER_ERROR', message: 'API error (attempt 2): Post "https://oauth2.googleapis.com/token": EOF' },
    },
  })
  expect(turnEnds[0]!.time).toBe(Date.parse(t2))
  // Turn 2 recovered with PLANNER_RESPONSE -> ends with completed
  expect(turnEnds[1]!.data).toMatchObject({ turn: 2, reason: { kind: 'completed' } })
})

it('respects not_fully_idle=1 and classifies server-restart background interruption as interrupted instead of completed', async () => {
  const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
  const brain = join(base, 'brain-bg-wait')
  const dbPath = join(base, 'conversation_summaries.db')
  const logs = join(brain, 'bg-conv', '.system_generated', 'logs')
  await mkdir(logs, { recursive: true })
  const t0 = new Date(Date.now() - 60_000).toISOString()
  const t1 = new Date(Date.now() - 55_000).toISOString()
  const t2 = new Date(Date.now() - 50_000).toISOString()
  const t3 = new Date(Date.now() - 45_000).toISOString()

  // Turn waiting on a subagent + daemon command (daemon excluded from wait)
  await writeFile(join(logs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: t0, content: '<USER_REQUEST>\nDelegate work\n</USER_REQUEST>' }),
    JSON.stringify({
      type: 'PLANNER_RESPONSE',
      step_index: 2,
      created_at: t1,
      content: 'Delegating to subagent and starting daemon',
      tool_calls: [
        { name: 'invoke_subagent', args: { Role: 'Auditor', TypeName: 'research', Prompt: 'audit' } },
        { name: 'run_command', args: { CommandLine: 'npm run dev', IsDaemon: true } },
      ],
    }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: t1, content: 'Created the following subagent:\n{"conversationId":"sub-1111"}' }),
    JSON.stringify({ type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: bg-conv/task-daemon\nTask Description: dev server' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 5, created_at: t2, content: '等待子代理完成后继续。' }),
  ].join('\n') + '\n')

  const db = new DatabaseSync(dbPath)
  try {
    db.exec('PRAGMA journal_mode=WAL;')
    db.exec('CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT, status TEXT, not_fully_idle INTEGER)')
    // DB reports IDLE status but not_fully_idle = 1 -> turn MUST remain open (not falsely completed!)
    db.prepare('INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run('bg-conv', 'BG Test', '[]', 6, t2, 'CASCADE_RUN_STATUS_IDLE', 1)

    const waitingEvents = (await loadTranscriptEvents('bg-conv', 'bg-conv', brain)).map(e => e.event)
    expect(waitingEvents.filter(e => e.type === 'turn/end')).toHaveLength(0)

    // Now simulate engine restart killing the subagent and clearing not_fully_idle=0
    await appendFile(join(logs, 'transcript.jsonl'), JSON.stringify({
      type: 'SYSTEM_MESSAGE',
      step_index: 6,
      created_at: t3,
      content: '[Notice] All your subagents and background tasks have been stopped due to a server restart.',
    }) + '\n')
    db.prepare('UPDATE conversation_summaries SET step_count = ?, status = ?, not_fully_idle = ? WHERE conversation_id = ?')
      .run(7, 'CASCADE_RUN_STATUS_IDLE', 0, 'bg-conv')

    const interruptedEvents = (await loadTranscriptEvents('bg-conv', 'bg-conv', brain)).map(e => e.event)
    const turnEnds = interruptedEvents.filter(e => e.type === 'turn/end')
    expect(turnEnds).toHaveLength(1)
    expect(turnEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })
  } finally {
    db.close()
  }
})

it('handles cross-turn late background cancellations, parallel daemon/normal tool batches, subagent interim progress, and non-zero exits accurately', async () => {
  const brain = join(base, 'brain-bg-edge')
  const logs = join(brain, 'edge-conv', '.system_generated', 'logs')
  await mkdir(logs, { recursive: true })
  const t0 = '2026-11-30T11:50:00.000Z'
  const t1 = '2026-11-30T11:51:00.000Z'
  const t2 = '2026-11-30T11:52:00.000Z'
  const tCancel = '2026-11-30T11:58:04.000Z'
  const tNextUser = '2026-11-30T11:59:00.000Z'
  const tNextDone = '2026-11-30T12:00:00.000Z'

  // Turn 1 launches parallel [normal run_command, daemon run_command, invoke_subagent].
  // The normal task must NOT inherit IsDaemon=true from the sibling daemon tool_call!
  // Subagent interim progress ("20% in progress") must NOT mark it completed!
  // Then Turn 2 USER_INPUT arrives, followed by a late cancellation message for Turn 1's task with embedded timestamp.
  await writeFile(join(logs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: t0, content: '<USER_REQUEST>\nRun tests and daemon\n</USER_REQUEST>' }),
    JSON.stringify({
      type: 'PLANNER_RESPONSE',
      step_index: 2,
      created_at: t1,
      content: 'Starting parallel jobs',
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'npm test', toolSummary: 'Unit test run' } },
        { name: 'run_command', args: { CommandLine: 'npm run dev', IsDaemon: true, toolSummary: 'Dev server' } },
        { name: 'invoke_subagent', args: { Role: 'Code Auditor', TypeName: 'research', Prompt: 'audit' } },
      ],
    }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: edge-conv/task-normal\nTask Description: Unit test run' }),
    JSON.stringify({ type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: edge-conv/task-daemon\nTask Description: Dev server' }),
    JSON.stringify({ type: 'GENERIC', step_index: 5, created_at: t1, content: 'Created the following subagent:\n{"conversationId":"11111111-2222-3333-4444-555555555555"}' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 6, created_at: t2, content: '[Message] id=m1 sender=11111111-2222-3333-4444-555555555555 timestamp=2026-11-30T11:52:00Z\nStatus update: 20% in progress, still scanning files.' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 7, created_at: t2, content: '等待测试和子代理完成后继续。' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 8, created_at: tNextUser, content: '<USER_REQUEST>\ncontinue\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 9, created_at: tNextUser, content: `[Message] id=m2 sender=edge-conv/task-normal timestamp=${tCancel} content=Task id "edge-conv/task-normal" was canceled with result:\nCommand killed` }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 10, created_at: tNextDone, content: 'Turn 2 finished cleanly.' }),
  ].join('\n') + '\n')

  const events = (await loadTranscriptEvents('edge-conv', 'edge-conv', brain)).map(e => e.event)
  const turnEnds = events.filter(e => e.type === 'turn/end')
  expect(turnEnds).toHaveLength(2)
  // Turn 1 MUST be classified as interrupted (NOT completed!) with the real embedded cancellation timestamp
  expect(turnEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })
  expect(turnEnds[0]!.time).toBe(Date.parse(tCancel))
  // Turn 2 finishes normally
  expect(turnEnds[1]!.data).toMatchObject({ turn: 2, reason: { kind: 'completed' } })

  // Non-zero exit in background task must be classified as failed (not completed)
  const { scanAntigravityBackgroundWork } = await import('../src/acp/adapters/antigravity/background-tasks.js')
  const failedSummary = scanAntigravityBackgroundWork([
    { type: 'USER_INPUT', step_index: 1, created_at: t0, content: 'run' },
    { type: 'PLANNER_RESPONSE', step_index: 2, created_at: t1, tool_calls: [{ name: 'run_command', args: { CommandLine: 'false' } }] },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/task-fail\nTask Description: failing cmd' },
    { type: 'SYSTEM_MESSAGE', step_index: 4, created_at: t2, content: 'Task id "c/task-fail" finished with result:\nCommand exited with code 1\nError: boom' },
  ])
  expect(failedSummary.items.get('task-fail')).toMatchObject({ status: 'failed', reason: 'task_failed' })

  // Adversarial tracker matrix (all 6 counterexamples):
  const u1 = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee'
  const u2 = '11111111-2222-3333-4444-666666666666'
  const u3 = '22222222-3333-4444-5555-777777777777'
  const matrix = scanAntigravityBackgroundWork([
    // 1) User quoting a background task launch line MUST NOT create a fake task
    { type: 'USER_INPUT', step_index: 1, created_at: t0, content: 'Why did I see:\nTool is running as a background task with task id: c/fake-quote\nTask Description: quoted' },
    // 2) Parallel normal alpha + daemon beta returning OUT OF ORDER (beta first, then alpha)
    {
      type: 'PLANNER_RESPONSE',
      step_index: 2,
      created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'alpha', toolSummary: 'alpha job' } },
        { name: 'run_command', args: { CommandLine: 'beta', IsDaemon: true, toolSummary: 'beta daemon' } },
        { name: 'invoke_subagent', args: { Role: 'Sub1' } },
        { name: 'invoke_subagent', args: { Role: 'Sub2' } },
        { name: 'invoke_subagent', args: { Role: 'Sub3' } },
      ],
    },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/t-beta\nTask Description: beta' },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: c/t-alpha\nTask Description: alpha' },
    { type: 'GENERIC', step_index: 5, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u1}"}` },
    { type: 'GENERIC', step_index: 6, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u2}"}` },
    { type: 'GENERIC', step_index: 7, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u3}"}` },
    // 3) Valid UUID subagent sending "20%" -> MUST remain running
    { type: 'SYSTEM_MESSAGE', step_index: 8, created_at: t2, content: `[Message] sender=${u1} timestamp=${t2} content=20%` },
    // 4) Valid UUID subagent sending Chinese progress or "phase one done, still running" -> MUST remain running
    { type: 'SYSTEM_MESSAGE', step_index: 9, created_at: t2, content: `[Message] sender=${u2} timestamp=${t2} content=正在读取日志; phase one done, still running` },
    // 5) Valid UUID subagent sending "failed" -> MUST be failed (NOT completed)
    { type: 'SYSTEM_MESSAGE', step_index: 10, created_at: t2, content: `[Message] sender=${u3} timestamp=${t2} content=Task failed with fatal error` },
    // 6) manage_task kill returning permission denied -> t-alpha MUST stay running (NOT canceled)
    { type: 'PLANNER_RESPONSE', step_index: 11, created_at: t2, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'c/t-alpha' } }] },
    { type: 'GENERIC', step_index: 12, created_at: t2, content: 'Error: permission denied killing c/t-alpha' },
  ])
  expect(matrix.items.has('fake-quote')).toBe(false)
  expect(matrix.items.get('t-beta')).toMatchObject({ isDaemon: true, status: 'running' })
  expect(matrix.items.get('t-alpha')).toMatchObject({ isDaemon: false, status: 'running' })
  expect(matrix.items.get(`subagent:${u1}`)).toMatchObject({ status: 'running' })
  expect(matrix.items.get(`subagent:${u2}`)).toMatchObject({ status: 'running' })
  expect(matrix.items.get(`subagent:${u3}`)).toMatchObject({ status: 'failed', reason: 'task_failed' })

  // Round 3 adversarial counterexamples:
  const u4 = '33333333-4444-5555-6666-888888888888'
  const u5 = '44444444-5555-6666-7777-999999999999'
  const matrix2 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE',
      step_index: 1,
      created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'worker-a', toolSummary: 'worker-a' } },
        { name: 'invoke_subagent', args: { Role: 'Sub4' } },
        { name: 'invoke_subagent', args: { Role: 'Sub5' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: 'Tool is running as a background task with task id: c/t-wa\nTask Description: worker-a' },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u4}"}` },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u5}"}` },
    // Subagent asking for input -> MUST remain running (NOT completed)
    { type: 'SYSTEM_MESSAGE', step_index: 5, created_at: t2, content: `[Message] sender=${u4} timestamp=${t2} content=I need your input before editing prod` },
    // Negated failure + progress -> MUST remain running (NOT failed)
    { type: 'SYSTEM_MESSAGE', step_index: 6, created_at: t2, content: `[Message] sender=${u5} timestamp=${t2} content=No tests failed, still running` },
    // Same batch view_file + manage_task kill: view_file returns OK first, then kill returns permission denied -> t-wa MUST remain running!
    {
      type: 'PLANNER_RESPONSE',
      step_index: 7,
      created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/a.txt' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/t-wa' } },
      ],
    },
    { type: 'GENERIC', step_index: 8, created_at: t2, content: 'File content of /tmp/a.txt: ok' },
    { type: 'GENERIC', step_index: 9, created_at: t2, content: 'Error: permission denied killing c/t-wa' },
  ])
  expect(matrix2.items.get(`subagent:${u4}`)).toMatchObject({ status: 'running' })
  expect(matrix2.items.get(`subagent:${u5}`)).toMatchObject({ status: 'running' })
  expect(matrix2.items.get('t-wa')).toMatchObject({ status: 'running' })

  // Cold vs warm incremental replay equivalence when a late completion arrives in Turn 2 for a Turn 1 task:
  const cwLogs = join(brain, 'cw-conv', '.system_generated', 'logs')
  await mkdir(cwLogs, { recursive: true })
  const cwInitial = [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: t0, content: '<USER_REQUEST>\nstart bg\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: t1, tool_calls: [{ name: 'run_command', args: { CommandLine: 'long-job' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: cw-conv/job-1\nTask Description: long-job' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2, content: 'waiting' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 5, created_at: tNextUser, content: '<USER_REQUEST>\nping\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 6, created_at: tNextUser, content: 'pong' }),
  ].join('\n') + '\n'
  await writeFile(join(cwLogs, 'transcript.jsonl'), cwInitial)
  const warmBefore = (await loadTranscriptEvents('cw-conv', 'cw-conv', brain)).map(e => e.event)
  expect(warmBefore.filter(e => e.type === 'turn/end')[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })

  // Append late completion for Turn 1's job-1 -> warm incremental replay MUST match cold replay identically!
  await appendFile(join(cwLogs, 'transcript.jsonl'), JSON.stringify({
    type: 'SYSTEM_MESSAGE', step_index: 7, created_at: tNextDone,
    content: `[Message] sender=cw-conv/job-1 timestamp=${tNextDone} content=Task id "cw-conv/job-1" finished with result:\nCommand exited with code 0`,
  }) + '\n')
  const warmAfter = (await loadTranscriptEvents('cw-conv', 'cw-conv', brain)).map(e => e.event)
  const coldAfter = (await loadTranscriptEvents('cw-conv', 'cw-conv-cold', brain)).map(e => e.event)
  expect(warmAfter.filter(e => e.type === 'turn/end').map(e => e.data)).toEqual(
    coldAfter.filter(e => e.type === 'turn/end').map(e => e.data),
  )
  expect(warmAfter.filter(e => e.type === 'turn/end')[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })

  // Round 5 counterexamples from Astra Round 4:
  // 1) Subagent asking a question ("Which configuration should I use?") -> stays running
  // 2) Same-batch view_file whose body mentions "previous log entry for job-1" + manage_task kill job-1 returning permission denied -> job-1 stays running!
  const u6 = '66666666-6666-4666-8666-666666666666'
  const matrix3 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'invoke_subagent', args: { Role: 'Config Advisor' } },
        { name: 'run_command', args: { CommandLine: 'long-worker' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u6}"}` },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/job-1\nTask Description: long-worker' },
    { type: 'SYSTEM_MESSAGE', step_index: 4, created_at: t2, content: `[Message] sender=${u6} timestamp=${t2} content=Which configuration should I use?` },
    {
      type: 'PLANNER_RESPONSE', step_index: 5, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/notes.log' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/job-1' } },
      ],
    },
    { type: 'GENERIC', step_index: 6, created_at: t2, content: 'previous log entry for job-1: line 1' },
    { type: 'GENERIC', step_index: 7, created_at: t2, content: 'Error: permission denied killing c/job-1' },
  ])
  expect(matrix3.items.get(`subagent:${u6}`)).toMatchObject({ status: 'running' })
  expect(matrix3.items.get('job-1')).toMatchObject({ status: 'running' })

  // 3) Cold vs warm equivalence when Turn 3 appends "No background tasks are currently running." settling a Turn 1 task:
  const cwEmptyLogs = join(brain, 'cw-empty', '.system_generated', 'logs')
  await mkdir(cwEmptyLogs, { recursive: true })
  await writeFile(join(cwEmptyLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: t0, content: '<USER_REQUEST>\nstart bg\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: t1, tool_calls: [{ name: 'run_command', args: { CommandLine: 'job-e' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: cw-empty/job-e\nTask Description: job-e' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2, content: 'waiting' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 5, created_at: tNextUser, content: '<USER_REQUEST>\nt2\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 6, created_at: tNextUser, content: 'ok' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 7, created_at: tNextDone, content: '<USER_REQUEST>\nt3\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 8, created_at: tNextDone, tool_calls: [{ name: 'manage_task', args: { Action: 'list' } }] }),
  ].join('\n') + '\n')
  const warmEmptyBefore = (await loadTranscriptEvents('cw-empty', 'cw-empty', brain)).map(e => e.event)
  expect(warmEmptyBefore.filter(e => e.type === 'turn/end')[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })
  await appendFile(join(cwEmptyLogs, 'transcript.jsonl'), JSON.stringify({
    type: 'GENERIC', step_index: 9, created_at: tNextDone, content: 'No background tasks are currently running.',
  }) + '\n')
  const warmEmptyAfter = (await loadTranscriptEvents('cw-empty', 'cw-empty', brain)).map(e => e.event)
  const coldEmptyAfter = (await loadTranscriptEvents('cw-empty', 'cw-empty-cold', brain)).map(e => e.event)
  expect(warmEmptyAfter.filter(e => e.type === 'turn/end').map(e => e.data)).toEqual(
    coldEmptyAfter.filter(e => e.type === 'turn/end').map(e => e.data),
  )
  expect(warmEmptyAfter.filter(e => e.type === 'turn/end')[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })

  // Round 6 counterexamples from Astra Round 5:
  // 1) Waiting statements ("Waiting on approval from Chris." / "我在等审批结果。") -> keep subagent running
  // 2) Reversed tool return order (kill permission denied FIRST, then view_file ok) -> job-rev stays running!
  const u7 = '77777777-7777-4777-8777-777777777777'
  const u8 = '88888888-8888-4888-8888-888888888888'
  const matrix4 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'invoke_subagent', args: { Role: 'Approver EN' } },
        { name: 'invoke_subagent', args: { Role: 'Approver ZH' } },
        { name: 'run_command', args: { CommandLine: 'rev-worker' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u7}"}` },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u8}"}` },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: c/job-rev\nTask Description: rev-worker' },
    { type: 'SYSTEM_MESSAGE', step_index: 5, created_at: t2, content: `[Message] sender=${u7} timestamp=${t2} content=Waiting on approval from Chris.` },
    { type: 'SYSTEM_MESSAGE', step_index: 6, created_at: t2, content: `[Message] sender=${u8} timestamp=${t2} content=我在等审批结果。` },
    {
      type: 'PLANNER_RESPONSE', step_index: 7, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/ok.txt' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/job-rev' } },
      ],
    },
    // Reversed return order: kill error returns FIRST, view_file ok returns SECOND!
    { type: 'GENERIC', step_index: 8, created_at: t2, content: 'Error: permission denied killing c/job-rev' },
    { type: 'GENERIC', step_index: 9, created_at: t2, content: 'File content of /tmp/ok.txt: ok' },
  ])
  expect(matrix4.items.get(`subagent:${u7}`)).toMatchObject({ status: 'running' })
  expect(matrix4.items.get(`subagent:${u8}`)).toMatchObject({ status: 'running' })
  expect(matrix4.items.get('job-rev')).toMatchObject({ status: 'running' })

  // 3) Cross-turn kill cold/warm equivalence including EXACT event.time!
  const cwKillLogs = join(brain, 'cw-kill', '.system_generated', 'logs')
  await mkdir(cwKillLogs, { recursive: true })
  await writeFile(join(cwKillLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: t0, content: '<USER_REQUEST>\nstart\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: t1, tool_calls: [{ name: 'run_command', args: { CommandLine: 'kill-me' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: cw-kill/k1\nTask Description: kill-me' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2, content: 'waiting' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 5, created_at: tNextUser, content: '<USER_REQUEST>\nt2\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 6, created_at: tNextUser, content: 'ok' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 7, created_at: tNextDone, content: '<USER_REQUEST>\nkill it\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 8, created_at: tNextDone, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'cw-kill/k1' } }] }),
  ].join('\n') + '\n')
  await loadTranscriptEvents('cw-kill', 'cw-kill', brain)
  await appendFile(join(cwKillLogs, 'transcript.jsonl'), JSON.stringify({
    type: 'GENERIC', step_index: 9, created_at: tNextDone, content: 'Killed task cw-kill/k1',
  }) + '\n')
  const warmKill = (await loadTranscriptEvents('cw-kill', 'cw-kill', brain)).map(e => e.event)
  const coldKill = (await loadTranscriptEvents('cw-kill', 'cw-kill-cold', brain)).map(e => e.event)
  expect(warmKill.filter(e => e.type === 'turn/end').map(e => ({ time: e.time, data: e.data }))).toEqual(
    coldKill.filter(e => e.type === 'turn/end').map(e => ({ time: e.time, data: e.data })),
  )

  // Round 8: progress-only statements ("still compiling", "cannot continue until") stay running,
  // while explicit non-negated failure ("failed while waiting for approval") transitions to failed.
  const u9 = '99999999-9999-4999-8999-999999999999'
  const u10 = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
  const u11 = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb'
  const matrix5 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'invoke_subagent', args: { Role: 'Compiler' } },
        { name: 'invoke_subagent', args: { Role: 'Blocked Reviewer' } },
        { name: 'invoke_subagent', args: { Role: 'Failing Deployer' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u9}"}` },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u10}"}` },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u11}"}` },
    { type: 'SYSTEM_MESSAGE', step_index: 5, created_at: t2, content: `[Message] sender=${u9} timestamp=${t2} content=The build is still compiling.` },
    { type: 'SYSTEM_MESSAGE', step_index: 6, created_at: t2, content: `[Message] sender=${u10} timestamp=${t2} content=Cannot continue until Chris approves.` },
    { type: 'SYSTEM_MESSAGE', step_index: 7, created_at: t2, content: `[Message] sender=${u11} timestamp=${t2} content=The operation failed while waiting for approval.` },
  ])
  expect(matrix5.items.get(`subagent:${u9}`)).toMatchObject({ status: 'running' })
  expect(matrix5.items.get(`subagent:${u10}`)).toMatchObject({ status: 'running' })
  expect(matrix5.items.get(`subagent:${u11}`)).toMatchObject({ status: 'failed' })

  // Round 9: Astra Round 8 counterexamples:
  // (a) Out-of-order kill Permission denied (no ID) before view_file -> job-o1 stays running
  // (b) view_file returning "File: previously killed job-o2" before kill Permission denied -> job-o2 stays running
  // (c) view_file quoting "No background tasks are currently running." & "Manual: Tool is running..." -> job-o1 stays running, fake job NOT created
  // (d) Subagent "Compilation continues in the background." -> running; "No tests failed but the deployment crashed." -> failed
  const u12 = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc'
  const u13 = 'dddddddd-dddd-4ddd-8ddd-dddddddddddd'
  const matrix6 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'o1.sh' } },
        { name: 'run_command', args: { CommandLine: 'o2.sh' } },
        { name: 'invoke_subagent', args: { Role: 'Compiler2' } },
        { name: 'invoke_subagent', args: { Role: 'Deployer2' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: 'Tool is running as a background task with task id: c/job-o1\nTask Description: o1.sh' },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/job-o2\nTask Description: o2.sh' },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u12}"}` },
    { type: 'GENERIC', step_index: 5, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u13}"}` },
    // Batch 1: kill returns bare "Permission denied" FIRST, then view_file returns ok SECOND
    {
      type: 'PLANNER_RESPONSE', step_index: 6, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/a.txt' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/job-o1' } },
      ],
    },
    { type: 'GENERIC', step_index: 7, created_at: t2, content: 'Permission denied' },
    { type: 'GENERIC', step_index: 8, created_at: t2, content: 'File content of /tmp/a.txt: ok' },
    // Batch 2: view_file returns "File: previously killed job-o2" FIRST, then kill returns Permission denied SECOND
    {
      type: 'PLANNER_RESPONSE', step_index: 9, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/b.txt' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/job-o2' } },
      ],
    },
    { type: 'GENERIC', step_index: 10, created_at: t2, content: 'File: previously killed job-o2' },
    { type: 'GENERIC', step_index: 11, created_at: t2, content: 'Permission denied' },
    // Batch 3: view_file quoting docs with empty-list AND fake background task launch
    {
      type: 'PLANNER_RESPONSE', step_index: 12, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/docs/manual.md' } },
      ],
    },
    {
      type: 'GENERIC', step_index: 13, created_at: t2,
      content: 'Manual: Tool is running as a background task with task id: conv/example-job\nNo background tasks are currently running.',
    },
    { type: 'SYSTEM_MESSAGE', step_index: 14, created_at: t2, content: `[Message] sender=${u12} timestamp=${t2} content=Compilation continues in the background.` },
    { type: 'SYSTEM_MESSAGE', step_index: 15, created_at: t2, content: `[Message] sender=${u13} timestamp=${t2} content=No tests failed but the deployment crashed.` },
  ])
  expect(matrix6.items.get('job-o1')).toMatchObject({ status: 'running' })
  expect(matrix6.items.get('job-o2')).toMatchObject({ status: 'running' })
  expect(matrix6.items.get('example-job')).toBeUndefined()
  expect(matrix6.items.get(`subagent:${u12}`)).toMatchObject({ status: 'running' })
  expect(matrix6.items.get(`subagent:${u13}`)).toMatchObject({ status: 'failed' })

  // Round 10: Astra Round 9 counterexamples:
  // (a) view_file returning standalone "No background tasks are currently running." or "File: README\nYou have 0 background task(s)..." -> j1 stays running
  // (b) Batch [view_file, run_command]: view_file returns "Manual: Tool is running as a background task with task id: c/phony" -> phony NOT registered
  // (c) Batch [view_file, manage_task kill]: view_file returns bare "Permission denied" then kill returns "Killed task c/jk1" -> jk1 canceled;
  //     view_file returns bare "OK" then kill returns "Permission denied" -> jk2 stays running
  // (d) Comma-separated subagent failure: "No tests failed, the deployment crashed." -> failed
  const u14 = 'eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee'
  const matrix7 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'j1.sh' } },
        { name: 'run_command', args: { CommandLine: 'jk1.sh' } },
        { name: 'run_command', args: { CommandLine: 'jk2.sh' } },
        { name: 'invoke_subagent', args: { Role: 'DeployerComma' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: 'Tool is running as a background task with task id: c/j1\nTask Description: j1.sh' },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/jk1\nTask Description: jk1.sh' },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: c/jk2\nTask Description: jk2.sh' },
    { type: 'GENERIC', step_index: 5, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u14}"}` },
    // view_file alone returning exact empty-list sentence
    { type: 'PLANNER_RESPONSE', step_index: 6, created_at: t2, tool_calls: [{ name: 'view_file', args: { Path: '/tmp/empty.txt' } }] },
    { type: 'GENERIC', step_index: 7, created_at: t2, content: 'No background tasks are currently running.' },
    // view_file returning File: README + You have 0 background task(s)
    { type: 'PLANNER_RESPONSE', step_index: 8, created_at: t2, tool_calls: [{ name: 'view_file', args: { Path: '/tmp/README.md' } }] },
    { type: 'GENERIC', step_index: 9, created_at: t2, content: 'File: README\nYou have 0 background task(s) currently running:\n[]' },
    // Batch [view_file, run_command]: view_file returns Manual: Tool is running...
    {
      type: 'PLANNER_RESPONSE', step_index: 10, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/manual.md' } },
        { name: 'run_command', args: { CommandLine: 'echo done' } },
      ],
    },
    { type: 'GENERIC', step_index: 11, created_at: t2, content: 'Manual: Tool is running as a background task with task id: c/phony' },
    { type: 'GENERIC', step_index: 12, created_at: t2, content: 'done' },
    // Batch [view_file, kill jk1]: view_file returns explicit file error, then kill succeeds
    {
      type: 'PLANNER_RESPONSE', step_index: 13, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/etc/shadow' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/jk1' } },
      ],
    },
    { type: 'GENERIC', step_index: 14, created_at: t2, content: 'Error reading file: Permission denied' },
    { type: 'GENERIC', step_index: 15, created_at: t2, content: 'Killed task c/jk1' },
    // Batch [view_file, kill jk2]: view_file returns bare OK, then kill gets Permission denied
    {
      type: 'PLANNER_RESPONSE', step_index: 16, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/ok.txt' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/jk2' } },
      ],
    },
    { type: 'GENERIC', step_index: 17, created_at: t2, content: 'OK' },
    { type: 'GENERIC', step_index: 18, created_at: t2, content: 'Permission denied' },
    { type: 'SYSTEM_MESSAGE', step_index: 19, created_at: t2, content: `[Message] sender=${u14} timestamp=${t2} content=No tests failed, the deployment crashed.` },
  ])
  expect(matrix7.items.get('j1')).toMatchObject({ status: 'running' })
  expect(matrix7.items.get('phony')).toBeUndefined()
  expect(matrix7.items.get('jk1')).toMatchObject({ status: 'canceled' })
  expect(matrix7.items.get('jk2')).toMatchObject({ status: 'running' })
  expect(matrix7.items.get(`subagent:${u14}`)).toMatchObject({ status: 'failed' })

  // Round 11: exact token-boundary j1 vs j10, [kill j1, view_file] order, manage_task(Action=status) empty-list, and "halfway through"
  const u15 = 'ffffffff-ffff-4fff-8fff-ffffffffffff'
  const matrix8 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'j1.sh' } },
        { name: 'run_command', args: { CommandLine: 'j10.sh' } },
        { name: 'run_command', args: { CommandLine: 'jk.sh' } },
        { name: 'invoke_subagent', args: { Role: 'Halfway' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: 'Tool is running as a background task with task id: c/j1\nTask Description: j1.sh' },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/j10\nTask Description: j10.sh' },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: c/jk\nTask Description: jk.sh' },
    { type: 'GENERIC', step_index: 5, created_at: t1, content: `Created the following subagent:\n{"conversationId":"${u15}"}` },
    // Parallel kill j1 & j10: j10 killed, j1 permission denied -> j1 MUST stay running, j10 canceled!
    {
      type: 'PLANNER_RESPONSE', step_index: 6, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/j1' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/j10' } },
      ],
    },
    { type: 'GENERIC', step_index: 7, created_at: t2, content: 'Killed task c/j10' },
    { type: 'GENERIC', step_index: 8, created_at: t2, content: 'Permission denied killing c/j1' },
    // [kill jk, view_file]: view_file returns explicit file error first, then kill returns Killed task c/jk -> jk canceled!
    {
      type: 'PLANNER_RESPONSE', step_index: 9, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/jk' } },
        { name: 'view_file', args: { Path: '/etc/shadow' } },
      ],
    },
    { type: 'GENERIC', step_index: 10, created_at: t2, content: 'Error reading file: Permission denied' },
    { type: 'GENERIC', step_index: 11, created_at: t2, content: 'Killed task c/jk' },
    // manage_task(Action=status, TaskId=other) printing empty-list text MUST NOT clear j1!
    {
      type: 'PLANNER_RESPONSE', step_index: 12, created_at: t2,
      tool_calls: [{ name: 'manage_task', args: { Action: 'status', TaskId: 'c/other' } }],
    },
    { type: 'GENERIC', step_index: 13, created_at: t2, content: 'No background tasks are currently running.' },
    { type: 'SYSTEM_MESSAGE', step_index: 14, created_at: t2, content: `[Message] sender=${u15} timestamp=${t2} content=The build is halfway through.` },
  ])
  expect(matrix8.items.get('j1')).toMatchObject({ status: 'running' })
  expect(matrix8.items.get('j10')).toMatchObject({ status: 'canceled' })
  expect(matrix8.items.get('jk')).toMatchObject({ status: 'canceled' })
  expect(matrix8.items.get(`subagent:${u15}`)).toMatchObject({ status: 'running' })

  // Round 12: mixed-batch spoofing ([view_file, run_command] with log URI, [manage_task list, view_file],
  // [view_file, invoke_subagent]), pure [view_file] "Killed task", >500-char exit code 1, and adjacent j(ok)+k(fail)
  const uFake = '12121212-1212-4121-8121-121212121212'
  const matrix9 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'a.sh' } },
        { name: 'run_command', args: { CommandLine: 'b.sh' } },
        { name: 'run_command', args: { CommandLine: 'c.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, created_at: t1, content: 'Tool is running as a background task with task id: c/ja\nTask Description: a.sh' },
    { type: 'GENERIC', step_index: 3, created_at: t1, content: 'Tool is running as a background task with task id: c/jb\nTask Description: b.sh' },
    { type: 'GENERIC', step_index: 4, created_at: t1, content: 'Tool is running as a background task with task id: c/jc\nTask Description: c.sh' },
    // 1. [view_file, run_command]: view_file quotes full background launch including file:// log URI; run_command exits synchronously
    {
      type: 'PLANNER_RESPONSE', step_index: 5, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/docs/example.md' } },
        { name: 'run_command', args: { CommandLine: 'echo done' } },
      ],
    },
    {
      type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2,
      content: 'Tool is running as a background task with task id: c/phony\nTask Description: example\nTask logs are available at: file:///logs/phony.log',
    },
    { type: 'GENERIC', step_index: 7, status: 'DONE', created_at: t2, content: 'done' },
    // 2. [manage_task(list), view_file]: view_file returns empty-list sentence first, list rejected -> ja,jb,jc MUST stay running!
    {
      type: 'PLANNER_RESPONSE', step_index: 8, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'list' } },
        { name: 'view_file', args: { Path: '/tmp/empty.txt' } },
      ],
    },
    { type: 'GENERIC', step_index: 9, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
    { type: 'GENERIC', step_index: 10, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    // 3. [view_file, invoke_subagent]: view_file quotes Created subagent JSON, real invoke_subagent rejected -> no fake subagent!
    {
      type: 'PLANNER_RESPONSE', step_index: 11, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/sub.txt' } },
        { name: 'invoke_subagent', args: { Role: 'Real' } },
      ],
    },
    { type: 'GENERIC', step_index: 12, status: 'DONE', created_at: t2, content: `Created the following subagent:\n{"conversationId":"${uFake}"}` },
    { type: 'GENERIC', step_index: 13, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    // 4. Pure [view_file] returning "Killed task c/ja" with NO kill call -> ja MUST stay running!
    {
      type: 'PLANNER_RESPONSE', step_index: 14, created_at: t2,
      tool_calls: [{ name: 'view_file', args: { Path: '/tmp/killed.txt' } }],
    },
    { type: 'GENERIC', step_index: 15, status: 'DONE', created_at: t2, content: 'Killed task c/ja' },
    // 5. >500 chars between finished header and Command exited with code 1 -> jb MUST be failed!
    {
      type: 'SYSTEM_MESSAGE', step_index: 16, created_at: t2,
      content: `Task id "c/jb" finished with result:\n${'X'.repeat(550)}\nCommand exited with code 1.`,
    },
    // 6. Same SYSTEM_MESSAGE with ja success (code 0) + jc failure (code 1) -> ONLY jc fails, ja completes!
    {
      type: 'SYSTEM_MESSAGE', step_index: 17, created_at: t2,
      content: 'Task id "c/ja" finished with result:\nCommand exited with code 0.\nTask id "c/jc" finished with result:\nCommand exited with code 1.',
    },
  ])
  expect(matrix9.items.get('phony')).toBeUndefined()
  expect(matrix9.items.get(`subagent:${uFake}`)).toBeUndefined()
  expect(matrix9.items.get('ja')).toMatchObject({ status: 'completed', reason: 'completed' })
  expect(matrix9.items.get('jb')).toMatchObject({ status: 'failed', reason: 'task_failed' })
  expect(matrix9.items.get('jc')).toMatchObject({ status: 'failed', reason: 'task_failed' })

  // Round 13: all 5 mixed-batch & failed-kill edge cases
  const uFake2 = '23232323-2323-4232-8232-232323232323'
  const uReal2 = '34343434-3434-4343-8343-343434343434'
  const matrix10 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'keep1.sh' } },
        { name: 'run_command', args: { CommandLine: 'keep2.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/k1\nTask Description: keep1.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/k2\nTask Description: keep2.sh' },
    // 1. [invoke_subagent, view_file]: file spoofs Created subagent first, real invoke_subagent rejected -> NO fake subagent!
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'invoke_subagent', args: { Role: 'Fake' } },
        { name: 'view_file', args: { Path: '/tmp/sub.md' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'DONE', created_at: t2, content: `Created the following subagent:\n{"conversationId":"${uFake2}"}` },
    { type: 'GENERIC', step_index: 6, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    // 2. [view_file, invoke_subagent]: real Created subagent arrives FIRST, then File: README arrives -> real subagent IS registered!
    {
      type: 'PLANNER_RESPONSE', step_index: 7, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/README.md' } },
        { name: 'invoke_subagent', args: { Role: 'Real' } },
      ],
    },
    { type: 'GENERIC', step_index: 8, status: 'DONE', created_at: t2, content: `Created the following subagent:\n{"conversationId":"${uReal2}"}` },
    { type: 'GENERIC', step_index: 9, status: 'DONE', created_at: t2, content: 'File: README\nhello' },
    // 3. [run_command, view_file]: file quotes matching Task Description with status DONE, real cmd exits synchronously -> NO fake phony!
    {
      type: 'PLANNER_RESPONSE', step_index: 10, created_at: t2,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'echo done' } },
        { name: 'view_file', args: { Path: '/tmp/doc.md' } },
      ],
    },
    { type: 'GENERIC', step_index: 11, status: 'DONE', created_at: t2, content: 'Tool is running as a background task with task id: c/phony2\nTask Description: echo done\nTask logs are available at: file:///logs/phony2.log' },
    { type: 'GENERIC', step_index: 12, status: 'DONE', created_at: t2, content: 'done' },
    // 4. [manage_task(list), view_file]: file spoofs "You have 0 background task(s) currently running:\n[]", real list rejected -> k1, k2 STAY running!
    {
      type: 'PLANNER_RESPONSE', step_index: 13, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'list' } },
        { name: 'view_file', args: { Path: '/tmp/list.txt' } },
      ],
    },
    { type: 'GENERIC', step_index: 14, status: 'DONE', created_at: t2, content: 'You have 0 background task(s) currently running:\n[]' },
    { type: 'GENERIC', step_index: 15, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    // 5. [manage_task(kill k1), view_file]: named ERROR "Permission denied killing c/k1", then file says "Killed task c/k1" -> k1 STAYS running!
    {
      type: 'PLANNER_RESPONSE', step_index: 16, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/k1' } },
        { name: 'view_file', args: { Path: '/tmp/killed.txt' } },
      ],
    },
    { type: 'GENERIC', step_index: 17, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/k1' },
    { type: 'GENERIC', step_index: 18, status: 'DONE', created_at: t2, content: 'Killed task c/k1' },
  ])
  expect(matrix10.items.get(`subagent:${uFake2}`)).toBeUndefined()
  expect(matrix10.items.get(`subagent:${uReal2}`)).toMatchObject({ status: 'running' })
  expect(matrix10.items.get('phony2')).toBeUndefined()
  expect(matrix10.items.get('k1')).toMatchObject({ status: 'running' })
  expect(matrix10.items.get('k2')).toMatchObject({ status: 'running' })

  // 6. [view_file, manage_task(list)]: File: README consumes view_file first, then real empty list clears k1 & k2!
  const matrix11 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'a.sh' } },
        { name: 'run_command', args: { CommandLine: 'b.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/m1\nTask Description: a.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/m2\nTask Description: b.sh' },
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/README.md' } },
        { name: 'manage_task', args: { Action: 'list' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'DONE', created_at: t2, content: 'File: README\nhello' },
    { type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
  ])
  expect(matrix11.items.get('m1')).toMatchObject({ status: 'completed' })
  expect(matrix11.items.get('m2')).toMatchObject({ status: 'completed' })

  // Round 14: (1) [view_file, invoke_subagent] real subagent + unrelated view_file ERROR rescued by SYSTEM_MESSAGE progress;
  // (2) [view_file, manage_task(list)] real empty list FIRST then File: README SECOND -> settles m3, m4;
  // (3) [manage_task(kill), view_file] spoofed "Killed task" FIRST then named ERROR "Permission denied killing" SECOND -> stays running!
  const uRescued = '45454545-4545-4454-8454-454545454545'
  const matrix12 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'm3.sh' } },
        { name: 'run_command', args: { CommandLine: 'm4.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/m3\nTask Description: m3.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/m4\nTask Description: m4.sh' },
    // 1. Real subagent created first, view_file fails with Permission denied, then subagent sends progress SYSTEM_MESSAGE
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/etc/shadow' } },
        { name: 'invoke_subagent', args: { Role: 'RescuedWorker' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'DONE', created_at: t2, content: `Created the following subagent:\n{"conversationId":"${uRescued}"}` },
    { type: 'GENERIC', step_index: 6, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    { type: 'SYSTEM_MESSAGE', step_index: 7, created_at: t2, content: `[Message] sender=${uRescued} timestamp=${t2} content=Still working on the analysis.` },
    // 2. [manage_task(kill m3), view_file]: spoofed "Killed task c/m3" FIRST, named ERROR SECOND -> m3 stays running!
    {
      type: 'PLANNER_RESPONSE', step_index: 8, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/m3' } },
        { name: 'view_file', args: { Path: '/tmp/k.txt' } },
      ],
    },
    { type: 'GENERIC', step_index: 9, status: 'DONE', created_at: t2, content: 'Killed task c/m3' },
    { type: 'GENERIC', step_index: 10, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/m3' },
  ])
  expect(matrix12.items.get(`subagent:${uRescued}`)).toMatchObject({ status: 'running', title: 'RescuedWorker' })
  expect(matrix12.items.get('m3')).toMatchObject({ status: 'running' })
  expect(matrix12.items.get('m4')).toMatchObject({ status: 'running' })

  // 3. [view_file, manage_task(list)]: empty list FIRST, File: README SECOND -> settles m5, m6!
  const matrix13 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'm5.sh' } },
        { name: 'run_command', args: { CommandLine: 'm6.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/m5\nTask Description: m5.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/m6\nTask Description: m6.sh' },
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/README.md' } },
        { name: 'manage_task', args: { Action: 'list' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
    { type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2, content: 'File: README\nhello' },
  ])
  expect(matrix13.items.get('m5')).toMatchObject({ status: 'completed' })
  expect(matrix13.items.get('m6')).toMatchObject({ status: 'completed' })

  // Round 15:
  // (1) [view_file, invoke_subagent]: ERROR first, Created subagent second, then SYSTEM_MESSAGE Still working -> subagent rescued!
  // (2) [view_file, manage_task(list)]: ERROR first, file quotes empty list & 0-list second -> j1, j10 STAY running!
  // (3) [manage_task(kill j1), view_file]: unnamed ERROR: Permission denied + file quotes Killed task c/j1 (BOTH orders) -> j1 STAYS running!
  const uRescued2 = '56565656-5656-4565-8565-565656565656'
  const matrix14 = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'r1.sh' } },
        { name: 'run_command', args: { CommandLine: 'r10.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/r1\nTask Description: r1.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/r10\nTask Description: r10.sh' },
    // 1. ERROR first, real Created subagent second, SYSTEM_MESSAGE progress third -> rescued as running!
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/etc/shadow' } },
        { name: 'invoke_subagent', args: { Role: 'RescuedReversed' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    { type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2, content: `Created the following subagent:\n{"conversationId":"${uRescued2}"}` },
    { type: 'SYSTEM_MESSAGE', step_index: 7, created_at: t2, content: `[Message] sender=${uRescued2} timestamp=${t2} content=Still working.` },
    // 2a. [view_file, manage_task(list)]: ERROR first, file quotes plain empty list second -> r1, r10 stay running!
    {
      type: 'PLANNER_RESPONSE', step_index: 8, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/empty.md' } },
        { name: 'manage_task', args: { Action: 'list' } },
      ],
    },
    { type: 'GENERIC', step_index: 9, status: 'ERROR', created_at: t2, content: 'Permission denied listing tasks' },
    { type: 'GENERIC', step_index: 10, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
    // 2b. [view_file, manage_task(list)]: ERROR first, file quotes structured 0-list second -> r1, r10 stay running!
    {
      type: 'PLANNER_RESPONSE', step_index: 11, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/empty2.md' } },
        { name: 'manage_task', args: { Action: 'list' } },
      ],
    },
    { type: 'GENERIC', step_index: 12, status: 'ERROR', created_at: t2, content: 'Permission denied listing tasks' },
    { type: 'GENERIC', step_index: 13, status: 'DONE', created_at: t2, content: 'You have 0 background task(s) currently running:\n[]' },
    // 3a. [manage_task(kill r1), view_file]: unnamed ERROR first, file "Killed task c/r1" second -> r1 stays running!
    {
      type: 'PLANNER_RESPONSE', step_index: 14, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/r1' } },
        { name: 'view_file', args: { Path: '/tmp/k.txt' } },
      ],
    },
    { type: 'GENERIC', step_index: 15, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    { type: 'GENERIC', step_index: 16, status: 'DONE', created_at: t2, content: 'Killed task c/r1' },
    // 3b. [manage_task(kill r1), view_file]: file "Killed task c/r1" first, unnamed ERROR second -> r1 stays running!
    {
      type: 'PLANNER_RESPONSE', step_index: 17, created_at: t2,
      tool_calls: [
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/r1' } },
        { name: 'view_file', args: { Path: '/tmp/k2.txt' } },
      ],
    },
    { type: 'GENERIC', step_index: 18, status: 'DONE', created_at: t2, content: 'Killed task c/r1' },
    { type: 'GENERIC', step_index: 19, status: 'ERROR', created_at: t2, content: 'Permission denied' },
  ])
  expect(matrix14.items.get(`subagent:${uRescued2}`)).toMatchObject({ status: 'running', title: 'RescuedReversed' })
  expect(matrix14.items.get('r1')).toMatchObject({ status: 'running' })
  expect(matrix14.items.get('r10')).toMatchObject({ status: 'running' })

  // Round 16 (Astra R15 counterexamples 4a, 4b-1, 4b-2, 5):
  // (4a) [invoke_subagent, view_file] declaration order + [Permission denied, Created subagent, SYSTEM_MESSAGE Still working] -> rescued!
  // (4b-1) [view_file, manage_task(list)] + [status=ERROR "No such file or directory: task database", "No background tasks..."] -> j1, j10 STAY running!
  // (4b-2) [view_file, run_command, manage_task(list)] + ["File: README", "0 tests failed", "No background tasks..."] -> j1, j10 cleared to completed!
  // (5) [view_file, kill j10, kill j1] + ["File: README", "Permission denied killing c/j10", "Killed task c/j1"] -> j1=canceled, j10=running!
  const uRescued3 = '78787878-7878-4787-8787-787878787878'
  const matrix15a = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'q1.sh' } },
        { name: 'run_command', args: { CommandLine: 'q10.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/q1\nTask Description: q1.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/q10\nTask Description: q10.sh' },
    // 4a: [invoke_subagent, view_file] declaration order, ERROR first, real Created subagent second, SYSTEM_MESSAGE third!
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'invoke_subagent', args: { Role: 'DeclFirstRescued' } },
        { name: 'view_file', args: { Path: '/etc/shadow' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'ERROR', created_at: t2, content: 'Permission denied' },
    { type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2, content: `Created the following subagent:\n{"conversationId":"${uRescued3}"}` },
    { type: 'SYSTEM_MESSAGE', step_index: 7, created_at: t2, content: `[Message] sender=${uRescued3} timestamp=${t2} content=Still working.` },
    // 4b-1: status=ERROR "No such file or directory: task database" MUST NOT consume view_file!
    {
      type: 'PLANNER_RESPONSE', step_index: 8, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: '/tmp/doc.md' } },
        { name: 'manage_task', args: { Action: 'list' } },
      ],
    },
    { type: 'GENERIC', step_index: 9, status: 'ERROR', created_at: t2, content: 'No such file or directory: task database' },
    { type: 'GENERIC', step_index: 10, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
    // 5: [view_file, kill q10, kill q1] -> File: README, Permission denied killing c/q10, Killed task c/q1 -> q1=canceled, q10=running!
    {
      type: 'PLANNER_RESPONSE', step_index: 11, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: 'README.md' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/q10' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/q1' } },
      ],
    },
    { type: 'GENERIC', step_index: 12, status: 'DONE', created_at: t2, content: 'File: README.md\nhello' },
    { type: 'GENERIC', step_index: 13, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/q10' },
    { type: 'GENERIC', step_index: 14, status: 'DONE', created_at: t2, content: 'Killed task c/q1' },
  ])
  expect(matrix15a.items.get(`subagent:${uRescued3}`)).toMatchObject({ status: 'running', title: 'DeclFirstRescued' })
  expect(matrix15a.items.get('q1')).toMatchObject({ status: 'canceled' })
  expect(matrix15a.items.get('q10')).toMatchObject({ status: 'running' })

  // 4b-2: [view_file, run_command, manage_task(list)] -> File: README, "0 tests failed", real empty list -> z1, z10 completed!
  const matrix15b = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'z1.sh' } },
        { name: 'run_command', args: { CommandLine: 'z10.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/z1\nTask Description: z1.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/z10\nTask Description: z10.sh' },
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: 'README.md' } },
        { name: 'run_command', args: { CommandLine: 'npm test' } },
        { name: 'manage_task', args: { Action: 'list' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'DONE', created_at: t2, content: 'File: README.md\nhello' },
    { type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2, content: '0 tests failed' },
    { type: 'GENERIC', step_index: 7, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
  ])
  expect(matrix15b.items.get('z1')).toMatchObject({ status: 'completed' })
  expect(matrix15b.items.get('z10')).toMatchObject({ status: 'completed' })

  // Round 17 (Astra R16 Finding 7 — File: README arriving LAST still settles deferred kill and list!):
  // 7a: [view_file, kill p10, kill p1] with return order [Permission denied killing c/p10, Killed task c/p1, File: README] -> p1=canceled, p10=running!
  const matrix16a = scanAntigravityBackgroundWork([
    {
      type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'p1.sh' } },
        { name: 'run_command', args: { CommandLine: 'p10.sh' } },
      ],
    },
    { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/p1\nTask Description: p1.sh' },
    { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/p10\nTask Description: p10.sh' },
    {
      type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
      tool_calls: [
        { name: 'view_file', args: { Path: 'README.md' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/p10' } },
        { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/p1' } },
      ],
    },
    { type: 'GENERIC', step_index: 5, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/p10' },
    { type: 'GENERIC', step_index: 6, status: 'DONE', created_at: t2, content: 'Killed task c/p1' },
    { type: 'GENERIC', step_index: 7, status: 'DONE', created_at: t2, content: 'File: README.md\nhello' },
  ])
  expect(matrix16a.items.get('p1')).toMatchObject({ status: 'canceled' })
  expect(matrix16a.items.get('p10')).toMatchObject({ status: 'running' })

  // 7b: [view_file, manage_task(list), kill v10] with BOTH orders before trailing File: README -> real empty list applied!
  for (const listFirst of [true, false]) {
    const mid = listFirst
      ? [
          { type: 'GENERIC' as const, step_index: 5, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
          { type: 'GENERIC' as const, step_index: 6, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/v10' },
        ]
      : [
          { type: 'GENERIC' as const, step_index: 5, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/v10' },
          { type: 'GENERIC' as const, step_index: 6, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' },
        ]
    const m16b = scanAntigravityBackgroundWork([
      {
        type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
        tool_calls: [
          { name: 'run_command', args: { CommandLine: 'v1.sh' } },
          { name: 'run_command', args: { CommandLine: 'v10.sh' } },
        ],
      },
      { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/v1\nTask Description: v1.sh' },
      { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/v10\nTask Description: v10.sh' },
      {
        type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
        tool_calls: [
          { name: 'view_file', args: { Path: 'README.md' } },
          { name: 'manage_task', args: { Action: 'list' } },
          { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/v10' } },
        ],
      },
      ...mid,
      { type: 'GENERIC', step_index: 7, status: 'DONE', created_at: t2, content: 'File: README.md\nhello' },
    ])
    expect(m16b.items.get('v1')).toMatchObject({ status: 'completed' })
    expect(m16b.items.get('v10')).toMatchObject({ status: 'completed' })
  }

  // Round 18 (Astra R17 Blocker 5): ALL 6 return permutations of [view_file, kill w10, manage_task(list)] clear w1 & w10!
  const rFile = { type: 'GENERIC' as const, status: 'DONE', created_at: t2, content: 'File: README.md\nhello' }
  const rList = { type: 'GENERIC' as const, status: 'DONE', created_at: t2, content: 'No background tasks are currently running.' }
  const rErr = { type: 'GENERIC' as const, status: 'ERROR', created_at: t2, content: 'Permission denied killing c/w10' }
  const perms = [
    [rFile, rList, rErr],
    [rFile, rErr, rList],
    [rErr, rFile, rList],
    [rErr, rList, rFile],
    [rList, rFile, rErr],
    [rList, rErr, rFile],
  ]
  for (const perm of perms) {
    const m17 = scanAntigravityBackgroundWork([
      {
        type: 'PLANNER_RESPONSE', step_index: 1, created_at: t1,
        tool_calls: [
          { name: 'run_command', args: { CommandLine: 'w1.sh' } },
          { name: 'run_command', args: { CommandLine: 'w10.sh' } },
        ],
      },
      { type: 'GENERIC', step_index: 2, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/w1\nTask Description: w1.sh' },
      { type: 'GENERIC', step_index: 3, status: 'RUNNING', created_at: t1, content: 'Tool is running as a background task with task id: c/w10\nTask Description: w10.sh' },
      {
        type: 'PLANNER_RESPONSE', step_index: 4, created_at: t2,
        tool_calls: [
          { name: 'view_file', args: { Path: 'README.md' } },
          { name: 'manage_task', args: { Action: 'kill', TaskId: 'c/w10' } },
          { name: 'manage_task', args: { Action: 'list' } },
        ],
      },
      ...perm.map((rec, idx) => ({ ...rec, step_index: 5 + idx })),
    ])
    expect(m17.items.get('w1')).toMatchObject({ status: 'completed' })
    expect(m17.items.get('w10')).toMatchObject({ status: 'completed' })
  }
})

it('keeps active multi-step turn in-flight across >60s thinking pause when DB step_count (>0) lags behind JSONL step_index', async () => {
  const brain = join(base, 'brain-desktop-lag')
  const logs = join(brain, 'desk-long-think', '.system_generated', 'logs')
  await mkdir(logs, { recursive: true })
  const t0 = new Date(Date.now() - 120_000).toISOString()
  const t39 = new Date(Date.now() - 95_000).toISOString()
  await writeFile(join(logs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 0, status: 'DONE', created_at: t0, content: '<USER_REQUEST>\nAnalyze git repo\n</USER_REQUEST>' }),
    JSON.stringify({
      type: 'PLANNER_RESPONSE',
      step_index: 39,
      status: 'DONE',
      created_at: t39,
      tool_calls: [{ name: 'read_file', args: { Path: '/work/doc.md' } }],
    }),
  ].join('\n') + '\n')

  const { DatabaseSync } = createRequire(import.meta.url)('node:sqlite') as typeof import('node:sqlite')
  const db = new DatabaseSync(join(base, 'conversation_summaries.db'))
  try {
    db.exec('PRAGMA journal_mode=WAL;')
    db.exec('CREATE TABLE IF NOT EXISTS conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT, status TEXT, not_fully_idle INTEGER)')
    // DB still holds lagging step_count=35 (<= 39, > 0) with CASCADE_RUN_STATUS_IDLE while model thinks for 95s
    db.prepare('INSERT OR REPLACE INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?)')
      .run('desk-long-think', 'Long Think', '[]', 35, t0, 'CASCADE_RUN_STATUS_IDLE', 0)

    const evs = (await loadTranscriptEvents('desk-long-think', 'acp:desk-long-think', brain)).map(e => e.event)
    expect(evs.some(e => e.type === 'turn/end')).toBe(false)

    // Once DB catches up (step_count=40 > 39) with IDLE, it settles normally.
    db.prepare('UPDATE conversation_summaries SET step_count = ?, last_modified_time = ? WHERE conversation_id = ?')
      .run(40, new Date().toISOString(), 'desk-long-think')
    const settled = (await loadTranscriptEvents('desk-long-think', 'acp:desk-long-think', brain)).map(e => e.event)
    expect(settled.at(-1)?.type).toBe('turn/end')
  } finally {
    db.close()
  }
})

it('classifies foreground explicit agent kills followed by continued planner work as completed while preserving terminal kills, dangling siblings, user force-cancellation, and bounded timestamps', async () => {
  const brain = join(base, 'brain-turn189-regression')
  const { scanAntigravityBackgroundWork } = await import('../src/acp/adapters/antigravity/background-tasks.js')
  const { listBackgroundTerminals } = await import('../src/acp/adapters/ecosystem-discovery.js')

  const tStart = '2026-12-01T18:35:00Z'
  const tLaunch = '2026-12-01T18:36:00Z'
  const tKill = '2026-12-01T18:37:00Z'
  const tCancelReceipt = '2026-12-01T18:37:01Z'
  const tReply = '2026-12-01T18:44:53Z'
  const tTurn2 = '2026-12-01T18:50:00Z'
  const tTurn2Reply = '2026-12-01T18:51:00Z'

  // 1) Turn 189 shape: foreground manage_task(kill) + generic cancel receipt + continued planner responses + final reply
  const t189Logs = join(brain, 'turn189-conv', '.system_generated', 'logs')
  await mkdir(t189Logs, { recursive: true })
  const t189Turn1 = [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nVerify seek reliability\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'run_command', args: { CommandLine: 'node hung-test.mjs', toolSummary: 'Hung test' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: turn189-conv/task-15735\nTask Description: Hung test' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: tKill, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'turn189-conv/task-15735' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 5, created_at: tKill, content: 'Killed task turn189-conv/task-15735' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 6, created_at: tCancelReceipt, content: `[Message] timestamp=${tCancelReceipt} sender=turn189-conv/task-15735 content=Task id "turn189-conv/task-15735" was canceled with result:\nCommand killed` }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 7, created_at: tReply, content: 'All 6/6 live seeks passed cleanly.' }),
  ]
  await writeFile(join(t189Logs, 'transcript.jsonl'), t189Turn1.join('\n') + '\n')

  const eofWarm = (await loadTranscriptEvents('turn189-conv', 'turn189-conv', brain)).map(e => e.event)
  const eofCold = (await loadTranscriptEvents('turn189-conv', 'turn189-conv-cold-eof', brain)).map(e => e.event)
  const eofEnds = eofWarm.filter(e => e.type === 'turn/end')
  expect(eofEnds).toHaveLength(1)
  expect(eofEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })
  expect(eofEnds[0]!.time).toBe(Date.parse(tReply))
  expect(eofEnds.map(e => ({ data: e.data, time: e.time }))).toEqual(
    eofCold.filter(e => e.type === 'turn/end').map(e => ({ data: e.data, time: e.time })),
  )

  // Task-level status remains canceled/task_canceled, while foregroundSettled prevents false dock interruption banner
  const snap189 = scanAntigravityBackgroundWork(t189Turn1.map(line => JSON.parse(line)))
  expect(snap189.items.get('task-15735')).toMatchObject({ status: 'canceled', reason: 'task_canceled', killedByAgent: true, foregroundSettled: true })
  const bgDockItems = await listBackgroundTerminals('antigravity', { acpSessionId: 'turn189-conv', cwd: base }, new Set(), base, brain)
  expect(bgDockItems.some(t => t.processId === 'task-15735')).toBe(false)

  // Append Turn 2 USER_INPUT + reply -> warm vs cold replay parity on reason, time, and count
  await appendFile(join(t189Logs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 8, created_at: tTurn2, content: '<USER_REQUEST>\nFollow up\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 9, created_at: tTurn2Reply, content: 'Done.' }),
  ].join('\n') + '\n')
  const t2Warm = (await loadTranscriptEvents('turn189-conv', 'turn189-conv', brain)).map(e => e.event)
  const t2Cold = (await loadTranscriptEvents('turn189-conv', 'turn189-conv-cold-t2', brain)).map(e => e.event)
  const t2WarmEnds = t2Warm.filter(e => e.type === 'turn/end')
  const t2ColdEnds = t2Cold.filter(e => e.type === 'turn/end')
  expect(t2WarmEnds).toHaveLength(2)
  expect(t2WarmEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })
  expect(t2WarmEnds[0]!.time).toBe(Date.parse(tReply))
  expect(t2WarmEnds[1]!.data).toMatchObject({ turn: 2, reason: { kind: 'completed' } })
  expect(t2WarmEnds.map(e => ({ data: e.data, time: e.time }))).toEqual(
    t2ColdEnds.map(e => ({ data: e.data, time: e.time })),
  )

  // 2) manage_subagents(kill) mid-turn followed by continued planner response -> completed
  const subLogs = join(brain, 'sub-kill-conv', '.system_generated', 'logs')
  await mkdir(subLogs, { recursive: true })
  const subId = '11111111-2222-4333-8444-555555555555'
  await writeFile(join(subLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nCheck subagent\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'invoke_subagent', args: { Role: 'Helper' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: `Created the following subagent:\n{"conversationId":"${subId}"}` }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: tKill, tool_calls: [{ name: 'manage_subagents', args: { Action: 'kill', ConversationIds: [subId] } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 5, created_at: tKill, content: `Killed subagent ${subId}` }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 6, created_at: tReply, content: 'Wrapped up locally.' }),
  ].join('\n') + '\n')
  const subEnds = (await loadTranscriptEvents('sub-kill-conv', 'sub-kill-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(subEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })

  // 3) Failed manage_task(kill) leaves task running -> interrupted
  const failKillLogs = join(brain, 'fail-kill-conv', '.system_generated', 'logs')
  await mkdir(failKillLogs, { recursive: true })
  await writeFile(join(failKillLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nRun job\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'run_command', args: { CommandLine: 'sleep 99' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: fail-kill-conv/job-stuck\nTask Description: sleep 99' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: tKill, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'fail-kill-conv/job-stuck' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 5, created_at: tKill, content: 'Error: permission denied killing fail-kill-conv/job-stuck' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 6, created_at: tReply, content: 'Could not stop job.' }),
  ].join('\n') + '\n')
  const failKillEnds = (await loadTranscriptEvents('fail-kill-conv', 'fail-kill-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(failKillEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })

  // 4) Killed worker + surviving sibling: completed sibling -> completed; dangling sibling -> interrupted
  const sibDoneLogs = join(brain, 'sib-done-conv', '.system_generated', 'logs')
  await mkdir(sibDoneLogs, { recursive: true })
  await writeFile(join(sibDoneLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nTwo jobs\n</USER_REQUEST>' }),
    JSON.stringify({
      type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'job-a' } },
        { name: 'run_command', args: { CommandLine: 'job-b' } },
      ],
    }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: sib-done-conv/job-a\nTask Description: job-a' }),
    JSON.stringify({ type: 'GENERIC', step_index: 4, created_at: tLaunch, content: 'Tool is running as a background task with task id: sib-done-conv/job-b\nTask Description: job-b' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 5, created_at: tKill, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'sib-done-conv/job-a' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 6, created_at: tKill, content: 'Killed task sib-done-conv/job-a' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 7, created_at: tCancelReceipt, content: 'Task id "sib-done-conv/job-b" finished with result:\nCommand exited with code 0' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 8, created_at: tReply, content: 'Job B finished cleanly.' }),
  ].join('\n') + '\n')
  const sibDoneEnds = (await loadTranscriptEvents('sib-done-conv', 'sib-done-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(sibDoneEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })

  const sibHangLogs = join(brain, 'sib-hang-conv', '.system_generated', 'logs')
  await mkdir(sibHangLogs, { recursive: true })
  await writeFile(join(sibHangLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nTwo jobs\n</USER_REQUEST>' }),
    JSON.stringify({
      type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch,
      tool_calls: [
        { name: 'run_command', args: { CommandLine: 'job-a' } },
        { name: 'run_command', args: { CommandLine: 'job-b' } },
      ],
    }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: sib-hang-conv/job-a\nTask Description: job-a' }),
    JSON.stringify({ type: 'GENERIC', step_index: 4, created_at: tLaunch, content: 'Tool is running as a background task with task id: sib-hang-conv/job-b\nTask Description: job-b' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 5, created_at: tKill, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'sib-hang-conv/job-a' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 6, created_at: tKill, content: 'Killed task sib-hang-conv/job-a' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 7, created_at: tReply, content: 'Still waiting on job B.' }),
  ].join('\n') + '\n')
  const sibHangEnds = (await loadTranscriptEvents('sib-hang-conv', 'sib-hang-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(sibHangEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })

  // 5) Terminal agent kill with NO subsequent planner response -> interrupted
  const termKillLogs = join(brain, 'term-kill-conv', '.system_generated', 'logs')
  await mkdir(termKillLogs, { recursive: true })
  await writeFile(join(termKillLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nStop job\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'run_command', args: { CommandLine: 'job-t' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: term-kill-conv/job-t\nTask Description: job-t' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: tKill, tool_calls: [{ name: 'manage_task', args: { Action: 'kill', TaskId: 'term-kill-conv/job-t' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 5, created_at: tKill, content: 'Killed task term-kill-conv/job-t' }),
  ].join('\n') + '\n')
  const termKillEnds = (await loadTranscriptEvents('term-kill-conv', 'term-kill-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(termKillEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })

  // 6) User force-cancellation with AND without tracked workers -> aborted/user (NOT interrupted)
  const ufcWithLogs = join(brain, 'ufc-with-conv', '.system_generated', 'logs')
  await mkdir(ufcWithLogs, { recursive: true })
  await writeFile(join(ufcWithLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nLong task\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'run_command', args: { CommandLine: 'sleep 99' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: ufc-with-conv/job-u\nTask Description: sleep 99' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 4, created_at: tKill, content: '[Notice] All your subagents and background tasks have been stopped due to user force cancellation.' }),
  ].join('\n') + '\n')
  const ufcWithEnds = (await loadTranscriptEvents('ufc-with-conv', 'ufc-with-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(ufcWithEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'aborted', reason: { kind: 'user' } } })

  const ufcNoWorkerLogs = join(brain, 'ufc-noworker-conv', '.system_generated', 'logs')
  await mkdir(ufcNoWorkerLogs, { recursive: true })
  await writeFile(join(ufcNoWorkerLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nThink hard\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, content: 'Working...' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 3, created_at: tKill, content: '[Notice] All your subagents and background tasks have been stopped due to user force cancellation.' }),
  ].join('\n') + '\n')
  const ufcNoWorkerEnds = (await loadTranscriptEvents('ufc-noworker-conv', 'ufc-noworker-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(ufcNoWorkerEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'aborted', reason: { kind: 'user' } } })

  // 7) Daemon-only work -> completed
  const daemonLogs = join(brain, 'daemon-only-conv', '.system_generated', 'logs')
  await mkdir(daemonLogs, { recursive: true })
  await writeFile(join(daemonLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nStart dev server\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'run_command', args: { CommandLine: 'npm run dev', IsDaemon: true } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: daemon-only-conv/dev-1\nTask Description: npm run dev' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: tReply, content: 'Dev server is up.' }),
  ].join('\n') + '\n')
  const daemonEnds = (await loadTranscriptEvents('daemon-only-conv', 'daemon-only-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(daemonEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'completed' } })

  // 8) Out-of-range late receipt timestamps are bounded to [lastEventTime, boundaryTime]
  const boundLogs = join(brain, 'bound-ts-conv', '.system_generated', 'logs')
  await mkdir(boundLogs, { recursive: true })
  const tEarlyCancel = '2026-12-01T18:35:30Z' // BEFORE Turn 1's last event tReply (18:44:53Z)
  const tLateCancel = '2026-12-01T18:55:00Z'  // AFTER Turn 2's start tTurn2 (18:50:00Z)
  await writeFile(join(boundLogs, 'transcript.jsonl'), [
    JSON.stringify({ type: 'USER_INPUT', step_index: 1, created_at: tStart, content: '<USER_REQUEST>\nT1\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 2, created_at: tLaunch, tool_calls: [{ name: 'run_command', args: { CommandLine: 'bg-early' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 3, created_at: tLaunch, content: 'Tool is running as a background task with task id: bound-ts-conv/bg-early\nTask Description: bg-early' }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 4, created_at: tReply, content: 'Waiting on bg-early.' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 5, created_at: tTurn2, content: '<USER_REQUEST>\nT2\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 6, created_at: tTurn2, content: `[Message] timestamp=${tEarlyCancel} sender=bound-ts-conv/bg-early content=Task id "bound-ts-conv/bg-early" was canceled with result:\nCommand killed` }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 7, created_at: tTurn2Reply, tool_calls: [{ name: 'run_command', args: { CommandLine: 'bg-late' } }] }),
    JSON.stringify({ type: 'GENERIC', step_index: 8, created_at: tTurn2Reply, content: 'Tool is running as a background task with task id: bound-ts-conv/bg-late\nTask Description: bg-late' }),
    JSON.stringify({ type: 'USER_INPUT', step_index: 9, created_at: '2026-12-01T18:52:00Z', content: '<USER_REQUEST>\nT3\n</USER_REQUEST>' }),
    JSON.stringify({ type: 'SYSTEM_MESSAGE', step_index: 10, created_at: '2026-12-01T18:52:00Z', content: `[Message] timestamp=${tLateCancel} sender=bound-ts-conv/bg-late content=Task id "bound-ts-conv/bg-late" was canceled with result:\nCommand killed` }),
    JSON.stringify({ type: 'PLANNER_RESPONSE', step_index: 11, created_at: '2026-12-01T18:53:00Z', content: 'Done.' }),
  ].join('\n') + '\n')
  const boundEnds = (await loadTranscriptEvents('bound-ts-conv', 'bound-ts-conv', brain)).map(e => e.event).filter(e => e.type === 'turn/end')
  expect(boundEnds).toHaveLength(3)
  expect(boundEnds[0]!.data).toMatchObject({ turn: 1, reason: { kind: 'interrupted' } })
  expect(boundEnds[0]!.time).toBe(Date.parse(tReply)) // clamped UP to lastEventTime (never backwards!)
  expect(boundEnds[1]!.data).toMatchObject({ turn: 2, reason: { kind: 'interrupted' } })
  expect(boundEnds[1]!.time).toBe(Date.parse('2026-12-01T18:52:00Z')) // clamped DOWN to Turn 3 boundaryTime!
  expect(boundEnds[2]!.data).toMatchObject({ turn: 3, reason: { kind: 'completed' } })
})
