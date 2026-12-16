import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import {
  antigravityStorageRoots,
  parseAntigravityWorkspaceUri,
  resolveAntigravityConversationRootSync,
  resolveAntigravityRoots,
} from '../src/acp/adapters/antigravity/roots.js'
import {
  clearTranscriptLoaderCache,
  discoverAntigravitySessions,
  discoverAntigravityWorkspaceCounts,
  discoverAntigravityWorkspaces,
  loadTranscriptEvents,
} from '../src/acp/adapters/antigravity/transcript-loader.js'

const nodeRequire = createRequire(import.meta.url)

function writeSummaryDb(dbPath: string, rows: Array<{
  id: string
  title: string
  workspaceUris: string[]
  stepCount: number
  lastModified: string
}>) {
  const { DatabaseSync } = nodeRequire('node:sqlite') as { DatabaseSync: new (p: string) => { exec(s: string): void; prepare(s: string): { run(...a: unknown[]): void }; close(): void } }
  const db = new DatabaseSync(dbPath)
  try {
    db.exec('CREATE TABLE IF NOT EXISTS conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT, workspace_uris TEXT, step_count INTEGER, last_modified_time TEXT, status TEXT, not_fully_idle INTEGER)')
    const stmt = db.prepare('INSERT OR REPLACE INTO conversation_summaries (conversation_id, title, workspace_uris, step_count, last_modified_time, status, not_fully_idle) VALUES (?, ?, ?, ?, ?, ?, ?)')
    for (const r of rows) {
      stmt.run(r.id, r.title, JSON.stringify(r.workspaceUris), r.stepCount, r.lastModified, 'CASCADE_RUN_STATUS_IDLE', 0)
    }
  } finally {
    db.close()
  }
}

function writeTranscript(brainDir: string, id: string, promptText: string, replyText: string) {
  const logDir = join(brainDir, id, '.system_generated', 'logs')
  mkdirSync(logDir, { recursive: true })
  const lines = [
    JSON.stringify({
      step_index: 0,
      source: 'USER_EXPLICIT',
      type: 'USER_INPUT',
      status: 'DONE',
      created_at: '2026-11-26T14:00:00Z',
      content: `<USER_REQUEST>\n${promptText}\n</USER_REQUEST>`,
    }),
    JSON.stringify({
      step_index: 1,
      source: 'MODEL',
      type: 'PLANNER_RESPONSE',
      status: 'DONE',
      created_at: '2026-11-26T14:01:00Z',
      model: 'gemini-4-carbon-high',
      content: replyText,
    }),
  ]
  writeFileSync(join(logDir, 'transcript.jsonl'), `${lines.join('\n')}\n`, 'utf8')
}

describe('Antigravity Desktop + CLI multi-root support', () => {
  let fakeHome: string
  let wsDir: string
  const origHome = process.env.HOME
  const origUserProfile = process.env.USERPROFILE

  beforeEach(() => {
    clearTranscriptLoaderCache()
    fakeHome = mkdtempSync(join(tmpdir(), 'agy-desktop-home-'))
    wsDir = join(fakeHome, 'workspace-a')
    mkdirSync(wsDir, { recursive: true })
    process.env.HOME = fakeHome
    process.env.USERPROFILE = fakeHome
  })

  afterEach(() => {
    process.env.HOME = origHome
    if (origUserProfile === undefined) delete process.env.USERPROFILE
    else process.env.USERPROFILE = origUserProfile
    clearTranscriptLoaderCache()
    rmSync(fakeHome, { recursive: true, force: true })
  })

  it('discovers, deduplicates, and loads transcripts across both ~/.gemini/antigravity-cli and ~/.gemini/antigravity', async () => {
    const cliRoot = join(fakeHome, '.gemini', 'antigravity-cli')
    const desktopRoot = join(fakeHome, '.gemini', 'antigravity')
    mkdirSync(join(cliRoot, 'brain'), { recursive: true })
    mkdirSync(join(desktopRoot, 'brain'), { recursive: true })

    const wsUri = `file://${wsDir}`
    // CLI DB has cli-1; Desktop DB mirrors cli-1 (with empty title) AND has desktop-1 + desktop-outside
    writeSummaryDb(join(cliRoot, 'conversation_summaries.db'), [
      { id: 'cli-sess-1', title: 'CLI Session', workspaceUris: [wsUri], stepCount: 10, lastModified: '2026-11-26 12:00:00+00:00' },
    ])
    writeSummaryDb(join(desktopRoot, 'conversation_summaries.db'), [
      { id: 'cli-sess-1', title: '', workspaceUris: [wsUri], stepCount: 10, lastModified: '2026-11-26 12:00:00+00:00' },
      { id: 'desktop-sess-1', title: 'Desktop PPT Session', workspaceUris: [wsUri], stepCount: 460, lastModified: '2026-11-26 14:03:58+00:00' },
      { id: 'desktop-outside-1', title: 'Outside Project Chat', workspaceUris: [], stepCount: 12, lastModified: '2026-11-26 13:00:00+00:00' },
    ])

    writeTranscript(join(cliRoot, 'brain'), 'cli-sess-1', 'Hello CLI', 'Hi from CLI')
    writeTranscript(join(desktopRoot, 'brain'), 'desktop-outside-1', 'Outside prompt', 'Outside reply')
    writeTranscript(join(desktopRoot, 'brain'), 'desktop-sess-1', 'Hello Desktop', 'Hi from Desktop')

    const roots = antigravityStorageRoots(fakeHome)
    expect(roots.map(r => r.kind)).toEqual(['cli', 'desktop'])
    expect(resolveAntigravityConversationRootSync('cli-sess-1', undefined, fakeHome).kind).toBe('cli')
    expect(resolveAntigravityConversationRootSync('desktop-sess-1', undefined, fakeHome).kind).toBe('desktop')

    // Explicit baseDir stays strictly isolated to single root
    expect(resolveAntigravityRoots(join(cliRoot, 'brain')).map(r => r.kind)).toEqual(['cli'])

    // Workspaces & deduplicated counts
    const workspaces = await discoverAntigravityWorkspaces()
    expect(workspaces).toContain(wsDir)
    const counts = await discoverAntigravityWorkspaceCounts()
    expect(counts.get(wsDir)).toBe(2) // cli-sess-1 deduplicated + desktop-sess-1

    // Unscoped discovery merges CLI + Desktop + outside-of-project Desktop without duplicating cli-sess-1
    const all = await discoverAntigravitySessions('', 30)
    expect(new Set(all.map(s => s.conversationId))).toEqual(new Set(['desktop-sess-1', 'desktop-outside-1', 'cli-sess-1']))
    expect(all).toHaveLength(3)
    expect(all.find(s => s.conversationId === 'cli-sess-1')?.title).toBe('CLI Session')
    expect(all.find(s => s.conversationId === 'desktop-sess-1')?.title).toBe('Desktop PPT Session')
    expect(all.find(s => s.conversationId === 'desktop-outside-1')?.cwd).toBe(fakeHome)

    // Loading transcript events without explicit baseDir automatically resolves desktop root
    const desktopEvents = await loadTranscriptEvents('desktop-sess-1', 'acp:desktop-sess-1')
    expect(JSON.stringify(desktopEvents)).toContain('Hi from Desktop')

    const cliEvents = await loadTranscriptEvents('cli-sess-1', 'acp:cli-sess-1')
    expect(JSON.stringify(cliEvents)).toContain('Hi from CLI')
  })

  it('normalizes percent-encoded workspace URIs', () => {
    expect(parseAntigravityWorkspaceUri('file:///tmp/my%20project')).toBe('/tmp/my project')
  })

  it('handles PLANNER_RESPONSE|ERROR, GENERIC|INVALID, native media, and extended DB columns (preview, parent_conversation_id, agent_name, killed, lagged IDLE)', async () => {
    const cliRoot = join(fakeHome, '.gemini', 'antigravity-cli')
    const brainDir = join(cliRoot, 'brain')
    mkdirSync(brainDir, { recursive: true })
    const wsUri = `file://${wsDir}`
    const nowIso = new Date().toISOString()
    const oldIso = new Date(Date.now() - 180_000).toISOString()

    // 1. Extended conversation_summaries schema matching real Antigravity CLI/Desktop DBs
    const { DatabaseSync } = nodeRequire('node:sqlite') as { DatabaseSync: new (p: string) => { exec(s: string): void; prepare(s: string): { run(...a: unknown[]): void }; close(): void } }
    const db = new DatabaseSync(join(cliRoot, 'conversation_summaries.db'))
    try {
      db.exec(`CREATE TABLE conversation_summaries (
        conversation_id TEXT PRIMARY KEY,
        title TEXT,
        preview TEXT,
        workspace_uris TEXT,
        step_count INTEGER,
        last_modified_time TEXT,
        status TEXT,
        not_fully_idle INTEGER,
        parent_conversation_id TEXT,
        agent_name TEXT,
        killed INTEGER
      )`)
      const stmt = db.prepare(`INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
      stmt.run('parent-1', '', '<USER_REQUEST>\nPreview fallback title line\nsecond line\n</USER_REQUEST>', JSON.stringify([wsUri]), 12, '2026-11-26 14:10:00+00:00', 'CASCADE_RUN_STATUS_IDLE', 0, '', '', 0)
      stmt.run('child-1', '', '', JSON.stringify([wsUri]), 6, '2026-11-26 14:11:00+00:00', 'CASCADE_RUN_STATUS_IDLE', 0, 'parent-1', 'Codebase Researcher', 0)
      stmt.run('killed-1', 'Killed Session', '', JSON.stringify([wsUri]), 0, '2026-11-26 14:12:00+00:00', 'CASCADE_RUN_STATUS_RUNNING', 1, '', '', 1)
      stmt.run('lagged-1', 'Lagged Step Count', '', JSON.stringify([wsUri]), 0, '0001-01-01 00:00:00+00:00', 'CASCADE_RUN_STATUS_IDLE', 0, '', '', 0)
    } finally {
      db.close()
    }

    // 2. PLANNER_RESPONSE|ERROR + GENERIC|INVALID + native media image inside conversation dir
    const errLogs = join(brainDir, 'planner-err', '.system_generated', 'logs')
    const mediaDir = join(errLogs, 'media')
    mkdirSync(mediaDir, { recursive: true })
    // Minimal 1x1 transparent PNG
    const tinyPng = Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==', 'base64')
    const imgPath = join(mediaDir, 'step_0_media_0.png')
    writeFileSync(imgPath, tinyPng)
    const outsideImgPath = join(fakeHome, 'escape.png')
    writeFileSync(outsideImgPath, tinyPng)

    writeFileSync(join(errLogs, 'transcript.jsonl'), [
      JSON.stringify({
        step_index: 0,
        source: 'USER_EXPLICIT',
        type: 'USER_INPUT',
        status: 'DONE',
        created_at: nowIso,
        content: '<USER_REQUEST>\nCheck this image\n</USER_REQUEST>',
        media: [
          { mime_type: 'image/png', uri: `file://${imgPath}` },
          { mime_type: 'image/png', uri: `file://${outsideImgPath}` },
        ],
      }),
      JSON.stringify({
        step_index: 1,
        source: 'MODEL',
        type: 'PLANNER_RESPONSE',
        status: 'DONE',
        created_at: nowIso,
        model: 'gemini-4-carbon-high',
        tool_calls: [{ name: 'run_command', args: { CommandLine: 'ls', BypassSandbox: true } }],
      }),
      JSON.stringify({
        step_index: 2,
        type: 'GENERIC',
        status: 'INVALID',
        created_at: nowIso,
        error: "invalid arguments:\n- additional properties 'BypassSandbox' not allowed",
      }),
      JSON.stringify({
        step_index: 3,
        source: 'MODEL',
        type: 'PLANNER_RESPONSE',
        status: 'ERROR',
        created_at: nowIso,
        error: 'stream reading error: unexpected EOF',
      }),
    ].join('\n') + '\n', 'utf8')

    const errEvents = (await loadTranscriptEvents('planner-err', 'acp:planner-err', brainDir)).map(e => e.event)
    // Native media inside conversation dir is attached; outside path is rejected
    const userMsg = errEvents.find(e => e.type === 'user/message')!
    const userContent = (userMsg.data as { content: Array<{ type: string }> }).content
    expect(userContent.filter(b => b.type === 'image')).toHaveLength(1)
    // GENERIC|INVALID marks tool/call failed and surfaces error text in tool/result
    const toolCall = errEvents.find(e => e.type === 'tool/call')!
    expect(toolCall.data).toMatchObject({ status: 'failed' })
    const toolResult = errEvents.find(e => e.type === 'tool/result')!
    expect(JSON.stringify(toolResult.data)).toContain('BypassSandbox')
    // PLANNER_RESPONSE|ERROR settles turn immediately with kind: error (not stuck inFlight)
    const turnEnd = errEvents.at(-1)!
    expect(turnEnd).toMatchObject({
      type: 'turn/end',
      data: {
        reason: { kind: 'error', error: { code: 'PROVIDER_ERROR', message: 'stream reading error: unexpected EOF' } },
      },
    })

    // 3. killed=1 settles immediately even with fresh USER_INPUT & RUNNING status
    const killedLogs = join(brainDir, 'killed-1', '.system_generated', 'logs')
    mkdirSync(killedLogs, { recursive: true })
    writeFileSync(join(killedLogs, 'transcript.jsonl'),
      JSON.stringify({ step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: '<USER_REQUEST>\nstill running?\n</USER_REQUEST>' }) + '\n')
    const killedEvents = (await loadTranscriptEvents('killed-1', 'acp:killed-1', brainDir)).map(e => e.event)
    expect(killedEvents.at(-1)).toMatchObject({
      type: 'turn/end',
      data: { reason: { kind: 'aborted', reason: { kind: 'system' } } },
    })

    // 4. Lagged IDLE (step_count=0, >60s old USER_INPUT) settles cleanly instead of sticking for 15 min
    const laggedLogs = join(brainDir, 'lagged-1', '.system_generated', 'logs')
    mkdirSync(laggedLogs, { recursive: true })
    writeFileSync(join(laggedLogs, 'transcript.jsonl'),
      JSON.stringify({ step_index: 5, type: 'USER_INPUT', status: 'DONE', created_at: oldIso, content: '<USER_REQUEST>\nold prompt\n</USER_REQUEST>' }) + '\n')
    const laggedEvents = (await loadTranscriptEvents('lagged-1', 'acp:lagged-1', brainDir)).map(e => e.event)
    expect(laggedEvents.at(-1)).toMatchObject({
      type: 'turn/end',
      data: { reason: { kind: 'aborted', reason: { kind: 'system' } } },
    })

    // 5. Discovery uses preview fallback + DB parent_conversation_id / agent_name lineage
    const discovered = await discoverAntigravitySessions(wsDir, 20, brainDir, join(cliRoot, 'conversation_summaries.db'))
    expect(discovered.find(s => s.conversationId === 'parent-1')?.title).toBe('Preview fallback title line')
    const child = discovered.find(s => s.conversationId === 'child-1')
    expect(child?.parentNativeId).toBe('parent-1')
    expect(child?.agentRole).toBe('Codebase Researcher')
    expect(child?.title).toBe('Codebase Researcher')
  })

  it('merges dual-root CLI title over empty Desktop mirror and rejects generic backend titles in AcpSessionTitles', async () => {
    const { resolveAntigravityBlankSession } = await import('../src/acp/adapters/antigravity/transcript-loader.js')
    const { AcpSessionTitles } = await import('../src/acp/virtual-titles.js')
    const { pathToFileURL } = await import('node:url')
    const home = mkdtempSync(join(tmpdir(), 'agy-dual-title-'))
    try {
      const wsDir = join(home, 'thesis')
      mkdirSync(wsDir, { recursive: true })
      const cliRoot = join(home, '.gemini', 'antigravity-cli')
      const desktopRoot = join(home, '.gemini', 'antigravity')
      mkdirSync(join(cliRoot, 'brain', 'dual-1', '.system_generated', 'logs'), { recursive: true })
      mkdirSync(join(desktopRoot, 'brain', 'dual-1', '.system_generated', 'logs'), { recursive: true })
      writeFileSync(join(cliRoot, 'brain', 'dual-1', '.system_generated', 'logs', 'transcript.jsonl'), '{}\n')
      // Touch Desktop transcript slightly newer so Desktop root is inspected first.
      await new Promise(r => setTimeout(r, 20))
      writeFileSync(join(desktopRoot, 'brain', 'dual-1', '.system_generated', 'logs', 'transcript.jsonl'), '{}\n')
      const nowIso = new Date().toISOString()
      writeSummaryDb(join(cliRoot, 'conversation_summaries.db'), [
        { id: 'dual-1', title: 'Qzram Learning Notes Generation', workspaceUris: [pathToFileURL(wsDir).href], stepCount: 10, lastModified: nowIso },
      ])
      writeSummaryDb(join(desktopRoot, 'conversation_summaries.db'), [
        { id: 'dual-1', title: '', workspaceUris: [pathToFileURL(wsDir).href], stepCount: 10, lastModified: nowIso },
      ])
      const prevHome = process.env.HOME
      const prevUserProfile = process.env.USERPROFILE
      process.env.HOME = home
      process.env.USERPROFILE = home
      clearTranscriptLoaderCache()
      try {
        const resolved = await resolveAntigravityBlankSession('dual-1')
        expect(resolved?.title).toBe('Qzram Learning Notes Generation')
      } finally {
        if (prevHome === undefined) delete process.env.HOME
        else process.env.HOME = prevHome
        if (prevUserProfile === undefined) delete process.env.USERPROFILE
        else process.env.USERPROFILE = prevUserProfile
      }

      const sessions = new Map<string, any>()
      const state = { sessionId: 'acp:dual-1', acpSessionId: 'dual-1', title: 'Qzram Learning Notes Generation', titleOverridden: false, titleFromPrompt: false, blank: false, cwd: wsDir }
      sessions.set(state.sessionId, state)
      const published: string[] = []
      const titles = new AcpSessionTitles('antigravity', {} as any, sessions, (_id, t) => published.push(t))
      expect(titles.nativeTitle('Antigravity')).toBeUndefined()
      expect(titles.nativeTitle('Untitled Session')).toBeUndefined()
      titles.applyNative(state as any, 'Antigravity')
      expect(state.title).toBe('Qzram Learning Notes Generation')
      expect(published).toEqual([])
    } finally {
      rmSync(home, { recursive: true, force: true })
    }
  })
})
