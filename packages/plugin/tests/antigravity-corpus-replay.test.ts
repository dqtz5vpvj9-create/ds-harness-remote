import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createRequire } from 'node:module'
import {
  clearTranscriptLoaderCache,
  discoverAntigravitySessions,
  loadTranscriptEvents,
  queryAntigravityDbRunStatus,
  resolveAntigravityBlankSession,
} from '../src/acp/adapters/antigravity/transcript-loader.js'
import { parseAntigravityWorkspaceUri } from '../src/acp/adapters/antigravity/roots.js'

const nodeRequire = createRequire(import.meta.url)

/**
 * Anonymized malformed-corpus replay suite derived from real Linux CLI, Windows CLI,
 * and Windows Desktop Antigravity storage (983 DB rows, 62,145 JSONL lines).
 */
describe('Antigravity real malformed-corpus replay suite', () => {
  let fakeHome: string
  let cliRoot: string
  let desktopRoot: string
  let wsA: string
  let wsB: string
  const origHome = process.env.HOME
  const origUserProfile = process.env.USERPROFILE

  beforeEach(() => {
    clearTranscriptLoaderCache()
    fakeHome = mkdtempSync(join(tmpdir(), 'agy-corpus-replay-'))
    cliRoot = join(fakeHome, '.gemini', 'antigravity-cli')
    desktopRoot = join(fakeHome, '.gemini', 'antigravity')
    wsA = join(fakeHome, 'ws-alpha')
    wsB = join(fakeHome, 'ws-beta')
    mkdirSync(join(cliRoot, 'brain'), { recursive: true })
    mkdirSync(join(desktopRoot, 'brain'), { recursive: true })
    mkdirSync(wsA, { recursive: true })
    mkdirSync(wsB, { recursive: true })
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

  function openFullSchemaDb(dbPath: string) {
    const { DatabaseSync } = nodeRequire('node:sqlite') as typeof import('node:sqlite')
    const db = new DatabaseSync(dbPath)
    db.exec(`CREATE TABLE IF NOT EXISTS conversation_summaries (
      conversation_id TEXT PRIMARY KEY,
      title TEXT,
      preview TEXT,
      step_count INTEGER,
      last_modified_time TEXT,
      workspace_uris TEXT,
      status TEXT,
      source TEXT,
      project_id TEXT,
      agent_name TEXT,
      parent_conversation_id TEXT,
      nesting_depth INTEGER,
      battle_id TEXT,
      winning_conversation_id TEXT,
      not_fully_idle INTEGER,
      killed INTEGER,
      last_user_input_time TEXT,
      last_user_input_step_index INTEGER,
      app_data_dir TEXT,
      raw_summary BLOB,
      group_id TEXT
    )`)
    return db
  }

  function insertRow(
    db: ReturnType<typeof openFullSchemaDb>,
    row: {
      id: string
      title?: string
      preview?: string
      stepCount?: number
      lastModified?: string
      workspaceUris?: string[]
      status?: string
      agentName?: string
      parentId?: string
      notFullyIdle?: number
      killed?: number
      appDataDir?: string
    },
  ) {
    db.prepare(`INSERT OR REPLACE INTO conversation_summaries (
      conversation_id, title, preview, step_count, last_modified_time,
      workspace_uris, status, source, project_id, agent_name,
      parent_conversation_id, nesting_depth, battle_id, winning_conversation_id,
      not_fully_idle, killed, last_user_input_time, last_user_input_step_index,
      app_data_dir, raw_summary, group_id
    ) VALUES (?, ?, ?, ?, ?, ?, ?, '', '', ?, ?, 0, '', '', ?, ?, '', 0, ?, NULL, '')`).run(
      row.id,
      row.title ?? '',
      row.preview ?? '',
      row.stepCount ?? 0,
      row.lastModified ?? '2026-11-26 14:00:00+00:00',
      JSON.stringify(row.workspaceUris ?? [`file://${wsA}`]),
      row.status ?? 'CASCADE_RUN_STATUS_IDLE',
      row.agentName ?? '',
      row.parentId ?? '',
      row.notFullyIdle ?? 0,
      row.killed ?? 0,
      row.appDataDir ?? 'antigravity-cli',
    )
  }

  function writeJsonl(brainDir: string, id: string, records: Array<Record<string, unknown>>) {
    const logDir = join(brainDir, id, '.system_generated', 'logs')
    mkdirSync(logDir, { recursive: true })
    writeFileSync(join(logDir, 'transcript.jsonl'), `${records.map(r => JSON.stringify(r)).join('\n')}\n`, 'utf8')
  }

  it('replays all real corpus malformed patterns cleanly without hanging or throwing', async () => {
    const cliDb = openFullSchemaDb(join(cliRoot, 'conversation_summaries.db'))
    const deskDb = openFullSchemaDb(join(desktopRoot, 'conversation_summaries.db'))
    const nowIso = new Date().toISOString()
    const oldIso = new Date(Date.now() - 180_000).toISOString()

    try {
      // Pattern 1: Empty status="" with not_fully_idle=0 (52 real Windows rows)
      insertRow(cliDb, { id: 'empty-status-old', title: 'Empty Status Old', stepCount: 2, status: '', notFullyIdle: 0 })
      // Pattern 2: Empty status="" on a brand-new (<60s) prompt must NOT prematurely settle
      insertRow(cliDb, { id: 'empty-status-fresh', title: 'Empty Status Fresh', stepCount: 1, status: '', notFullyIdle: 0 })
      // Pattern 3: Multi-workspace conversation (261 real rows) — must resolve via resolveAntigravityBlankSession
      insertRow(cliDb, {
        id: 'multi-ws-session',
        title: 'Multi Workspace Session',
        stepCount: 14,
        workspaceUris: [`file://${wsA}`, `file://${wsB}`],
        status: 'CASCADE_RUN_STATUS_RUNNING',
        notFullyIdle: 1,
      })
      // Pattern 4: Desktop outside-of-project session (empty workspace_uris)
      insertRow(deskDb, {
        id: 'desk-outside-session',
        title: '',
        preview: '<USER_REQUEST>\nDesktop outside preview title\n</USER_REQUEST>',
        stepCount: 8,
        workspaceUris: [],
        status: 'CASCADE_RUN_STATUS_IDLE',
        appDataDir: 'antigravity',
      })
      // Pattern 5: Trailing SYSTEM_MESSAGE with step_index == db.step_count (d5d062a1 pattern)
      insertRow(cliDb, {
        id: 'trailing-sys-eq-sc',
        title: 'Interrupted Before Reply',
        stepCount: 1003,
        status: 'CASCADE_RUN_STATUS_IDLE',
        notFullyIdle: 0,
      })
      // Pattern 6: Killed session still tagged RUNNING (79 real rows)
      insertRow(cliDb, {
        id: 'killed-running',
        title: 'Killed While Running',
        stepCount: 4,
        status: 'CASCADE_RUN_STATUS_RUNNING',
        notFullyIdle: 1,
        killed: 1,
      })
      // Pattern 7: Lagged step_count=0 with 0001-01-01 timestamp (24 real Windows CLI rows)
      insertRow(cliDb, {
        id: 'lagged-zero-sc',
        title: 'Lagged Zero StepCount',
        stepCount: 0,
        lastModified: '0001-01-01 00:00:00+00:00',
        status: 'CASCADE_RUN_STATUS_IDLE',
        notFullyIdle: 0,
      })
      // Pattern 8: PLANNER_RESPONSE|ERROR + GENERIC|INVALID + interrupted parallel tool batch
      insertRow(cliDb, {
        id: 'planner-err-invalid-batch',
        title: 'Planner Error + Invalid Tool',
        stepCount: 6,
        status: 'CASCADE_RUN_STATUS_IDLE',
      })
      // Pattern 9: DB-authoritative subagent lineage (245 real rows)
      insertRow(deskDb, {
        id: 'subagent-db-only',
        title: '',
        stepCount: 5,
        parentId: 'desk-outside-session',
        agentName: 'Slide Auditor',
        workspaceUris: [`file://${wsA}`],
        appDataDir: 'antigravity',
      })
      // Pattern 10: DB-only preview fallback (300 real Windows rows with title="" and populated preview)
      insertRow(deskDb, {
        id: 'preview-only-session',
        title: '',
        preview: '<USER_REQUEST>\nWindows preview fallback title\nsecond line\n</USER_REQUEST>',
        stepCount: 4,
        workspaceUris: [`file://${wsA}`],
        appDataDir: 'antigravity',
      })
    } finally {
      cliDb.close()
      deskDb.close()
    }

    // Write anonymized transcripts for every malformed pattern
    writeJsonl(join(cliRoot, 'brain'), 'empty-status-old', [
      { step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: oldIso, content: '<USER_REQUEST>\nlegacy prompt\n</USER_REQUEST>' },
    ])
    writeJsonl(join(cliRoot, 'brain'), 'empty-status-fresh', [
      { step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: '<USER_REQUEST>\njust sent\n</USER_REQUEST>' },
    ])
    writeJsonl(join(cliRoot, 'brain'), 'trailing-sys-eq-sc', [
      { step_index: 1002, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: '<USER_REQUEST>\ninterrupted by restart\n</USER_REQUEST>' },
      { step_index: 1003, source: 'SYSTEM', type: 'SYSTEM_MESSAGE', status: 'DONE', created_at: nowIso, content: '<SYSTEM_MESSAGE>reminder</SYSTEM_MESSAGE>' },
    ])
    writeJsonl(join(cliRoot, 'brain'), 'killed-running', [
      { step_index: 3, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: '<USER_REQUEST>\nkilled mid-flight\n</USER_REQUEST>' },
    ])
    writeJsonl(join(cliRoot, 'brain'), 'lagged-zero-sc', [
      { step_index: 12, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: oldIso, content: '<USER_REQUEST>\nzero sc lagged\n</USER_REQUEST>' },
    ])
    writeJsonl(join(cliRoot, 'brain'), 'planner-err-invalid-batch', [
      { step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: nowIso, content: '<USER_REQUEST>\nrun tools\n</USER_REQUEST>' },
      {
        step_index: 1,
        source: 'MODEL',
        type: 'PLANNER_RESPONSE',
        status: 'DONE',
        created_at: nowIso,
        model: 'gemini-4-carbon-high',
        tool_calls: [
          { name: 'run_command', args: { CommandLine: 'ls', BypassSandbox: true } },
          { name: 'read_file', args: { Path: '/tmp/a' } },
        ],
      },
      {
        step_index: 2,
        source: 'MODEL',
        type: 'GENERIC',
        status: 'INVALID',
        created_at: nowIso,
        error: "invalid arguments:\n- additional properties 'BypassSandbox' not allowed",
      },
      {
        step_index: 3,
        source: 'MODEL',
        type: 'PLANNER_RESPONSE',
        status: 'ERROR',
        created_at: nowIso,
        error: 'stream reading error: unexpected EOF',
      },
    ])
    writeJsonl(join(desktopRoot, 'brain'), 'desk-outside-session', [
      { step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT', status: 'DONE', created_at: oldIso, content: '<USER_REQUEST>\nhello desktop\n</USER_REQUEST>' },
      { step_index: 1, source: 'MODEL', type: 'PLANNER_RESPONSE', status: 'DONE', created_at: oldIso, content: 'done' },
    ])

    // 1. Empty status old (>60s) settles cleanly; fresh (<60s) stays open
    const emptyOld = (await loadTranscriptEvents('empty-status-old', 'acp:empty-status-old')).map(e => e.event)
    expect(emptyOld.at(-1)).toMatchObject({ type: 'turn/end', data: { reason: { kind: 'aborted', reason: { kind: 'system' } } } })
    const emptyFresh = (await loadTranscriptEvents('empty-status-fresh', 'acp:empty-status-fresh')).map(e => e.event)
    expect(emptyFresh.at(-1)?.type).toBe('user/message')

    // 2. Multi-workspace + Desktop outside-of-project both resolve cleanly (never {found: false}!)
    const multiResolved = await resolveAntigravityBlankSession('multi-ws-session')
    expect(multiResolved).toMatchObject({ conversationId: 'multi-ws-session', cwd: wsA, title: 'Multi Workspace Session' })
    const deskResolved = await resolveAntigravityBlankSession('desk-outside-session')
    expect(deskResolved).toMatchObject({ conversationId: 'desk-outside-session', cwd: fakeHome, title: 'Desktop outside preview title' })

    // 3. queryAntigravityDbRunStatus accurately reflects running vs killed
    expect(await queryAntigravityDbRunStatus('multi-ws-session')).toMatchObject({ running: true, killed: false })
    expect(await queryAntigravityDbRunStatus('killed-running')).toMatchObject({ running: false, killed: true })

    // 4. Trailing SYSTEM_MESSAGE == step_count, killed=1, lagged step_count=0 all settle cleanly
    for (const id of ['trailing-sys-eq-sc', 'killed-running', 'lagged-zero-sc']) {
      const evs = (await loadTranscriptEvents(id, `acp:${id}`)).map(e => e.event)
      expect(evs.at(-1)).toMatchObject({ type: 'turn/end', data: { reason: { kind: 'aborted', reason: { kind: 'system' } } } })
    }

    // 5. PLANNER_RESPONSE|ERROR + GENERIC|INVALID + interrupted 2nd parallel tool call
    const batch = (await loadTranscriptEvents('planner-err-invalid-batch', 'acp:planner-err-invalid-batch')).map(e => e.event)
    const toolCalls = batch.filter(e => e.type === 'tool/call')
    expect(toolCalls).toHaveLength(2)
    expect(toolCalls[0]!.data).toMatchObject({ status: 'failed' })
    expect(toolCalls[1]!.data).toMatchObject({ status: 'failed' })
    expect(batch.at(-1)).toMatchObject({
      type: 'turn/end',
      data: { reason: { kind: 'error', error: { code: 'PROVIDER_ERROR', message: 'stream reading error: unexpected EOF' } } },
    })

    // 6. Discovery exposes preview fallback + DB subagent lineage + outside-of-project desktop session
    const discovered = await discoverAntigravitySessions('', 50)
    expect(discovered.find(s => s.conversationId === 'desk-outside-session')?.title).toBe('hello desktop')
    expect(discovered.find(s => s.conversationId === 'preview-only-session')?.title).toBe('Windows preview fallback title')
    expect(discovered.find(s => s.conversationId === 'subagent-db-only')).toMatchObject({
      parentNativeId: 'desk-outside-session',
      agentRole: 'Slide Auditor',
      title: 'Slide Auditor',
    })

    // 7. Percent-encoded Windows drive URI pattern (95 real rows)
    expect(parseAntigravityWorkspaceUri('file:///c%3A/Users/alice/project')).toContain('Users/alice/project')
  })
})
