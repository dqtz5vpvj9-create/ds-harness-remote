import assert from 'node:assert/strict'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { SourceEventIndex } from '../src/remote/event-index.js'

test('SourceEventIndex reuses pagingIndex across repeated reads at unchanged version', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'event-index-paging-gate-'))
  const dbPath = join(dir, 'index.sqlite')
  const session = {
    id: 'hhpi:m1:src:antigravity:s1',
    machineId: 'm1',
    sourceId: 'src',
    engine: 'antigravity' as const,
    nativeId: 's1',
    cwd: '/repo',
    title: 'Paging Reuse Gate',
    createdAt: 1000,
    updatedAt: 1000,
    status: 'idle' as const,
    pendingRequests: [],
    capabilities: { read: true, send: true, cancel: true, approve: true, resume: false },
  }
  const index = new SourceEventIndex(dbPath, session)
  try {
    index.edit(session, () => {
      for (let i = 0; i < 200; i++) {
        index.put(`k:${i}`, {
          type: 'user/message',
          time: 1000 + i,
          surfaceOp: 'append',
          data: {
            id: `m-${i}`,
            role: 'user',
            source: { kind: 'user' },
            content: [{ type: 'text', text: `msg ${i}` }],
          },
        }, [])
      }
    })

    const stmt = (index as unknown as { stmtSelectPageRows: { all: (...args: unknown[]) => unknown[] } }).stmtSelectPageRows
    const origAll = stmt.all.bind(stmt)
    let rebuildCalls = 0
    stmt.all = (...args: unknown[]) => {
      rebuildCalls += 1
      return origAll(...args)
    }

    for (let i = 0; i < 5; i++) {
      const page = index.read({ sessionId: session.id, limit: 20 })
      assert.ok(page.entries.length > 0)
    }
    assert.equal(rebuildCalls, 1, 'pagingIndex must be built only once for unchanged index version')

    // A no-op edit with identical session metadata & no event mutations must NOT invalidate pagingIndex
    index.edit(session, () => {})
    const pageAfterNoop = index.read({ sessionId: session.id, limit: 20 })
    assert.ok(pageAfterNoop.entries.length > 0)
    assert.equal(rebuildCalls, 1, 'no-op edit must not invalidate pagingIndex')
  } finally {
    index.dispose()
    await rm(dir, { recursive: true, force: true })
  }
})
