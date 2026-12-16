import { describe, expect, it, vi } from 'vitest'
import { createRequire } from 'node:module'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import type { AgentAcpFrameData } from '@dsh-remote/protocol'
import { AcpVirtualHarness } from '../src/acp/virtual-harness.js'

const fc = createRequire('/mnt/cache/src/hapi-dsh/tooling/utg-kit/package.json')('fast-check') as {
  commands: <M, R>(cmds: unknown[], opts?: Record<string, unknown>) => unknown
  asyncModelRun: <M, R>(setup: () => Promise<{ model: M; real: R }> | { model: M; real: R }, cmds: unknown) => Promise<void>
  assert: (prop: unknown, params?: Record<string, unknown>) => Promise<void>
  asyncProperty: (...args: unknown[]) => unknown
  constant: <T>(v: T) => unknown
  string: (opts?: Record<string, unknown>) => unknown
}
import { acpBackendProvider, type AcpCatalogBackend } from '../src/acp/virtual-catalog.js'
import type { AcpClientLike } from '../src/acp/virtual-contract.js'
import {
  assertAhpTransitionInvariants,
  assertTranscriptBiconditional,
  type AhpThreadSnapshot,
  type AhpTransitionAction,
} from '../src/acp/virtual-state-machine.js'
import { clearTranscriptLoaderCache, loadTranscriptEvents } from '../src/acp/adapters/antigravity/transcript-loader.js'

const signal = new AbortController().signal
const ACP_ENGINES = ['claude'] as const

function createUtgDriver(backend: AcpCatalogBackend, overrides: Partial<AcpClientLike> = {}) {
  let onFrame: ((frame: AgentAcpFrameData) => void) | undefined
  const prompted: Array<{ sessionId: string; text: string }> = []
  const cancelled: string[] = []
  const selectedModels = new Map<string, { provider: AcpCatalogBackend; model: string; reasoningEffort?: string }>()

  const harness = new AcpVirtualHarness({
    createSession: async () => ({ sessionId: 'utg-1' }),
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'utg-1', title: 'UTG Session', createdAt: 1_000, updatedAt: 2_000 }],
    loadSessionHistory: async () => [],
    openStream: async (_id, handler) => {
      onFrame = handler
      return { close: async () => {} }
    },
    prompt: async (sessionId, text) => {
      prompted.push({ sessionId, text })
      return { accepted: true, stopReason: 'in_progress' }
    },
    cancel: async sessionId => {
      cancelled.push(sessionId)
      return { cancelled: true }
    },
    sessionModels: async sessionId => {
      const provider = acpBackendProvider(backend)
      return {
        current: selectedModels.get(sessionId) ?? { provider, model: 'model-a', reasoningEffort: 'medium' },
        routable: true,
        groups: [{
          id: provider,
          label: provider,
          models: [
            { id: 'model-a', label: 'Model A', reasoning: { efforts: [{ id: 'low', label: 'Low' }, { id: 'medium', label: 'Medium' }, { id: 'high', label: 'High' }] } },
            { id: 'model-b', label: 'Model B', reasoning: { efforts: [{ id: 'low', label: 'Low' }, { id: 'medium', label: 'Medium' }, { id: 'high', label: 'High' }] } },
          ],
        }],
        failures: [],
      }
    },
    selectModel: async (sessionId, _b, selection) => {
      selectedModels.set(sessionId, selection)
      return selection
    },
    listDirectory: async () => ({}),
    respond: async () => ({}),
    ...overrides,
  }, { deviceId: 'host-utg', name: 'Host' }, backend)

  async function snapshot(nativeId = 'utg-1', externalOnly = false): Promise<AhpThreadSnapshot> {
    const meta = await harness.sourceSnapshot(nativeId)
    const queue = await harness.sourceCall(nativeId, 'thread/queue/list', {}, signal) as { data: Array<{ id: string }> }
    const threadRead = await harness.sourceCall(nativeId, 'thread/read', {}, signal) as { thread?: { threadSettings?: { activePermissionProfile?: { id?: string } } } }
    const catalog = await harness.sourceCatalog()
    const inCatalog = catalog.some(item => item.nativeId === nativeId)
    const status = meta.pendingRequests.length > 0 ? 'waiting' : meta.running ? 'running' : 'idle'
    const activeTurnId = status === 'idle' ? null : meta.nativeId
    const steerCap = meta.steerSupported ?? true
    return {
      status,
      queueIds: queue.data.map(row => row.id),
      title: meta.title,
      steerSupported: steerCap,
      externalOnly,
      activeTurnId,
      capabilities: { send: true, steer: steerCap, cancel: steerCap },
      queueSteerAllowed: status !== 'idle' ? steerCap && activeTurnId !== null : false,
      selection: meta.selection,
      pendingModel: meta.pendingModel,
      permission: threadRead.thread?.threadSettings?.activePermissionProfile?.id,
      updatedAt: meta.updatedAt,
      maxSeq: meta.entries.at(-1)?.event.seq ?? -1,
      archived: !inCatalog,
      deleted: !inCatalog,
    }
  }

  async function step<T = unknown>(
    action: AhpTransitionAction,
    execute: () => Promise<T>,
    options: { nativeId?: string; externalOnly?: boolean } = {},
  ): Promise<{ ok: boolean; value?: T; errorCode?: string; before: AhpThreadSnapshot; after: AhpThreadSnapshot }> {
    const nativeId = options.nativeId ?? 'utg-1'
    const before = await snapshot(nativeId, options.externalOnly ?? false)
    let ok = true
    let value: T | undefined
    let errorCode: string | undefined
    try {
      value = await execute()
    } catch (err) {
      ok = false
      errorCode = (err as { code?: string })?.code ?? (err instanceof Error ? err.message : String(err))
    }
    const after = await snapshot(nativeId, options.externalOnly ?? false)
    const effectiveAction = action.kind === 'queue/add' && ok
      ? { ...action, id: (value as { queuedSubmission?: { id?: string } } | undefined)?.queuedSubmission?.id ?? action.id }
      : action
    assertAhpTransitionInvariants(before, effectiveAction, { ok, errorCode }, after)
    return { ok, value, errorCode, before, after }
  }

  const emitUpdate = (update: Record<string, unknown>, nativeId = 'utg-1') => {
    onFrame?.({
      frame: { method: 'session/update', params: { sessionId: nativeId, update } },
    } as AgentAcpFrameData)
  }

  return { harness, prompted, cancelled, snapshot, step, emitUpdate }
}

describe('UTG Operation Specs & Protocol Invariants (Multi-Engine)', () => {
  it.each(ACP_ENGINES)('verifies all 13 UTG transition action kinds on %s', async backend => {
    const d = createUtgDriver(backend)
    try {
      await d.harness.sourceCatalog()

      // 1. prompt: idle -> running
      const r1 = await d.step({ kind: 'prompt' }, () => d.harness.sourceCall('utg-1', 'session/prompt', {
        requestId: 'p1',
        content: [{ type: 'text', text: 'turn 1' }],
      }, signal))
      expect(r1.ok).toBe(true)
      expect(r1.after.status).toBe('running')

      // 2. Violating prompts while running: empty & >10 images MUST fail without mutating status/queue
      const rEmpty = await d.step({ kind: 'prompt', empty: true }, () => d.harness.sourceCall('utg-1', 'session/prompt', {
        requestId: 'p-empty',
        content: [],
      }, signal))
      expect(rEmpty.ok).toBe(false)

      const rTooManyImg = await d.step({ kind: 'prompt', imageCount: 11 }, () => d.harness.sourceCall('utg-1', 'session/prompt', {
        requestId: 'p-imgs',
        content: Array(11).fill({ type: 'image' }),
      }, signal))
      expect(rTooManyImg.ok).toBe(false)

      // 3. Queue add (x3), update (empty + valid), reorder (mismatch + valid), delete (exact ID removal)
      const q1 = await d.step({ kind: 'queue/add', id: 'q1' }, () => d.harness.sourceCall('utg-1', 'thread/queue/add', {
        clientUserMessageId: 'q1',
        input: [{ type: 'text', text: 'queued 1' }],
      }, signal) as Promise<{ queuedSubmission: { id: string } }>)
      const q2 = await d.step({ kind: 'queue/add', id: 'q2' }, () => d.harness.sourceCall('utg-1', 'thread/queue/add', {
        clientUserMessageId: 'q2',
        input: [{ type: 'text', text: 'queued 2' }],
      }, signal) as Promise<{ queuedSubmission: { id: string } }>)
      const qDrop = await d.step({ kind: 'queue/add', id: 'q-drop' }, () => d.harness.sourceCall('utg-1', 'thread/queue/add', {
        clientUserMessageId: 'q-drop',
        input: [{ type: 'text', text: 'queued to delete' }],
      }, signal) as Promise<{ queuedSubmission: { id: string } }>)
      const q1Id = q1.value!.queuedSubmission.id
      const q2Id = q2.value!.queuedSubmission.id
      const qDropId = qDrop.value!.queuedSubmission.id

      const deletedQ = await d.step({ kind: 'queue/delete', id: qDropId }, () => d.harness.sourceCall('utg-1', 'thread/queue/delete', {
        queuedSubmissionId: qDropId,
      }, signal))
      expect(deletedQ.ok).toBe(true)
      expect(deletedQ.after.queueIds).toEqual([q1Id, q2Id])

      const badEdit = await d.step({ kind: 'queue/update', id: q1Id, empty: true }, () => d.harness.sourceCall('utg-1', 'thread/queue/update', {
        queuedSubmissionId: q1Id,
        input: [{ type: 'text', text: '   ' }],
      }, signal))
      expect(badEdit.ok).toBe(false)

      const goodEdit = await d.step({ kind: 'queue/update', id: q1Id }, () => d.harness.sourceCall('utg-1', 'thread/queue/update', {
        queuedSubmissionId: q1Id,
        input: [{ type: 'text', text: 'queued 1 edited' }],
      }, signal))
      expect(goodEdit.ok).toBe(true)

      const badReorder = await d.step({ kind: 'queue/reorder', ids: [q1Id] }, () => d.harness.sourceCall('utg-1', 'thread/queue/reorder', {
        queuedSubmissionIds: [q1Id],
      }, signal))
      expect(badReorder.ok).toBe(false)

      const goodReorder = await d.step({ kind: 'queue/reorder', ids: [q2Id, q1Id] }, () => d.harness.sourceCall('utg-1', 'thread/queue/reorder', {
        queuedSubmissionIds: [q2Id, q1Id],
      }, signal))
      expect(goodReorder.ok).toBe(true)
      expect(goodReorder.after.queueIds).toEqual([q2Id, q1Id])

      // 4. Mid-turn selectModel & settings/update (INV-CONFIG-ANYTIME + INV-READ-YOUR-WRITES + INV-DURABILITY)
      const provider = acpBackendProvider(backend)
      const wireSessionId = `${backend}:utg-1`
      const selModel = { provider, model: 'model-b', reasoningEffort: 'high' }
      const modelRes = await d.step({ kind: 'selectModel', selection: selModel }, async () => {
        const res = await d.harness.dispatch('session/selectModel', {
          args: { request: { sessionId: wireSessionId, provider, model: 'model-b', reasoningEffort: 'high' } },
        }, signal) as { ok: boolean; value?: { ok?: boolean; error?: { code?: string; message?: string } }; error?: { code?: string; message?: string } }
        if (!res.ok) throw Object.assign(new Error(res.error?.message ?? 'dispatch failed'), { code: res.error?.code })
        if (res.value && res.value.ok === false) throw Object.assign(new Error(res.value.error?.message ?? 'selectModel failed'), { code: res.value.error?.code })
        return res.value
      })
      expect(modelRes.ok).toBe(true)

      const selModel2 = { provider, model: 'model-a', reasoningEffort: 'low' }
      const settingsRes = await d.step({ kind: 'settings/update', selection: selModel2, permission: 'workspace-write' }, () => d.harness.sourceCall('utg-1', 'thread/settings/update', {
        model: 'model-a',
        reasoningEffort: 'low',
        permissions: 'workspace-write',
      }, signal))
      expect(settingsRes.ok).toBe(true)

      // 5. Violating queue/start while running MUST reject & preserve exact queue set
      const badStart = await d.step({ kind: 'queue/start', id: q2Id }, () => d.harness.sourceCall('utg-1', 'thread/queue/start', {
        queuedSubmissionId: q2Id,
      }, signal))
      expect(badStart.ok).toBe(false)

      // 6. Rename: blank rejected without side effects; valid applied read-your-writes & preserves queue
      const badRename = await d.step({ kind: 'rename', title: '   ' }, () => d.harness.sourceCall('utg-1', 'thread/name/set', {
        name: '   ',
      }, signal))
      expect(badRename.ok).toBe(false)

      const goodRename = await d.step({ kind: 'rename', title: 'MPT' }, () => d.harness.sourceCall('utg-1', 'thread/name/set', {
        name: 'MPT',
      }, signal))
      expect(goodRename.ok).toBe(true)
      expect(goodRename.after.title).toBe('MPT')

      // 7. Destructive surgery while running MUST reject (`INV-SURGERY-MUTEX`)
      for (const method of ['thread/archive', 'thread/delete', 'thread/revert', 'thread/inject_items', 'thread/compact/start', 'rollout/compress'] as const) {
        const res = await d.step({ kind: 'surgery', method }, () => d.harness.sourceCall('utg-1', method, {}, signal))
        expect(res.ok).toBe(false)
      }

      // 8. Queue steer interrupts active turn and drains target item
      const steered = await d.step({ kind: 'queue/steer', id: q1Id }, () => d.harness.sourceCall('utg-1', 'hhpi/queue/steer', {
        queuedSubmissionId: q1Id,
      }, signal))
      expect(steered.ok).toBe(true)
      expect(d.cancelled).toContain('utg-1')
      await vi.waitFor(() => expect(d.prompted.at(-1)?.text).toBe('queued 1 edited'))

      // 9. Fatal turn/end preserves remaining queue (`INV-DURABILITY`)
      await d.step({ kind: 'turn/end', fatal: true }, async () => {
        d.emitUpdate({ sessionUpdate: 'prompt_failed', code: 'UNAUTHENTICATED', message: 'Fatal error' })
      })

      // 10. Explicit queue/start when idle consumes q2Id -> running
      const started = await d.step({ kind: 'queue/start', id: q2Id }, () => d.harness.sourceCall('utg-1', 'thread/queue/start', {
        queuedSubmissionId: q2Id,
      }, signal))
      expect(started.ok).toBe(true)
      expect(started.after.status).toBe('running')
      expect(started.after.queueIds).toEqual([])

      // 11. Add q3, cancel (`turn/interrupt`) preserves q3, restart q3, then normal `turn/end` drains q4 (`INV-SCHEDULER-ORDER`)
      const q3 = await d.step({ kind: 'queue/add', id: 'q3' }, () => d.harness.sourceCall('utg-1', 'thread/queue/add', {
        clientUserMessageId: 'q3',
        input: [{ type: 'text', text: 'queued 3' }],
      }, signal) as Promise<{ queuedSubmission: { id: string } }>)
      const q3Id = q3.value!.queuedSubmission.id

      const cancelled = await d.step({ kind: 'turn/interrupt' }, () => d.harness.sourceCall('utg-1', 'session/cancel', {}, signal))
      expect(cancelled.ok).toBe(true)
      expect(cancelled.after.status).toBe('idle')
      expect(cancelled.after.queueIds).toEqual([q3Id])

      await d.step({ kind: 'queue/start', id: q3Id }, () => d.harness.sourceCall('utg-1', 'thread/queue/start', {
        queuedSubmissionId: q3Id,
      }, signal))
      const q4 = await d.step({ kind: 'queue/add', id: 'q4' }, () => d.harness.sourceCall('utg-1', 'thread/queue/add', {
        clientUserMessageId: 'q4',
        input: [{ type: 'text', text: 'queued 4 auto-drain' }],
      }, signal) as Promise<{ queuedSubmission: { id: string } }>)
      expect(q4.ok).toBe(true)

      await d.step({ kind: 'turn/end' }, async () => {
        d.emitUpdate({ sessionUpdate: 'agent_message_chunk', text: 'done' })
        d.emitUpdate({ sessionUpdate: 'prompt_completed', stopReason: 'end_turn' })
        await vi.waitFor(() => expect(d.prompted.at(-1)?.text).toBe('queued 4 auto-drain'))
      })
    } finally {
      await d.harness.close()
    }
  })

  it('fuzzes interleaved UTG protocol transitions via fast-check asyncModelRun with zero invariant violations', async () => {
    const d = createUtgDriver('claude')
    let seq = 0
    try {
      await d.step({ kind: 'prompt' }, () => d.harness.sourceCall('utg-1', 'session/prompt', {
        content: [{ type: 'text', text: 'seed turn' }],
      }, signal))

      const cmds = [
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            const cid = `fc-q-${++seq}`
            const r = await real.step({ kind: 'queue/add', id: cid }, () => real.harness.sourceCall('utg-1', 'thread/queue/add', {
              clientUserMessageId: cid,
              input: [{ type: 'text', text: `msg ${cid}` }],
            }, signal))
            expect(r.ok).toBe(true)
          },
          toString: () => 'QueueAdd',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            const snap = await real.snapshot('utg-1')
            if (!snap.queueIds.length) return
            const target = snap.queueIds[snap.queueIds.length - 1]!
            await real.step({ kind: 'queue/delete', id: target }, () => real.harness.sourceCall('utg-1', 'thread/queue/delete', {
              queuedSubmissionId: target,
            }, signal))
          },
          toString: () => 'QueueDelete',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            const snap = await real.snapshot('utg-1')
            if (snap.queueIds.length < 2) return
            const reversed = [...snap.queueIds].reverse()
            await real.step({ kind: 'queue/reorder', ids: reversed }, () => real.harness.sourceCall('utg-1', 'thread/queue/reorder', {
              queuedSubmissionIds: reversed,
            }, signal))
          },
          toString: () => 'QueueReorder',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            await real.step({ kind: 'rename', title: `Title-${++seq}` }, () => real.harness.sourceCall('utg-1', 'thread/name/set', {
              name: `Title-${seq}`,
            }, signal))
          },
          toString: () => 'RenameValid',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            await real.step({ kind: 'rename', title: '   ' }, () => real.harness.sourceCall('utg-1', 'thread/name/set', {
              name: '   ',
            }, signal))
          },
          toString: () => 'RenameBlankRejected',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            const model = seq % 2 === 0 ? 'model-a' : 'model-b'
            await real.step({ kind: 'settings/update', selection: { provider: acpBackendProvider('claude'), model, reasoningEffort: 'high' }, permission: 'workspace-write' }, () => real.harness.sourceCall('utg-1', 'thread/settings/update', {
              model,
              reasoningEffort: 'high',
              permissions: 'workspace-write',
            }, signal))
          },
          toString: () => 'SettingsUpdate',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            const snap = await real.snapshot('utg-1')
            if (snap.status === 'running') {
              await real.step({ kind: 'surgery', method: 'thread/delete' }, () => real.harness.sourceCall('utg-1', 'thread/delete', {}, signal))
            }
          },
          toString: () => 'SurgeryWhileRunningRejected',
        }),
        fc.constant({
          check: () => true,
          async run(_m: unknown, real: typeof d) {
            const snap = await real.snapshot('utg-1')
            if (snap.status === 'running') {
              await real.step({ kind: 'turn/interrupt' }, () => real.harness.sourceCall('utg-1', 'session/cancel', {}, signal))
            } else if (snap.queueIds.length > 0) {
              await real.step({ kind: 'queue/start', id: snap.queueIds[0] }, () => real.harness.sourceCall('utg-1', 'thread/queue/start', {
                queuedSubmissionId: snap.queueIds[0],
              }, signal))
            } else {
              await real.step({ kind: 'prompt' }, () => real.harness.sourceCall('utg-1', 'session/prompt', {
                content: [{ type: 'text', text: `prompt-${++seq}` }],
              }, signal))
            }
          },
          toString: () => 'ToggleRunInterruptOrStart',
        }),
      ]
      await fc.assert(
        fc.asyncProperty(fc.commands(cmds, { maxCommands: 14 }), async (c: unknown) => {
          await fc.asyncModelRun(() => ({ model: {}, real: d }), c)
        }),
        { numRuns: 18 },
      )
    } finally {
      await d.harness.close()
    }
  })

  it('reports native AGY terminal state and rejects host queue operations', async () => {
    const id = 'utg-1'
    const turnId = 'agy:utg-1:input:12'
    const runtimeEpoch = 'utg-terminal'
    let state: { phase: string; turnId?: string; revision: number; runtimeEpoch: string } = {
      phase: 'idle', revision: 1, runtimeEpoch,
    }
    const call: NonNullable<AcpClientLike['call']> = vi.fn(async (method, params) => {
      if (method === 'dsh/sessionResolve') return { found: true, cwd: '/repo', runtimeState: state }
      if (method === 'session/prompt') {
        expect(params).toMatchObject({ sessionId: id, prompt: [{ type: 'text', text: 'hello' }], operationId: 'utg-send' })
        state = { phase: 'running', turnId, revision: 2, runtimeEpoch }
        return { accepted: true, runtimeState: state }
      }
      throw new Error('Unexpected AGY call ' + method)
    })
    const d = createUtgDriver('antigravity', { call })
    try {
      const idle = await d.harness.sourceSnapshot(id)
      expect(idle).toMatchObject({ running: false, activeTurnId: null, queueOwner: 'client' })
      const sent = await d.harness.sourceCall(id, 'session/prompt', {
        requestId: 'utg-send', content: [{ type: 'text', text: 'hello' }],
      }, signal)
      expect(sent).toMatchObject({ accepted: true, queued: false, runtimeState: { phase: 'running', turnId, runtimeEpoch, revision: 2 } })
      expect(await d.harness.sourceMetadata(id)).toMatchObject({ running: true, activeTurnId: turnId, steerSupported: true })
      for (const method of [
        'thread/queue/add', 'thread/queue/list', 'thread/queue/update', 'thread/queue/delete',
        'thread/queue/reorder', 'thread/queue/start', 'hhpi/queue/list', 'hhpi/queue/steer',
        'hhpi/queue/pause', 'hhpi/queue/resume', 'hhpi/queue/resolveUnverified',
      ]) {
        await expect(d.harness.sourceCall(id, method, { input: [{ type: 'text', text: 'queued' }] }, signal))
          .rejects.toMatchObject({ code: 'METHOD_NOT_SUPPORTED' })
      }
      expect(d.prompted).toEqual([])
      expect(d.cancelled).toEqual([])

      // An observed active pane can be busy before its native input step is identifiable;
      // cancel/steer still work immediately via native Escape without waiting for SQLite flush.
      state = { phase: 'running', revision: 3, runtimeEpoch }
      d.emitUpdate({ sessionUpdate: 'terminal_state', ...state })
      expect(await d.harness.sourceMetadata(id)).toMatchObject({ running: true, activeTurnId: null, steerSupported: true })
      state = { phase: 'idle', revision: 4, runtimeEpoch }
      d.emitUpdate({ sessionUpdate: 'terminal_state', ...state })
      d.emitUpdate({ sessionUpdate: 'terminal_state', phase: 'running', turnId, runtimeEpoch, revision: 2 })
      expect(await d.harness.sourceMetadata(id)).toMatchObject({ running: false, activeTurnId: null, queueOwner: 'client' })
    } finally {
      await d.harness.close()
    }
  })

  it('enforces biconditional transcript reconciliation on Antigravity real transcript loader', async () => {
    const tmpBase = await mkdtemp(join(tmpdir(), 'utg-biconditional-'))
    const stamp = () => new Date().toISOString()
    try {
      // 1. Antigravity active background task + "Waiting." -> stays open
      const convBg = 'utg-bg-active'
      const bgLogs = join(tmpBase, convBg, '.system_generated', 'logs')
      await mkdir(bgLogs, { recursive: true })
      const bgRecords = [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: stamp(), content: 'Build APK' },
        { step_index: 1, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: stamp(), tool_calls: [{ name: 'run_command', args: { CommandLine: 'build-apk.sh' } }] },
        { step_index: 2, type: 'GENERIC', status: 'RUNNING', created_at: stamp(), content: `Tool is running as a background task with task id: ${convBg}/task-5\nTask Description: Build APK\nTask logs are available at: file:///tmp/task-5.log` },
        { step_index: 3, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: stamp(), content: 'Waiting for build.' },
      ]
      await writeFile(join(bgLogs, 'transcript.jsonl'), bgRecords.map(r => JSON.stringify(r)).join('\n') + '\n')
      clearTranscriptLoaderCache()
      const bgEvents = await loadTranscriptEvents(convBg, `acp:${convBg}`, tmpBase)
      assertTranscriptBiconditional(bgRecords, bgEvents)
      expect(bgEvents.at(-1)?.event.type).not.toBe('turn/end')

      // 2. Antigravity background task finished -> closes as completed
      const bgDoneRecords = [
        ...bgRecords,
        { step_index: 4, type: 'SYSTEM_MESSAGE', status: 'DONE', created_at: stamp(), content: `Task id "${convBg}/task-5" finished with result:\nCommand exited with code 0.` },
        { step_index: 5, type: 'PLANNER_RESPONSE', status: 'DONE', created_at: stamp(), content: 'Build finished.' },
      ]
      await writeFile(join(bgLogs, 'transcript.jsonl'), bgDoneRecords.map(r => JSON.stringify(r)).join('\n') + '\n')
      clearTranscriptLoaderCache()
      const bgDoneEvents = await loadTranscriptEvents(convBg, `acp:${convBg}`, tmpBase)
      assertTranscriptBiconditional(bgDoneRecords, bgDoneEvents)
      expect(bgDoneEvents.at(-1)?.event.type).toBe('turn/end')

      // 3. Antigravity unrecovered ERROR_MESSAGE -> error turn/end
      const convErr = 'utg-tail-err'
      const errLogs = join(tmpBase, convErr, '.system_generated', 'logs')
      await mkdir(errLogs, { recursive: true })
      const errRecords = [
        { step_index: 0, type: 'USER_INPUT', status: 'DONE', created_at: stamp(), content: 'Hello' },
        { step_index: 1, type: 'ERROR_MESSAGE', status: 'ERROR', created_at: stamp(), content: 'Upstream quota exhausted' },
      ]
      await writeFile(join(errLogs, 'transcript.jsonl'), errRecords.map(r => JSON.stringify(r)).join('\n') + '\n')
      clearTranscriptLoaderCache()
      const errEvents = await loadTranscriptEvents(convErr, `acp:${convErr}`, tmpBase)
      assertTranscriptBiconditional(errRecords, errEvents)
      expect((errEvents.at(-1)?.event.data as { reason?: { kind?: string } })?.reason?.kind).toBe('error')
    } finally {
      clearTranscriptLoaderCache()
      await rm(tmpBase, { recursive: true, force: true })
    }
  })
})
