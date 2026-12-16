import assert from 'node:assert/strict'
import test from 'node:test'
import { describeSourceRecovery, isProgrammingCrash, SourceError } from '../src/remote/errors.ts'
import { SourceGateway } from '../src/remote/gateway.ts'
import { HhpiSourceService } from '../src/remote/service.ts'
import type { SourceAdapter } from '../src/remote/gateway.ts'

test('C3: deterministic programming crashes map to non-retryable INTERNAL_ERROR with actionable recoveryHint, never HISTORY_UNAVAILABLE', async () => {
  assert.equal(isProgrammingCrash(new ReferenceError('extractSearchableEventText is not defined')), true)
  assert.equal(isProgrammingCrash(new TypeError('cannot read properties of undefined')), true)
  assert.equal(isProgrammingCrash(new Error('transient disk busy')), false)

  const internalRecovery = describeSourceRecovery('INTERNAL_ERROR', 'ReferenceError')
  assert.equal(internalRecovery.retryable, false)
  assert.equal(internalRecovery.recoveryAction, 'reload_host')
  assert.ok(internalRecovery.recoveryHint.length > 20)

  let mode: 'crash' | 'wrapped_crash' | 'transient' | 'ok' = 'crash'
  const adapter: SourceAdapter = {
    id: 'test-agy',
    engine: 'antigravity',
    machineId: 'local',
    async list() { return [] },
    async resolve(sessionId) {
      return {
        id: sessionId, machineId: 'local', sourceId: 'test-agy', engine: 'antigravity', nativeId: 'n1',
        title: 't', cwd: '/repo', updatedAt: 1, status: 'idle', activeTurnId: null, pendingRequests: [],
        capabilities: { send: true, steer: false, cancel: false, approve: false, files: false },
      }
    },
    async read(request) {
      if (mode === 'crash') throw new ReferenceError('extractSearchableEventText is not defined')
      if (mode === 'wrapped_crash') throw new SourceError('HISTORY_UNAVAILABLE', 'wrapped', undefined, { cause: new TypeError('cannot read property of undefined') })
      if (mode === 'transient') throw new Error('temporary filesystem lock')
      return {
        session: await this.resolve(request.sessionId),
        epoch: 'e1',
        version: 1,
        entries: [],
        hasBefore: false,
        hasAfter: false,
        context: [],
      }
    },
    async *changes() {},
    async operate() { throw new Error('unused') },
    async create() { throw new Error('unused') },
    async resource() { throw new Error('unused') },
    async resumeContext() { throw new Error('unused') },
    async dispose() {},
  }

  const gateway = new SourceGateway([adapter])
  const service = Object.create(HhpiSourceService.prototype) as HhpiSourceService & {
    ctx: { remoteAccess: { allows: () => boolean } }
    gateway: SourceGateway
  }
  service.ctx = { remoteAccess: { allows: () => true } }
  service.gateway = gateway
  const sessionId = 'hhpi:local:test-agy:antigravity:n1'

  // 1. Programming crash -> INTERNAL_ERROR, retryable: false, actionable recoveryHint
  await assert.rejects(
    () => service.read({ sessionId, limit: 20 }),
    (err: unknown) => {
      const details = (err as { details?: Record<string, unknown> })?.details ?? {}
      assert.equal(details.sourceCode, 'INTERNAL_ERROR')
      assert.equal(details.retryable, false)
      assert.equal(details.causeName, 'ReferenceError')
      assert.equal(details.recoveryAction, 'reload_host')
      assert.equal(typeof details.recoveryHint, 'string')
      assert.ok(String(details.recoveryHint).length > 20)
      return true
    },
  )

  // 1b. Wrapped programming crash inside SourceError('HISTORY_UNAVAILABLE', { cause: TypeError }) MUST still be promoted to non-retryable INTERNAL_ERROR
  mode = 'wrapped_crash'
  await assert.rejects(
    () => service.read({ sessionId, limit: 20 }),
    (err: unknown) => {
      const details = (err as { details?: Record<string, unknown> })?.details ?? {}
      assert.equal(details.sourceCode, 'INTERNAL_ERROR')
      assert.equal(details.retryable, false)
      assert.equal(details.causeName, 'TypeError')
      return true
    },
  )

  // 2. Transient I/O error -> HISTORY_UNAVAILABLE, retryable: true
  mode = 'transient'
  await assert.rejects(
    () => service.read({ sessionId, limit: 20 }),
    (err: unknown) => {
      const details = (err as { details?: Record<string, unknown> })?.details ?? {}
      assert.equal(details.sourceCode, 'HISTORY_UNAVAILABLE')
      assert.equal(details.retryable, true)
      assert.equal(details.recoveryAction, 'resync')
      return true
    },
  )

  // 3. Recovery: once fault clears, same session reads cleanly
  mode = 'ok'
  const page = await service.read({ sessionId, limit: 20 })
  assert.equal(page.epoch, 'e1')
  await gateway.dispose()
})
