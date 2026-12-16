import { describe, expect, it } from 'vitest'
import { ACP_METHOD_ALLOWLIST, parseAcpCall } from '../src/acp/method-policy.js'
import { RpcError } from '../src/safe-error.js'

describe('ACP method policy', () => {
  it('exposes a fixed allowlist including initialize', () => {
    expect(ACP_METHOD_ALLOWLIST).toEqual([
      'dsh/sessionArchive',
      'dsh/toolCall',
      'dsh/sessionModels',
      'dsh/selectModel',
      'dsh/selectPermission',
      'session/set_mode',
      'initialize',
      'session/new',
      'session/load',
      'session/resume',
      'session/close',
      'session/prompt',
      'session/cancel',
      'dsh/directoryList',
      'dsh/workspaceList',
      'dsh/syncKnownRuns',
      'dsh/sessionList',
      'dsh/sessionResolve',
      'dsh/sessionHistory',
      'dsh/executorSnapshot',
      'dsh/executorEnqueue',
      'dsh/executorOperate',
    ])
  })

  it('accepts text-only prompts and rejects unknown methods', () => {
    expect(parseAcpCall('initialize', { protocolVersion: 1, backend: 'antigravity' })).toMatchObject({ method: 'initialize' })
    expect(parseAcpCall('session/new', { cwd: '/tmp/project', backend: 'antigravity' })).toMatchObject({ method: 'session/new' })
    expect(parseAcpCall('session/load', { sessionId: 'sess_1', backend: 'antigravity' })).toMatchObject({ method: 'session/load' })
    expect(parseAcpCall('session/prompt', {
      sessionId: 'sess_1',
      prompt: [{ type: 'text', text: 'hello' }],
    })).toMatchObject({ method: 'session/prompt' })

    expect(() => parseAcpCall('process/exec', {})).toThrow(RpcError)
    // Valid 256-char public operationId + `:start` suffix (262 chars) MUST pass executor write & snapshot lookup!
    const op256 = 'a'.repeat(256)
    expect(parseAcpCall('dsh/executorOperate', {
      sessionId: 'sess_1',
      operationId: `${op256}:start`,
      action: 'start_item',
      itemId: `queue:${op256}`,
      expectedVersion: 1,
    })).toMatchObject({ method: 'dsh/executorOperate' })
    expect(parseAcpCall('dsh/executorSnapshot', {
      sessionId: 'sess_1',
      lookupOperationId: `${op256}:start`,
    })).toMatchObject({ method: 'dsh/executorSnapshot' })
    for (const method of ['toString', 'constructor', '__proto__']) {
      expect(() => parseAcpCall(method, {})).toThrow(RpcError)
    }
    expect(() => parseAcpCall('session/prompt', {
      sessionId: 'sess_1',
      prompt: [{ type: 'image', data: 'aaaa' }],
    })).toThrow(RpcError)
    expect(() => parseAcpCall('session/new', {
      cwd: '/tmp/project',
      mcpServers: [{ name: 'blocked' }],
    })).toThrow(RpcError)
  })
})
