import { expect, it, vi } from 'vitest'
import { parseAgyModels, resolveAgyDisplayModel } from '../src/acp/adapters/antigravity/models.js'
import { discoverAntigravitySessions, effectiveAgySelection } from '../src/acp/adapters/antigravity/transcript-loader.js'

it('resolves the effective AGY model from settings and the most recent session change without selecting a model', async () => {
  const { mkdtemp, mkdir, writeFile, rm } = await import('node:fs/promises')
  const { join } = await import('node:path')
  const { tmpdir } = await import('node:os')
  const root = await mkdtemp(join(tmpdir(), 'agy-effective-'))
  const brainDir = join(root, 'brain'), logs = join(brainDir, 'conv-test', '.system_generated', 'logs')
  const catalog = parseAgyModels('gemini-4-carbon-low\tGemini 4 Carbon (Low)\ngemini-4-carbon-medium\tGemini 4 Carbon (Medium)')
  const medium = { provider: 'antigravity', model: 'gemini-4-carbon', reasoningEffort: 'medium' }
  expect(resolveAgyDisplayModel(undefined, 'Gemini 4 Carbon (Medium)')).toEqual({ ...medium, model: 'Gemini 4 Carbon' })
  expect(resolveAgyDisplayModel(catalog, 'GEMINI-4-CARBON-MEDIUM')).toEqual(medium)
  const models = () => effectiveAgySelection('conv-test', brainDir, catalog)
  try {
    await mkdir(logs, { recursive: true })
    await writeFile(join(root, 'settings.json'), JSON.stringify({ model: 'gemini-4-carbon-low' }))
    await expect(models()).resolves.toMatchObject({ ...medium, reasoningEffort: 'low' })
    const change = (model: string) => ({ type: 'USER_INPUT', content: '<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection` from Previous to ' + model + '.\n</USER_SETTINGS_CHANGE>' })
    await writeFile(join(logs, 'transcript.jsonl'), [change('Gemini 4 Carbon (Low)'), change('Gemini 4 Carbon (Medium)')].map(r => JSON.stringify(r) + '\n').join(''))
    await expect(models()).resolves.toMatchObject(medium)
    expect(await discoverAntigravitySessions('', 10, brainDir, join(root, 'missing.db'))).toMatchObject([{ conversationId: 'conv-test', selection: medium }])
  } finally { await rm(root, { recursive: true, force: true }) }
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
      receive({ frame: { method: 'session/update', params: { sessionId: 'saved', update: {
        sessionUpdate: 'terminal_state', phase: 'awaiting_approval', turnId: 'native-input-' + id,
      } } } } as Frame)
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
