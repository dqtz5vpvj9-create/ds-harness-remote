import { AcpVirtualHarness } from '../../src/acp/virtual-harness.js'

export function externalTranscript(backend: 'antigravity' | 'claude', loadSessionHistory: (sessionId: string) => Promise<unknown[]>) {
  const unexpected = async (): Promise<never> => { throw new Error('An external transcript read must not start or control a worker.') }
  return new AcpVirtualHarness({
    listWorkspaces: async () => [{ path: '/repo' }],
    listSessions: async () => [{ conversationId: 'external', title: 'External CLI', createdAt: 1, updatedAt: 1 }],
    loadSessionHistory, createSession: unexpected, prompt: unexpected, cancel: unexpected,
    listDirectory: unexpected, respond: unexpected, openStream: unexpected,
  }, { deviceId: 'host', name: 'Host' }, backend)
}
