import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { RpcError } from '../../../safe-error.js'
import { AcpJsonLines } from '../acp-json-lines.js'
import { antigravitySpawnEnv } from '../antigravity-process.js'
import { terminateProcess } from '../terminate-process.js'

type Launch = (binary: string, args: string[], cwd: string) => ChildProcessWithoutNullStreams
const launch: Launch = (binary, args, cwd) => spawn(binary, args, {
  cwd, env: antigravitySpawnEnv(), stdio: 'pipe', windowsHide: true,
})

/** ACP allocates the native row. Release its writer before tmux can resume it. */
export async function bootstrapNativeSession(binary: string, cwd: string, signal: AbortSignal, start: Launch = launch): Promise<string> {
  signal.throwIfAborted()
  const child = start(binary, ['acp', '--stdio'], cwd)
  const lines = new AcpJsonLines(1024 * 1024)
  return new Promise<string>((resolve, reject) => {
    let expected = 1
    let nativeId: string | undefined
    let error: RpcError | undefined
    let closing = false
    let force: ReturnType<typeof setTimeout> | undefined
    let closeDeadline: ReturnType<typeof setTimeout> | undefined
    const startupDeadline = setTimeout(() => finish(undefined, 'ACP_BOOTSTRAP_FAILED'), 30_000)
    const finish = (id?: string, code = 'ACP_BOOTSTRAP_FAILED') => {
      if (closing) return
      closing = true
      clearTimeout(startupDeadline)
      nativeId = id
      if (!id) error = new RpcError(code, 'Antigravity session creation could not be confirmed.')
      // EOF gives the native writer a chance to flush and release the catalog.
      force = setTimeout(() => terminateProcess(child), 500)
      closeDeadline = setTimeout(() => {
        // A descendant can retain a pipe even after the child exits. Never
        // hand out an ID if release of the bootstrap writer is uncertain.
        nativeId = undefined
        error = new RpcError('ACP_BOOTSTRAP_CLOSE_UNCONFIRMED', 'Antigravity did not confirm the bootstrap process closed.')
        signal.removeEventListener('abort', abort)
        child.stdin.destroy()
        child.stdout.destroy()
        child.stderr.destroy()
        reject(error)
      }, 3000)
      child.stdin.end()
    }
    const abort = () => finish(undefined, 'ACP_CLOSED')
    const send = (id: number, method: string, params: unknown) => {
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n')
    }
    child.once('close', () => {
      clearTimeout(startupDeadline)
      clearTimeout(force)
      clearTimeout(closeDeadline)
      signal.removeEventListener('abort', abort)
      if (nativeId) resolve(nativeId)
      else reject(error ?? new RpcError('ACP_BOOTSTRAP_FAILED', 'Antigravity closed before confirming session creation.'))
    })
    child.on('error', () => finish())
    for (const pipe of [child.stdin, child.stdout, child.stderr]) pipe.on('error', () => finish())
    child.stderr.resume()
    child.stdout.on('data', (chunk: Buffer) => {
      if (closing) return
      try {
        const fits = lines.consume(chunk, line => {
          if (closing) return
          const msg = JSON.parse(line.toString('utf8'))
          if (msg.jsonrpc !== '2.0') return finish()
          if (typeof msg.method === 'string' && msg.id === undefined) return
          if (msg.id !== expected || msg.method || msg.error || !msg.result) return finish()
          if (expected === 1 && msg.result.protocolVersion === 1) {
            expected = 2
            send(2, 'session/new', { cwd, mcpServers: [] })
          } else if (expected === 2 && typeof msg.result.sessionId === 'string' && /^[a-zA-Z0-9_-]{1,256}$/.test(msg.result.sessionId)) {
            finish(msg.result.sessionId)
          } else finish()
        })
        if (!fits) finish()
      } catch { finish() }
    })
    signal.addEventListener('abort', abort, { once: true })
    if (signal.aborted) abort()
    else send(1, 'initialize', { protocolVersion: 1, clientCapabilities: {} })
  })
}
