import { readFile } from 'node:fs/promises'
import { createConnection } from 'node:net'
import { homedir } from 'node:os'
import { isAbsolute, join } from 'node:path'
import type { MuxEndpoint } from './mux-server.js'
import { TerminalFrameError } from './terminal-frame.js'

// psmux 3.4's picker uses this private reply (src/preview.rs). A targeted
// dump-state temporarily changes active_idx and pushes that frame to every
// attached client. Never retry a failed preview via that broadcast path.
export async function readPsmuxWindow(server: MuxEndpoint, windowId: string): Promise<string> {
  if (!/^[\w-]+$/.test(server.session) || !/^@\d+$/.test(windowId) || !/^[1-9]\d*$/.test(server.pid))
    throw new TerminalFrameError(false)
  const root = process.env.PSMUX_DATA_DIR ?? join(homedir(), '.psmux')
  if (!isAbsolute(root)) throw new TerminalFrameError(false)
  const file = (suffix: string) => readFile(join(root, server.session + suffix), 'utf8').then(s => s.trim())
  try {
    const [owner, port, key] = await Promise.all([file('.pid'), file('.port'), file('.key')])
    if (!/^\d+(?::\d+)?$/.test(owner) || owner.split(':')[0] !== server.pid ||
        !/^[1-9]\d{0,4}$/.test(port) || Number(port) > 65535 || !key || /[\r\n\0]/.test(key))
      throw new TerminalFrameError(false)
    const reply = await new Promise<string>((resolve, reject) => {
      const socket = createConnection({ host: '127.0.0.1', port: Number(port) })
      const chunks: Buffer[] = []
      let size = 0
      const fail = () => { socket.destroy(); reject(new TerminalFrameError()) }
      const deadline = setTimeout(fail, 2500)
      socket.once('close', () => clearTimeout(deadline))
      socket.once('error', fail)
      socket.once('connect', () => socket.end('AUTH ' + key + '\nwindow-dump ' + windowId.slice(1) + ' state\n'))
      socket.on('data', (chunk: Buffer) => {
        size += chunk.length
        if (size > 4 * 1024 * 1024) return fail()
        chunks.push(chunk)
      })
      socket.once('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    })
    if (await file('.pid') !== owner) throw new TerminalFrameError(false)
    const newline = reply.indexOf('\n')
    if (newline < 0 || reply.slice(0, newline).trim() !== 'OK') throw new TerminalFrameError(false)
    return reply.slice(newline + 1)
  } catch (error) {
    if (error instanceof TerminalFrameError) throw error
    throw new TerminalFrameError()
  }
}
