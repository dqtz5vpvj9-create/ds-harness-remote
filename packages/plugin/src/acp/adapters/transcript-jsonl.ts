import { promises as fs, constants, type Stats } from 'node:fs'
import { MAX_AGENT_ACP_TRANSFER_BYTES } from '@dsh-remote/protocol'
import { RpcError } from '../../safe-error.js'

export interface HydratedSessionEvent {
  type: 'event'
  event: {
    type: string
    seq: number
    time: number
    data: unknown
    surfaceOp?: 'append'
  }
}

export interface FileCursor {
  ino: number
  size: number
  mtimeMs: number
  byteOffset: number
  needsNewline: boolean
}

export function sameFile(cursor: FileCursor | undefined, stat: Stats): boolean {
  return cursor?.ino === stat.ino && cursor.byteOffset === stat.size && cursor.size === stat.size && cursor.mtimeMs === stat.mtimeMs
}

export function checkSize(size: number): void {
  if (size > MAX_AGENT_ACP_TRANSFER_BYTES) {
    throw new RpcError('HISTORY_TOO_LARGE', 'The native transcript exceeds the history transfer limit.')
  }
}

export async function readRange(path: string, stat: Stats, start: number): Promise<Buffer> {
  const handle = await fs.open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
  try {
    const opened = await handle.stat()
    checkSize(opened.size)
    if (!opened.isFile()) throw new RpcError('HISTORY_UNAVAILABLE', 'The native transcript is unavailable.')
    if (opened.dev !== stat.dev || opened.ino !== stat.ino || opened.size < stat.size) {
      throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript changed during the read.')
    }
    const bytes = Buffer.allocUnsafe(stat.size - start)
    let offset = 0
    while (offset < bytes.length) {
      const { bytesRead } = await handle.read(bytes, offset, bytes.length - offset, start + offset)
      if (!bytesRead) throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript changed during the read.')
      offset += bytesRead
    }
    return bytes
  } finally { await handle.close() }
}

export async function readDelta<T extends { type: string }>(path: string, stat: Stats, previous?: FileCursor): Promise<{ records: T[]; cursor: FileCursor; append: boolean }> {
  const append = previous !== undefined && previous.ino === stat.ino && stat.size > previous.byteOffset
    && (stat.size > previous.size || (stat.size === previous.size && stat.mtimeMs === previous.mtimeMs))
  const start = append ? previous.byteOffset : 0
  const bytes = await readRange(path, stat, start)
  const records: T[] = []
  let needsNewline = append && previous.needsNewline
  let consumed = 0
  while (consumed < bytes.length) {
    const newline = bytes.indexOf(10, consumed)
    const end = newline < 0 ? bytes.length : newline
    const line = bytes.toString('utf8', consumed, end)
    // A complete final value needs no newline until another value arrives.
    if (needsNewline && /[^ \t\r]/.test(line)) throw new RpcError('HISTORY_INCOMPLETE', 'Adjacent transcript records lack a newline.')
    if (line.trim()) {
      let record: T
      try { record = JSON.parse(line) } catch {
        // A growing in-place rewrite can invalidate the former append boundary.
        if (newline >= 0 && append) return readDelta<T>(path, stat)
        if (newline >= 0) throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
        break
      }
      if (!record || typeof record.type !== 'string') throw new RpcError('HISTORY_INCOMPLETE', 'Invalid transcript record.')
      records.push(record)
      needsNewline = true
    }
    if (newline >= 0) needsNewline = false
    consumed = newline < 0 ? end : newline + 1
  }
  const cursor: FileCursor = { ino: stat.ino, size: stat.size, mtimeMs: stat.mtimeMs, byteOffset: start + consumed, needsNewline }
  return { records, cursor, append }
}

// Loader events cross the local source port by reference. Freeze the entire
// JSON payload once so consumers cannot mutate a previously accepted history.
export function freezeEvent(value: unknown): void {
  if (!value || typeof value !== 'object' || Object.isFrozen(value)) return
  for (const child of Object.values(value)) freezeEvent(child)
  Object.freeze(value)
}

export function requireComplete(cursor: FileCursor): void {
  if (cursor.byteOffset < cursor.size) {
    throw new RpcError('HISTORY_INCOMPLETE', 'The native transcript contains an incomplete or invalid record.')
  }
}
