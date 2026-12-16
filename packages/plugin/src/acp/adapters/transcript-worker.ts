import { Worker } from 'node:worker_threads'
import { MAX_AGENT_ACP_TRANSFER_BYTES } from '@dsh-remote/protocol'

export interface WorkerJsonlRequest {
  kind: 'parseJsonl'
  path: string
  dev: number
  ino: number
  size: number
  mtimeMs: number
  start: number
  append: boolean
  previousNeedsNewline: boolean
  maxRecords?: number | undefined
  maxTransferBytes: number
}

export interface WorkerJsonlResponse<T> {
  records: T[]
  cursor: {
    ino: number
    size: number
    mtimeMs: number
    byteOffset: number
    needsNewline: boolean
  }
  append: boolean
}

const WORKER_SCRIPT = `
'use strict';
const fs = require('node:fs/promises');
const { constants } = require('node:fs');
const { parentPort } = require('node:worker_threads');

function rpcErr(code, message) {
  const err = new Error(message);
  err.code = code;
  return err;
}

async function readRange(filePath, expected, start, end, maxTransferBytes) {
  const handle = await fs.open(filePath, constants.O_RDONLY | (constants.O_NOFOLLOW || 0));
  try {
    const opened = await handle.stat();
    if (end - start > maxTransferBytes) {
      throw rpcErr('HISTORY_TOO_LARGE', 'The native transcript exceeds the history transfer limit.');
    }
    if (!opened.isFile()) throw rpcErr('HISTORY_UNAVAILABLE', 'The native transcript is unavailable.');
    if (opened.dev !== expected.dev || opened.ino !== expected.ino || opened.size < expected.size) {
      throw rpcErr('HISTORY_INCOMPLETE', 'The native transcript changed during the read.');
    }
    const bytes = Buffer.allocUnsafe(end - start);
    let offset = 0;
    while (offset < bytes.length) {
      const { bytesRead } = await handle.read(bytes, offset, bytes.length - offset, start + offset);
      if (!bytesRead) throw rpcErr('HISTORY_INCOMPLETE', 'The native transcript changed during the read.');
      offset += bytesRead;
    }
    return bytes;
  } finally {
    await handle.close();
  }
}

async function parseJsonl(req) {
  const runFrom = async (append, start, prevNeedsNl) => {
    let end = req.maxRecords === undefined ? req.size : Math.min(start + 256 * 1024, req.size);
    let bytes = await readRange(req.path, req, start, end, req.maxTransferBytes);
    while (end < req.size && !bytes.includes(10)) {
      if (bytes.length === req.maxTransferBytes) {
        throw rpcErr('HISTORY_TOO_LARGE', 'A native transcript record exceeds the history transfer limit.');
      }
      end = Math.min(req.size, start + Math.min(req.maxTransferBytes, bytes.length * 2));
      bytes = await readRange(req.path, req, start, end, req.maxTransferBytes);
    }
    if (end < req.size) bytes = bytes.subarray(0, bytes.lastIndexOf(10) + 1);
    const records = [];
    let needsNewline = append && prevNeedsNl;
    let consumed = 0;
    while (consumed < bytes.length) {
      const newline = bytes.indexOf(10, consumed);
      const lineEnd = newline < 0 ? bytes.length : newline;
      const line = bytes.toString('utf8', consumed, lineEnd);
      if (needsNewline && /[^ \\t\\r]/.test(line)) {
        throw rpcErr('HISTORY_INCOMPLETE', 'Adjacent transcript records lack a newline.');
      }
      if (line.trim()) {
        let record;
        try {
          record = JSON.parse(line);
        } catch {
          if (newline >= 0 && append) return runFrom(false, 0, false);
          if (newline >= 0) throw rpcErr('HISTORY_INCOMPLETE', 'Invalid transcript record.');
          break;
        }
        if (!record || typeof record.type !== 'string') {
          throw rpcErr('HISTORY_INCOMPLETE', 'Invalid transcript record.');
        }
        records.push(record);
        needsNewline = true;
      }
      if (newline >= 0) needsNewline = false;
      consumed = newline < 0 ? lineEnd : newline + 1;
      if (records.length === req.maxRecords) break;
    }
    return {
      records,
      cursor: {
        ino: req.ino,
        size: req.size,
        mtimeMs: req.mtimeMs,
        byteOffset: start + consumed,
        needsNewline,
      },
      append,
    };
  };
  return runFrom(req.append, req.start, req.previousNeedsNewline);
}

parentPort.on('message', async (msg) => {
  const { id, payload } = msg;
  try {
    if (payload.kind !== 'parseJsonl') throw new Error('Unknown worker task kind');
    const result = await parseJsonl(payload);
    parentPort.postMessage({ id, ok: true, result });
  } catch (err) {
    parentPort.postMessage({
      id,
      ok: false,
      code: err && typeof err.code === 'string' ? err.code : undefined,
      message: err instanceof Error ? err.message : String(err),
    });
  }
});
`

interface PendingCall {
  resolve: (value: unknown) => void
  reject: (error: Error & { code?: string }) => void
}

let sharedWorker: Worker | undefined
let workerFailed = false
let nextSeq = 0
const pendingCalls = new Map<number, PendingCall>()

function ensureWorker(): Worker | undefined {
  if (workerFailed) return undefined
  if (sharedWorker) return sharedWorker
  try {
    const w = new Worker(WORKER_SCRIPT, { eval: true })
    w.unref()
    w.on('message', (msg: { id: number; ok: boolean; result?: unknown; code?: string; message?: string }) => {
      const call = pendingCalls.get(msg.id)
      if (!call) return
      pendingCalls.delete(msg.id)
      if (pendingCalls.size === 0) w.unref()
      if (msg.ok) {
        call.resolve(msg.result)
      } else {
        const err = Object.assign(new Error(msg.message ?? 'Transcript worker failed.'), msg.code ? { code: msg.code } : {})
        call.reject(err)
      }
    })
    w.on('error', err => {
      sharedWorker = undefined
      workerFailed = true
      for (const [, call] of pendingCalls) call.reject(err instanceof Error ? err : new Error(String(err)))
      pendingCalls.clear()
    })
    w.on('exit', () => {
      if (sharedWorker === w) sharedWorker = undefined
      for (const [, call] of pendingCalls) call.reject(new Error('Transcript worker exited.'))
      pendingCalls.clear()
    })
    sharedWorker = w
    return w
  } catch {
    workerFailed = true
    return undefined
  }
}

function callWorker<T>(payload: unknown): Promise<T> | undefined {
  const w = ensureWorker()
  if (!w) return undefined
  const id = ++nextSeq
  w.ref()
  return new Promise<T>((resolve, reject) => {
    pendingCalls.set(id, { resolve: resolve as (v: unknown) => void, reject })
    w.postMessage({ id, payload })
  })
}

export function offloadJsonlDelta<T>(req: Omit<WorkerJsonlRequest, 'kind' | 'maxTransferBytes'>): Promise<WorkerJsonlResponse<T>> | undefined {
  return callWorker<WorkerJsonlResponse<T>>({
    ...req,
    kind: 'parseJsonl',
    maxTransferBytes: MAX_AGENT_ACP_TRANSFER_BYTES,
  })
}
