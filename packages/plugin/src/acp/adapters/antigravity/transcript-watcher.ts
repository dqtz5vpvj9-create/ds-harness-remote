import { promises as fs, statSync } from 'node:fs'
import { StringDecoder } from 'node:string_decoder'
import { readDelta, sameFile, type FileCursor } from '../transcript-jsonl.js'
import { join } from 'node:path'
import { EventEmitter } from 'node:events'
import { homedir } from 'node:os'
import type { AntigravityEvents, StepLogRecord } from './types.js'

export class TranscriptWatcher extends EventEmitter {
  private offset: number | undefined = 0
  private readonly decoder = new StringDecoder('utf8')
  private reading?: Promise<void>
  private rescan = false
  private fullCursor?: FileCursor
  private readonly fullThinking = new Map<number, string>()
  private lineRemainder = ''
  private pollTimer?: NodeJS.Timeout
  private closed = false
  private readonly transcriptPath: string
  private readonly transcriptFullPath: string

  constructor(
    readonly conversationId: string,
    readonly baseDir: string = join(homedir(), '.gemini/antigravity-cli/brain'),
    options: { startFromEnd?: boolean } = {},
  ) {
    super()
    const brainDir = join(this.baseDir, conversationId, '.system_generated/logs')
    this.transcriptPath = join(brainDir, 'transcript.jsonl')
    this.transcriptFullPath = join(brainDir, 'transcript_full.jsonl')
    if (options.startFromEnd) {
      // Capture the boundary before the worker can accept its first prompt.
      try { this.offset = statSync(this.transcriptPath, { throwIfNoEntry: false })?.size ?? 0 }
      catch { this.offset = undefined }
    }
  }

  override on<U extends keyof AntigravityEvents>(event: U, listener: AntigravityEvents[U]): this {
    return super.on(event, listener)
  }

  override emit<U extends keyof AntigravityEvents>(event: U, ...args: Parameters<AntigravityEvents[U]>): boolean {
    return super.emit(event, ...args)
  }

  /**
   * 启动增量文件监听
   */
  start(intervalMs = 250): void {
    if (this.closed) return
    const poll = async () => {
      try {
        await this.flush()
      } catch {
        // 文件可能尚未创建或临时锁占用，静默重试
      }
      if (!this.closed) {
        this.pollTimer = setTimeout(poll, intervalMs)
        this.pollTimer.unref?.()
      }
    }
    void poll()
  }

  stop(): void {
    this.closed = true
    if (this.pollTimer !== undefined) {
      clearTimeout(this.pollTimer)
      this.pollTimer = undefined
    }
  }

  /**
   * 立即触发一次读取（同步/主动检查）
   */
  flush(): Promise<void> {
    if (this.closed) return Promise.resolve()
    this.rescan = true
    return this.reading ??= this.drainReads()
  }

  private async drainReads(): Promise<void> {
    try {
      do {
        this.rescan = false
        await this.readNewLines()
        // Cover appends observed by flush callers while the previous read was in flight.
      } while (this.rescan && !this.closed)
    } finally { this.reading = undefined }
  }

  private async readNewLines(): Promise<void> {
    let stat
    try {
      stat = await fs.stat(this.transcriptPath)
    } catch {
      return
    }

    // A temporarily inaccessible transcript starts at its first observable end.
    this.offset ??= stat.size
    if (stat.size <= this.offset) return

    const handle = await fs.open(this.transcriptPath, 'r')
    try {
      const bytesToRead = stat.size - this.offset
      const buffer = Buffer.alloc(bytesToRead)
      const { bytesRead } = await handle.read(buffer, 0, bytesToRead, this.offset)
      this.offset += bytesRead

      const text = this.lineRemainder + this.decoder.write(buffer.subarray(0, bytesRead))
      const lines = text.split('\n')
      this.lineRemainder = lines.pop() ?? ''

      for (const line of lines) {
        const trimmed = line.trim()
        if (!trimmed) continue
        await this.parseAndDispatch(trimmed)
      }
    } finally {
      await handle.close()
    }
  }

  private async parseAndDispatch(rawLine: string): Promise<void> {
    let record: StepLogRecord
    try {
      record = JSON.parse(rawLine) as StepLogRecord
    } catch {
      return
    }

    if (record.type === 'PLANNER_RESPONSE' && record.truncated_fields?.includes('thinking')) {
      record = await this.enrichFromFullTranscript(record)
    }

    if (this.closed) return
    this.emit('step', record)

    if (record.type === 'PLANNER_RESPONSE') {
      if (record.thinking && record.thinking.trim() !== '') {
        this.emit('thinking', {
          stepIndex: record.step_index,
          thinking: record.thinking,
          createdAt: record.created_at,
        })
      }
      if (Array.isArray(record.tool_calls) && record.tool_calls.length > 0) {
        this.emit('toolCall', {
          stepIndex: record.step_index,
          toolCalls: record.tool_calls,
          createdAt: record.created_at,
        })
      }
      if (record.content && record.content.trim() !== '') {
        this.emit('message', {
          stepIndex: record.step_index,
          text: record.content,
          createdAt: record.created_at,
        })
      }
    } else if (record.type === 'USER_INPUT' && record.content) {
      this.emit('message', {
        stepIndex: record.step_index,
        text: record.content,
        createdAt: record.created_at,
      })
    }

    if (record.status === 'DONE' && record.type === 'PLANNER_RESPONSE') {
      this.emit('complete', this.conversationId)
    }
  }

  private async enrichFromFullTranscript(record: StepLogRecord): Promise<StepLogRecord> {
    try {
      const stat = await fs.stat(this.transcriptFullPath)
      if (!sameFile(this.fullCursor, stat)) {
        const delta = await readDelta<StepLogRecord>(this.transcriptFullPath, stat, this.fullCursor)
        if (!delta.append) this.fullThinking.clear()
        for (const row of delta.records) {
          if (row.type === 'PLANNER_RESPONSE' && row.thinking && row.step_index >= record.step_index) this.fullThinking.set(row.step_index, row.thinking)
        }
        this.fullCursor = delta.cursor
      }
      const thinking = this.fullThinking.get(record.step_index)
      this.fullThinking.delete(record.step_index)
      if (thinking) return { ...record, thinking }
    } catch {
      // 容错降级
    }
    return record
  }
}
