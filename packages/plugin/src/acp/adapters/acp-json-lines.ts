export interface AcpInboundNotification {
  kind: 'notification'
  method: string
  params: unknown
}

export interface AcpInboundRequest {
  kind: 'request'
  id: string | number
  method: string
  params: unknown
}

export type AcpInboundMessage = AcpInboundNotification | AcpInboundRequest
export type AcpInboundHandler = (message: AcpInboundMessage) => void
export type AcpUnavailableHandler = (code: string) => void

export interface AcpProcessLike {
  start(): Promise<void>
  isReady(): boolean
  prewarmSession?(cwd: string): void
  call(method: string, params: unknown, timeoutMs?: number): Promise<unknown>
  respond(id: string | number, result: unknown): Promise<void>
  respondError(id: string | number, code: number, message: string): Promise<void>
  onInbound(handler: AcpInboundHandler): () => void
  onUnavailable(handler: AcpUnavailableHandler): () => void
  close(): Promise<void>
}

/** Keep partial stdout records as bytes until their newline arrives. */
export class AcpJsonLines {
  private parts: Buffer[] = []
  private bytes = 0

  constructor(private readonly maxBytes = 288 * 1024 * 1024) {}

  consume(chunk: Buffer, onLine: (line: Buffer) => void): boolean {
    let start = 0
    while (start < chunk.length) {
      const newline = chunk.indexOf(0x0a, start)
      const end = newline < 0 ? chunk.length : newline
      const length = this.bytes + end - start
      if (length > this.maxBytes) {
        this.parts = []
        this.bytes = 0
        return false
      }
      const part = chunk.subarray(start, end)
      if (newline < 0) {
        this.parts.push(part)
        this.bytes = length
        break
      }
      if (length) {
        const line = this.parts.length ? Buffer.concat([...this.parts, part], length) : part
        this.parts = []
        this.bytes = 0
        onLine(line)
      }
      start = end + 1
    }
    return true
  }
}
