export type StepType = 'USER_INPUT' | 'PLANNER_RESPONSE' | 'SYSTEM' | 'SYSTEM_MESSAGE' | 'GENERIC' | 'ERROR_MESSAGE' | 'CHECKPOINT'
export type StepStatus = 'RUNNING' | 'DONE' | 'ERROR' | 'INVALID'

export interface StepMediaAttachment {
  mime_type?: string
  uri?: string
}

export interface ToolCallPayload {
  name: string
  args: Record<string, unknown>
  result?: unknown
  status?: 'CALLING' | 'EXECUTING' | 'SUCCESS' | 'ERROR'
}

export interface SubagentLink {
  childId: string
  role?: string
  typeName?: string
}

export interface StepLogRecord {
  step_index: number
  source?: 'USER_EXPLICIT' | 'MODEL' | 'SYSTEM'
  type: StepType
  status: StepStatus
  created_at: string
  content?: string
  error?: string
  thinking?: string
  model?: string
  input_tokens?: number
  output_tokens?: number
  cache_read_tokens?: number
  cache_write_tokens?: number
  reasoning_tokens?: number
  tool_calls?: ToolCallPayload[]
  media?: StepMediaAttachment[]
  truncated_fields?: string[]
}

export interface ExecutionOptions {
  /** 目标工作区或执行工作目录 */
  cwd?: string
  /** 会话 ID，不传则启动新会话 */
  conversationId?: string
  /** 是否续接最近一次会话 (-c) */
  continueLast?: boolean
  /** 是否自动放行工具执行权限 (--dangerously-skip-permissions) */
  skipPermissions?: boolean
  /** 单步执行超时时间 (毫秒) */
  timeoutMs?: number
  /** 自定义 agy 二进制路径 */
  binaryPath?: string
  /** 环境变量 */
  env?: NodeJS.ProcessEnv
}

export interface AntigravityEvents {
  message: (step: { stepIndex: number; text: string; createdAt: string }) => void
  thinking: (step: { stepIndex: number; thinking: string; createdAt: string }) => void
  toolCall: (step: { stepIndex: number; toolCalls: ToolCallPayload[]; createdAt: string }) => void
  step: (record: StepLogRecord) => void
  error: (error: Error) => void
  complete: (conversationId: string) => void
}
