// Shared by the live logger and the offline report. This module has no host dependencies.
// Bump policy when a new deterministic rule changes the population reaching DeepSeek.
export const policy = 5
export const intents = ['session/new', 'session/prompt', 'session/steer', 'session/cancel', 'session/close',
  'session/set_mode', 'dsh/selectPermission', 'dsh/selectModel', 'approval', 'question', 'session/load', 'session/resume'] as const
export const retryable = new Set([
  'AGENT_BUSY', 'ACP_TERMINAL_UNAVAILABLE', 'ACP_MODEL_UNCONFIRMED', 'ACP_MODE_UNCONFIRMED',
  'ACP_CANCEL_UNCONFIRMED', 'ACP_MODAL_UNCONFIRMED', 'ACP_INPUT_UNCONFIRMED', 'ACP_PASTE_ROLLED_BACK',
  'ACP_SESSION_ID_UNCONFIRMED', 'ACP_SUBMISSION_UNKNOWN', 'ACP_SESSION_NOT_FOUND', 'ACP_WORKSPACE_UNAVAILABLE',
])
const errors = new Set([...retryable, 'ACP_APPROVAL_NOT_FOUND', 'ACP_CLOSED', 'ACP_PANE_CHANGED',
  'ACP_PANE_IDENTITY_UNCONFIRMED', 'ACP_TRUST_UNCONFIRMED', 'ACP_UNAVAILABLE', 'AGY_CONVERSATION_IN_USE',
  'CANCEL_TARGET_MISMATCH', 'INVALID_MESSAGE', 'METHOD_NOT_ALLOWED', 'READ_ONLY',
  'transport', 'frame', 'footer', 'other', 'none'])
export function knownError(code: string) { return errors.has(code) ? code : 'other' }

const fields = {
  step: ['prepare', 'echo', 'rolled_back', 'confirm', 'catalog', 'dialog', 'delivery', 'close', 'footer', 'finish'],
  phase: ['booting', 'idle', 'running', 'awaiting_approval', 'awaiting_question', 'trust_prompt', 'dead', 'unknown', 'unavailable'],
  editor: ['empty', 'single', 'multi', 'unavailable'],
  barrier: ['menu', 'small', 'attached', 'copy', 'none'],
  detail: ['none', 'help', 'send', 'interrupt', 'whitespace', 'partial', 'native_match', 'pending', 'notice', 'feedback'],
  via: ['deepseek', 'local', 'skipped'],
  action: ['refresh', 'wait_then_refresh', 'repaste', 'verify', 'dismiss', 'clear_input', 'send_escape', 'send_enter', 'send_key', 'stop', 'verified', 'stale', 'wait', 'unavailable', 'invalid', 'timeout', 'throttled', 'disabled', 'none'],
} as const
export type EvidenceStep = { [K in keyof typeof fields]: typeof fields[K][number] } & { failure: string }
export type Outcome = 'completed' | 'deferred' | 'failed' | 'unknown' | 'aborted'
export interface RecordV1 {
  policy: number
  mux: 'tmux' | 'psmux'
  intent: typeof intents[number]
  outcome: Outcome
  error: string
  steps: EvidenceStep[]
}

export function validRecord(value: unknown): value is RecordV1 {
  const r = value as RecordV1
  return !!r && Object.keys(r).length === 6 && Number.isSafeInteger(r.policy) && r.policy > 0 &&
    (r.mux === 'tmux' || r.mux === 'psmux') && intents.includes(r.intent) && errors.has(r.error) &&
    ['completed', 'deferred', 'failed', 'unknown', 'aborted'].includes(r.outcome) &&
    Array.isArray(r.steps) && r.steps.length <= 8 && r.steps.every(s => !!s && errors.has(s.failure) &&
      Object.keys(s).length === Object.keys(fields).length + 1 && Object.entries(fields).every(([k, choices]) =>
        (choices as readonly string[]).includes(s[k as keyof EvidenceStep])))
}
