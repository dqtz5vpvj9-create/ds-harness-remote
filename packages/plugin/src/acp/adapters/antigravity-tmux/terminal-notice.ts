import { createHash } from 'node:crypto'
import type { PaneCapture } from './types.js'

// These are transient controls, not transcript lines. Keep the raw heading,
// footer, physical keys and frame fingerprint on the source only.
export interface TerminalNotice {
  signature: string
  kind: 'feedback' | 'notice'
  choices: { key: string; label: string }[]
  knownSkip?: string
}

export function terminalNotice({ pane, frame }: PaneCapture): TerminalNotice | undefined {
  if (!frame || frame.cursorVisible || pane.inMode || pane.inputOff || pane.dead || frame.rows.length !== pane.height) return
  const rows = frame.rows.map(r => r.text.trim().replace(/\s+/g, ' '))
  while (rows.length && !rows.at(-1)) rows.pop()
  const footer = rows.pop()
  if (!footer || !/^(?:\? for shortcuts|esc to cancel)(?: |$)/.test(footer)) return
  while (rows.length && !rows.at(-1)) rows.pop()
  const controls: string[] = []
  while (rows.at(-1)?.startsWith('[')) controls.unshift(rows.pop()!)
  const title = rows.pop()
  if (!controls.length || !title || rows.at(-1) || title.length > 180 || /[─>❯]/.test(title)) return
  const text = controls.join(' ')
  const choices: TerminalNotice['choices'] = []
  // Bind each displayed accelerator to its caption. Never accept an arbitrary
  // key or terminal command from the model.
  for (const part of text.split(/ (?=\[)/)) {
    const match = /^\[([a-zA-Z0-9]|Esc)\]\s+([^\[\]]{1,60})$/u.exec(part)
    if (!match || choices.some(c => c.key === match[1])) return
    const label = match[2].trim()
    if (!label) return
    choices.push({ key: match[1] === 'Esc' ? 'Escape' : match[1], label })
  }
  if (!choices.length || choices.length > 9) return
  // Never make a user decision in an approval, trust or input dialog.
  if (/permission|approve|trust|allow|command|execute|delete|install|sign.in|password|confirm|question|authorize|权限|信任|允许|批准|删除|执行|授权|确认/i.test(title + ' ' + text)) return
  const kind = /\b(feedback|experience|survey|rate)\b|满意|反馈|体验/i.test(title) ? 'feedback' : 'notice'
  // An unfamiliar caption on a feedback card is precisely where a semantic
  // decision helps. Other cards must first offer a non-committing way out.
  if (kind === 'notice' && !choices.some(c => dismissesNotice(c.label))) return
  const known = title === "How's the CLI experience so far? Help us improve:" &&
    text === '[1] Good [2] Fine [3] Bad [0] Skip'
  const signature = createHash('sha256').update(JSON.stringify([pane.width, pane.height, rows.length, title, controls, footer])).digest('hex')
  return { signature, kind,
    choices, ...(known ? { knownSkip: '0' } : {}) }
}

export function dismissesNotice(label: string) {
  return /^(?:skip(?: for now| survey| feedback)?|dismiss|close|not now|(?:remind me )?later|maybe later|no thanks|跳过|稍后|暂不|关闭|下次再说)$/i.test(label)
}

export function eligibleChoice(kind: TerminalNotice['kind'], label: string) {
  if (dismissesNotice(label)) return true
  if (kind !== 'feedback') return false
  // A rating, affirmative choice or a survey opt-in is never our decision.
  return !/\b(good|fine|bad|poor|happy|unhappy|excellent|great|terrible|ok|yes|agree|average|neutral|satisfied|disappointed|submit|send|share|open|take|start|join|enable|accept|consent|provide|participate|rate|review|opt in|feedback)\b|满意|提交|同意|好评|差评|参与/i.test(label)
}
