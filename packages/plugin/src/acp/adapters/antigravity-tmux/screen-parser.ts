import { createHash } from 'node:crypto'
import { stripVTControlCharacters } from 'node:util'
import type { PaneCapture, ScreenState } from './types.js'

const divider = /^─{4,}$/
const modeName = /^(default|accept-edits|auto|plan)$/
const knownModelPrefix = /^(?:Gemini|Claude|Orchestrator)\b/i
const effortName = /^(low|medium|high|very high|xhigh|max)$/i
const taskSummary = /(?:^|\s*·\s*)\d+ tasks?(?:\(s\))?\s*·\s*\/tasks$/
const placeholders: Record<string, string> = {
  'accept-edits': 'Accept-edits mode: file edits auto-approved (shift+tab to cycle)',
  auto: 'Auto mode: edits & safe commands auto-approved (shift+tab to cycle)',
  plan: 'Plan mode: research & plan only (shift+tab to cycle)',
}
const normalized = (s: string) => s.trim().replace(/\s+/g, ' ')

/** Display column width of a single Unicode code point (East Asian Wide/Fullwidth = 2). */
function charDisplayWidth(code: number): number {
  if (code === 0 || (code < 32) || (code >= 0x7f && code < 0xa0)) return 0
  if (
    (code >= 0x1100 && code <= 0x115f) ||
    code === 0x2329 || code === 0x232a ||
    (code >= 0x2e80 && code <= 0x303e) ||
    (code >= 0x3040 && code <= 0xa4cf) ||
    (code >= 0xac00 && code <= 0xd7a3) ||
    (code >= 0xf900 && code <= 0xfaff) ||
    (code >= 0xfe10 && code <= 0xfe19) ||
    (code >= 0xfe30 && code <= 0xfe6f) ||
    (code >= 0xff00 && code <= 0xff60) ||
    (code >= 0xffe0 && code <= 0xffe6) ||
    (code >= 0x1f300 && code <= 0x1faff) ||
    (code >= 0x20000 && code <= 0x3fffd)
  ) return 2
  return 1
}

/**
 * Strip agy's right-padded background spaces from the last editor row while
 * preserving any intentional trailing spaces the cursor has moved past.
 */
function trimEditorLastLine(rawLast: string, cursorX: number, cursorOnLine: boolean, physical: boolean): string {
  const trimmed = rawLast.trimEnd()
  if (cursorOnLine) {
    let cols = 0
    let sliceEnd = rawLast.length
    let index = 0
    for (const ch of rawLast) {
      if (cols >= cursorX) {
        sliceEnd = index
        break
      }
      cols += charDisplayWidth(ch.codePointAt(0) ?? 0)
      index += ch.length
    }
    // tmux can omit unpainted cells beyond the last printable character.
    // The live caret still accounts for an intentional trailing space.
    if (physical && cols < cursorX && /^[ -~]*$/.test(rawLast)) return rawLast + ' '.repeat(cursorX - cols)
    const suffix = rawLast.slice(sliceEnd)
    if (sliceEnd >= trimmed.length && /^ *$/.test(suffix)) {
      return rawLast.slice(0, sliceEnd)
    }
  }
  // When cursor is elsewhere, strip multi-space background fill (agy pads full editor width)
  // while keeping short typed spaces (e.g. a lone typed space draft `>  `).
  return rawLast.length - trimmed.length >= 4 ? trimmed : rawLast
}

function footer(text: string) {
  text = text.replace(taskSummary, '').trimEnd()
  const hint = /^(\? for shortcuts|esc to cancel)(?= |$)/.exec(text)?.[1]
  const rest = text.slice(hint?.length ?? 0).trim()
  const parts = rest ? rest.split(/\s*·\s*/) : []
  const explicitMode = parts.length > 0 && modeName.test(parts[0])
  const mode = explicitMode ? parts.shift() : (hint || rest ? 'default' : undefined)
  const effort = effortName.test(parts.at(-1) ?? '') ? parts.pop() : undefined
  if (parts.length === 2 && /^Orchestrator$/i.test(parts[0])) {
    return { hint, mode, model: `${parts[0]} · ${parts[1]}`, effort }
  }
  // A bare arbitrary line following the editor is not a footer.
  if (parts.length > 1) return
  if (parts.length === 1 && !effort && !explicitMode && !hint && !knownModelPrefix.test(parts[0])) return
  return { hint, mode, model: parts[0], effort }
}

function modal(
  phase: ScreenState['phase'],
  prompt: string,
  options: ScreenState['options'],
  extra?: { multiSelect?: boolean; writeInOpen?: boolean; writeInText?: string },
): ScreenState {
  const identity = [phase, prompt, Boolean(extra?.multiSelect), options.map(({ id, label, writeIn }) => [id, label, Boolean(writeIn)])]
  const modalId = createHash('sha256').update(JSON.stringify(identity)).digest('hex')
  return {
    phase,
    prompt,
    options,
    modalId,
    ...(extra?.multiSelect ? { multiSelect: true } : {}),
    ...(extra?.writeInOpen ? { writeInOpen: true, writeInText: extra.writeInText ?? '' } : {}),
  }
}

function trust(lines: string[]) {
  const start = lines.lastIndexOf('Accessing workspace:')
  if (start < 0) return
  const body = lines.slice(start).map(s => s.trim()).filter(Boolean)
  const yesIndex = body.findIndex(line => /^(> )?Yes, I trust this folder$/.test(line))
  if (yesIndex < 2) return
  const [heading, path] = body
  const [yes, no, navigation, ...tail] = body.slice(yesIndex)
  if (!path || !yes || !no ||
      !/^(> )?Yes, I trust this folder$/.test(yes) || !/^(> )?No, exit$/.test(no) ||
      yes.startsWith('>') === no.startsWith('>') ||
      !navigation || !/^↑\/↓ Navigate\b/.test(navigation) ||
      !footer(normalized(tail.join(' ')))) return
  const explanation = body.slice(2, yesIndex).join('\n')
  return modal('trust_prompt', [heading, path, ...(explanation ? [explanation] : [])].join('\n'), [yes, no].map((s, i) => ({
    id: String(i + 1), label: s.replace(/^> /, ''), selected: s.startsWith('>'),
  })))
}

function numberedMenu(lines: string[]): ScreenState | undefined {
  const first = lines.findIndex(line => /^\s*>?\s*1\.\s+\S/.test(line))
  const nav = lines.findIndex(
    (line, i) => i > first && (/^\s*↑\/↓ Navigate\b/.test(line) || /^\s*enter Submit\s*·\s*esc Back\b/i.test(line)),
  )
  if (first < 1 || nav <= first) return
  const tail = normalized(lines.slice(nav).join(' '))
  const writeInNav = /^enter Submit\s*·\s*esc Back(?= |$)/i.exec(tail)
  const navLine = normalized(lines[nav] ?? '')
  const footerRest = normalized(lines.slice(nav + 1).join(' '))
  const standardNav = /^↑\/↓ Navigate\s*·\s*(?:tab Amend\s*·\s*ctrl\+g edit\/expand command|(?:(?:←\/→ [^·]+|space Toggle|tab [^·]+)\s*·\s*)*enter (?:Confirm|Select|Submit|Write-in|Next)(?:\s*·\s*(?:esc (?:Skip|Cancel|Back)|←\/→ [^·]+|tab [^·]+))*)(?= |$)/i.exec(tail)
  const navigation = writeInNav ?? standardNav ?? (/^↑\/↓ Navigate\s*·\s*/i.test(navLine) && footerRest ? [navLine] : null)
  if (!navigation) return
  const statusText = (writeInNav || standardNav) ? tail.slice(navigation[0].length).trim() : footerRest
  const status = footer(statusText)
  if (!status) return

  const prompt = lines.slice(0, first).join('\n').trim()
  const approval = /(?:^|\n)Requesting permission for:\n/.test(prompt)
  const questionHeader = /(?:^|\n)Question\s+\d+\/\d+:/i.test(prompt)
  const isCommandApprovalNav = /tab Amend/i.test(navigation[0])
  if (!approval && (!prompt || isCommandApprovalNav || (!questionHeader && !/[?？:：)）]$/.test(prompt) && !/enter (?:Select|Submit|Write-in|Next)/i.test(navigation[0])))) return
  const options: ScreenState['options'] = []
  let multiSelect = /space Toggle/i.test(navigation[0])
  let writeInOpen = Boolean(writeInNav)
  let writeInText = ''
  let seenAnswerLine = false
  for (const line of lines.slice(first, nav)) {
    if (!line.trim()) continue
    const answerMatch = /^\s*Your answer:(?:\s?(.*))?$/i.exec(line)
    if (answerMatch) {
      writeInOpen = true
      seenAnswerLine = true
      writeInText = (answerMatch[1] ?? '').trim()
      continue
    }
    if (seenAnswerLine) {
      const fragment = line.trim()
      writeInText = writeInText ? `${writeInText} ${fragment}` : fragment
      continue
    }
    const item = /^\s*(>)?\s*(\d+)\.\s+(\S.*)$/.exec(line)
    if (item) {
      if (item[2] !== String(options.length + 1)) return
      let rawLabel = item[3]
      let checked: boolean | undefined
      const checkbox = /^\[( |x|X)\]\s+(.*)$/.exec(rawLabel)
      if (checkbox) {
        multiSelect = true
        checked = checkbox[1].toLowerCase() === 'x'
        rawLabel = checkbox[2]
      }
      const writeIn = /^Write-in(?:\.\.\.|…)?$/i.test(rawLabel.trim())
      options.push({
        id: item[2],
        label: rawLabel,
        selected: !!item[1],
        ...(checked !== undefined ? { checked } : {}),
        ...(writeIn ? { writeIn: true } : {}),
      })
    } else {
      const last = options.at(-1)
      if (!last) return
      last.label += ' ' + line.trim()
    }
  }
  if (options.length < 2 || options.filter(option => option.selected).length !== 1) return
  return {
    ...modal(approval ? 'awaiting_approval' : 'awaiting_question', prompt, options, { multiSelect, writeInOpen, writeInText }),
    mode: status.mode,
    model: status.model,
    effort: status.effort,
  }
}

/** Extract status tail when agy's slash-command completion overlay is visible below the editor. */
function completionStatusTail(afterText: string): string | undefined {
  const marker = /↑\/↓ Navigate · enter Select · tab Complete(?:\s+(.*))?$/.exec(afterText)
  if (!marker) return undefined
  return (marker[1] ?? '').trim()
}

// A paste may be folded into a native chip. The chip is evidence only after
// our atomic paste into an empty editor, never a delivery receipt.
export function matchesPaste(state: ScreenState, expected: string): boolean {
  const shown = state.inputText
  if (!shown || !expected || !shown.trim()) return false
  if (shown === expected) return true
  const chip = /^\[Pasted text #[1-9]\d* (?:\+([1-9]\d*) lines|([1-9]\d*) chars)\]$/.exec(shown)
  if (chip) {
    if (chip[1]) return expected.includes('\n') && expected.split('\n').length === Number(chip[1])
    return !expected.includes('\n') && expected.length > shown.length && Array.from(expected).length === Number(chip[2])
  }
  // Tolerate terminal soft-wrapping and CJK column breaks only when the full
  // non-whitespace text matches; never accept a truncated tail.
  const shownCompact = shown.replace(/\s+/gu, '')
  const expectedCompact = expected.replace(/\s+/gu, '')
  if (shownCompact && shownCompact === expectedCompact) return true
  return false
}

export function parseScreen({ pane, text, frame }: PaneCapture, verifiedHint?: '? for shortcuts' | 'esc to cancel'): ScreenState {
  const unknown: ScreenState = { phase: 'unknown', options: [] }
  if (pane.dead) return { phase: 'dead', options: [] }
  // Below this footprint even the shortest observed complete editor cannot fit.
  if (pane.height < 4 || pane.width < '? for shortcuts'.length) return { ...unknown, tooSmall: true }
  if (frame && (pane.inMode || frame.rows.length !== pane.height)) return unknown
  const captured = frame ? frame.rows.map(row => row.text) : stripVTControlCharacters(text).replace(/\r\n?/g, '\n').split('\n')
  const lines = captured.map(s => s.trimEnd())
  while (lines.length && !lines.at(-1)) lines.pop()

  let bottom = lines.length - 1
  while (bottom >= 0 && !divider.test(lines[bottom])) bottom--
  // Only the dialog below the latest divider can own the current controls.
  const trusted = trust(lines.slice(bottom + 1))
  if (trusted) return trusted
  const minDivider = Math.max(8, pane.width - 4)
  if (bottom < 0 || lines[bottom].length < minDivider) return unknown
  const after = lines.slice(bottom + 1)
  const menu = numberedMenu(after)
  if (menu) return menu
  const afterNorm = normalized(after.join(' '))
  const completionTail = completionStatusTail(afterNorm)
  // Recovery may supply only a shortcut hint. Editor, geometry, cursor and
  // dialog checks are identical. Never infer a model or permission preset.
  if (verifiedHint && completionTail !== undefined) return unknown
  const status = verifiedHint ? { hint: verifiedHint, mode: undefined, model: undefined, effort: undefined } : footer(completionTail ?? afterNorm)
  if (!status) return unknown
  let top = bottom - 1
  while (top >= 0 && !divider.test(lines[top])) top--
  // A visible /tasks list adds a third divider between the editor and footer.
  if (taskSummary.test(afterNorm) && top >= 0 && lines[top].length >= minDivider &&
      /^\s*\S+\s+\[\d{2}:\d{2}:\d{2}\]\s/.test(lines[top + 1] ?? '')) {
    bottom = top
    top = bottom - 1
    while (top >= 0 && !divider.test(lines[top])) top--
  }
  if (top < 0 || lines[top].length < minDivider || top + 1 >= bottom) return unknown
  const editor = lines.slice(top + 1, bottom)
  const rawLast = captured[bottom - 1] ?? ''
  editor[editor.length - 1] = trimEditorLastLine(rawLast, pane.cursorX, pane.cursorY === bottom - 1, !!frame)
  if (!/^>(?: |$)/.test(editor[0])) return unknown

  const visible = [editor[0].replace(/^> ?/, ''), ...editor.slice(1).map(s => s.startsWith('  ') ? s.slice(2) : s)].join('\n')
  const shown = normalized(visible)
  // A narrow pane can cut both the placeholder and the footer's mode label. An
  // empty editor keeps the cursor right after "> ", while typed text moves it,
  // so a cut placeholder is recognized only in that position.
  // agy ends a cut placeholder with "..."; a hard cut instead fills the row.
  const ellipsis = /(?:\.\.\.|…)$/.test(shown)
  const head = shown.replace(/(?:\.\.\.|…)$/, '')
  const cut = ellipsis || (lines[top + 1]?.length ?? 0) >= pane.width - 1
  const atStart = editor.length === 1 && pane.cursorY === top + 1 && pane.cursorX === 2
  const cutPlaceholderMode = atStart && head.length >= 12
    ? Object.entries(placeholders).find(([, full]) => full === shown || (cut && full.startsWith(head)))?.[0]
    : undefined
  const placeholder = atStart && status.hint && (cutPlaceholderMode !== undefined ||
    (status.mode && placeholders[status.mode] === visible))
  const inputText = placeholder ? '' : visible
  const emptyCompletion = completionTail !== undefined && status.hint === 'esc to cancel' && editor.length === 1
    && visible === '' && pane.cursorX === 2 && pane.cursorY === top + 1
    && afterNorm.startsWith('No matches ↑/↓ Navigate · enter Select · tab Complete ')
  // Reject only when an empty editor has its cursor completely outside the editor box
  // (e.g. a historical `>` line sitting above a non-editor dialog).
  const cursorInEditor = pane.cursorY >= top + 1 && pane.cursorY < bottom
  if (frame && status.hint === '? for shortcuts' && !inputText && !cursorInEditor) return unknown
  const phase = completionTail !== undefined ? 'unknown' : status.hint === 'esc to cancel' ? 'running'
    : status.hint === '? for shortcuts' && inputText === '' ? 'idle' : 'unknown'
  // Some CLI failures have no transcript step. Inspect only the native error
  // immediately preceding the editor. Never export the screen text or error ID.
  let tail = top - 1
  while (tail >= 0 && !lines[tail]) tail--
  const quota = phase === 'idle' && /^Error ID: [a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}-\d+$/i.test(lines[tail]?.trim() ?? '')
    && /(?:^|\n)\s*⚠\s*Individual quota reached\.[^\n]*(?:\n[^\n]+){0,4}$/.test(lines.slice(Math.max(0, tail - 5), tail).join('\n'))
  // The placeholder names the mode; a cut footer can only fall back to "default".
  return { phase, options: [], mode: placeholder && cutPlaceholderMode ? cutPlaceholderMode : status.mode, model: status.model, effort: status.effort,
    ...(quota ? { inputIssue: 'quota_exhausted' } : {}),
    ...(emptyCompletion ? { emptyCompletion: true } : {}),
    ...(inputText || status.hint ? { inputText } : {}) }
}
