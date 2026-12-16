import { stripVTControlCharacters } from 'node:util'
import type { PaneCapture, PaneInfo, ScreenRow, TerminalFrame } from './types.js'

// Errors travel through the host. Never include raw JSON, terminal bytes or
// native parse exceptions (JSON.parse can quote the input in its message).
export class TerminalFrameError extends Error {
  constructor(readonly recoverable = true) { super('Inconsistent native terminal frame') }
}

function invalid(): never {
  throw new TerminalFrameError()
}

function capture(pane: PaneInfo, frame: TerminalFrame): PaneCapture {
  if (frame.rows.length !== pane.height || pane.height <= 0 || pane.width <= 0 ||
      !Number.isSafeInteger(pane.cursorX) || !Number.isSafeInteger(pane.cursorY) ||
      pane.cursorX < 0 || pane.cursorX > pane.width || pane.cursorY < 0 || pane.cursorY >= pane.height) invalid()
  return { pane, frame, text: frame.rows.map(r => r.text).join('\n') }
}

export function tmuxFrame(expected: PaneInfo, output: string, parsePane: (s: string) => PaneInfo): PaneCapture {
  const lines = output.replace(/\r\n/g, '\n').split('\n')
  if (lines.pop() !== '') invalid()
  const fields = lines.pop()?.split('|') ?? []
  const visible = fields.pop()
  if (visible !== '0' && visible !== '1') invalid()
  const pane = parsePane(fields.join('|'))
  if (pane.id !== expected.id || pane.windowId !== expected.windowId || pane.pid !== expected.pid ||
      pane.dead !== expected.dead) throw new TerminalFrameError(false)
  if (pane.width !== expected.width || pane.height !== expected.height || pane.alternate !== expected.alternate) invalid()
  // tmux -e emits SGR changes which can continue across a row boundary.
  // Keep the changes with their physical rows, not in the editor text.
  const rows = lines.map(line => {
    const runs: ScreenRow['runs'] = []
    let start = 0
    let sgr = ''
    for (const match of line.matchAll(/\x1b\[[0-9:;]*m/g)) {
      const end = match.index
      if (end > start) {
        runs.push({ text: stripVTControlCharacters(line.slice(start, end)), sgr })
        sgr = ''
      }
      sgr += match[0]
      start = end + match[0].length
    }
    if (start < line.length || sgr) runs.push({ text: stripVTControlCharacters(line.slice(start)), sgr })
    return { text: runs.map(run => run.text).join(''), runs }
  })
  return capture({ ...expected, ...pane }, { source: 'tmux', rows, cursorVisible: visible === '1' })
}

function record(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) invalid()
  return value as Record<string, unknown>
}

export function psmuxFrame(expected: PaneInfo, output: string, expectedSession?: string, guard?: string): PaneCapture {
  function decode(text: string) {
    try { return record(JSON.parse(text)) } catch { return invalid() }
  }
  const preview = decode(output)
  if (preview.floating_pane_focused === true) invalid()
  const root = guard === undefined ? preview : decode(guard)
  const expectedWindowId = Number(expected.windowId.slice(1))
  if ((root.session_name !== undefined && (typeof root.session_name !== 'string' || (expectedSession !== undefined && root.session_name !== expectedSession))) ||
      (root.windows !== undefined && (!Array.isArray(root.windows) || !root.windows.some(w => !!w && typeof w === 'object' && !Array.isArray(w) && (w as Record<string, unknown>).id === expectedWindowId)))) {
    throw new TerminalFrameError(false)
  }
  // Treat transient psmux overlays/popups as recoverable frame errors rather than
  // permanently aborting the session; harmless viewing states (zoomed/status_cursor/scroll) pass through.
  if (root.clock_mode === true || root.popup_active === true ||
      root.menu_active === true || root.confirm_active === true || root.display_panes === true ||
      root.customize_active === true ||
      (root.floats !== undefined && (!Array.isArray(root.floats) || root.floats.length > 0))) {
    invalid()
  }
  const leaf = record(preview.layout)
  if (leaf.type !== 'leaf' || leaf.id !== Number(expected.id.slice(1)) ||
      typeof leaf.alternate_screen !== 'boolean') throw new TerminalFrameError(false)
  if (leaf.cols !== expected.width || leaf.rows !== expected.height ||
      typeof leaf.cursor_col !== 'number' || typeof leaf.cursor_row !== 'number' ||
      typeof leaf.hide_cursor !== 'boolean' ||
      !Array.isArray(leaf.rows_v2) || leaf.rows_v2.length !== expected.height) invalid()
  const rows = leaf.rows_v2.map((value: unknown): ScreenRow => {
    const raw = record(value).runs
    if (!Array.isArray(raw)) invalid()
    const runs = raw.map((item: unknown) => {
      const { text, width, flags, fg, bg } = record(item)
      if (typeof text !== 'string' || !text.length ||
          typeof width !== 'number' || !Number.isSafeInteger(width) || width < 1 ||
          typeof fg !== 'string' || typeof bg !== 'string' ||
          typeof flags !== 'number' || !Number.isInteger(flags) || flags < 0 || flags > 255) invalid()
      const cleanText = text.replace(/[\x00-\x1f\x7f-\x9f]/g, ' ')
      return { text: cleanText, width, flags, fg, bg }
    })
    return { text: runs.map(run => run.text).join(''), runs }
  })
  const pane = {
    ...expected,
    alternate: leaf.alternate_screen,
    inMode: leaf.copy_mode === true || expected.inMode,
    cursorX: leaf.cursor_col,
    cursorY: leaf.cursor_row,
  }
  return capture(pane, { source: 'psmux', rows, cursorVisible: !leaf.hide_cursor })
}
