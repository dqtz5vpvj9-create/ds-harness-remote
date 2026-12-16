import { describe, expect, it } from 'vitest'
import { matchesPaste, parseScreen } from '../src/acp/adapters/antigravity-tmux/screen-parser.js'
import type { PaneInfo } from '../src/acp/adapters/antigravity-tmux/types.js'

const pane: PaneInfo = { id: '%1', windowId: '@1', pid: 42, dead: false, width: 160, height: 45,
  cursorX: 2, cursorY: 8, alternate: false, attached: false }
const parse = (text: string, geometry: Partial<PaneInfo> = {}) => parseScreen({ pane: { ...pane, ...geometry }, text })
const editor = (input: string, status: string, width = 160) =>
  ['─'.repeat(width), input, '─'.repeat(width), status].join('\n')

describe('native Antigravity editor', () => {
  it.each([[80, 24], [100, 30], [160, 45]])('reads the current editor at %ix%i', (width, height) => {
    const status = width === 160 ? '? for shortcuts       plan · Gemini 4 Carbon · low'
      : '? for shortcuts     plan · Gemini 4\n  Carbon ·\n  low'
    const body = editor('> Plan mode: research & plan only (shift+tab to cycle)', status, width)
    expect(parse(body, { width, height, cursorY: 1 })).toMatchObject({
      phase: 'idle', mode: 'plan', model: 'Gemini 4 Carbon', effort: 'low', inputText: '', options: [],
    })
  })

  it('preserves a multiline draft with the shortcut hint hidden, including after C-c', () => {
    const body = editor('> \x1b[1m[probe]\x1b[0m      \n  第一行中文测试\n    第二行', '            accept-edits')
    expect(parse(body.replaceAll('\n', '\r\n'))).toMatchObject({
      phase: 'unknown', inputText: '[probe]\n第一行中文测试\n  第二行', mode: 'accept-edits',
    })
    expect(parse(editor('> unsent', ''))).toMatchObject({ phase: 'unknown', inputText: 'unsent' })
  })

  it('reads only the anchored footer when transcript or input mentions commands and options', () => {
    const old = editor('> Requesting permission for:\n  > 1. Yes', '? for shortcuts    auto')
    expect(parse(old + '\n' + editor('>', 'esc to cancel   accept-edits · Gemini 4 Hydrogen · medium')))
      .toMatchObject({ phase: 'running', mode: 'accept-edits', effort: 'medium', options: [] })
    expect(parse(old + '\n' + editor('> ? for shortcuts', ''))).toMatchObject({ phase: 'unknown', inputText: '? for shortcuts' })
    expect(parse('response says ? for shortcuts\nRequesting permission for:\n> 1. Yes')).toEqual({ phase: 'unknown', options: [] })
  })

  it('reads a placeholder cut by a narrow pane as an empty editor in its mode', () => {
    const width = 68
    const cut = 'Auto mode: edits & safe commands auto-approved (shift+tab to cycle)'.slice(0, width - 2)
    const body = editor('> ' + cut, '? for shortcuts', width)
    expect(parse(body, { width, cursorX: 2, cursorY: 1 })).toMatchObject({ phase: 'idle', mode: 'auto', inputText: '' })
    // Typed text moves the cursor, so the same characters stay a draft.
    expect(parse(body, { width, cursorX: width, cursorY: 1 })).toMatchObject({ phase: 'unknown', inputText: cut })
    // Live agy 1.5.27 at 66 columns ends the cut placeholder with "..." and keeps the footer.
    const live = editor('> Auto mode: edits & safe commands auto-approved (shift+tab to...', '? for shortcuts                        auto · Gemini 4 Neon · high', 66)
    expect(parse(live, { width: 66, cursorX: 2, cursorY: 1 })).toMatchObject({ phase: 'idle', mode: 'auto', model: 'Gemini 4 Neon', effort: 'high', inputText: '' })
    // A short prefix that does not reach the pane edge is real input.
    expect(parse(editor('> Auto mode: edits', '? for shortcuts', width), { width, cursorX: 2, cursorY: 1 }))
      .toMatchObject({ phase: 'unknown', inputText: 'Auto mode: edits' })
  })

  it('distinguishes default mode and does not predict a next mode', () => {
    expect(parse(editor('>', '? for shortcuts'))).toMatchObject({ phase: 'idle', mode: 'default' })
    expect(parse(editor('> Accept-edits mode: file edits auto-approved (shift+tab to cycle)', '  accept-edits')))
      .toMatchObject({ phase: 'unknown', inputText: 'Accept-edits mode: file edits auto-approved (shift+tab to cycle)' })
  })

  it('reads the editor above the native task panel while a command runs', () => {
    const width = 178, line = '─'.repeat(width)
    const screen = [line, '> Auto mode: edits & safe commands auto-approved (shift+tab to cycle)', line,
      '  ● [08:30:12] sample command running', line, 'esc to cancel   auto · Claude Opus 5.5 · medium · 1 task(s) · /tasks'].join('\n')
    expect(parse(screen, { width, height: 52, cursorY: 1 })).toMatchObject({
      phase: 'running', inputText: '', mode: 'auto', model: 'Claude Opus 5.5', effort: 'medium',
    })
    const draft = screen.replace(/^> .*$/m, '> 用户草稿').replace('esc to cancel', '? for shortcuts')
    expect(parse(draft, { width, height: 52 })).toMatchObject({ phase: 'unknown', inputText: '用户草稿' })
  })

  it('preserves the exact slash input under the native completion popup', () => {
    const body = editor('> /model gemini-4-carbon-high', '   No matches  \n\n  ↑/↓ Navigate · enter Select · tab Complete\nesc to cancel', 80)
    expect(parse(body, { width: 80, height: 24 })).toMatchObject({ phase: 'unknown', inputText: '/model gemini-4-carbon-high', options: [] })
    expect(parse(body.replace('tab Complete', 'tab Other'), { width: 80 })).toEqual({ phase: 'unknown', options: [] })
  })

  it('excludes painted padding after a paste chip but keeps a typed suffix space', () => {
    const chip = '[Pasted text #1 +81 lines]'
    const body = editor('> ' + chip + ' '.repeat(38), 'plan · Gemini 4 Carbon · high', 80)
    expect(parse(body, { width: 80, cursorY: 1, cursorX: chip.length + 2 }).inputText).toBe(chip)
    expect(parse(body, { width: 80, cursorY: 1, cursorX: chip.length + 3 }).inputText).toBe(chip + ' ')
  })

  it('trims painted padding after CJK input by display column width and parses non-Gemini models', () => {
    const cjk = '中文测试OK'
    // "> " (2 cols) + "中文测试" (8 cols) + "OK" (2 cols) = 12 cols
    const body = editor('> ' + cjk + ' '.repeat(40), 'accept-edits · Claude Sonnet 5.5 · low', 80)
    expect(parse(body, { width: 80, cursorY: 1, cursorX: 12 })).toMatchObject({
      inputText: cjk, mode: 'accept-edits', model: 'Claude Sonnet 5.5', effort: 'low',
    })
    const orch = editor('>', '? for shortcuts       accept-edits · Orchestrator · Gemini 4 Neon · high', 80)
    expect(parse(orch, { width: 80 })).toMatchObject({
      phase: 'idle', mode: 'accept-edits', model: 'Orchestrator · Gemini 4 Neon', effort: 'high', inputText: '',
    })
    const slashPopup = editor('> /model gemini-4-carbon-low', '  /model  Switch model\n  ↑/↓ Navigate · enter Select · tab Complete\nesc to cancel', 80)
    expect(parse(slashPopup, { width: 80 })).toMatchObject({
      phase: 'unknown', inputText: '/model gemini-4-carbon-low', options: [],
    })
  })

  it('withholds input on cropped, tiny, or partially redrawn screens', () => {
    const screen = editor('>', '? for shortcuts', 80)
    for (const text of ['  only the end\n────────\n? for shortcuts', '>', '────────\n? for shortcuts',
      editor('  tail of a pasted message', '? for shortcuts'), screen + '\nunrelated newer content', editor('>', '? for shortcuts', 7)]) {
      expect(parse(text)).toEqual({ phase: 'unknown', options: [] })
    }
    expect(parse(screen, { width: 8, height: 3 })).toEqual({ phase: 'unknown', options: [], tooSmall: true })
    expect(parse(screen, { dead: true })).toEqual({ phase: 'dead', options: [] })
  })
})

const approval = ['Command', '─'.repeat(80), '', 'Requesting permission for:', '   echo AGY_APPROVAL_TEST', '',
  'Run this command?', '> 1. Yes, run command', '  2. Yes, and always allow for commands',
  '     that start with echo', '  3. No, cancel', '', '  ↑/↓ Navigate · tab Amend ·',
  '  ctrl+g edit/expand command', 'esc to cancel     accept-edits · Gemini 4 Hydrogen · low'].join('\n')

describe('native Antigravity dialogs', () => {
  it('retains approval body and wrapped options while distinguishing navigation from changed consent', () => {
    const state = parse(approval, { width: 80 })
    expect(state.phase).toBe('awaiting_approval')
    expect(state.prompt).toContain('echo AGY_APPROVAL_TEST')
    expect(state.options).toEqual([
      { id: '1', label: 'Yes, run command', selected: true },
      { id: '2', label: 'Yes, and always allow for commands that start with echo', selected: false },
      { id: '3', label: 'No, cancel', selected: false },
    ])
    expect(state.modalId).toBeTruthy()
    const next = parse(approval.replace('> 1.', '  1.').replace('  2.', '> 2.'), { width: 80 })
    expect(next.modalId).toBe(state.modalId)
    expect(next.options[1].selected).toBe(true)
    expect(parse(approval.replace('echo AGY_APPROVAL_TEST', 'echo changed'), { width: 80 }).modalId).not.toBe(state.modalId)
    expect(parse(approval.replace('No, cancel', 'No, exit'), { width: 80 }).modalId).not.toBe(state.modalId)
    expect(parse(approval + '\n' + editor('>', '? for shortcuts')).phase).toBe('idle')
    const clipped = approval.replace('Requesting permission for:\n   echo AGY_APPROVAL_TEST\n', '')
    expect(parse(clipped, { width: 80 }).phase).toBe('unknown')
  })

  it('requires a numbered question, one selection, and its navigation controls', () => {
    const question = '─'.repeat(100) + '\nWhich location?\n  1. Local\n> 2. Remote\n  ↑/↓ Navigate · enter Confirm'
    expect(parse(question, { width: 100 })).toMatchObject({ phase: 'awaiting_question', prompt: 'Which location?',
      options: [{ id: '1', selected: false }, { id: '2', selected: true }] })
    expect(parse(question.replace('> 2.', '  2.'), { width: 100 }).phase).toBe('unknown')
    expect(parse(question.split('↑/↓')[0], { width: 100 }).phase).toBe('unknown')
  })

  it('requires the native workspace trust dialog through the navigation hint', () => {
    const text = ['Accessing workspace:', '', 'D:\\hapi', '', 'Do you trust the contents of this project?', '',
      'Antigravity CLI requires permission to read, edit, and execute files here.', '', '> Yes, I trust this folder',
      '  No, exit', '', '  ↑/↓ Navigate · enter Confirm', '         accept-edits'].join('\n')
    expect(parse(text)).toMatchObject({ phase: 'trust_prompt', options: [{ selected: true }, { selected: false }] })
    expect(parse(text.replace('of this project', 'of any project')).phase).toBe('trust_prompt')
    expect(parse(text + '\n' + editor('>', '? for shortcuts')).phase).toBe('idle')
  })

  it('parses real agy 1.5.27 single-select, multi-select checkboxes, and Write-in free-text menus', () => {
    const line = '─'.repeat(100)
    const multi = [
      line,
      'Question 1/1: Pick fruits',
      '> 1. [x] Apple',
      '  2. [ ] Banana',
      '  3. [ ] Orange',
      '  4. Write-in...',
      '  ↑/↓ Navigate · space Toggle · enter Submit · esc Skip',
      'esc to cancel                                               auto · Gemini 4 Hydrogen · low',
    ].join('\n')
    const parsedMulti = parse(multi, { width: 100 })
    expect(parsedMulti).toMatchObject({
      phase: 'awaiting_question',
      prompt: 'Question 1/1: Pick fruits',
      multiSelect: true,
      mode: 'auto',
      model: 'Gemini 4 Hydrogen',
      effort: 'low',
    })
    expect(parsedMulti.options).toEqual([
      { id: '1', label: 'Apple', selected: true, checked: true },
      { id: '2', label: 'Banana', selected: false, checked: false },
      { id: '3', label: 'Orange', selected: false, checked: false },
      { id: '4', label: 'Write-in...', selected: false, writeIn: true },
    ])

    const single = [
      line,
      'Question 1/1: Pick a color',
      '> 1. Red',
      '  2. Blue',
      '  3. Write-in...',
      '  ↑/↓ Navigate · enter Select · esc Skip',
      'esc to cancel                                               auto · Gemini 4 Hydrogen · low',
    ].join('\n')
    const parsedSingle = parse(single, { width: 100 })
    expect(parsedSingle).toMatchObject({
      phase: 'awaiting_question',
      prompt: 'Question 1/1: Pick a color',
      options: [
        { id: '1', label: 'Red', selected: true },
        { id: '2', label: 'Blue', selected: false },
        { id: '3', label: 'Write-in...', selected: false, writeIn: true },
      ],
    })

    const writeIn = [
      line,
      'Question 1/1: Pick a color',
      '  1. Red',
      '  2. Blue',
      '> 3. Write-in...',
      '  Your answer: Emerald green',
      '  enter Submit · esc Back',
      'esc to cancel                                               auto · Gemini 4 Hydrogen · low',
    ].join('\n')
    const parsedWriteIn = parse(writeIn, { width: 100 })
    expect(parsedWriteIn).toMatchObject({
      phase: 'awaiting_question',
      modalId: parsedSingle.modalId,
      writeInOpen: true,
      writeInText: 'Emerald green',
    })

    // Real agy 1.5.27 places the typed write-in answer on the next indented line below `Your answer:`.
    const writeInNextLine = [
      line,
      'Question 1/1: Pick a color',
      '  1. Red',
      '  2. Blue',
      '> 3. Write-in...',
      '  Your answer:',
      '  Emerald 翡翠绿',
      '  enter Submit · esc Back',
      'esc to cancel                                               auto · Gemini 4 Hydrogen · low',
    ].join('\n')
    const parsedWriteInNextLine = parse(writeInNextLine, { width: 100 })
    expect(parsedWriteInNextLine).toMatchObject({
      phase: 'awaiting_question',
      modalId: parsedSingle.modalId,
      writeInOpen: true,
      writeInText: 'Emerald 翡翠绿',
    })
    expect(parsedWriteInNextLine.options[2]).toEqual({
      id: '3',
      label: 'Write-in...',
      selected: true,
      writeIn: true,
    })
  })
})

it('identifies the empty completion overlay only on an empty native editor', () => {
  const hint = '   No matches\n\n  ↑/↓ Navigate · enter Select · tab Complete\nesc to cancel               auto · Gemini 4 Neon · medium'
  const geometry = { width: 57, cursorY: 1, cursorX: 2 }
  expect(parse(editor('> ', hint, 57), geometry)).toMatchObject({ emptyCompletion: true, inputText: '' })
  expect(parse(editor('> /draft', hint, 57), geometry).emptyCompletion).toBeFalsy()
  expect(parse(editor('> ', hint.replace('No matches', 'A choice'), 57), geometry).emptyCompletion).toBeFalsy()
})

it('carries only the quota code from the last native error immediately above the idle editor', () => {
  const header = '⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 90h4m48s.\nError ID: 43da1968-ed67-4a22-acc1-96642fa6e766-1'
  const blank = editor('> ', '? for shortcuts                auto · Gemini 4 Neon · medium')
  expect(parse(header + '\n\n' + blank)).toMatchObject({ phase: 'idle', inputIssue: 'quota_exhausted' })
  expect(parse(header + '\n\nnew reply\n' + blank).inputIssue).toBeUndefined()
  expect(parse(header + '\n' + editor('> ', 'esc to cancel   auto · Gemini 4 Neon · medium')).inputIssue).toBeUndefined()
  expect(parse(header.split('\n')[0] + '\n' + blank).inputIssue).toBeUndefined()
  expect(JSON.stringify(parse(header + '\n' + blank))).not.toContain('43da1968')
})


it('keeps a full placeholder typed at a nonempty cursor position as a draft', () => {
  const draft = 'Plan mode: research & plan only (shift+tab to cycle)'
  expect(parse(editor('> ' + draft, '? for shortcuts   plan'), { cursorX: draft.length + 2, cursorY: 1 }))
    .toMatchObject({ phase: 'unknown', inputText: draft })
})

it('matches exact text across physical wraps without accepting a clipped prefix', () => {
  const echo = parse(editor('> a long\n  中文提\n  示', 'plan'), { cursorY: 3, cursorX: 4 })
  expect(matchesPaste(echo, 'a long 中文提示')).toBe(true)
  expect(matchesPaste(echo, 'a long 中文提示...')).toBe(false)
  expect(matchesPaste(echo, 'a long 中文错示')).toBe(false)
  expect(matchesPaste(echo, 'a long\n中文提\n示')).toBe(true)
})

it('never exposes a historical, hidden or displaced editor as writable', () => {
  const lines = editor('> ', '? for shortcuts').split('\n')
  const frame = { source: 'tmux' as const, cursorVisible: true, rows: lines.map(text => ({ text, runs: [{ text }] })) }
  const current = { ...pane, height: 4, cursorY: 1 }
  for (const [inMode, cursorY, cursorVisible] of [[true, 1, true], [false, 3, true]] as const) {
    expect(parseScreen({ pane: { ...current, inMode, cursorY }, frame: { ...frame, cursorVisible }, text: lines.join('\n') }))
      .toEqual({ phase: 'unknown', options: [] })
  }
  // Transient cursor hide during TUI redraw must not drop a valid editor.
  expect(parseScreen({ pane: { ...current, inMode: false, cursorY: 1 }, frame: { ...frame, cursorVisible: false }, text: lines.join('\n') }).phase)
    .toBe('idle')
})
