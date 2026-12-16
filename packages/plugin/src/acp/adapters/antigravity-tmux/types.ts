export interface PaneInfo {
  id: string
  windowId: string
  pid: number
  dead: boolean
  width: number
  height: number
  cursorX: number
  cursorY: number
  alternate: boolean
  attached: boolean
  inMode?: boolean
  /** True when `select-pane -d` (`pane_input_off`) has disabled input delivery to this pane. */
  inputOff?: boolean
  /** Spawn argv rendered by `#{pane_start_command}` (`""` for default interactive shell / warm-pool panes). */
  startCommand?: string
  /** Existing foreground CLI in a user window. Never close it or retire it as idle. */
  borrowed?: boolean
}

export interface VerifiedPaneTarget {
  id: string
  windowId: string
  pid: number
  sessionId: string
  /** A pre-Enter rollback may only modify the detached editor just observed. */
  rollback?: Pick<PaneInfo, 'cursorX' | 'cursorY' | 'width' | 'height'>
  borrowed?: boolean
}

// Cursor and row numbers always address the same physical grid. Keep native
// styling local to the parser, never include screen data in runtime events.
export interface ScreenRow {
  text: string
  runs: { text: string; width?: number; fg?: string; bg?: string; flags?: number; sgr?: string }[]
}

export interface TerminalFrame {
  source: 'tmux' | 'psmux'
  cursorVisible: boolean
  rows: ScreenRow[]
}

export interface PaneCapture {
  frame?: TerminalFrame
  pane: PaneInfo
  text: string
}

export interface ScreenOption {
  id: string
  label: string
  selected: boolean
  checked?: boolean
  writeIn?: boolean
}

export interface ScreenState {
  phase: 'booting' | 'idle' | 'running' | 'awaiting_approval' | 'awaiting_question' | 'trust_prompt' | 'dead' | 'unknown'
  mode?: string
  model?: string
  effort?: string
  inputText?: string
  emptyCompletion?: boolean
  inputIssue?: 'quota_exhausted'
  prompt?: string
  options: ScreenOption[]
  multiSelect?: boolean
  writeInOpen?: boolean
  writeInText?: string
  modalId?: string
  tooSmall?: boolean
}
