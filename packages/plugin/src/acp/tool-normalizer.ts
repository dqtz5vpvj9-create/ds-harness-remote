import path from 'node:path'

export type JsonRecord = Record<string, unknown>

export interface NormalizedToolCall {
  name: string
  args: JsonRecord
  originalName: string
}

export interface NormalizedToolResult {
  text: string
  isError: boolean
  meta?: JsonRecord
}

const IMAGE_EXT_RE = /\.(?:png|jpe?g|webp|gif|bmp|svg|ico|avif)$/i

function isRecord(value: unknown): value is JsonRecord {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function unquoteCompact(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const trimmed = value.trim()
  if (!trimmed) return undefined
  if (trimmed.length >= 2 && trimmed.startsWith('"') && trimmed.endsWith('"')) {
    try {
      const parsed = JSON.parse(trimmed)
      if (typeof parsed === 'string') return parsed
    } catch {
      // keep raw string
    }
  }
  return value
}

function unquoteContent(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const trimmed = value.trim()
  if (trimmed.length >= 2 && trimmed.startsWith('"') && trimmed.endsWith('"')) {
    try {
      const parsed = JSON.parse(trimmed)
      if (typeof parsed === 'string') return parsed
    } catch {
      // keep raw string
    }
  }
  return value
}

function str(value: unknown): string | undefined {
  const s = unquoteCompact(value)
  return s !== undefined && s.trim().length > 0 ? s : undefined
}

function num(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value
  if (typeof value === 'string' && /^-?\d+$/.test(value.trim())) return Number(value.trim())
  return undefined
}

function normalizeDisplayFilePath(raw: string): string {
  const trimmed = raw.trim()
  // Antigravity ACP often formats absolute POSIX paths relative to a shallow dir (e.g. "../../mnt/cache/src/...")
  const relAbs = /^(?:\.\.\/)+((?:mnt|home|usr|etc|var|opt|tmp|root|Users|Volumes)\/.*)$/.exec(trimmed)
  if (relAbs) return `/${relAbs[1]}`
  return trimmed
}

function parseJsonObject(raw: unknown): JsonRecord {
  if (isRecord(raw)) return raw
  if (typeof raw === 'string') {
    const trimmed = raw.trim()
    if (trimmed.startsWith('{') && trimmed.endsWith('}')) {
      try {
        const parsed = JSON.parse(trimmed)
        if (isRecord(parsed)) return parsed
      } catch {
        // ignore malformed json
      }
    }
  }
  return {}
}

function isPowerShellCommand(command: string): boolean {
  return /^(?:&\s+)?(?:"[^"]*"|'[^']*'|\S*?(?:pwsh|powershell)(?:\.exe)?)\b/i.test(command.trim())
}

function commandPreview(command: string): string {
  const firstLine = command.split(/\r?\n/, 1)[0]?.trim() ?? ''
  return firstLine.length > 120 ? `${firstLine.slice(0, 117)}…` : firstLine
}

function extractCommandString(args: JsonRecord): string | undefined {
  const raw = args.command ?? args.CommandLine ?? args.cmd ?? args.script
  if (typeof raw === 'string') return str(raw)
  if (Array.isArray(raw) && raw.every(part => typeof part === 'string')) {
    return (raw as string[]).join(' ').trim() || undefined
  }
  return undefined
}

function firstFilePath(args: JsonRecord): string | undefined {
  const candidate = str(
    args.file_path
    ?? args.path
    ?? args.Path
    ?? args.AbsolutePath
    ?? args.TargetFile
    ?? args.DirectoryPath
    ?? args.SearchPath
    ?? args.SearchDirectory
    ?? args.directory
    ?? args.file,
  )
  return candidate ? normalizeDisplayFilePath(candidate) : undefined
}

/**
 * Normalize native engine tool names & argument payloads (Antigravity, Claude Code, ACP)
 * into DSH canonical tool names (`bash`, `read`, `edit`, `write`, `grep`, `glob`,
 * `web_search`, `web_fetch`, `todo_write`, `subagent`, `send_message`, `ask_user_question`,
 * `workflow`, `job_list`, `job_output`, `job_kill`, `read_image`) so both DSH Web
 * (`@deepseek-ai/dsh-client-ui-tool`) and DSH-Go render rich native views.
 */
export function normalizeAcpToolCall(rawName: string, rawArgs: unknown): NormalizedToolCall {
  const originalName = rawName.trim() || 'tool'
  const input = parseJsonObject(rawArgs)
  const lower = originalName.toLowerCase()

  // 1. Shell / Command execution
  if ([
    'bash', 'pwsh', 'run_command', 'shell_command', 'run_shell_command',
    'exec_command', 'local_shell', 'codexbash', 'terminal',
  ].includes(lower)) {
    const command = extractCommandString(input)
    const description = str(input.description ?? input.toolSummary) ?? (command ? commandPreview(command) : undefined)
    const workdir = str(input.workdir ?? input.cwd ?? input.Cwd)
    const name = lower === 'pwsh' || (command && isPowerShellCommand(command)) ? 'pwsh' : 'bash'
    const normalized: JsonRecord = {
      ...(command ? { command } : {}),
      ...(description ? { description } : {}),
      ...(workdir ? { workdir } : {}),
    }
    return { name, args: Object.keys(normalized).length ? normalized : input, originalName }
  }

  // 2. Background job / task management
  if (lower === 'manage_task') {
    const action = str(input.Action ?? input.action)?.toLowerCase()
    const jobId = str(input.TaskId ?? input.job_id ?? input.id)
    const name = action === 'list' ? 'job_list' : action === 'kill' ? 'job_kill' : 'job_output'
    return {
      name,
      args: {
        ...(jobId ? { job_id: jobId } : {}),
        ...(action ? { action } : {}),
        ...(str(input.Input) ? { input: str(input.Input) } : {}),
      },
      originalName,
    }
  }
  if (lower === 'command_status' || lower === 'send_command_input' || lower === 'job_output' || lower === 'job_kill' || lower === 'job_list') {
    const name = lower === 'job_kill' ? 'job_kill' : lower === 'job_list' ? 'job_list' : 'job_output'
    const jobId = str(input.CommandId ?? input.job_id ?? input.id)
    return {
      name,
      args: {
        ...(jobId ? { job_id: jobId } : {}),
        ...(str(input.Input) ? { input: str(input.Input) } : {}),
      },
      originalName,
    }
  }

  // 3. File read / image read
  if (['read', 'read_file', 'view_file', 'view_file_outline', 'view_code_item', 'read_image'].includes(lower)) {
    const filePath = firstFilePath(input)
    const isImage = lower === 'read_image' || (filePath !== undefined && IMAGE_EXT_RE.test(filePath))
    const startLine = num(input.StartLine ?? input.offset ?? input.start_line)
    const endLine = num(input.EndLine ?? input.end_line)
    const explicitLimit = num(input.limit)
    const limit = explicitLimit ?? (startLine !== undefined && endLine !== undefined && endLine >= startLine
      ? endLine - startLine + 1 : undefined)
    const normalized: JsonRecord = {
      ...(filePath ? { file_path: filePath } : {}),
      ...(startLine !== undefined ? { offset: startLine } : {}),
      ...(limit !== undefined ? { limit } : {}),
    }
    return {
      name: isImage ? 'read_image' : 'read',
      args: Object.keys(normalized).length ? normalized : input,
      originalName,
    }
  }

  // 4. File edit
  if (['edit', 'edit_file', 'multiedit', 'replace_file_content', 'multi_replace_file_content', 'apply_patch', 'codexpatch'].includes(lower)) {
    const filePath = firstFilePath(input)
    let oldString = unquoteContent(input.old_string ?? input.Target ?? input.TargetContent ?? input.old_str)
    let newString = unquoteContent(input.new_string ?? input.Replacement ?? input.ReplacementContent ?? input.new_str)
    const rawChunks = [input.ReplacementChunks, input.edits, input.Edits].find(Array.isArray)
    const chunks = rawChunks?.flatMap(chunk => {
      if (!isRecord(chunk)) return []
      const oldChunk = unquoteContent(chunk.TargetContent ?? chunk.old_string ?? chunk.Target ?? chunk.old_str)
      const newChunk = unquoteContent(chunk.ReplacementContent ?? chunk.new_string ?? chunk.Replacement ?? chunk.new_str)
      if (oldChunk === undefined && newChunk === undefined) return []
      return [{ ...(oldChunk !== undefined ? { old_string: oldChunk } : {}), ...(newChunk !== undefined ? { new_string: newChunk } : {}) }]
    })
    if (oldString === undefined && newString === undefined && chunks && chunks.length > 0) {
      oldString = chunks[0]!.old_string
      newString = chunks[0]!.new_string
    }
    const normalized: JsonRecord = {
      ...(filePath ? { file_path: filePath } : {}),
      ...(oldString !== undefined ? { old_string: oldString } : {}),
      ...(newString !== undefined ? { new_string: newString } : {}),
      ...(chunks && chunks.length > 0 ? { edits: chunks } : {}),
    }
    return { name: 'edit', args: Object.keys(normalized).length ? normalized : input, originalName }
  }

  // 5. File write
  if (['write', 'write_file', 'write_to_file'].includes(lower)) {
    const filePath = firstFilePath(input)
    const content = unquoteContent(input.content ?? input.Content ?? input.CodeContent ?? input.file_text)
    const normalized: JsonRecord = {
      ...(filePath ? { file_path: filePath } : {}),
      ...(content !== undefined ? { content } : {}),
    }
    return { name: 'write', args: Object.keys(normalized).length ? normalized : input, originalName }
  }

  // 6. Content search (grep)
  if (['grep', 'grep_search', 'ripgrep', 'search_in_files'].includes(lower)) {
    const pattern = str(input.pattern ?? input.Pattern ?? input.Query ?? input.query)
    const searchPath = firstFilePath(input)
    const normalized: JsonRecord = {
      ...(pattern ? { pattern } : {}),
      ...(searchPath ? { path: searchPath } : {}),
    }
    return { name: 'grep', args: Object.keys(normalized).length ? normalized : input, originalName }
  }

  // 7. File discovery (glob / list_dir)
  if (['glob', 'find_by_name', 'list_dir', 'list_files', 'find_files'].includes(lower)) {
    const searchPath = firstFilePath(input)
    const pattern = str(input.pattern ?? input.Pattern) ?? (lower === 'list_dir' && searchPath ? `${searchPath}/*` : '*')
    const normalized: JsonRecord = {
      pattern,
      ...(searchPath ? { path: searchPath } : {}),
    }
    return { name: 'glob', args: normalized, originalName }
  }

  // 8. Web search & fetch
  if (['web_search', 'websearch', 'search_web'].includes(lower)) {
    const query = str(input.query ?? input.Query)
    const queries = Array.isArray(input.queries) ? input.queries : query ? [query] : []
    return {
      name: 'web_search',
      args: { ...(query ? { query } : {}), ...(queries.length ? { queries } : {}) },
      originalName,
    }
  }
  if (['web_fetch', 'webfetch', 'read_url_content', 'fetch_url'].includes(lower)) {
    const url = str(input.url ?? input.Url)
    return { name: 'web_fetch', args: url ? { url } : input, originalName }
  }

  // 9. Todo / Checklist
  if (['todo_write', 'todowrite', 'update_steps'].includes(lower)) {
    const rawItems = Array.isArray(input.todos) ? input.todos : Array.isArray(input.steps) ? input.steps : []
    const todos = rawItems.flatMap(item => {
      if (!isRecord(item)) return []
      const content = str(item.content ?? item.title ?? item.subject)
      if (!content) return []
      const rawStatus = (str(item.status) ?? 'pending').toLowerCase()
      const status =
        rawStatus === 'done' || rawStatus === 'completed' || rawStatus === 'complete'
          ? 'completed'
          : rawStatus === 'in_progress' || rawStatus === 'inprogress' || rawStatus === 'running'
            ? 'in_progress'
            : 'pending'
      return [{ content, status }]
    })
    return { name: 'todo_write', args: todos.length ? { todos } : input, originalName }
  }

  // 10. Subagent / Messaging / Workflow / Questions
  if (['subagent', 'invoke_subagent', 'task', 'agent', 'define_subagent', 'manage_subagents', 'swarm'].includes(lower)) {
    const role = str(input.Role ?? input.TypeName ?? input.subagent_type ?? input.name)
    const desc = str(input.description ?? input.Prompt ?? input.prompt ?? input.brief)
    const description = [role, desc ? desc.split('\n')[0]!.slice(0, 100) : undefined].filter(Boolean).join(' · ')
    return {
      name: 'subagent',
      args: { ...input, ...(description ? { description } : {}) },
      originalName,
    }
  }
  if (lower === 'send_message') {
    const recipient = str(input.Recipient ?? input.recipient)
    const prompt = str(input.Message ?? input.message ?? input.prompt)
    return {
      name: 'send_message',
      args: { ...input, ...(recipient ? { description: recipient } : {}), ...(prompt ? { prompt } : {}) },
      originalName,
    }
  }
  if (lower === 'run_workflow' || lower === 'workflow') {
    const description = str(input.Description ?? input.description)
    return { name: 'workflow', args: { ...input, ...(description ? { description } : {}) }, originalName }
  }
  if (lower === 'ask_question' || lower === 'askuserquestion' || lower === 'ask_user_question') {
    return { name: 'ask_user_question', args: input, originalName }
  }

  return { name: originalName, args: input, originalName }
}

/**
 * Normalize an ACP live `tool_call` update frame into a DSH canonical tool call.
 * ACP agents (like `agy acp`) put human titles (such as `"ls /mnt/..."` or
 * `"File ../../mnt/..."`) in `update.title` while placing the semantic category in
 * `update.kind` (`execute`, `read`, `edit`, `search`, `fetch`) and arguments in
 * `update.rawInput` / `update.locations`.
 */
export function normalizeAcpLiveToolUpdate(update: JsonRecord): NormalizedToolCall {
  const rawInput = parseJsonObject(update.parameters ?? update.rawInput)
  const explicitName = str(update.toolName ?? update.name)
  const title = str(update.title)
  const kind = str(update.kind)?.toLowerCase()
  const locations = Array.isArray(update.locations) ? update.locations : []
  const firstLocPath = locations.length > 0 && isRecord(locations[0]) ? str(locations[0].path) : undefined

  // Prefer explicit toolName/name when present and recognized
  if (explicitName) {
    const enriched: JsonRecord = { ...rawInput }
    if (firstLocPath && !firstFilePath(enriched)) enriched.file_path = normalizeDisplayFilePath(firstLocPath)
    return normalizeAcpToolCall(explicitName, enriched)
  }

  // Otherwise infer from ACP `kind` + `rawInput` + `locations` + `title`
  if (kind === 'execute' || extractCommandString(rawInput)) {
    const command = extractCommandString(rawInput) ?? title
    const description = str(rawInput.toolSummary ?? rawInput.description) ?? (command ? commandPreview(command) : undefined)
    const workdir = str(rawInput.workdir ?? rawInput.cwd ?? rawInput.Cwd)
    const name = command && isPowerShellCommand(command) ? 'pwsh' : 'bash'
    return {
      name,
      args: {
        ...(command ? { command } : {}),
        ...(description ? { description } : {}),
        ...(workdir ? { workdir } : {}),
      },
      originalName: title ?? 'bash',
    }
  }

  if (kind === 'read') {
    const strippedTitle = title?.replace(/^(?:Read|File|View)\s+/i, '').trim()
    const filePath = firstFilePath(rawInput)
      ?? (firstLocPath ? normalizeDisplayFilePath(firstLocPath) : undefined)
      ?? (strippedTitle ? normalizeDisplayFilePath(strippedTitle) : undefined)
    const isImage = filePath !== undefined && IMAGE_EXT_RE.test(filePath)
    return normalizeAcpToolCall(isImage ? 'read_image' : 'read', {
      ...rawInput,
      ...(filePath ? { file_path: filePath } : {}),
    })
  }

  if (kind === 'edit') {
    const strippedTitle = title?.replace(/^(?:Edit|Write|Update|Create|Modify)\s+/i, '').trim()
    const filePath = firstFilePath(rawInput)
      ?? (firstLocPath ? normalizeDisplayFilePath(firstLocPath) : undefined)
      ?? (strippedTitle ? normalizeDisplayFilePath(strippedTitle) : undefined)
    const isWrite = rawInput.content !== undefined || rawInput.Content !== undefined || rawInput.CodeContent !== undefined
    return normalizeAcpToolCall(isWrite ? 'write' : 'edit', {
      ...rawInput,
      ...(filePath ? { file_path: filePath } : {}),
    })
  }

  if (kind === 'search') {
    const isWeb = str(rawInput.query ?? rawInput.Query) !== undefined && !firstFilePath(rawInput) && !str(rawInput.pattern ?? rawInput.Pattern)
    if (isWeb && title && /web|search/i.test(title) && !/grep|find/i.test(title)) {
      return normalizeAcpToolCall('web_search', rawInput)
    }
    const pattern = str(rawInput.pattern ?? rawInput.Pattern ?? rawInput.Query ?? rawInput.query) ?? title
    const searchPath = firstFilePath(rawInput) ?? (firstLocPath ? normalizeDisplayFilePath(firstLocPath) : undefined)
    const isGlob = Boolean(title && /^(?:Glob|Find|List)\b/i.test(title))
    return {
      name: isGlob ? 'glob' : 'grep',
      args: { ...(pattern ? { pattern } : {}), ...(searchPath ? { path: searchPath } : {}) },
      originalName: title ?? 'grep',
    }
  }

  if (kind === 'fetch') {
    const url = str(rawInput.url ?? rawInput.Url) ?? title
    return { name: 'web_fetch', args: url ? { url } : rawInput, originalName: title ?? 'web_fetch' }
  }

  // Fallback heuristics when `agy acp` omits `kind` on `tool_call`:
  if (title) {
    if (/^(?:File|Read|View)\s+/i.test(title)) {
      const candidate = normalizeDisplayFilePath(title.replace(/^(?:File|Read|View)\s+/i, ''))
      return normalizeAcpToolCall(IMAGE_EXT_RE.test(candidate) ? 'read_image' : 'read', { ...rawInput, file_path: candidate })
    }
    if (/^(?:Edit|Write|Update)\s+/i.test(title)) {
      const candidate = normalizeDisplayFilePath(title.replace(/^(?:Edit|Write|Update)\s+/i, ''))
      return normalizeAcpToolCall('edit', { ...rawInput, file_path: candidate })
    }
    // Check if title looks like a known tool name (e.g. "run_command", "read_file", "edit_file")
    const direct = normalizeAcpToolCall(title, rawInput)
    if (direct.name !== title) return direct
    // Check if title looks like a shell command (common CLI verb or pipes/paths)
    if (/^(?:ls|cat|head|tail|grep|rg|find|git|node|npm|npx|python3?|bash|sh|curl|jq|wc|stat|du|diff|echo|mkdir|cp|mv|rm|chmod|adb|flutter|systemctl|journalctl|cd)\b/.test(title)
      || title.includes(' | ') || title.includes(' && ')) {
      return { name: 'bash', args: { command: title, description: commandPreview(title), ...rawInput }, originalName: title }
    }
  }

  return normalizeAcpToolCall(title ?? 'tool', rawInput)
}

function stripAntigravityResultHeader(text: string): string {
  return text.replace(/^(?:(?:Created|Completed) At: [^\r\n]*\r?\n)+/i, '')
}

function buildEditDiffMeta(args: JsonRecord): JsonRecord | undefined {
  const filePath = firstFilePath(args)
  if (!filePath) return undefined
  const diffs: Array<{ path: string; oldText: string | null; newText: string }> = []
  if (Array.isArray(args.edits) && args.edits.length > 0) {
    for (const chunk of args.edits) {
      if (!isRecord(chunk)) continue
      const oldText = unquoteContent(chunk.TargetContent ?? chunk.old_string)
      const newText = unquoteContent(chunk.ReplacementContent ?? chunk.new_string)
      if (newText !== undefined) {
        diffs.push({ path: filePath, oldText: oldText ?? null, newText })
      }
    }
  }
  if (!diffs.length) {
    const oldText = unquoteContent(args.old_string)
    const newText = unquoteContent(args.new_string)
    if (oldText !== undefined && newText !== undefined) {
      diffs.push({ path: filePath, oldText, newText })
    }
  }
  if (!diffs.length) return undefined
  return { path: filePath, diffs }
}

/**
 * Clean native tool output wrappers and synthesize DSH `meta` (`diffs` for `edit`,
 * `path` for `read_image`) so both Web and Android render optimal code/diff/terminal cards.
 */
export function normalizeAcpToolResult(
  canonicalName: string,
  args: JsonRecord,
  rawOutput: unknown,
  failed: boolean,
): NormalizedToolResult {
  const rawText = typeof rawOutput === 'string' ? rawOutput : JSON.stringify(rawOutput ?? '')
  const body = stripAntigravityResultHeader(rawText)

  if (canonicalName === 'bash' || canonicalName === 'pwsh') {
    const agyCmd = /^Command exited with code (-?\d+)\.\r?\n(?:\r?\n)*(?:Command output:[^\S\r\n]*(?:\r?\n|$))?([\s\S]*)$/i.exec(body)
    if (agyCmd) {
      const code = Number(agyCmd[1])
      const output = agyCmd[2]!.trimEnd()
      // DSH TerminalBlock parses `\n[exit code: N]` as result data (with isError=false)
      // so non-zero exits stay expandable in TerminalBlock with the red exit-code capsule.
      const text = code === 0 ? output : `${output}\n[exit code: ${code}]`
      return { text, isError: false }
    }
    return { text: body, isError: failed }
  }

  if (canonicalName === 'read') {
    // Strip Antigravity "Showing lines X-Y of Z\n" banner so `N: text` starts on line 1
    // (required by DSH-Go ToolView.readWindow and DSH Web ReadRow line parser).
    const cleaned = body.replace(/^Showing lines \d+-\d+ of \d+[^\r\n]*\r?\n/i, '')
    return { text: cleaned, isError: failed }
  }

  if (canonicalName === 'read_image') {
    const filePath = firstFilePath(args)
    return {
      text: body,
      isError: failed,
      ...(filePath ? { meta: { path: filePath } } : {}),
    }
  }

  if (canonicalName === 'edit' && !failed) {
    const meta = buildEditDiffMeta(args)
    return { text: body, isError: false, ...(meta ? { meta } : {}) }
  }

  if (canonicalName === 'write' && !failed) {
    const filePath = firstFilePath(args)
    const content = unquoteContent(args.content)
    if (filePath && content !== undefined) {
      return {
        text: body,
        isError: false,
        meta: { path: filePath, diffs: [{ path: filePath, oldText: null, newText: content }] },
      }
    }
  }

  return { text: body, isError: failed }
}

export function basenameForDisplay(filePath: string): string {
  return path.posix.basename(filePath.replace(/\\/g, '/'))
}

/** Browser-safe decoding of ACP tool_call / tool_call_update result payloads. */
export function decodeAcpToolResult(update: Record<string, unknown>): { content: Array<{ type: 'text'; text: string }>; isError: boolean } {
  const rawContent = Array.isArray(update.content) ? update.content : []
  let content: Array<{ type: 'text'; text: string }> = rawContent.flatMap(raw => {
    if (!isRecord(raw)) return []
    if (raw.type === 'content' && isRecord(raw.content) && raw.content.type === 'text' && typeof raw.content.text === 'string') {
      return [{ type: 'text' as const, text: raw.content.text }]
    }
    if (raw.type === 'diff' && typeof raw.path === 'string' && typeof raw.newText === 'string'
      && (raw.oldText === null || typeof raw.oldText === 'string')) {
      return [{ type: 'text' as const, text: `File: ${raw.path}\n--- before\n${raw.oldText ?? ''}\n+++ after\n${raw.newText}` }]
    }
    return []
  })
  const rawOutput = isRecord(update.rawOutput) ? update.rawOutput : undefined
  if (!content.length && rawOutput && Array.isArray(rawOutput.content)) {
    content = rawOutput.content
      .filter((item): item is JsonRecord & { text: string } => isRecord(item) && item.type === 'text' && typeof item.text === 'string')
      .map(item => ({ type: 'text' as const, text: item.text }))
  }
  const meta = isRecord(update._meta) ? update._meta : undefined
  const termOut = meta && isRecord(meta.terminal_output) ? meta.terminal_output.data : undefined
  if (typeof termOut === 'string') content.push({ type: 'text', text: termOut })
  return { content, isError: update.status === 'failed' || rawOutput?.isError === true }
}
