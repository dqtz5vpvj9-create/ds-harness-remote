import { toNativeSessionId } from '../session-id-codec.js'
import { constants, promises as fs } from 'node:fs'
import { homedir } from 'node:os'
import { basename, dirname, extname, join, resolve } from 'node:path'
import type { AcpCatalogBackend } from '../virtual-catalog.js'
import { array, isRecord, record, string, type JsonRecord } from '../virtual-contract.js'
import { resolveAntigravityBrainDirSync } from './antigravity/roots.js'
import { AgyBackgroundWorkTracker, type AgyBackgroundWorkItem } from './antigravity/background-tasks.js'
import { queryAntigravityDbRunStatus } from './antigravity/transcript-loader.js'
import type { StepLogRecord } from './antigravity/types.js'

type Scope = 'workspace' | 'global' | 'plugin'
type ConfigFile = { path: string; scope: Scope; cwd?: string; name?: string }

const CONFIG_LIMIT = 2 * 1024 * 1024
const READ_FLAGS = constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK

async function canonicalFilePath(path: string): Promise<string | undefined> {
  const parent = await fs.realpath(dirname(path)).catch(() => undefined)
  if (!parent) return undefined
  return join(parent, basename(path))
}

async function readFile(path: string, limit: number, preview = false) {
  const canonical = await canonicalFilePath(path)
  if (!canonical) return undefined
  const file = await fs.open(canonical, READ_FLAGS).catch(() => undefined)
  if (!file) return undefined
  try {
    const stat = await file.stat()
    if (!stat.isFile() || (!preview && stat.size > limit)) return undefined
    const bytes = Buffer.alloc(Math.min(stat.size, limit))
    const { bytesRead } = await file.read(bytes, 0, bytes.length, 0)
    return { text: bytes.toString('utf8', 0, bytesRead), stat }
  } catch {
    return undefined
  } finally {
    await file.close()
  }
}

async function readJson(path: string): Promise<unknown> {
  const file = await readFile(path, CONFIG_LIMIT)
  if (file) {
    try { return JSON.parse(file.text) as unknown } catch { /* A malformed config contributes no entries. */ }
  }
  return undefined
}

async function listEntries(path: string) {
  return (await fs.readdir(path, { withFileTypes: true }).catch(() => []))
    .sort((left, right) => left.name.localeCompare(right.name))
}

async function directories(path: string) {
  return (await listEntries(path)).filter(entry => entry.isDirectory()).map(entry => join(path, entry.name))
}

async function filesWithExtension(path: string, ...extensions: string[]) {
  return (await listEntries(path))
    .filter(entry => entry.isFile() && extensions.includes(extname(entry.name)))
    .map(entry => join(path, entry.name))
}

function geminiPlugins(homeDir: string) {
  return directories(join(homeDir, '.gemini', 'config', 'plugins'))
}

interface Skill {
  name: string
  path: string
  description: string
  enabled: boolean
  modelInvocable: boolean
  interface: { displayName: string; shortDescription: string }
}

function parseFrontmatter(text: string): Map<string, string> {
  const block = /^---\r?\n([\s\S]*?)\r?\n---(?:\r?\n|$)/.exec(text)?.[1] ?? text
  const lines = block.split(/\r?\n/)
  const fields = new Map<string, string>()
  for (let i = 0; i < lines.length; i++) {
    const match = /^([A-Za-z0-9_-]+):[ \t]*(.*)$/.exec(lines[i] ?? '')
    if (!match) continue
    const key = match[1]!.toLowerCase()
    const raw = match[2]!.trim()
    if (/^[|>][+-]?$/.test(raw)) {
      const collected: string[] = []
      while (i + 1 < lines.length) {
        const next = lines[i + 1]!
        if (/^[ \t]+/.test(next)) {
          collected.push(next.trim())
          i++
        } else if (next.trim() === '') {
          i++
        } else {
          break
        }
      }
      fields.set(key, collected.join(' ').replace(/\s+/g, ' ').trim())
    } else {
      fields.set(key, raw.replace(/^(['"])(.*)\1$/, '$2'))
    }
  }
  return fields
}

function compileExcludePatterns(raw: unknown): RegExp[] {
  const patterns: RegExp[] = []
  for (const item of array(raw)) {
    if (typeof item !== 'string' || !item.trim()) continue
    try { patterns.push(new RegExp(item)) } catch { /* Ignore invalid user regex. */ }
  }
  return patterns
}

async function readSkills(root: string, exclude: RegExp[] = []): Promise<Skill[]> {
  const entries = (await listEntries(root)).filter(entry => {
    if (entry.name.startsWith('.')) return false
    if (exclude.some(re => re.test(entry.name) || re.test(join(root, entry.name)))) return false
    return entry.isDirectory() || entry.isSymbolicLink()
  })
  const paths = entries.map(entry => join(root, entry.name, 'SKILL.md'))
  const skills: Skill[] = []
  for (const path of paths) {
    const file = await readFile(path, 16 * 1024, true)
    if (!file) continue
    const fields = parseFrontmatter(file.text)
    if (fields.get('disable-slash-command')?.toLowerCase() === 'true') continue
    if (fields.get('user-invocable')?.toLowerCase() === 'false') continue
    const modelInvocable = fields.get('disable-model-invocation')?.toLowerCase() !== 'true'
    const name = fields.get('name') || basename(dirname(path))
    const description = fields.get('description') ?? ''
    skills.push({
      name,
      path,
      description,
      enabled: true,
      modelInvocable,
      interface: { displayName: name, shortDescription: description },
    })
  }
  return skills
}

async function readAntigravitySkillEntries(homeDir: string): Promise<Array<{ root: string; exclude: RegExp[] }>> {
  const raw = record(await readJson(join(homeDir, '.gemini', 'config', 'skills.json')))
  const results: Array<{ root: string; exclude: RegExp[] }> = []
  for (const entry of array(raw.entries)) {
    const rec = record(entry)
    const rawPath = string(rec.path)
    if (!rawPath) continue
    const expanded = rawPath === '~' ? homeDir : rawPath.startsWith('~/') ? join(homeDir, rawPath.slice(2)) : rawPath
    results.push({ root: expanded, exclude: compileExcludePatterns(rec.exclude) })
  }
  return results
}

export async function scanSkillsForBackend(backend: AcpCatalogBackend | 'codex', cwds: string[], homeDir = homedir()) {
  const global: Skill[] = []
  const scannedRoots = new Set<string>()
  const addGlobal = async (root: string, exclude: RegExp[] = []) => {
    const key = `skill:${resolve(root)}`
    if (scannedRoots.has(key)) return
    scannedRoots.add(key)
    global.push(...await readSkills(root, exclude))
  }

  if (backend === 'antigravity') {
    await addGlobal(join(homeDir, '.gemini', 'antigravity-cli', 'builtin', 'skills'))
    for (const plugin of await geminiPlugins(homeDir)) await addGlobal(join(plugin, 'skills'))
    await addGlobal(join(homeDir, '.gemini', 'config', 'skills'))
    for (const entry of await readAntigravitySkillEntries(homeDir)) {
      await addGlobal(entry.root, entry.exclude)
    }
    await addGlobal(join(homeDir, '.agents', 'skills'))
  } else if (backend === 'codex') {
    await addGlobal(join(homeDir, '.agents', 'skills'))
    await addGlobal(join(homeDir, '.codex', 'skills'))
  }

  const data: Array<{ cwd: string; skills: Skill[] }> = []
  for (const cwd of new Set(cwds.length > 0 ? cwds : [process.cwd()])) {
    const skills = new Map(global.map(skill => [skill.name, skill]))
    if (backend === 'antigravity' || backend === 'codex') {
      for (const skill of await readSkills(join(cwd, '.agents', 'skills'))) skills.set(skill.name, skill)
      if (backend === 'codex') {
        for (const skill of await readSkills(join(cwd, '.codex', 'skills'))) skills.set(skill.name, skill)
      }
    }
    data.push({ cwd, skills: [...skills.values()] })
  }
  return data
}

function pluginRow(plugin: JsonRecord, fallback: { id: string; path: string; scope: Scope; cwd?: string }) {
  const id = string(plugin.id) ?? string(plugin.name) ?? fallback.id
  return {
    ...fallback,
    id,
    name: string(plugin.name) ?? id,
    enabled: plugin.enabled !== false,
    ...(typeof plugin.version === 'string' ? { version: plugin.version } : {}),
    ...(typeof plugin.description === 'string' ? { description: plugin.description } : {}),
  }
}

export async function scanInstalledPlugins(backend: AcpCatalogBackend, cwds: string[], homeDir = homedir()) {
  const data: ReturnType<typeof pluginRow>[] = []
  const marketplacesById = new Map<string, { id: string; name: string; path?: string; plugins: JsonRecord[] }>()
  const ensureMarketplace = (id: string, name = id, path?: string) => {
    let mp = marketplacesById.get(id)
    if (!mp) {
      mp = { id, name, ...(path ? { path } : {}), plugins: [] }
      marketplacesById.set(id, mp)
    } else if (path && !mp.path) {
      mp.path = path
    }
    return mp
  }
  if (backend === 'antigravity') {
    for (const path of await geminiPlugins(homeDir)) {
      const raw = await readJson(join(path, 'plugin.json'))
      const entries = isRecord(raw) ? [] : await listEntries(path)
      if (isRecord(raw) || entries.some(entry => entry.isDirectory() && ['rules', 'skills'].includes(entry.name))) {
        data.push(pluginRow(record(raw), { id: basename(path), path, scope: 'global' }))
      }
    }
    for (const cwd of new Set(cwds)) {
      for (const path of await directories(join(cwd, '.agents', 'plugins'))) {
        const raw = await readJson(join(path, 'plugin.json'))
        if (isRecord(raw)) data.push(pluginRow(raw, { id: basename(path), path, scope: 'workspace', cwd }))
      }
      const path = join(cwd, 'plugins.json')
      const raw = await readJson(path)
      const plugins = record(raw).plugins ?? raw
      const entries = Array.isArray(plugins) ? plugins.map((value, index) => [String(index), value] as const)
        : Object.entries(record(plugins))
      for (const [id, value] of entries) {
        if (isRecord(value)) data.push(pluginRow(value, { id, path, scope: 'workspace', cwd }))
        else if (typeof value === 'boolean') data.push(pluginRow({ enabled: value }, { id, path, scope: 'workspace', cwd }))
        else if (typeof value === 'string') data.push(pluginRow({ id: value }, { id: value, path, scope: 'workspace', cwd }))
      }
    }
  }
  for (const row of data) {
    const atIdx = row.id.indexOf('@')
    const marketId = atIdx > 0 && atIdx < row.id.length - 1 ? row.id.slice(atIdx + 1) : `${backend}-${row.scope}`
    const pluginName = atIdx > 0 ? row.id.slice(0, atIdx) : row.name
    const mp = ensureMarketplace(marketId, marketId)
    mp.plugins.push({
      id: row.id,
      name: pluginName,
      installed: true,
      enabled: row.enabled,
      availability: 'AVAILABLE',
      ...(row.enabled ? {} : { disabledReason: 'disabled' }),
      interface: {
        displayName: pluginName,
        ...(row.description ? { shortDescription: row.description } : {}),
      },
      path: row.path,
      scope: row.scope,
      ...(row.cwd ? { cwd: row.cwd } : {}),
    })
  }
  return { marketplaces: [...marketplacesById.values()], data, nextCursor: null }
}

function executableSummary(command: unknown): string | undefined {
  if (Array.isArray(command) && typeof command[0] === 'string') command = command[0]
  if (typeof command !== 'string' || !command.trim()) return undefined
  const executable = /^(?:"([^"]+)"|'([^']+)'|([^\s]+))/.exec(command.trim())
  const path = executable?.[1] ?? executable?.[2] ?? executable?.[3]
  if (!path || /[=$\r\n]/.test(path)) return undefined
  const name = basename(path)
  return /^[\w.+-]+$/.test(name) ? name : undefined
}

export async function scanConfiguredHooks(
  backend: AcpCatalogBackend, cwds: string[], homeDir = homedir(),
) {
  const configs: ConfigFile[] = []
  if (backend === 'antigravity') {
    configs.push(
      { path: join(homeDir, '.gemini', 'settings.json'), scope: 'global' },
      { path: join(homeDir, '.gemini', 'hooks.json'), scope: 'global' },
      { path: join(homeDir, '.gemini', 'antigravity-cli', 'hooks.json'), scope: 'global' },
      { path: join(homeDir, '.gemini', 'antigravity-cli', 'settings.json'), scope: 'global' },
      { path: join(homeDir, '.gemini', 'config', 'hooks.json'), scope: 'global' },
    )
    for (const hookFile of await filesWithExtension(join(homeDir, '.gemini', 'hooks'), '.json')) {
      configs.push({ path: hookFile, scope: 'global' })
    }
    for (const cwd of new Set(cwds)) configs.push({ path: join(cwd, '.agents', 'hooks.json'), scope: 'workspace', cwd })
    for (const plugin of await geminiPlugins(homeDir)) {
      const source = { name: basename(plugin), scope: 'plugin' as const }
      configs.push({ ...source, path: join(plugin, 'hooks.json') }, { ...source, path: join(plugin, 'hooks', 'hooks.json') })
    }
  }

  const data: JsonRecord[] = []
  for (const config of configs) {
    const raw = record(await readJson(config.path))
    const isSettingsFile = basename(config.path) === 'settings.json' || basename(config.path) === 'settings.local.json'
    const hooks = isSettingsFile ? record(raw.hooks) : record(raw.hooks ?? raw)
    for (const [event, groups] of Object.entries(hooks)) {
      for (const value of array(groups)) {
        const group = record(value)
        const actions = Array.isArray(group.hooks) ? group.hooks : [group]
        for (const rawAction of actions) {
          if (!isRecord(rawAction)) continue
          const command = executableSummary(rawAction.command)
          const matcher = string(group.matcher)
          data.push({
            ...config,
            name: string(rawAction.name) ?? string(group.name) ?? config.name ?? event,
            enabled: raw.disableAllHooks !== true && group.enabled !== false && rawAction.enabled !== false,
            events: [event],
            ...(matcher ? { matcher } : {}),
            ...(command ? { command } : {}),
          })
        }
      }
    }
  }
  return { data, nextCursor: null }
}

function publicUrl(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  try {
    const url = new URL(value)
    if (url.protocol !== 'http:' && url.protocol !== 'https:') return undefined
    url.username = ''
    url.password = ''
    url.search = ''
    url.hash = ''
    return url.toString()
  } catch { return undefined }
}

async function probeExecutableOnPath(rawCommand: unknown): Promise<boolean> {
  const first = Array.isArray(rawCommand) && typeof rawCommand[0] === 'string' ? rawCommand[0]
    : typeof rawCommand === 'string' ? rawCommand.trim() : ''
  if (!first) return false
  const match = /^(?:"([^"]+)"|'([^']+)'|([^\s]+))/.exec(first)
  const target = match?.[1] ?? match?.[2] ?? match?.[3]
  if (!target) return false
  if (target.includes('/') || target.includes('\\')) {
    return fs.access(target, constants.X_OK).then(() => true, () => false)
  }
  const pathDirs = (process.env.PATH ?? '').split(process.platform === 'win32' ? ';' : ':').filter(Boolean)
  for (const dir of pathDirs) {
    if (await fs.access(join(dir, target), constants.X_OK).then(() => true, () => false)) return true
  }
  return false
}

export async function scanMcpServerStatus(backend: AcpCatalogBackend, cwds: string[], homeDir = homedir()) {
  const configs: ConfigFile[] = []
  if (backend === 'antigravity') {
    // agy mcp add writes here. Keep older CLI settings for names not migrated yet.
    configs.push({ path: join(homeDir, '.gemini', 'config', 'mcp_config.json'), scope: 'global' })
    configs.push({ path: join(homeDir, '.gemini', 'antigravity-cli', 'settings.json'), scope: 'global' })
    for (const plugin of await geminiPlugins(homeDir)) configs.push({ path: join(plugin, 'mcp.json'), scope: 'plugin' })
    for (const cwd of new Set(cwds)) {
      configs.push({ path: join(cwd, '.mcp.json'), scope: 'workspace', cwd })
    }
  }

  const data: JsonRecord[] = []
  for (const config of configs) {
    const raw = record(await readJson(config.path))
    const acceptsDirectMap = ['.mcp.json', 'mcp.json'].includes(basename(config.path))
    const servers = record(raw.mcpServers ?? raw.mcp ?? (acceptsDirectMap ? raw : undefined))
    for (const [name, value] of Object.entries(servers)) {
      if (!isRecord(value)) continue
      if (config.scope === 'global' && data.some(item => item.scope === 'global' && item.name === name)) continue
      const url = publicUrl(value.httpUrl ?? value.url)
      const transport = value.type === 'sse' || value.transport === 'sse' ? 'sse'
        : value.type === 'http' || value.type === 'remote' || value.transport === 'http' || url ? 'http' : 'stdio'
      const commandOrUrl = transport === 'stdio' ? executableSummary(value.command) : url
      if (!commandOrUrl) continue
      const enabled = value.enabled !== false && value.disabled !== true
      const executableAvailable = transport === 'stdio' ? await probeExecutableOnPath(value.command) : undefined
      data.push({
        name,
        scope: config.scope,
        transport,
        commandOrUrl,
        enabled,
        status: 'configured',
        configuredOnly: true,
        ...(executableAvailable !== undefined ? { executableAvailable } : {}),
        authStatus: 'unknown',
        tools: {},
        runtimeStatus: null,
      })
    }
  }
  return { data, nextCursor: null }
}

export async function readThreadMemory(
  backend: AcpCatalogBackend, cwd: string, memoryMode: string, homeDir = homedir(),
) {
  const entries: Array<{ id: string; path: string; name: string; scope: Scope; bytes: number; updatedAt: number; preview: string }> = []
  if (memoryMode === 'disabled' || backend !== 'antigravity') return { entries }
  const files: ConfigFile[] = []
  let directory = resolve(cwd)
  for (let level = 0; level < 6; level++) {
    const parent = dirname(directory)
    if (directory === parent || directory === resolve(homeDir)) break
    files.push(
      { path: join(directory, 'AGENTS.md'), scope: 'workspace' },
      { path: join(directory, 'GEMINI.md'), scope: 'workspace' },
    )
    directory = parent
  }
  for (const name of ['GEMINI.md', 'AGENTS.md']) {
    files.push({ path: join(homeDir, '.gemini', 'config', name), scope: 'global' })
  }
  for (const plugin of await geminiPlugins(homeDir)) {
    for (const path of await filesWithExtension(join(plugin, 'rules'), '.md')) files.push({ path, scope: 'plugin' })
  }

  const seen = new Set<string>()
  for (const { path, scope } of files) {
    let realPath = await canonicalFilePath(path)
    for (let depth = 0; realPath && depth < 8; depth++) {
      const link = await fs.readlink(realPath).catch(() => undefined)
      if (!link) break
      realPath = await canonicalFilePath(resolve(dirname(realPath), link))
    }
    if (!realPath || seen.has(realPath)) continue
    const file = await readFile(realPath, 4096, true)
    if (!file) continue
    seen.add(realPath)
    entries.push({
      id: realPath, path: realPath, name: basename(realPath), scope,
      bytes: file.stat.size, updatedAt: Math.trunc(file.stat.mtimeMs), preview: file.text.slice(0, 500),
    })
  }
  return { entries }
}

interface OpenFileProcess { pid: number; rssKb: number | null; cmdline: string }
interface ProcessMatch extends OpenFileProcess { startTime: string }

async function procStartTime(procDir: string): Promise<string | undefined> {
  const stat = await fs.readFile(join(procDir, 'stat'), 'utf8').catch(() => '')
  return stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19]
}

async function matchingFiles(procDir: string, targets: Set<string>) {
  const paths = new Set<string>()
  const fdDir = join(procDir, 'fd')
  for (const fd of await fs.readdir(fdDir).catch(() => [])) {
    const file = await fs.readlink(join(fdDir, fd)).catch(() => undefined)
    if (file && targets.has(file)) paths.add(file)
  }
  return paths
}

async function scanProcesses(targetPaths: Set<string>) {
  const matches = new Map<string, ProcessMatch[]>()
  const uid = process.getuid?.()
  if (process.platform !== 'linux' || uid === undefined || targetPaths.size === 0) return matches
  for (const entry of await fs.readdir('/proc').catch(() => [])) {
    if (!/^\d+$/.test(entry)) continue
    const pid = Number(entry)
    const dir = join('/proc', entry)
    if ((await fs.stat(dir).catch(() => undefined))?.uid !== uid) continue
    const startTime = await procStartTime(dir)
    if (!startTime) continue
    const paths = await matchingFiles(dir, targetPaths)
    if (paths.size === 0) continue
    const [status, cmdline] = await Promise.all([
      fs.readFile(join(dir, 'status'), 'utf8').catch(() => ''),
      fs.readFile(join(dir, 'cmdline'), 'utf8').catch(() => ''),
    ])
    if (await procStartTime(dir) !== startTime) continue
    const rss = /^VmRSS:\s+(\d+)/m.exec(status)?.[1]
    const info = { pid, rssKb: rss === undefined ? null : Number(rss), cmdline, startTime }
    for (const path of paths) {
      const holders = matches.get(path) ?? []
      holders.push(info)
      matches.set(path, holders)
    }
  }
  return matches
}

export async function findPidsWithOpenFile(targetPaths: Set<string>): Promise<Map<string, OpenFileProcess>> {
  const result = new Map<string, OpenFileProcess>()
  for (const [path, holders] of await scanProcesses(targetPaths)) {
    const { pid, rssKb, cmdline } = holders.find(holder => canSignal(holder.pid, holder.cmdline)) ?? holders[0]!
    result.set(path, { pid, rssKb, cmdline })
  }
  return result
}

type BackgroundSession = { acpSessionId: string; cwd: string }

interface UserProcInfo {
  pid: number
  ppid: number
  exeBase: string
  rssKb: number | null
  cmdlineRaw: string
  argsText: string
  startTime: string
}

function isAgentHarnessBinary(exeBase: string): boolean {
  const lower = exeBase.toLowerCase()
  return lower === 'agy' || lower === 'antigravity' || lower === 'antigravity-cli'
}

async function scanAllUserProcs(): Promise<UserProcInfo[]> {
  const out: UserProcInfo[] = []
  const uid = process.getuid?.()
  if (process.platform !== 'linux' || uid === undefined) return out
  for (const entry of await fs.readdir('/proc').catch(() => [])) {
    if (!/^\d+$/.test(entry)) continue
    const pid = Number(entry)
    if (pid <= 1 || pid === process.pid) continue
    const dir = join('/proc', entry)
    if ((await fs.stat(dir).catch(() => undefined))?.uid !== uid) continue
    const statRaw = await fs.readFile(join(dir, 'stat'), 'utf8').catch(() => '')
    const closeParen = statRaw.lastIndexOf(')')
    if (closeParen < 0) continue
    const fields = statRaw.slice(closeParen + 2).trim().split(/\s+/)
    const ppid = Number(fields[1] ?? 0)
    const startTime = fields[19] ?? ''
    if (!startTime) continue
    const [status, cmdlineRaw] = await Promise.all([
      fs.readFile(join(dir, 'status'), 'utf8').catch(() => ''),
      fs.readFile(join(dir, 'cmdline'), 'utf8').catch(() => ''),
    ])
    if (!cmdlineRaw) continue
    const parts = cmdlineRaw.split('\0').filter(Boolean)
    if (!parts.length) continue
    const exeBase = basename(parts[0]!)
    const rss = /^VmRSS:\s+(\d+)/m.exec(status)?.[1]
    out.push({
      pid,
      ppid,
      exeBase,
      rssKb: rss === undefined ? null : Number(rss),
      cmdlineRaw,
      argsText: parts.join(' ').trim(),
      startTime,
    })
  }
  return out
}

async function readLogTail(path: string, maxBytes = 4096): Promise<{ tail: string; bytes: number; updatedAt: number } | undefined> {
  const st = await fs.stat(path).catch(() => undefined)
  if (!st?.isFile()) return undefined
  if (st.size === 0) return { tail: '', bytes: 0, updatedAt: Math.trunc(st.mtimeMs) }
  const start = Math.max(0, st.size - maxBytes)
  const fh = await fs.open(path, 'r').catch(() => undefined)
  if (!fh) return undefined
  try {
    const buf = Buffer.alloc(st.size - start)
    const { bytesRead } = await fh.read(buf, 0, buf.length, start)
    let text = buf.subarray(0, bytesRead).toString('utf8')
    if (start > 0) {
      const nl = text.indexOf('\n')
      if (nl >= 0 && nl < 240) text = text.slice(nl + 1)
    }
    const lines = text.replace(/\r\n/g, '\n').trimEnd().split('\n')
    return {
      tail: lines.slice(-28).join('\n'),
      bytes: st.size,
      updatedAt: Math.trunc(st.mtimeMs),
    }
  } finally {
    await fh.close().catch(() => {})
  }
}

const transcriptTasksCache = new Map<string, {
  size: number
  mtimeMs: number
  entries: AgyBackgroundWorkItem[]
  latestTurnIndex: number
}>()

async function readAntigravityTranscriptTasks(
  rawSessionId: string, homeDir: string, brainDir?: string,
): Promise<{ hasTranscript: boolean; tasks: Map<string, AgyBackgroundWorkItem>; latestTurnIndex: number }> {
  const sessionId = toNativeSessionId(rawSessionId)
  const root = brainDir ?? resolveAntigravityBrainDirSync(sessionId, undefined, homeDir)
  const transcriptPath = join(root, sessionId, '.system_generated', 'logs', 'transcript.jsonl')
  const st = await fs.stat(transcriptPath).catch(() => undefined)
  if (!st?.isFile()) return { hasTranscript: false, tasks: new Map(), latestTurnIndex: 0 }

  const cached = transcriptTasksCache.get(transcriptPath)
  if (cached && cached.size === st.size && cached.mtimeMs === st.mtimeMs) {
    return {
      hasTranscript: true,
      tasks: new Map(cached.entries.map(item => [item.id, { ...item }])),
      latestTurnIndex: cached.latestTurnIndex,
    }
  }

  const maxTail = 2 * 1024 * 1024
  const start = Math.max(0, st.size - maxTail)
  const fh = await fs.open(transcriptPath, 'r').catch(() => undefined)
  if (!fh) return { hasTranscript: true, tasks: new Map(), latestTurnIndex: 0 }
  let chunk = ''
  try {
    const buf = Buffer.alloc(st.size - start)
    const { bytesRead } = await fh.read(buf, 0, buf.length, start)
    chunk = buf.subarray(0, bytesRead).toString('utf8')
    if (start > 0) {
      const firstNl = chunk.indexOf('\n')
      if (firstNl >= 0) chunk = chunk.slice(firstNl + 1)
    }
  } finally {
    await fh.close().catch(() => {})
  }

  const tracker = new AgyBackgroundWorkTracker()
  for (const line of chunk.split('\n')) {
    if (!line.trim()) continue
    let row: StepLogRecord
    try { row = JSON.parse(line) as StepLogRecord } catch { continue }
    tracker.ingest(row)
  }
  const snap = tracker.snapshot()
  if (transcriptTasksCache.size >= 64) {
    const oldest = transcriptTasksCache.keys().next().value
    if (oldest) transcriptTasksCache.delete(oldest)
  }
  transcriptTasksCache.set(transcriptPath, {
    size: st.size,
    mtimeMs: st.mtimeMs,
    entries: [...snap.items.values()].map(item => ({ ...item })),
    latestTurnIndex: snap.latestTurnIndex,
  })
  return { hasTranscript: true, tasks: snap.items, latestTurnIndex: snap.latestTurnIndex }
}

function normalizeCmdTokens(input: string): string {
  return input
    .replace(/\s+#.*$/, '')
    .replace(/['"`\\]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}

function matchProcessTreeForCommand(command: string, procs: UserProcInfo[]): {
  display: UserProcInfo | undefined
  allPids: UserProcInfo[]
  totalRssKb: number | null
} {
  const trimmed = command.trim()
  if (!trimmed) return { display: undefined, allPids: [], totalRssKb: null }
  const segments = trimmed.split(/\s*(?:&&|;|\r?\n)\s*/).map(s => s.trim()).filter(Boolean)
  const meaningfulSegments = segments
    .filter(s => !/^(?:set\s+-|if\b|then\b|else\b|elif\b|fi\b|for\b|do\b|done\b|echo\b|export\s+|[A-Za-z_][A-Za-z0-9_]*=)/.test(s))
    .map(s => normalizeCmdTokens(s.slice(0, 140)))
    .filter(s => s.length >= 8)
  const rawLast = (segments.at(-1) ?? trimmed).slice(0, 140)
  const normFull = normalizeCmdTokens(trimmed)
  const normLast = normalizeCmdTokens(rawLast)
  const roots = procs.filter(p => {
    if (isAgentHarnessBinary(p.exeBase)) return false
    if (p.argsText.includes(trimmed) || (rawLast.length >= 6 && p.argsText.includes(rawLast))) return true
    const normProc = normalizeCmdTokens(p.argsText)
    if ((normFull.length >= 6 && normProc.includes(normFull))
      || (normLast.length >= 6 && normProc.includes(normLast))) return true
    return meaningfulSegments.some(seg => normProc.includes(seg))
  })
  if (!roots.length) return { display: undefined, allPids: [], totalRssKb: null }

  const childrenByPpid = new Map<number, UserProcInfo[]>()
  for (const p of procs) {
    const arr = childrenByPpid.get(p.ppid) ?? []
    arr.push(p)
    childrenByPpid.set(p.ppid, arr)
  }

  const collected = new Map<number, UserProcInfo>()
  const queue = [...roots]
  while (queue.length) {
    const cur = queue.shift()!
    if (collected.has(cur.pid) || isAgentHarnessBinary(cur.exeBase)) continue
    collected.set(cur.pid, cur)
    for (const child of childrenByPpid.get(cur.pid) ?? []) {
      if (!collected.has(child.pid)) queue.push(child)
    }
  }

  // Order leaves-first so signaling terminates active worker children before bash -c wrappers
  const allPids = [...collected.values()].reverse()
  const display = allPids.find(p => p.exeBase !== 'bash' && p.exeBase !== 'sh') ?? roots[0]
  let rssSum = 0
  let hasRss = false
  for (const p of allPids) {
    if (p.rssKb !== null) { rssSum += p.rssKb; hasRss = true }
  }
  return { display, allPids, totalRssKb: hasRss ? rssSum : null }
}

async function backgroundLogs(backend: AcpCatalogBackend, session: BackgroundSession, homeDir: string, brainDir?: string) {
  if (backend !== 'antigravity') return []
  const id = session.acpSessionId
  if (!id || id === '.' || id === '..' || /[/\\\0]/.test(id)) return []
  const root = brainDir ?? resolveAntigravityBrainDirSync(id, undefined, homeDir)
  const allPaths = await filesWithExtension(join(root, id, '.system_generated', 'tasks'), '.log')
  const paths = allPaths.length > 32
    ? allPaths.sort((a, b) => {
        const num = (p: string) => { const m = /(\d+)\.log$/.exec(basename(p)); return m ? Number(m[1]) : 0 }
        return num(b) - num(a)
      }).slice(0, 32)
    : allPaths
  const logs: Array<{ path: string; processId: string }> = []
  const seen = new Set<string>()
  for (const path of paths) {
    const canonical = await canonicalFilePath(path)
    if (canonical !== resolve(path) || seen.has(canonical)) continue
    const info = await fs.lstat(canonical).catch(() => undefined)
    if (!info?.isFile() || info.nlink !== 1) continue
    if (process.getuid && info.uid !== process.getuid()) continue
    seen.add(canonical)
    logs.push({ path: canonical, processId: basename(path, '.log') })
  }
  return logs
}

export interface DurableInterruptedBackgroundTask {
  processId: string
  kind?: 'command' | 'subagent' | 'timer' | 'workflow' | 'swarm'
  title: string | null
  command: string
  startedAt: number | null
  endedAt: number | null
  reason: 'engine_restarted' | 'server_restart' | 'user_force_cancellation' | 'task_canceled' | 'provider_error'
}

export async function listBackgroundTerminals(
  backend: AcpCatalogBackend,
  session: BackgroundSession & {
    interruptedBackground?: {
      interruptedAt: number
      interruptionId?: string
      cause: 'engine_restarted' | 'user_canceled' | 'task_canceled' | 'provider_error'
      dismissed?: boolean
      dismissedUpTo?: number
      dismissedIds?: string[]
      tasks: DurableInterruptedBackgroundTask[]
    }
    turnOutcomes?: Record<number, { reason: Record<string, unknown> }>
  },
  terminated: Set<string>,
  homeDir = homedir(),
  brainDir?: string,
) {
  if (backend !== 'antigravity') return []
  const logs = (await backgroundLogs(backend, session, homeDir, brainDir))
    .filter(log => !terminated.has(`${session.acpSessionId}:${log.processId}`))

  const { hasTranscript, tasks, latestTurnIndex } = await readAntigravityTranscriptTasks(session.acpSessionId, homeDir, brainDir)
  const durableInterrupted = !session.interruptedBackground?.dismissed ? (session.interruptedBackground?.tasks ?? []) : []
  if (!hasTranscript && durableInterrupted.length === 0) {
    const holders = await findPidsWithOpenFile(new Set(logs.map(log => log.path)))
    return Promise.all(logs.map(async ({ path, processId }) => {
      const holder = holders.get(path)
      const executable = holder?.cmdline.split('\0', 1)[0]
      const logInfo = await readLogTail(path)
      return {
        processId,
        itemId: processId,
        title: null,
        command: executable ? basename(executable) : processId,
        cwd: session.cwd,
        osPid: holder?.pid ?? null,
        cpuPercent: null,
        rssKb: holder?.rssKb ?? null,
        status: holder ? 'running' : 'completed',
        startedAt: logInfo?.updatedAt ?? null,
        logTail: logInfo?.tail ?? '',
        logBytes: logInfo?.bytes ?? 0,
      }
    }))
  }

  const dismissedIds = new Set(session.interruptedBackground?.dismissedIds ?? [])
  const dismissedBoundsById = new Map<string, number>()
  for (const entry of dismissedIds) {
    const boundIdx = entry.indexOf('@<=')
    if (boundIdx > 0) {
      const pid = entry.slice(0, boundIdx)
      const bound = Number(entry.slice(boundIdx + 3))
      if (Number.isFinite(bound)) {
        dismissedBoundsById.set(pid, Math.max(dismissedBoundsById.get(pid) ?? 0, bound))
      }
    }
  }
  const dismissedUpTo = session.interruptedBackground?.dismissedUpTo ?? 0
  const activeTasks = [...tasks.values()].filter(t => t.status === 'running' && !terminated.has(`${session.acpSessionId}:${t.id}`))
  const recentInterrupted = [...tasks.values()].filter(t => {
    if ((t.status !== 'interrupted' && t.status !== 'canceled') || t.isDaemon || t.foregroundSettled) return false
    if (t.turnIndex < Math.max(1, latestTurnIndex - 1)) return false
    const itemTs = t.endedAt ?? t.startedAt ?? 0
    if (dismissedUpTo > 0 && itemTs > 0 && itemTs <= dismissedUpTo) return false
    const instanceKey = `${t.id}@${t.startedAt ?? 0}`
    if (dismissedIds.has(instanceKey)) return false
    const idBound = dismissedBoundsById.get(t.id)
    if (idBound !== undefined && itemTs <= idBound) return false
    const legacyBareCutoff = dismissedUpTo || session.interruptedBackground?.interruptedAt || 0
    if (dismissedIds.has(t.id) && (legacyBareCutoff === 0 || itemTs <= legacyBareCutoff)) return false
    return true
  })
  if (activeTasks.length === 0 && recentInterrupted.length === 0 && durableInterrupted.length === 0) {
    let hasRecentLog = false
    const now = Date.now()
    for (const { path } of logs) {
      const st = await fs.stat(path).catch(() => undefined)
      if (st && now - st.mtimeMs <= 120_000) { hasRecentLog = true; break }
    }
    if (!hasRecentLog) return []
  }
  const [holders, procs] = await Promise.all([
    findPidsWithOpenFile(new Set(logs.map(log => log.path))),
    scanAllUserProcs(),
  ])
  const results: Array<{
    processId: string; itemId: string; kind: string; title: string | null; command: string; cwd: string;
    osPid: number | null; cpuPercent: number | null; rssKb: number | null;
    status: string; reason?: string; autoWakeup?: boolean;
    startedAt: number | null; endedAt?: number | null; logTail: string; logBytes: number
  }> = []
  const includedIds = new Set<string>()
  const parentDbRun = await queryAntigravityDbRunStatus(session.acpSessionId, brainDir).catch(() => undefined)

  for (const task of tasks.values()) {
    if (task.status !== 'running') continue
    if (terminated.has(`${session.acpSessionId}:${task.id}`)) continue
    if (task.logPath && await fs.access(`${task.logPath}.terminated`).then(() => true, () => false)) continue

    if (task.kind === 'subagent' && task.subagentConversationId) {
      const childRun = await queryAntigravityDbRunStatus(task.subagentConversationId, brainDir).catch(() => undefined)
      if (childRun?.killed) continue
      if (childRun && !childRun.running && !childRun.notFullyIdle) continue
      if (!childRun && Date.now() - task.startedAt > 15 * 60_000) continue
      includedIds.add(task.id)
      results.push({
        processId: task.id,
        itemId: task.id,
        kind: 'subagent',
        title: task.title,
        command: task.command,
        cwd: session.cwd,
        osPid: null,
        cpuPercent: null,
        rssKb: null,
        status: 'running',
        autoWakeup: true,
        startedAt: task.startedAt,
        logTail: '',
        logBytes: 0,
      })
      continue
    }

    if (task.kind === 'timer' || task.kind === 'swarm') {
      const parentStillWaiting = Boolean(parentDbRun?.running || parentDbRun?.notFullyIdle)
      if (!parentStillWaiting && Date.now() - task.startedAt > 60_000) continue
      includedIds.add(task.id)
      results.push({
        processId: task.id,
        itemId: task.id,
        kind: task.kind,
        title: task.title,
        command: task.command,
        cwd: session.cwd,
        osPid: null,
        cpuPercent: null,
        rssKb: null,
        status: 'running',
        autoWakeup: !task.isDaemon,
        startedAt: task.startedAt,
        logTail: '',
        logBytes: 0,
      })
      continue
    }

    const fdHolder = task.logPath ? holders.get(task.logPath) : undefined
    const nonAgyFdHolder = fdHolder && !isAgentHarnessBinary(basename(fdHolder.cmdline.split('\0', 1)[0] ?? '')) ? fdHolder : undefined
    const tree = matchProcessTreeForCommand(task.command, procs)
    const osPid = nonAgyFdHolder?.pid ?? tree.display?.pid ?? null
    const rssKb = nonAgyFdHolder?.rssKb ?? tree.totalRssKb ?? null
    const logInfo = task.logPath ? await readLogTail(task.logPath) : undefined
    const logFresh = logInfo !== undefined && Date.now() - logInfo.updatedAt <= 60_000
    const ageMs = Date.now() - task.startedAt
    const parentStillActive = Boolean(parentDbRun?.running || parentDbRun?.notFullyIdle)
    if (osPid === null && !fdHolder && !logFresh && ageMs > 45_000 && !(parentStillActive && task.turnIndex === latestTurnIndex)) {
      if (!task.isDaemon && task.turnIndex === latestTurnIndex && parentDbRun && !parentDbRun.running && !parentDbRun.notFullyIdle) {
        const turnOverride = session.turnOutcomes?.[latestTurnIndex]?.reason
        const overrideKind = typeof turnOverride?.kind === 'string' ? turnOverride.kind : ''
        const overrideErrCode = turnOverride && typeof turnOverride.error === 'object' && turnOverride.error !== null && typeof (turnOverride.error as Record<string, unknown>).code === 'string'
          ? String((turnOverride.error as Record<string, unknown>).code)
          : ''
        const isEngineDeathCode = overrideErrCode === 'ANTIGRAVITY_EXITED'
          || overrideErrCode === 'ANTIGRAVITY_CLOSED'
          || overrideErrCode === 'ACP_STREAM_CLOSED'
          || overrideErrCode.startsWith('BROKER_')
        const inferredStatus: 'interrupted' | 'canceled' = overrideKind === 'aborted' ? 'canceled' : 'interrupted'
        const inferredReason: 'engine_restarted' | 'user_force_cancellation' | 'provider_error' =
          overrideKind === 'aborted'
            ? 'user_force_cancellation'
            : (overrideKind === 'error' && !isEngineDeathCode)
              ? 'provider_error'
              : 'engine_restarted'
        includedIds.add(task.id)
        results.push({
          processId: task.id,
          itemId: task.id,
          kind: task.kind,
          title: task.title,
          command: task.command,
          cwd: session.cwd,
          osPid: null,
          cpuPercent: null,
          rssKb: null,
          status: inferredStatus,
          reason: inferredReason,
          autoWakeup: false,
          startedAt: task.startedAt,
          endedAt: logInfo?.updatedAt ?? Date.now(),
          logTail: logInfo?.tail ?? '',
          logBytes: logInfo?.bytes ?? 0,
        })
      }
      continue
    }
    includedIds.add(task.id)
    results.push({
      processId: task.id,
      itemId: task.id,
      kind: task.kind,
      title: task.title,
      command: task.command,
      cwd: session.cwd,
      osPid,
      cpuPercent: null,
      rssKb,
      status: 'running',
      autoWakeup: !task.isDaemon,
      startedAt: task.startedAt,
      logTail: logInfo?.tail ?? '',
      logBytes: logInfo?.bytes ?? 0,
    })
  }

  const includedInstanceKeys = new Set<string>()
  for (const item of durableInterrupted) {
    const instKey = `${item.processId}@${item.startedAt ?? 0}`
    if (includedInstanceKeys.has(instKey)) continue
    includedInstanceKeys.add(instKey)
    includedIds.add(item.processId)
    results.push({
      processId: item.processId,
      itemId: instKey,
      kind: item.kind ?? 'command',
      title: item.title,
      command: item.command,
      cwd: session.cwd,
      osPid: null,
      cpuPercent: null,
      rssKb: null,
      status: item.reason === 'user_force_cancellation' ? 'canceled' : 'interrupted',
      reason: item.reason,
      autoWakeup: false,
      startedAt: item.startedAt,
      endedAt: item.endedAt ?? session.interruptedBackground?.interruptedAt ?? null,
      logTail: '',
      logBytes: 0,
    })
  }

  const blanketDismissed = session.interruptedBackground?.dismissed === true && dismissedUpTo === 0 && (session.interruptedBackground?.dismissedIds?.length ?? 0) === 0
  if (!blanketDismissed) {
    for (const task of recentInterrupted) {
      const instKey = `${task.id}@${task.startedAt ?? 0}`
      if (includedInstanceKeys.has(instKey)) continue
      if (dismissedUpTo > 0 && (task.endedAt ?? task.startedAt) <= dismissedUpTo) continue
      includedInstanceKeys.add(instKey)
      includedIds.add(task.id)
      const logInfo = task.logPath ? await readLogTail(task.logPath) : undefined
      results.push({
        processId: task.id,
        itemId: instKey,
        kind: task.kind,
        title: task.title,
        command: task.command,
        cwd: session.cwd,
        osPid: null,
        cpuPercent: null,
        rssKb: null,
        status: task.status,
        reason: task.reason,
        autoWakeup: false,
        startedAt: task.startedAt,
        endedAt: task.endedAt ?? null,
        logTail: logInfo?.tail ?? '',
        logBytes: logInfo?.bytes ?? 0,
      })
    }
  }

  for (const { path, processId } of logs) {
    if (includedIds.has(processId)) continue
    const holder = holders.get(path)
    if (!holder) continue
    const exe = basename(holder.cmdline.split('\0', 1)[0] ?? '')
    if (isAgentHarnessBinary(exe)) continue
    const logInfo = await readLogTail(path)
    results.push({
      processId,
      itemId: processId,
      kind: 'command',
      title: null,
      command: holder.cmdline.split('\0').filter(Boolean).join(' ') || exe || processId,
      cwd: session.cwd,
      osPid: holder.pid,
      cpuPercent: null,
      rssKb: holder.rssKb,
      status: 'running',
      autoWakeup: true,
      startedAt: logInfo?.updatedAt ?? null,
      logTail: logInfo?.tail ?? '',
      logBytes: logInfo?.bytes ?? 0,
    })
  }
  return results
}

function canSignal(pid: number, cmdline = ''): boolean {
  if (pid <= 1 || pid === process.pid || pid === process.ppid) return false
  const exe = basename(cmdline.split('\0', 1)[0] ?? '')
  if (isAgentHarnessBinary(exe)) return false
  return true
}

async function terminateLogHolders(path: string, holders: ProcessMatch[]): Promise<{ ok: boolean; signaled: boolean }> {
  const targets = new Set([path])
  let signaled = false
  for (const holder of holders) {
    if (!canSignal(holder.pid, holder.cmdline)) continue
    const dir = join('/proc', String(holder.pid))
    if (!(await matchingFiles(dir, targets)).has(path)) continue
    if ((await fs.stat(dir).catch(() => undefined))?.uid !== process.getuid?.()
      || await procStartTime(dir) !== holder.startTime) continue
    try {
      process.kill(holder.pid, 'SIGTERM')
      signaled = true
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ESRCH') {
        signaled = true
      } else {
        return { ok: false, signaled }
      }
    }
  }
  return { ok: true, signaled }
}

export async function terminateBackgroundTerminal(
  backend: AcpCatalogBackend, session: BackgroundSession, processId: string, terminated: Set<string>,
  homeDir = homedir(), brainDir?: string,
) {
  if (backend !== 'antigravity') return { terminated: false, processId, reason: 'no-live-process' }
  const key = `${session.acpSessionId}:${processId}`
  if (terminated.has(key)) return { terminated: true, processId }
  const logs = await backgroundLogs(backend, session, homeDir, brainDir)
  const matches = logs.filter(log => log.processId === processId)

  const { tasks } = await readAntigravityTranscriptTasks(session.acpSessionId, homeDir, brainDir)
  const tTask = tasks.get(processId)
  if (tTask && tTask.status === 'running') {
    const procs = await scanAllUserProcs()
    const tree = matchProcessTreeForCommand(tTask.command, procs)
    let signaled = false
    for (const proc of tree.allPids) {
      if (canSignal(proc.pid, proc.cmdlineRaw)) {
        try {
          process.kill(proc.pid, 'SIGTERM')
          signaled = true
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === 'ESRCH') signaled = true
        }
      }
    }
    if (matches.length === 1) {
      const { path } = matches[0]!
      const holders = await scanProcesses(new Set([path]))
      const holderList = holders.get(path) ?? []
      const holderResult = await terminateLogHolders(path, holderList)
      if (holderResult.signaled) signaled = true
    }
    if (!signaled) {
      return { terminated: false, processId, reason: 'no-live-process' }
    }
    if (matches.length === 1) {
      await fs.rename(matches[0]!.path, `${matches[0]!.path}.terminated`).catch(() => {})
    } else if (tTask.logPath) {
      await fs.writeFile(`${tTask.logPath}.terminated`, '').catch(() => {})
    }
    terminated.add(key)
    return { terminated: true, processId }
  }

  if (matches.length !== 1) return { terminated: false, processId, reason: 'no-live-process' }
  const { path } = matches[0]!
  const holders = await scanProcesses(new Set([path]))
  const holderResult = await terminateLogHolders(path, holders.get(path) ?? [])
  if (!holderResult.ok) return { terminated: false, processId }
  if (!holderResult.signaled) {
    return { terminated: false, processId, reason: 'no-live-process' }
  }
  await fs.rename(path, `${path}.terminated`).catch(() => {})
  terminated.add(key)
  return { terminated: true, processId }
}

export async function cleanBackgroundTerminals(
  backend: AcpCatalogBackend, session: BackgroundSession, terminated: Set<string>, homeDir = homedir(), brainDir?: string,
) {
  const logs = await backgroundLogs(backend, session, homeDir, brainDir)
  const holders = await scanProcesses(new Set(logs.map(log => log.path)))
  let cleaned = 0
  const failed: string[] = []
  for (const { path, processId } of logs) {
    const holderResult = await terminateLogHolders(path, holders.get(path) ?? [])
    if (holderResult.ok && await fs.unlink(path).then(() => true, () => false)) {
      terminated.delete(`${session.acpSessionId}:${processId}`)
      cleaned++
    } else {
      failed.push(processId)
    }
  }
  return { cleaned, ...(failed.length ? { failed } : {}) }
}
