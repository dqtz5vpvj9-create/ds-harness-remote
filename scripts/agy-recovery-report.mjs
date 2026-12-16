// Node 24: node scripts/agy-recovery-report.mjs [host-log-directory] [since-ISO]
// For a remote host bundle this entry with esbuild --platform=node --format=esm --bundle.
// Read only rotated host logs. Never return raw lines, even for unknown schema versions.
//
// One sample is a finished adapter request. An assisted completion alone cannot
// establish causality. Check paths for repeated failures and successful actions,
// then reproduce the condition with synthetic frames in antigravity-tmux-client.test.ts.
// Require negative cases and assert the key count and a zero-call planner for
// the new local path. Keep the same step/failure labels and bump policy in
// recovery-evidence.ts. Compare withDeepSeek/total AND failed/unknown per intent
// across policies over comparable log windows. Never replay a log as a command.
import { readFileSync, readdirSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { validRecord } from '../packages/plugin/src/acp/adapters/antigravity-tmux/recovery-evidence.ts'

const home = process.env.DSH_HOME || join(homedir(), '.dsh')
const dir = process.argv[2] ?? join(home, 'logs', 'ds-harness-remote')
const since = process.argv[3] === undefined ? 0 : Date.parse(process.argv[3])
if (!Number.isFinite(since)) throw Error('Expected ISO start time')
const files = readdirSync(dir, { withFileTypes: true }).filter(f => f.isFile() && /\.log(?:\.[12])?$/.test(f.name))
const totals = new Map()
const patterns = new Map()
let rejected = 0
let requests = 0

function count(table, group, event, used, acted) {
  const key = JSON.stringify(group)
  const row = table.get(key) ?? { ...group, total: 0, completed: 0, deferred: 0, unknown: 0, failed: 0, aborted: 0,
    withDeepSeek: 0, completedAfterAction: 0, completedWithoutDeepSeek: 0 }
  row.total++
  row[event.outcome]++
  if (used) row.withDeepSeek++
  if (event.outcome === 'completed') {
    if (acted) row.completedAfterAction++
    if (!used) row.completedWithoutDeepSeek++
  }
  table.set(key, row)
}

for (const file of files) {
  for (const line of readFileSync(join(dir, file.name), 'utf8').split(/\r?\n/)) {
    const match = /^(\S+) \[INFO\] \[ds-harness-remote\] AGY intent v1 (.*)$/.exec(line)
    if (!match) continue
    const when = Date.parse(match[1])
    if (when < since) continue
    let event
    try { event = JSON.parse(match[2]) } catch { rejected++; continue }
    if (!Number.isFinite(when) || !validRecord(event)) { rejected++; continue }
    requests++
    const { policy, mux, intent, steps } = event
    const assisted = steps.filter(s => s.via === 'deepseek')
    const acted = assisted.some(s => ['refresh', 'wait_then_refresh', 'repaste', 'verify', 'verified'].includes(s.action))
    const group = { policy, mux, intent }
    count(totals, group, event, assisted.length > 0, acted)
    if (!steps.length) continue
    // Group by the initial miss. Keep alternative continuations and their final
    // outcomes together so that a frequent failed action is visible too.
    const { step, failure, phase, editor, barrier, detail } = steps[0]
    const pattern = { ...group, step, failure, phase, editor, barrier, detail }
    count(patterns, pattern, event, assisted.length > 0, acted)
    const row = patterns.get(JSON.stringify(pattern))
    row.paths ??= {}
    const path = steps.map(s => [s.step, s.failure, s.detail, s.via, s.action].join('/')).join(' > ')
    const key = path + ' -> ' + event.outcome + '/' + event.error
    row.paths[key] = (row.paths[key] ?? 0) + 1
  }
}
// Rank unresolved cases first, then the most frequent candidates for local rules.
const unresolved = r => r.failed + r.unknown
const ranked = [...patterns.values()].sort((a, b) =>
  unresolved(b) - unresolved(a) || b.completedAfterAction - a.completedAfterAction || b.total - a.total)
console.log(JSON.stringify({ files: files.length, requests, rejected, totals: [...totals.values()], patterns: ranked }, null, 2))
