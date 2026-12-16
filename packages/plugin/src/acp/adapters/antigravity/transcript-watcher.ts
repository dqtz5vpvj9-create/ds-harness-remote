import { watchFile, unwatchFile, type Stats } from 'node:fs'
import { join } from 'node:path'
import { resolveAntigravityBrainDirSync } from './roots.js'

/** Stat polling also detects creation and replacement of a previously missing log. */
export function observeTranscript(sessionId: string, changed: () => void): () => void {
  if (!/^[a-zA-Z0-9_-]{1,256}$/.test(sessionId)) throw new Error('Invalid conversation ID.')
  const dir = join(resolveAntigravityBrainDirSync(sessionId), sessionId, '.system_generated', 'logs')
  const paths = ['transcript.jsonl', 'transcript_full.jsonl'].map(name => join(dir, name))
  const onStat = (next: Stats, previous: Stats) => {
    if (next.ino !== previous.ino || next.mtimeMs !== previous.mtimeMs || next.size !== previous.size || next.ctimeMs !== previous.ctimeMs) changed()
  }
  for (const path of paths) watchFile(path, { interval: 500, persistent: false }, onStat)
  return () => { for (const path of paths) unwatchFile(path, onStat) }
}
