import { freezeAcpEvent, record, type AcpSessionState, type JsonRecord } from './virtual-contract.js'

export interface BackgroundSettlementEvidence {
  turn: number
  backgroundWait?: AcpSessionState['backgroundWait']
  interruptedBackground?: AcpSessionState['interruptedBackground']
}

function hasOutcomes(outcomes: AcpSessionState['turnOutcomes']): boolean {
  if (!outcomes) return false
  for (const _ in outcomes) return true
  return false
}

function sameReason(left: unknown, right: JsonRecord): boolean {
  if (left === right) return true
  if (typeof left !== 'object' || left === null || Array.isArray(left)) return false
  const l = left as JsonRecord
  const lKeys = Object.keys(l)
  const rKeys = Object.keys(right)
  if (lKeys.length !== rKeys.length) return false
  if (lKeys.length === 1 && lKeys[0] === 'kind' && rKeys[0] === 'kind') return l.kind === right.kind
  return JSON.stringify(l) === JSON.stringify(right)
}

/** Project each turn in transcript order, including receipts delivered ahead of native history. */
export function projectCanonicalTurnEvents(session: AcpSessionState, evidence?: BackgroundSettlementEvidence) {
  const source = session.events
  const outcomes = session.turnOutcomes
  const wait = evidence ? evidence.backgroundWait : session.backgroundWait
  const waiting = wait?.tasks.length ? wait.turn
    : session.brokerWaitingBackground ? session.turnCounter : undefined
  if (!evidence && waiting === undefined && !hasOutcomes(outcomes)) {
    return {events: source, suppressed: false, materialized: [] as number[]}
  }
  const projected: typeof source = []
  const materialized: number[] = []
  let turn: number | undefined
  let openStep: number | undefined
  let closed = false
  let suppressed = false
  let changed = false
  function reason(t: number) {
    if (t <= 0) return undefined
    const accepted = outcomes?.[t]?.reason
    if (evidence?.turn === t && (!accepted || accepted.kind === 'completed' || accepted.kind === 'max-tokens')) {
      if (evidence.interruptedBackground) return {kind: 'interrupted'}
      if (!wait && session.pendingEndTurnOnBackgroundDrain) return {kind: 'completed'}
    }
    return accepted
  }
  function append(type: string, data: JsonRecord, time: number) {
    projected.push(Object.freeze({type: 'event' as const, event: freezeAcpEvent({type, seq: (projected.at(-1)?.event.seq ?? -1) + 1, time, data})}))
  }
  function finish() {
    if (turn === undefined) return
    const r = reason(turn)
    if (turn === waiting && (r?.kind === 'completed' || r?.kind === 'max-tokens')) {
      suppressed = true
      return
    }
    if (!closed && r) materialized.push(turn)
    if (closed || !r) return
    const time = outcomes?.[turn]?.updatedAt ?? projected.at(-1)?.event.time ?? 0
    if (openStep !== undefined) append('step/end', {turn, step: openStep}, time)
    append('turn/end', {turn, reason: r}, time)
    changed = true
  }
  for (let entry of source) {
    const ev = entry.event
    const data = record(ev.data)
    if (ev.type === 'turn/start') {
      finish()
      turn = typeof data.turn === 'number' ? data.turn : undefined
      closed = false
      openStep = 1
    } else if (ev.type === 'step/start') openStep = typeof data.step === 'number' ? data.step : 1
    else if (ev.type === 'step/end') openStep = undefined
    else if (ev.type === 'turn/end' && typeof data.turn === 'number') {
      const r = reason(data.turn)
      const kind = r?.kind ?? record(data.reason).kind ?? data.stopReason
      if (data.turn === waiting && (!kind || ['completed', 'end_turn', 'max-tokens'].includes(String(kind)))) {
        const prev = projected.at(-1)?.event
        if (prev?.type === 'step/end' && record(prev.data).turn === waiting) projected.pop()
        changed = suppressed = true
        continue
      }
      if (r && (!sameReason(data.reason, r) || data.stopReason !== undefined)) {
        const {stopReason: _, ...rest} = data
        entry = Object.freeze({type: 'event' as const, event: freezeAcpEvent({...ev, data: {...rest, reason: r}})})
        changed = true
      }
      if (turn === data.turn) closed = true
    }
    const prev = projected.at(-1)
    if (changed && prev && entry.event.seq <= prev.event.seq) {
      entry = Object.freeze({type: 'event' as const, event: freezeAcpEvent({...entry.event, seq: prev.event.seq + 1})})
    }
    projected.push(entry)
  }
  finish()
  return {events: changed ? projected : source, suppressed, materialized}
}
