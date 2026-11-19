# HHPI v1 Protocol Specification (`ds-harness-remote`)

> **Design Principle: Zero-Overhead Envelope + First-Class Engine Specialization ("薄信封 + 引擎特判直通")**
>
> Unlike abstract protocols (ACP, Microsoft AHP) or legacy HAPI wrappers that force every agent runtime through a lowest-common-denominator translation layer, HHPI v1 separates **what must be uniform for multi-client durability** (addressing, byte-budgeted paging, versioned delta journal, write-ahead idempotency ledger) from **what must be engine-specialized for peak throughput and zero feature loss** (`codex` SQLite inline `item_json` & native JSON-RPC passthrough, `antigravity` dual-transcript byte-cursor delta & external CLI tail state machine, `claude` JSONL delta stream).

---

## 1. Architecture & Protocol Planes

| Plane | Endpoints | Responsibility | Overhead / Fast Path |
| :--- | :--- | :--- | :--- |
| **1. Addressing & Discovery** | `hhpi/catalog`<br>`hhpi/resolve`<br>`hhpi/create` | Canonical 4-tuple identity `hhpi:<machineId>:<sourceId>:<engine>:<nativeId>`. Session metadata includes discriminated engine facets (`session.codex`, `session.agent`) without flattening native fields. | `resolve` bypasses full catalog scans (`~35 ms`). Bounded memory caches (`sessionHeader`, `turnDirectory`) avoid repeated disk/RPC hits. |
| **2. Byte-Budgeted History & Delta Journal** | `hhpi/read`<br>`hhpi/changes` | Random-access paging (`before / after / around / limit`) bounded by display byte budget (`1.2 MiB`), dependency `context: seq[]`, and `turns: SourceTurnSummary[]`. Monotonic `(epoch, base -> version)` delta stream (`upserts`, `removed`, `reset`). | **Codex fast path**: reads inline `item_json` directly from `thread_history_1.sqlite` across 10+ fork generations (`3.9 ms` for 100 items vs `2.5–7.1 s` rollout replay).<br>**AGY/Claude fast path**: byte-range `readDelta` cursor + `WeakMap` frozen event identity reuse (`< 1 ms` warm read). |
| **3. Write-Ahead Idempotency Ledger** | `hhpi/operate`<br>`hhpi/receipt` | Durable 3-state receipts (`accepted \| rejected \| indeterminate`) keyed by `operationId` (`send \| steer \| cancel \| approve`), with `retryable: true` only when proven `not-dispatched`, `observed: { epoch, seq }`, and `ownerAdmission`. | Zero heuristic text-matching. Reconnecting Web/Mobile clients reconcile pending outbox items in O(1) via `userMessageSequence(rpcId)`. |
| **4. Engine-Native Passthrough ("特判直通")** | `hhpi/nativeCapabilities`<br>`hhpi/nativeCall`<br>`hhpi/nativeReceipt`<br>`hhpi/nativeReply`<br>`hhpi/nativeEvents` | Direct, zero-translation invocation of engine-native capabilities (`thread/fork`, `thread/rollback`, `thread/goal/*`, `thread/queue/*`, `permissionProfile/*`, `session/models`, `session/selectModel`). | Exposes 100% of native runtime capabilities immediately without waiting for protocol committee standardization or schema down-casting. |
| **5. Out-of-Band Binary, Workspace & Terminal** | `hhpi/upload`<br>`hhpi/resource`<br>`sourceWorkspace/*`<br>`sourceTerminal/*`<br>`sourceNavigation/*` | Direct byte-range file reads (`readBytes`), oversized tool detail slicing (`readDetail` up to `4 MiB` per event), streaming binary uploads, and PTY terminal streams. | Keeps large payloads (images, diffs, multi-MB tool outputs) completely out of the JSON conversation event stream. |

---

## 2. Canonical Wire Types ([protocol.ts](file:///mnt/cache/src/ds-harness-remote/packages/native-runtime/src/remote/protocol.ts) & [hhpi-api.ts](file:///mnt/cache/src/ds-harness-remote/packages/native-runtime/src/hhpi-api.ts))

### 2.1 Session Identity & Discriminated Engine Metadata (`SourceSession`)
```ts
export interface SourceIdentity {
  machineId: string
  sourceId: string
  engine: string // 'codex' | 'antigravity' | 'claude'
  nativeId: string
}

export interface SourceSession extends SourceIdentity {
  id: string // "hhpi:<machineId>:<sourceId>:<engine>:<nativeId>"
  title: string
  cwd: string
  updatedAt: number
  status: 'idle' | 'running' | 'waiting' | 'offline'
  activeTurnId: string | null
  connection?: { state: 'online' | 'offline'; observedAt: number }
  capabilities: {
    send: boolean
    steer: boolean
    cancel: boolean
    approve: boolean
    files: boolean
    images?: boolean
  }
  pendingRequests: SourceApproval[]

  // First-class Engine Specializations (No lossy flattening):
  codex?: {
    model: string | null
    reasoningEffort: string | null
    parentThreadId: string | null
    agentNickname: string | null
    settings?: Record<string, unknown>
  }
  agent?: {
    provider: string
    model: string
    reasoningEffort?: string
    parentNativeId?: string
    agentRole?: string
  }
  legacyOrigin?: { hubId: string; sessionId: string }
}
```

### 2.2 Random-Access Byte-Budgeted Page (`SourcePage`) & Delta Frame (`SourceChanges`)
```ts
export interface SourceReadRequest {
  sessionId: string
  before?: number
  after?: number
  around?: number
  limit?: number
  epoch?: string
}

export interface SourcePage {
  session: SourceSession
  epoch: string
  version: number
  entries: SourceEntry[] // Body entries + required dependency context entries
  before: number | null  // Exclusive body cursor (dependencies never shift cursors)
  after: number | null
  hasBefore: boolean
  hasAfter: boolean
  context: number[]      // Seqs included purely as structural dependencies (e.g. turn/start)
  turns?: SourceTurnSummary[]
}

export interface SourceChanges {
  session: SourceSession
  epoch: string
  base: number
  version: number
  reset: boolean
  upserts: SourceEntry[]
  removed: number[]
}
```

### 2.3 Write-Ahead Operation & Idempotent Receipt (`SourceOperation` / `SourceReceipt`)
```ts
export interface SourceOperation {
  sessionId: string
  operationId: string
  kind: 'send' | 'steer' | 'cancel' | 'approve'
  text?: string
  turnId?: string
  requestId?: string
  response?: Record<string, unknown>
  files?: string[]
  images?: Array<{ mediaType: 'image/png' | 'image/jpeg' | 'image/webp' | 'image/gif'; data: string }>
  decision?: 'accept' | 'acceptForSession' | 'decline' | 'cancel'
}

export interface SourceReceipt {
  operationId: string
  sessionId: string
  status: 'accepted' | 'rejected' | 'indeterminate'
  message: string
  turnId?: string
  retryable?: true // Set ONLY when proven not-dispatched
  observed?: { epoch: string; seq: number } // Exact committed user/message seq
  ownerAdmission?: { localId: string; state: 'queued' | 'dispatching' | 'indeterminate' | 'consumed' }
}
```

---

## 3. Head-to-Head Comparison: HHPI v1 vs. Legacy HAPI vs. Microsoft AHP / ACP

| Dimension | Legacy HAPI (`happy` / `hapi`) | Microsoft AHP / Standard ACP | HHPI v1 (`ds-harness-remote`) |
| :--- | :--- | :--- | :--- |
| **Philosophy** | Generic wrapper around CLI stdout/RPC | Pure abstract state-tree / single-peer stdio protocol ("aesthetic uniformity") | **Performance-first Agent Host**: thin durable envelope + first-class engine specialization ("允许并鼓励引擎特判") |
| **300-Turn / 86 MB History Open & Paging** | Full history load or slow sequential replay (`2.5s – 7.1s+` per page, frequent OOM / UI freeze) | Requires replaying protocol stream or custom host adapter; no byte-budgeted dependency paging | **`32–37 ms` warm head, `138–367 ms` backward page**: SQLite `page_rows` byte-budget index + Codex `thread_history_1.sqlite` inline `item_json` fast path |
| **Engine-Specific Features** | Lowest common denominator; loses Codex fork trees, native queue steering, goals, permission profiles | Abstracts away engine internals; native features require protocol extensions | **100% native feature passthrough** via `session.codex` / `session.agent` + `hhpi/nativeCall` (`thread/fork`, `thread/goal/set`, `thread/queue/steer`) |
| **Out-of-Band External CLI Coexistence** | Breaks or desyncs when user types directly in terminal CLI (`pts/2`) | Assumes all clients go through Agent Host; no out-of-band disk tailing | **Native dual-mode**: supports both in-band RPC (`AcpVirtualHarness`) and out-of-band CLI disk tailing (`watchLocalTranscript` + `tailTurnInFlight`) |
| **Mobile / Weak-Network Send Reliability** | Optimistic bubbles get stuck as `"发送中"` or duplicate on reconnect | Client-side action seqs, but no cross-restart SQLite receipt ledger for raw CLI/ACP | **Durable `OperationLedger`**: 3-state receipts (`accepted \| rejected \| indeterminate`) + `ownerAdmission` + exact `observed.seq` reconciliation |
| **Oversized Tool Outputs & Binary Assets** | Inline JSON bloats WebSocket frames and stalls React/Flutter main thread | Inline content blocks in protocol messages | **Out-of-band `source_details` & `sourceWorkspace`**: >4 MiB tool outputs and images are sliced by byte range (`readDetail`, `hhpi/resource`) outside the event stream |
