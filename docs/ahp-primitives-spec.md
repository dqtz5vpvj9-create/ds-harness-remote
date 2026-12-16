# AHP / HHPI Source Protocol — Three-Layer Formal Behavioral Specification

This specification defines the **universal core state machine**, **distributed durability & idempotency boundaries**, **two-tier capability traits (`baseline` vs. `lifecycle-bridged`)**, and **engine bindings across all 58 AHP / HHPI primitives** for `DirectCodexAdapter`, `DirectAcpAdapter`, `AcpVirtualHarness`, `AntigravityTmuxClient`, and `ClaudeCliAcpClient`.

---

## Layer 1: Universal Core State Model & Strong Invariants (Engine-Agnostic)

Layer 1 contains zero engine-specific implementation concepts (no file formats, CLI flags, or daemon transport details). Every compliant engine adapter and virtual harness MUST unconditionally satisfy Layer 1.

### 1.1 Abstract Thread State Tuple

Every session (`Thread`) is modeled as an 8-tuple independent of the underlying execution engine:

$$\text{ThreadState} = (\text{status}, \text{queue}, \text{desiredConfig}, \text{activeConfig}, \text{goal}, \text{pendingApprovals}, \text{history}, \text{durableMeta})$$

- $\text{status} \in \{\text{idle}, \text{running}, \text{waiting}\}$
- $\text{queue} = [q_1, q_2, \dots, q_k]$ ($0 \le k \le 32$), where each $q_i = (\text{id}, \text{clientUserMessageId}, \text{content})$
- $\text{desiredConfig} = (\text{provider}, \text{model}, \text{reasoningEffort}, \text{permissionPreset}, \text{collaborationMode}, \text{memoryMode})$
- $\text{activeConfig} = (\text{provider}, \text{model}, \text{reasoningEffort})$ bound to the currently executing turn/step
- $\text{goal} \in \text{GoalState} \cup \{\text{null}\}$
- $\text{pendingApprovals} = [a_1, \dots, a_m]$ ($\text{pendingApprovals} \neq \emptyset \iff \text{status} = \text{waiting}$)
- $\text{history} = [(e_1, \text{seq}_1, t_1), \dots, (e_n, \text{seq}_n, t_n)]$ with strictly increasing $\text{seq}_1 < \dots < \text{seq}_n$
- $\text{durableMeta} = (\text{customTitle}, \text{archived}, \text{updatedAt})$

---

### 1.2 Seven Universal Strong Invariants

Across every transition $(S, \text{Action}) \to (S', \text{Outcome})$, all engines MUST satisfy:

1. **`INV-DURABILITY` (Queue, Desired-State & Goal Orthogonality)**
   - Accepted `queue` items, `desiredConfig`, and `goal` belong to the `Thread`, never to an ephemeral `Turn`.
   - Queue ownership is explicitly advertised by `session.capabilities.queueOwner`:
     - `'source'` (Codex, Claude, stdio ACP): source-side `ThreadQueueContainer` owns queueing and draining.
     - `'client'` (Antigravity CLI terminal automation): Web (`sessionStorage`) and `DSH-Go` (local device journal) own per-client queues, draining strictly on fresh `idle` observations with write-ahead `fence` and explicit recovery for unverified submissions.
     - `'none'` (`antigravity-desktop`): read-only history surface; queueing and writes are rejected.
   - Except for explicit delete and single-item consumption into an active turn/step, the multiset of `queue` items MUST NOT shrink across any transition — including `turn_failed`, stream disconnect, `turn/interrupt` (`session/cancel`), worker respawn, or Host service restart.
2. **`INV-CONFIG-ANYTIME` (Non-Blocking Configuration Writes)**
   - `session/selectModel`, `thread/settings/update`, `turn/settings/update`, and `thread/memoryMode/set` MUST return `accepted` in all thread statuses (`idle`, `running`, `waiting`).
   - Engines and adapters MUST NEVER reject configuration writes with `PROMPT_IN_PROGRESS`, and clients MUST NEVER lock model/effort controls while a turn is running.
   - For terminal-automated engines (`AntigravityTmuxClient`), `idle` and `running` apply inline via `/model`, `/effort`, or `BTab`; while `waiting` on an interactive modal (editor hidden), config writes return `deferred: true` and are automatically flushed once the modal closes or before the next prompt.
3. **`INV-SCHEDULER-ORDER` (Deterministic Wakeup & Drain Priority)**
   - When a turn terminates (excluding explicit user `turn/interrupt` cancellation) and $\text{status} \neq \text{waiting}$, post-turn scheduling obeys the strict total order:
     $$\text{Waiting (blocks all drain)} > \text{Steer} > \text{Queue.head} > \text{Goal (active)}$$
   - While $\text{status} = \text{waiting}$, automatic `queue` draining and `goal` continuation MUST remain suspended until all `pendingApprovals` resolve.
4. **`INV-STEP-ISOLATION` (Local Step/Tool Error vs. Fatal Turn Failure)**
   - A tool execution error or historical error step inside a turn is a local reasoning event, NOT a fatal turn failure.
   - Provided the model produced a response or completed its planner loop without an authentication failure (`401 / UNAUTHENTICATED`) or zero-response process crash, the turn MUST conclude as normal completion (`end_turn`) and trigger post-turn scheduler draining.
5. **`INV-NO-DEADLOCK-WAIT` (No Unreachable Permission Wait)**
   - When a session operates without an active interactive approval channel (`session.capabilities.approve === false` / `approval: 'preauthorized-only'`), the execution runtime MUST NOT enter an interactive user-confirmation wait that cannot be answered over the protocol; it MUST either run with preauthorized execution policy or immediately return a structured tool denial to the model.
6. **`INV-READ-YOUR-WRITES` & `INV-MONOTONIC` (Projection Consistency)**
   - Immediately after any mutating primitive returns `accepted`, subsequent `list()`, `resolve()`, `read()`, or `thread/read` calls MUST observe the updated state (all in-memory catalog/projection caches MUST be updated or invalidated synchronously).
   - `durableMeta.updatedAt` and event `seq` MUST be monotonically non-decreasing; passive `read()` / `list()` polling MUST NOT overwrite `updatedAt` with wall-clock `Date.now()`.
7. **`INV-SURGERY-MUTEX` (History Surgery & Active Execution Mutual Exclusion)**
   - History and lifecycle mutations (`thread/revert`, `thread/inject_items`, `thread/delete`, `thread/archive`, `thread/compact/start`, `rollout/compress`) MUST be rejected with `SESSION_BUSY` (`ACP_SESSION_BUSY`) whenever $\text{status} \in \{\text{running}, \text{waiting}\}$, preventing concurrent truncation or corruption of active transcripts.

---

### 1.3 Crash Recovery, Persistence & Orphaned-Turn Convergence

1. **Mandatory Host-Restart Durable Set**:
   - `queue`, `desiredConfig` (`model`, `reasoningEffort`, `permissionPreset`, `collaborationMode`, `memoryMode`), `goal`, `customTitle`, `archived`, and idempotency ledgers (`OperationLedger`, `CreationLedger`, `ReceiptLedger`) MUST survive Host daemon restarts without silent reset.
2. **Orphaned `running` Turn Convergence**:
   - If the Host restarts while a session was recorded as `running`, recovery inspects whether an active execution lease or advancing transcript tail exists within `gracePeriod`:
     - **Active**: Re-attaches and projects `status = running`.
     - **Inactive / Dead**: Converges `status -> idle` while preserving `queue`, `desiredConfig`, and `goal` intact.

---

### 1.4 Multi-Client Idempotency & Outbox → QueueDock Handshake

1. **Write Operation Idempotency (`operationId`)**:
   - Every mutating HHPI / native write carries a client-generated `operationId`.
   - Replaying the same `(sourceId, operationId)` across Web and `DSH-Go` reconnects MUST return the stored `Receipt` (`accepted | rejected | indeterminate`) from `OperationLedger` / `ReceiptLedger` and MUST NEVER duplicate a queued prompt or start a duplicate turn.
2. **Outbox → QueueDock Ownership Handshake**:
   - For `queueOwner: 'source'` sessions, when `operate(send)` arrives while $\text{status} \in \{\text{running}, \text{waiting}\}$, the source commits the item to `ThreadQueueContainer` and returns:
     ```json
     { "status": "accepted", "ownerAdmission": { "localId": "<id>", "state": "queued" } }
     ```
     Upon receiving `ownerAdmission.state === 'queued'`, Web and `DSH-Go` Outboxes MUST immediately transfer visual ownership to `QueueDock` and clear local pending/`"发送中"` banners.
   - For `queueOwner: 'client'` sessions (`AntigravityTmuxClient`), the client queue holds pending items locally, dispatches `operate(send)` only when the terminal is `idle` (never expecting `ownerAdmission: { state: 'queued' }`), and rejects any unconfirmed submission into explicit manual recovery (`resend_copy` / `skip_and_continue`) rather than auto-replaying.
   - For `imageDelivery: 'remote-path'` sessions, Web and `DSH-Go` upload image/file attachments via `hhpi/upload` + `sourceWorkspace/uploadInputs` and inject the resolved remote file paths as plain text lines in the prompt.

---

## Layer 2: Two-Tier Synchronization Model, Capability Traits & Transitions

Protocols MUST NOT leak engine-internal setup details (such as whether `~/.gemini/config/hooks.json` is installed) to clients. Instead, every source declares its synchronization tier (`syncTier`) and five orthogonal capability traits (`traits`) via `nativeAccess.capabilities()`.

### 2.1 Wire Capability Contract

```ts
export type SourceSyncTier = 'baseline' | 'lifecycle-bridged';

export interface SourceCapabilityTraits {
  steer: 'turn-boundary' | 'in-step-inject';
  approval: 'preauthorized-only' | 'interactive-bridge';
  externalSync: 'eventual-mtime' | 'lease-coordinated';
  configApply: 'turn-boundary' | 'hot-apply';
  continuation?: 'turn-respawn' | 'in-loop-continue';
}
```

| Trait Dimension | **Tier 1: `baseline` (Zero-Config Raw CLI)** | **Tier 2: `lifecycle-bridged` (Hook Bridge / Native Daemon)** | **Shared Strong Post-Condition (Enforced on Both Tiers)** |
| :--- | :--- | :--- | :--- |
| **`steer`** | **`turn-boundary`**: Places prompt at `queue` head and preempts at turn boundary (interrupt + drain). | **`in-step-inject`**: Injects user message before the next model invocation step inside the active turn without aborting active tool chains. | Steered input is guaranteed to be the next user input consumed by the model; never dropped or demoted behind ordinary queue items. |
| **`approval`** | **`preauthorized-only`**: `session.capabilities.approve = false`; runtime executes with preauthorized flags so headless turns never block. | **`interactive-bridge`**: `session.capabilities.approve = true`; high-risk/mutating tools transition thread to `waiting` + `pendingRequests` until `operate(approve)` resolves. | Zero unreachable stdin confirmation deadlocks (`INV-NO-DEADLOCK-WAIT`). |
| **`externalSync`** | **`eventual-mtime`**: Observes out-of-band disk mutations via file watch + `mtime`; serializes single-writer reload before next prompt. | **`lease-coordinated`**: Cross-process FIFO turn lease blocks concurrent writers at invocation entry and closes external turns on exact `fullyIdle` signal. | Out-of-band CLI turns always converge back to `idle` in bounded time and trigger queued Web/Go drains once `fullyIdle === true`. |
| **`configApply`** | **`turn-boundary`**: Commits `desiredConfig` immediately (`deferred = true`); binds to worker on next turn spawn. | **`hot-apply`** (daemon) or **`turn-boundary`** (CLI): Commits `desiredConfig` immediately; binds at next step/turn boundary. | At the start of the next turn, `activeConfig === desiredConfig` holds unconditionally regardless of prior errors or queued items. |
| **`continuation`** | **`turn-respawn`**: Post-turn queue/goal drain spawns a fresh CLI turn over the persisted session transcript. | **`in-loop-continue`**: Continues directly inside the active agent execution loop without cold process startup. | Queue and active Goal drain strictly in `INV-SCHEDULER-ORDER` without losing conversation context. |

---

### 2.2 Dynamic Tier Promotion & Graceful Fallback Rules

1. **Conservative Tier 1 Default (No False-Positive Promotion)**:
   - A CLI-backed source starts in `syncTier: 'baseline'`. Merely binding a local IPC socket on the Host MUST NOT promote `syncTier` to `'lifecycle-bridged'`, because the CLI may not have lifecycle hooks configured.
2. **Verified Promotion to Tier 2 (`lifecycle-bridged`)**:
   - Promotion occurs if and only if (a) the engine is a native bidirectional daemon, or (b) the Host receives a real lifecycle hook event/handshake from the CLI (or explicitly installs & verifies the hook configuration).
   - Upon promotion, `session.capabilities.approve` transitions from `false` to `true` (for CLI engines without native stdio approval), and `steer` upgrades to `'in-step-inject'`.
3. **Zero-Breakage Fallback**:
   - If a configured CLI hook forwarder runs while the Host daemon socket is offline or times out, the forwarder MUST exit `0` and emit `{}` on `stdout`, degrading transparently to standalone CLI execution without blocking terminal usage.

---

### 2.3 Core State Transition Table (`ThreadStatus × Primitive / Event`)

| Primitive / Lifecycle Event | When `status = idle` | When `status = running` | When `status = waiting` |
| :--- | :--- | :--- | :--- |
| `turn/start` / `operate(send)` | Acquires internal lease; starts Turn (`status -> running`). | Appends to `queue` tail; returns `ownerAdmission: { state: 'queued' }`. | Appends to `queue` tail; returns `ownerAdmission: { state: 'queued' }`. |
| `turn/steer` / `hhpi/queue/steer` | Starts Turn immediately (or promotes & drains head). | **Tier 2 (`in-step-inject`)**: Enqueues for next step injection + `queue` head fallback (no cancel).<br>**Tier 1 (`turn-boundary`)**: Places at `queue` head, interrupts active turn, drains head. | Places at `queue` head (awaits approval resolution). |
| `turn/interrupt` / `operate(cancel)` | Idempotent no-op (`accepted`). | Cancels active worker, releases internal lease (`status -> idle`); **preserves `queue` intact**. | Declines/cancels pending approval & turn (`status -> idle`); **preserves `queue` intact**. |
| `session/selectModel` / `thread/settings/update` | Updates `desiredConfig` & `activeConfig` immediately; invalidates catalog cache. | Updates `desiredConfig` immediately (`deferred = true`); applies on next turn boundary. | Updates `desiredConfig` immediately (`deferred = true`). |
| `thread/queue/add\|update\|delete\|reorder` | Mutates `queue` via `ThreadQueueContainer` (`operationId` idempotent). | Mutates `queue` via `ThreadQueueContainer`. | Mutates `queue` via `ThreadQueueContainer`. |
| `thread/queue/start` | Removes target item from `queue` and starts Turn. | Rejected (`session-busy`); **preserves `queue` intact**. | Rejected (`session-busy`); **preserves `queue` intact**. |
| `thread/revert\|delete\|archive` | Truncates transcript / deletes / archives session. | **Rejected (`acp-session-busy`)** per `INV-SURGERY-MUTEX`. | **Rejected (`acp-session-busy`)** per `INV-SURGERY-MUTEX`. |
| `operate(approve: accept\|decline)` | Rejected (no pending request). | Rejected (no pending request). | Resolves matching `pendingApprovals` entry; transitions `status -> running` (or `idle` if aborted). |
| `external/PreInvocation` (Tier 2 CLI) | Acquires `'external'` lease; projects `status -> running`. | If `'internal'` lease active, **blocks synchronously in FIFO wait** until internal turn finishes; then acquires `'external'` lease. | Blocks until `waiting` turn finishes and releases internal lease. |
| `worker/turnEnd (normal \| step_error)` | N/A | Releases internal lease; applies `deferred` config; drains `queue.head` else continues `goal` else `status -> idle`. | N/A |
| `worker/turnEnd (fatal_auth_or_crash)` | N/A | Releases internal lease; `status -> idle`; **preserves `queue` intact**. | N/A |

---

## Layer 3: Engine Bindings & Complete 58-Primitive Catalog

### 3.1 Concrete Engine Bindings & Physical Boundary Rationale

1. **Codex App Server (`DirectCodexAdapter` + `CodexAccessBridge`)**
   - **Binding**: Persistent JSON-RPC daemon over shared App Server. The Codex binding covers 58 of 58 primitives, including `session/models` and `session/selectModel` through `CodexAccessBridge`.
   - **Profile**: `syncTier: 'lifecycle-bridged'`, `{ steer: 'in-step-inject', approval: 'interactive-bridge', externalSync: 'lease-coordinated', configApply: 'hot-apply', continuation: 'in-loop-continue' }`.
2. **Antigravity CLI (`AntigravityTmuxClient` — Native `tmux` / `psmux` Terminal Automation + SQLite/Transcript Display)**
   - **Shared-Namespace Architecture**: Shares the user's everyday default `tmux` (Linux) / `psmux` (Windows) namespace (no `-L` isolation) while isolating HHPI-managed `agy` windows inside a dedicated `hhpi-agy` session (`<window_name> = <conversationId>`). Everyday user sessions (`0`, `agent`, etc.) and human-attached window sizes are never modified.
   - **Input & Control Mapping**:
     - `session/new`: One-off `agy acp --stdio` (`initialize` + `session/new` + clean EOF close) strictly to allocate a valid empty conversation ID.
     - `session/prompt`: Launches or reattaches `agy --conversation <id>` (passing minimal env overrides only), sends bracketed paste (`load-buffer`/`paste-buffer` on Linux; atomic `send-paste <base64>` on Windows `psmux`), verifies non-empty pasted editor state (supporting wrapped/folded `[Pasted text #N +M lines]` chips and East-Asian wide characters), and submits via `Enter`. Supports `/compact` natively.
     - `session/cancel`: Sends `Escape` directly to the owned pane; works both with an explicit `expectedTurnId` and while `turnIdentityPending` (`activeTurnId === null`).
     - `dsh/selectModel` / `session/set_mode` / `dsh/selectPermission`: Passes `--model`, `--effort`, `--mode` on cold launch and applies hot inline `/model <wireId>`, `/effort <level>`, and `BTab` while `idle` or `running`; defers cleanly (`deferred: true`) while an interactive modal (`waiting`) hides the editor and auto-flushes once the modal settles.
     - Approvals & Questions: Reads numbered confirmation and `ask_question` menus directly from the pane (`parseScreen`), supporting single-use approvals (`allow_once`, `reject_once`, `cancelled` -> `Escape`), single-select questions, multi-select checkbox toggling (`[ ]`/`[x]` via `Space` + `Enter`), free-text `Write-in...` (`Your answer:` paste + `Enter`), and `Escape` skip; preserves the modal handle across SQLite `turnId` flush and clears UI state promptly after response.
   - **Ground-Truth State & Output Display**:
     - Runtime `phase` (`idle` / `running` / `awaiting_approval` / `awaiting_question` / `trust_prompt` / `dead`), active mode, and active model/effort come exclusively from `parseScreen()` on the live pane; turn identity (`last_user_input_time`) uses an O(1) stat-cached read-only SQLite handle (`turn-identity.ts`). Legacy ACP disk heuristics and `backgroundActivity.awaitingWakeup` never override tmux ground truth.
     - Transcript/artifact rendering continues reading `brain/<nativeId>/.system_generated/logs/transcript.jsonl` + SQLite with `observeTranscript` change notifications.
     - `antigravity-desktop` conversations are exposed strictly read-only (`readonly: true`, `queueOwner: 'none'`).
   - **Deletion & Cleanup**: `thread/delete` closes the live tmux/psmux pane first (waiting briefly for `agy` to release `presence/<id>.lock` and file handles), invokes official `agy conversations clean --yes <id>` to reclaim trajectory `.pb` files and SQLite rows, and moves any residual `brain/<id>` directory into `.trash`.
   - **Capabilities**: `queueOwner: 'client'`, `imageDelivery: 'remote-path'`, `approval: 'interactive-bridge'`, `configApply: 'hot-apply'` (with `waiting`-modal deferral). Source-side queue RPCs (`thread/queue/*`, `hhpi/queue/*`) and background-terminal mutation RPCs are advertised in `capabilities().unavailable`.
3. **Claude CLI (`ClaudeCliAcpClient`)**
   - **Binding**: One-shot `--resume <sessionId>` JSON stream process + session file watcher.
   - **Profile**: `syncTier: 'baseline'`, `{ steer: 'turn-boundary', approval: 'preauthorized-only', externalSync: 'eventual-mtime', configApply: 'turn-boundary', continuation: 'turn-respawn' }`.

4. **Stdio ACP backends (Cursor, Pi, OpenCode, Hermes)**
   - `DirectAcpConfig` supports these four backends alongside Antigravity and Claude. Their source ports use backend-specific ACP capabilities.
   - `capabilities().unavailable` identifies `thread/revert`, `thread/inject_items`, and all three `thread/backgroundTerminals/*` methods. These engines manage their history internally and expose no per-thread task log directory through the source port.
   - `thread/fork` creates a native session and clones the selected hydrated events into its source projection. `thread/delete` removes the thread from the source catalog and persists its removal. OpenCode also uses native archive when its adapter exposes that capability.

Antigravity history deletion closes the live pane first, invokes `agy conversations clean --yes <nativeId>`, and moves any residual `brain/<nativeId>` directory into `.trash`; compaction invokes native `/compact` via the terminal control plane. Claude uses `projects/<project>/<nativeId>.jsonl` and records compact summaries. Warm workers invalidate their history state when the transcript inode or size changes.

`skills/list`, `plugin/installed`, `hooks/list`, and `mcpServerStatus/list` discover workspace and engine configuration on disk. Hook summaries expose executable names and matchers. MCP entries report configured status and omit credentials and environment values. Antigravity hook discovery uses workspace and plugin configs and reports the lifecycle bridge when active. `thread/memory/read` returns bounded previews from ancestor instruction files and engine-specific global and plugin files. On Linux, background terminal inspection matches Antigravity task logs and Claude session job logs to same-user processes through `/proc`. Termination sends `SIGTERM` to matching processes and marks the log, while cleanup signals live holders and removes task logs.

---

### 3.2 Complete 58-Primitive Domain Catalog & Extension Namespace

All 58 core AHP / HHPI primitives are partitioned into 8 functional domains mapped to targeted domain contract test suites:

| Domain | Count | Primitives (`read` / `write`) | Availability in `running` / `waiting` | Contract Test Suite |
| :--- | :---: | :--- | :--- | :--- |
| **1. Thread Lifecycle & Session Management** | 12 | `thread/list` (R), `thread/loaded/list` (R), `thread/read` (R), `thread/start` (W), `thread/resume` (W), `thread/fork` (W), `thread/name/set` (W), `thread/archive` (W), `thread/unarchive` (W), `thread/delete` (W), `thread/unsubscribe` (W), `thread/metadata/update` (W) | Reads, `start`, `resume`, `fork`, `name/set`, `unarchive`, `unsubscribe`, `metadata/update`: **Allowed**.<br>`delete`, `archive`: **Rejected (`ACP_SESSION_BUSY`)**. | `acp-primitives-lifecycle-turns.test.ts` |
| **2. Turn Execution & History Surgery** | 10 | `turn/start` (W), `turn/steer` (W), `turn/interrupt` (W), `turn/settings/update` (W), `review/start` (W), `thread/compact/start` (W), `rollout/compress` (W), `thread/revert` (W), `thread/inject_items` (W), `thread/shellCommand` (W) | `turn/start`/`shellCommand`/`review/start`: **Queued when running**.<br>`turn/steer`: **In-step (T2) / Boundary preempt (T1)**.<br>`turn/interrupt`/`turn/settings/update`: **Immediate**.<br>`revert`, `inject_items`, `compact/start`, `rollout/compress`: **Rejected (`ACP_SESSION_BUSY`)**. | `acp-primitives-lifecycle-turns.test.ts` & `acp-primitives-queue-steer.test.ts` |
| **3. Queue Management** | 8 | `thread/queue/add` (W), `thread/queue/list` (R), `hhpi/queue/list` (R), `thread/queue/update` (W), `thread/queue/delete` (W), `thread/queue/reorder` (W), `thread/queue/start` (W), `hhpi/queue/steer` (W) | For `queueOwner: 'source'`: `list/add/update/delete/reorder/steer` **Allowed anytime**; `thread/queue/start` **Idle only**.<br>For `queueOwner: 'client'` (Antigravity): advertised in `capabilities().unavailable`; managed by Web/`DSH-Go` local queues. | `acp-primitives-queue-steer.test.ts` & `client-terminal-queue.test.ts` |
| **4. Autonomous Goals** | 3 | `thread/goal/get` (R), `thread/goal/set` (W), `thread/goal/clear` (W) | **Allowed anytime** (drains after `queue` empties when not `waiting`). | `acp-primitives-goals-skills-services.test.ts` |
| **5. Models, Permissions & Runtime Config** | 9 | `session/models` (R), `session/selectModel` (W), `model/list` (R), `modelProvider/capabilities/read` (R), `permissionProfile/list` (R), `collaborationMode/list` (R), `thread/settings/update` (W), `config/read` (R), `config/value/write` (W) | **Allowed anytime** (`INV-CONFIG-ANYTIME`; deferred worker bind on CLI engines). | `acp-primitives-models-settings.test.ts` & `acp-antigravity-process.test.ts` |
| **6. Fine-Grained History, Turns, Items & Search** | 6 | `thread/turns/list` (R), `thread/items/list` (R), `thread/items/read` (R), `thread/timeline/list` (R), `thread/search` (R), `thread/searchOccurrences` (R) | **Allowed anytime** (`INV-READ-YOUR-WRITES`, `INV-MONOTONIC`). | `acp-primitives-goals-skills-services.test.ts` & `hhpi-acp-source.test.ts` |
| **7. Skills, Plugins, Hooks & Memory** | 6 | `skills/list` (R), `plugin/installed` (R), `hooks/list` (R), `thread/memory/read` (R), `thread/memoryMode/set` (W), `memory/status` (R) | **Allowed anytime**. | `acp-primitives-goals-skills-services.test.ts` |
| **8. Background Terminals & MCP Status** | 4 | `mcpServerStatus/list` (R), `thread/backgroundTerminals/list` (R), `thread/backgroundTerminals/terminate` (W), `thread/backgroundTerminals/clean` (W) | **Allowed anytime**. | `acp-primitives-goals-skills-services.test.ts` |

*(Note: Domain 2 + Domain 3 together account for the 18 prompt/turn/mode/queue endpoints enumerated in `ACP_NATIVE_METHODS` alongside Domains 1 and 4–8, totaling 58 methods.)*

#### Engine-Specific Extension Rule

Antigravity exposes three account methods on the selected machine's native source. `account/list` returns the locally available accounts, the host default, the conversation override for the supplied `threadId`, and the effective choice. `account/select` takes `email` and optionally `threadId`. Omitting the thread selects the host default. A null email clears that choice. Each host lists accounts captured from its own agy sign-ins. A host with a single sign-in can use that account independently of the accounts available on other hosts.

`account/usage/read` accepts the same thread identity and returns quota groups for its effective account. A selection carries a stable write `operationId` and records the preference immediately. A new HHPI pane starts with that preference. The host records the native pane ID, process ID and launch account so it can resume managing the same process after a restart. For older panes, an explicit conversation selection requests a fresh launch. An account change takes effect on a managed pane once it is idle, detached, and free of a draft or modal. An active turn keeps its current account until it finishes.
Engine-exclusive capabilities beyond the Core 58 (e.g., Codex `worktree/*` or `realtime/*`, Antigravity `brain/artifacts` or `swarm/*`) MUST be advertised dynamically in `nativeAccess.capabilities().methods` (and unsupported methods in `unavailable`). Web (`hapi-dsh`) and mobile (`DSH-Go`) surfaces MUST gate controls via `capabilities.methods`, `syncTier`, and `traits` rather than hardcoding engine names.
