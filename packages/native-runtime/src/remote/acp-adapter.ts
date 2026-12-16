import type { NativeTurnChanges } from './turn-changes.ts';
import { imageMimeType } from '../shared/image-mime.ts';
/** Durable source contract around Remote's existing ACP execution and DSH projection. */
import { existsSync, watch, type FSWatcher } from 'node:fs';
import { homedir } from 'node:os';
import { createHash } from 'node:crypto';
import { join, isAbsolute, relative, sep, basename, extname } from 'node:path';
import { realpath, stat, readFile, mkdir } from 'node:fs/promises';
import { writeFileAtomic } from '@deepseek-ai/dsh-atomic-write';
import type { FileUploadValue } from '@deepseek-ai/dsh-client-file-upload/types';
import { storedCodexUpload, registerStoredCodexUpload } from './codex-uploads.ts';
import { setTimeout as delay } from 'node:timers/promises';
import { sourceResumeContext, type SourcePositionRequest, type SourcePositionResult, type SourceResumeContext } from '../workspace/source-navigation-api.ts';
import type { SourceUploadInput, SourceUploadInputsProvider } from '../workspace/source-api.ts';
import { sourceOnlineConnection } from '../shared/source-connectivity.ts';
import { SourceEventIndex, type EventInput } from './event-index.ts';
import { recordWideCardinality } from './wide-trace.ts';
import { OperationLedger, CreationLedger, ReceiptLedger } from './operation-ledger.ts';
import { SourceError, waitFor } from './errors.ts';
import { parseSourceSessionId, sourceSessionId, type DirectAcpConfig, type SourceAdapter, type SourceSession,
    type SourceOperation, type SourceOperationId, type DeliveryReceiptReader, type SourceReceipt, type SourceCreateRequest, type SourceReadRequest, type SourceChangesRequest,
    catalogCreatedAt, type SourceUploadRequest, type SourceResourceRequest, type SourceResource } from './protocol.ts';
import type { CodexCall, CodexCallResult, SourceCapabilityTraits, SourceSyncTier } from './codex-access.ts';

export interface AcpSourceSnapshot {
    readonly?: boolean | undefined;
    inputIssue?: 'quota_exhausted' | undefined;
    queueOwner?: SourceSession['capabilities']['queueOwner'];
    imageDelivery?: SourceSession['capabilities']['imageDelivery'];
    nativeId: string; cwd: string; title: string; createdAt?: number; updatedAt: number; running: boolean;
    activeTurnId?: string | null | undefined;
    approveSupported?: boolean | undefined;
    steerSupported?: boolean | undefined;
    parentNativeId?: string | undefined; agentRole?: string | undefined;
    selection?: { provider: string; model: string; reasoningEffort?: string } | undefined;
    mode?: string | undefined;
    contextPressure?: { pressureTokens?: number | undefined; contextWindow?: number | undefined } | undefined;
    availableCommands?: Array<{ name: string; description?: string | undefined }> | undefined;
    pendingRequests?: SourceSession['pendingRequests'];
    backgroundActivity?: SourceSession['backgroundActivity'];
    queueRevision?: number;
    historyRevision?: number | undefined;
    committedRevision?: number | undefined;
    committedCount?: number | undefined;
    diskAuthoritative?: boolean | undefined;
    baseOffset?: number | undefined;
    entries?: Array<{ type: 'event'; event: EventInput & { seq: number } }>;
}
interface AcpPortCapabilities {
    syncTier?: SourceSyncTier;
    traits?: SourceCapabilityTraits;
    unavailable?: Record<string, string>;
}
export interface AcpSourcePort {
    canCreate?(): boolean;
    capabilities?(): Promise<AcpPortCapabilities> | AcpPortCapabilities;
    resolve?(nativeId: string): Promise<AcpSourceSnapshot | undefined>;
    approve?(
        nativeId: string,
        requestId: string,
        decision: 'accept' | 'acceptForSession' | 'decline' | 'cancel',
        signal: AbortSignal,
        response?: Record<string, unknown>,
    ): Promise<void>;
    list(): Promise<AcpSourceSnapshot[]>;
    read(
        nativeId: string,
        options?: {
            knownCount?: number;
            anchorEvent?: object;
            knownRevision?: number;
            committedCount?: number;
            committedAnchor?: object;
            committedRevision?: number;
        },
    ): Promise<AcpSourceSnapshot>;
    create(cwd: string, signal: AbortSignal, antigravityAccount?: string): Promise<AcpSourceSnapshot>;
    call(nativeId: string, endpoint: string, args: Record<string, unknown>, signal: AbortSignal): Promise<unknown>;
    close(): Promise<void>;
}
const validOutcome = (value: unknown): value is CodexCallResult => !!value && typeof value === 'object'
    && 'status' in value && ['accepted', 'rejected', 'indeterminate'].includes(String(value.status))
    && 'message' in value && typeof value.message === 'string';

const unavailablePortCodes = new Set([
    'ANTIGRAVITY_UNAVAILABLE', 'ANTIGRAVITY_BROKER_UNAVAILABLE', 'BROKER_UNAVAILABLE', 'ANTIGRAVITY_BINARY_UNAVAILABLE', 'CLAUDE_BINARY_UNAVAILABLE', 'CURSOR_UNAVAILABLE',
    'CURSOR_BINARY_UNAVAILABLE', 'RATE_LIMITED', 'ACP_PROCESS_LIMIT', 'ACP_WORKSPACE_UNAVAILABLE',
]);
const invalidPortCodes = new Set([
    'INVALID_MESSAGE', 'INVALID_PARAMS', 'INVALID_REQUEST', 'BAD_REQUEST', 'METHOD_NOT_ALLOWED', 'METHOD_NOT_SUPPORTED',
    'METHOD_NOT_FOUND', 'UNSUPPORTED', 'SESSION_MISMATCH', 'SESSION_NOT_FOUND', 'ENOENT', 'ENOTDIR', 'CURSOR_PATH_NOT_ALLOWED',
    'MODEL_UNAVAILABLE', 'ATTACHMENT_ERROR', 'PROMPT_IN_PROGRESS', 'ACP_SESSION_BUSY', 'ACP_SESSION_ARCHIVED', 'ACP_SESSION_NOT_LOADED', 'ACP_EXTERNAL_TURN',
    'TURN_MISMATCH', 'TURN_NOT_ACTIVE', 'CONFLICT', 'QUEUE_ITEM_NOT_FOUND', 'METHOD_UNAVAILABLE', 'INTERRUPTION_STALE',
    'SESSION_BUSY', 'ENGINE_NOT_READY', 'START_NOT_CLAIMED', 'EXPECTED_VERSION_REQUIRED', 'HHPI/QUEUE_CHANGED',
    'UNVERIFIED_HEAD_BLOCKING', 'UNVERIFIED_HEAD_BLOCKED', 'CONFIRMED_RECEIVED_STILL_RUNNING', 'ITEM_NOT_UNVERIFIED',
    'EVIDENCE_READ_ERROR', 'EVIDENCE_INCOMPLETE', 'EVIDENCE_NOT_VERIFIED_ABSENT', 'SESSION_OWNED_BY_LIVE_BROKER', 'ENGINE_KEY_MISMATCH', 'OPERATION_ALREADY_DISPATCHED',
]);
// These native prompt failures are proven to occur before Enter. A lost
// acknowledgement (or an unrecognized failure) must stay indeterminate.
const terminalRejections = new Map([
    ['CANCEL_TARGET_MISMATCH', '当前任务已切换，未打断新任务。消息未提交。'],
    ['ACP_CANCEL_UNCONFIRMED', '未能确认原任务已停止，消息未提交。'],
    ['INVALID_MESSAGE', '终端不支持这条消息的格式，消息未提交。'],
    ['AGENT_BUSY', '终端忙碌或有未发送的草稿，消息未提交。'],
    ['AGY_DESKTOP_UNAVAILABLE', '无法连接 AGY 桌面终端，请确认 Windows 桌面已登录。消息未提交。'],
    ['AGY_CONVERSATION_IN_USE', '会话由其他终端占用，消息未提交。'],
    ['ACP_PANE_IDENTITY_UNCONFIRMED', '无法确认终端属于当前会话，消息未提交。'],
    ['ACP_PANE_CHANGED', '终端窗口已切换，消息未提交。'],
    ['ACP_PASTE_ROLLED_BACK', '粘贴内容核对失败，已撤回本次输入。消息未发送，可以重试。'],
    ['ACP_INPUT_UNCONFIRMED', '未按下回车，终端可能留有草稿。请检查后再发送。'],
    ['ACP_UNAVAILABLE', '终端尚未就绪，消息未提交。'],
    ['ACP_CLOSED', '终端连接已关闭，消息未提交。'],
    ['ACP_TERMINAL_UNAVAILABLE', '无法读取终端状态，消息未提交。'],
    ['ACP_SESSION_ID_UNCONFIRMED', '终端未打开当前会话，消息未提交。'],
    ['ACP_TRUST_UNCONFIRMED', '请先在终端确认工作区，消息未提交。'],
])
const WORKSPACE_UNAVAILABLE_COOLDOWN_MS = 60_000;
const WORKSPACE_UNAVAILABLE_MAX_ENTRIES = 2048;

function isWorkspaceUnavailableError(error: unknown): boolean {
    if (!error || typeof error !== 'object') return false;
    const directCode = String((error as { code?: unknown }).code ?? '').replaceAll('-', '_').toUpperCase();
    if (directCode === 'ACP_WORKSPACE_UNAVAILABLE') return true;
    const cause = (error as { cause?: unknown }).cause;
    if (cause && typeof cause === 'object') {
        const causeCode = String((cause as { code?: unknown }).code ?? '').replaceAll('-', '_').toUpperCase();
        if (causeCode === 'ACP_WORKSPACE_UNAVAILABLE') return true;
    }
    return false;
}

function workspaceUnavailableError(message: string): SourceError {
    const cause = Object.assign(new Error(message), { code: 'ACP_WORKSPACE_UNAVAILABLE' });
    return new SourceError('TARGET_UNAVAILABLE', message, 'not-dispatched', { cause });
}

function portError(error: unknown): never {
    if (error instanceof SourceError || !(error instanceof Error)) throw error;
    const code = String((error as Error & { code?: string }).code ?? '').replaceAll('-', '_').toUpperCase();
    if (unavailablePortCodes.has(code)) throw new SourceError('TARGET_UNAVAILABLE', error.message, 'not-dispatched', { cause: error });
    const untyped = !code || code === 'INTERNAL' || code === 'HISTORY_UNAVAILABLE';
    const invalidInput = /not found|does not exist|no such (?:file|directory|pending permission)|invalid (?:model|request|argument|session|directory)|(?:directory|binary|executable|model|workspace|transcript|session) (?:is |was )?(?:invalid|unavailable)/i;
    if (invalidPortCodes.has(code) || untyped && invalidInput.test(error.message))
        throw new SourceError('INVALID_REQUEST', error.message, 'not-dispatched', { cause: error });
    throw error;
}

async function callPort<T>(call: () => Promise<T>): Promise<T> {
    try { return await call(); } catch (error) { return portError(error); }
}

type SnapshotEntries = NonNullable<AcpSourceSnapshot['entries']>;
interface DependencyCheckpoint {
    length: number;
    calls: Map<string, string>;
    turnStart?: string | undefined;
    stepStart?: string | undefined;
    stepMessage?: string | undefined;
}
interface TranscriptStamp {
    ino?: number | undefined;
    size: number;
    mtimeMs: number;
    fullIno?: number | undefined;
    fullSize?: number | undefined;
    fullMtimeMs?: number | undefined;
}
interface AcpSourceMeta {
    version: 5;
    entryCount: number;
    stamp: TranscriptStamp;
    committedRevision?: number | undefined;
    historyRevision?: number | undefined;
}
const ACP_DEPENDENCY_VERSION = 5;

function normalizeTurnEndEvent(event: EventInput & { seq: number }): EventInput & { seq: number } {
    if (event.type !== 'turn/end') return event;
    const data = event.data as Record<string, unknown> | undefined;
    if (!data || typeof data !== 'object') return event;
    const rawReason = data.reason;
    if (!rawReason || typeof rawReason !== 'object' || Array.isArray(rawReason)) {
        return { ...event, data: { ...data, reason: { kind: 'completed' } } } as EventInput & { seq: number };
    }
    const r = rawReason as Record<string, unknown>;
    if (r.kind === 'aborted') {
        const inner = r.reason;
        if (!inner || typeof inner !== 'object' || Array.isArray(inner) || typeof (inner as Record<string, unknown>).kind !== 'string') {
            return { ...event, data: { ...data, reason: { kind: 'aborted', reason: { kind: 'user' } } } } as EventInput & { seq: number };
        }
    } else if (r.kind === 'error') {
        const err = r.error;
        if (!err || typeof err !== 'object' || Array.isArray(err) || typeof (err as Record<string, unknown>).message !== 'string') {
            return { ...event, data: { ...data, reason: { kind: 'error', error: { code: 'TURN_ERROR', message: 'Turn ended with an error.' } } } } as EventInput & { seq: number };
        }
    }
    return event;
}

function unwrapLegacyToolResultEvent(event: EventInput & { seq: number }): EventInput & { seq: number } {
    if (event.type !== 'tool/result') return event;
    const data = event.data as Record<string, unknown> | undefined;
    const message = data?.message as Record<string, unknown> | undefined;
    if (!message || !Array.isArray(message.content)) return event;
    const rawContent = message.content;
    const isWrapped = rawContent.length > 0 && rawContent.every(
        part => part !== null && typeof part === 'object' && !Array.isArray(part) && (part as Record<string, unknown>).type === 'tool-result',
    );
    if (!isWrapped && message.role === 'tool' && typeof message.toolCallId === 'string') return event;
    let toolCallId = typeof message.toolCallId === 'string' && message.toolCallId ? message.toolCallId : undefined;
    let isError = message.isError === true;
    const unwrapped: Array<Record<string, unknown>> = [];
    if (isWrapped) {
        for (const item of rawContent) {
            const block = item as Record<string, unknown>;
            if (!toolCallId && typeof block.toolCallId === 'string' && block.toolCallId) toolCallId = block.toolCallId;
            if (block.isError === true) isError = true;
            const inner = block.content;
            if (typeof inner === 'string') {
                unwrapped.push({ type: 'text', text: inner });
            } else if (Array.isArray(inner)) {
                for (const part of inner) {
                    if (typeof part === 'string') unwrapped.push({ type: 'text', text: part });
                    else if (part && typeof part === 'object' && !Array.isArray(part)) unwrapped.push(part as Record<string, unknown>);
                }
            }
        }
    } else {
        for (const part of rawContent) {
            if (typeof part === 'string') unwrapped.push({ type: 'text', text: part });
            else if (part && typeof part === 'object' && !Array.isArray(part)) unwrapped.push(part as Record<string, unknown>);
        }
    }
    const source = message.source && typeof message.source === 'object' && !Array.isArray(message.source)
        ? message.source as Record<string, unknown>
        : undefined;
    if (!toolCallId && typeof source?.callId === 'string' && source.callId) toolCallId = source.callId;
    const nextContent = unwrapped.length > 0 ? unwrapped : [{ type: 'text', text: '' }];
    const nextMessage: Record<string, unknown> = {
        ...message,
        role: 'tool',
        ...(toolCallId ? { toolCallId } : {}),
        ...(source ? {} : toolCallId ? { source: { kind: 'tool', callId: toolCallId } } : {}),
        content: nextContent,
    };
    if (isError) nextMessage.isError = true;
    else delete nextMessage.isError;
    return {
        ...event,
        data: {
            ...data,
            message: nextMessage,
        },
    } as EventInput & { seq: number };
}
function sameTranscriptStamp(a: TranscriptStamp, b: TranscriptStamp): boolean {
    return (a.ino ?? 0) === (b.ino ?? 0)
        && a.size === b.size
        && a.mtimeMs === b.mtimeMs
        && (a.fullIno ?? 0) === (b.fullIno ?? 0)
        && (a.fullSize ?? 0) === (b.fullSize ?? 0)
        && (a.fullMtimeMs ?? 0) === (b.fullMtimeMs ?? 0);
}
async function readLocalTranscriptStamp(engine: DirectAcpConfig['engine'], nativeId: string): Promise<TranscriptStamp | undefined> {
    if (engine !== 'antigravity') return undefined;
    if (!/^[A-Za-z0-9_-]{1,256}$/.test(nativeId)) return undefined;
    try {
        const home = homedir();
        let bestStamp: TranscriptStamp | undefined;
        for (const appDir of ['antigravity-cli', 'antigravity']) {
            const brain = await realpath(join(home, '.gemini', appDir, 'brain')).catch(() => undefined);
            if (!brain) continue;
            const logs = await realpath(join(brain, nativeId, '.system_generated/logs')).catch(() => undefined);
            if (!logs || !inside(brain, logs)) continue;
            const mainStat = await stat(join(logs, 'transcript.jsonl')).catch(() => undefined);
            if (!mainStat?.isFile() || mainStat.size <= 0) continue;
            const fullStat = await stat(join(logs, 'transcript_full.jsonl')).catch(() => undefined);
            const candidate: TranscriptStamp = {
                ino: mainStat.ino,
                size: mainStat.size,
                mtimeMs: Math.trunc(mainStat.mtimeMs),
                ...(fullStat?.isFile() ? { fullIno: fullStat.ino, fullSize: fullStat.size, fullMtimeMs: Math.trunc(fullStat.mtimeMs) } : {}),
            };
            if (!bestStamp || candidate.mtimeMs > bestStamp.mtimeMs) bestStamp = candidate;
        }
        return bestStamp;
    } catch { return undefined; }
}
const serializedEvents = new WeakMap<object, string>();
const deepFrozen = new WeakSet<object>();
function immutableJson(value: unknown): boolean {
    if (!value || typeof value !== 'object') return true;
    if (deepFrozen.has(value)) return true;
    if (!Object.isFrozen(value) || !Object.values(value).every(immutableJson)) return false;
    deepFrozen.add(value);
    return true;
}
function eventJson(event: object, retain = true): string {
    const cached = serializedEvents.get(event);
    if (cached !== undefined) return cached;
    const { seq: _seq, ...body } = event as Record<string, unknown>;
    const json = JSON.stringify(body);
    // Older source ports can reuse mutable input objects. Only cache a value
    // whose nested data cannot change behind the accepted fingerprint.
    if (retain && immutableJson(event)) serializedEvents.set(event, json);
    return json;
}

function inside(root: string, path: string): boolean {
    const entry = relative(root, path);
    return entry !== '..' && !entry.startsWith('..' + sep) && !isAbsolute(entry);
}

async function watchLocalTranscript(engine: DirectAcpConfig['engine'], nativeId: string, signal: AbortSignal, wake: () => void): Promise<FSWatcher | undefined> {
    if (engine !== 'antigravity') return;
    if (!/^[A-Za-z0-9_-]{1,256}$/.test(nativeId)) return;
    try {
        let bestLogs: { path: string; mtimeMs: number } | undefined;
        for (const appDir of ['antigravity-cli', 'antigravity']) {
            const brain = await realpath(join(homedir(), '.gemini', appDir, 'brain')).catch(() => undefined);
            if (!brain) continue;
            const logs = await realpath(join(brain, nativeId, '.system_generated/logs')).catch(() => undefined);
            if (!logs || !inside(brain, logs) || signal.aborted) continue;
            const st = await stat(logs).catch(() => undefined);
            if (!st?.isDirectory()) continue;
            const tStat = await stat(join(logs, 'transcript.jsonl')).catch(() => undefined);
            const mtimeMs = tStat?.mtimeMs ?? st.mtimeMs;
            if (!bestLogs || mtimeMs > bestLogs.mtimeMs) bestLogs = { path: logs, mtimeMs };
        }
        if (!bestLogs || signal.aborted) return;
        const watcher = watch(bestLogs.path, { signal, persistent: false }, (_event, filename) => {
            if (!filename || filename === 'transcript.jsonl' || filename === 'transcript_full.jsonl') wake();
        });
        watcher.on('error', () => watcher.close());
        return watcher;
    } catch { return; } // Missing local logs and unsupported filesystems use polling.
}

const ACP_NATIVE_METHODS: Readonly<Record<string, 'read' | 'write'>> = {
    // 1. Thread Lifecycle & Session Management (12)
    'thread/list': 'read',
    'thread/loaded/list': 'read',
    'thread/read': 'read',
    'thread/start': 'write',
    'thread/resume': 'write',
    'thread/fork': 'write',
    'thread/name/set': 'write',
    'thread/archive': 'write',
    'thread/unarchive': 'write',
    'thread/delete': 'write',
    'thread/unsubscribe': 'write',
    'thread/metadata/update': 'write',
    // 2. Turn Execution & History Surgery (10)
    'turn/start': 'write',
    'turn/steer': 'write',
    'turn/interrupt': 'write',
    'turn/settings/update': 'write',
    'review/start': 'write',
    'thread/compact/start': 'write',
    'rollout/compress': 'write',
    'thread/revert': 'write',
    'thread/inject_items': 'write',
    'thread/shellCommand': 'write',
    // 3. Input Queue (11)
    'thread/queue/add': 'write',
    'thread/queue/list': 'read',
    'hhpi/queue/list': 'read',
    'thread/queue/update': 'write',
    'thread/queue/delete': 'write',
    'thread/queue/reorder': 'write',
    'thread/queue/start': 'write',
    'hhpi/queue/steer': 'write',
    'hhpi/queue/pause': 'write',
    'hhpi/queue/resume': 'write',
    'hhpi/queue/resolveUnverified': 'write',
    // 4. Autonomous Goals (3)
    'thread/goal/get': 'read',
    'thread/goal/set': 'write',
    'thread/goal/clear': 'write',
    // 5. Models, Permissions & Runtime Configuration (9)
    'session/models': 'read',
    'session/selectModel': 'write',
    'model/list': 'read',
    'modelProvider/capabilities/read': 'read',
    'permissionProfile/list': 'read',
    'collaborationMode/list': 'read',
    'thread/settings/update': 'write',
    'config/read': 'read',
    'config/value/write': 'write',
    'account/usage/read': 'read',
    'account/list': 'read',
    'account/select': 'write',
    // 6. Fine-Grained History, Turns, Items & Search (6)
    'thread/turns/list': 'read',
    'thread/items/list': 'read',
    'thread/items/read': 'read',
    'thread/timeline/list': 'read',
    'thread/search': 'read',
    'thread/searchOccurrences': 'read',
    // 7. Skills, Plugins, Hooks & Memory (6)
    'skills/list': 'read',
    'plugin/installed': 'read',
    'hooks/list': 'read',
    'thread/memory/read': 'read',
    'thread/memoryMode/set': 'write',
    'memory/status': 'read',
    // 8. Background Terminals & MCP Status (5)
    'mcpServerStatus/list': 'read',
    'thread/backgroundTerminals/list': 'read',
    'thread/backgroundTerminals/terminate': 'write',
    'thread/backgroundTerminals/clean': 'write',
    'thread/backgroundTerminals/dismiss': 'write',
};

const ACP_GLOBAL_METHODS = new Set([
    'thread/list',
    'thread/loaded/list',
    'thread/start',
    'thread/search',
    'model/list',
    'modelProvider/capabilities/read',
    'permissionProfile/list',
    'collaborationMode/list',
    'config/read',
    'config/value/write',
    'account/usage/read',
    'account/list',
    'account/select',
    'skills/list',
    'plugin/installed',
    'hooks/list',
    'memory/status',
    'mcpServerStatus/list',
]);

export class DirectAcpAdapter implements DeliveryReceiptReader, SourceAdapter, SourceUploadInputsProvider {
    readonly id: string;
    readonly machineId: string;
    readonly engine: DirectAcpConfig['engine'];
    readonly nativeAccess: NonNullable<SourceAdapter['nativeAccess']>;
    private readonly catalogById = new Map<string, SourceSession>();
    private readonly readOnlySessions = new Set<string>();
    private readonly watchers = new Map<string, number>();
    private readonly indexes = new Map<string, SourceEventIndex>();
    private readonly importing = new Set<string>();
    // SQLite holds committed event bodies. Keep only O(1) committed metadata
    // plus the bounded uncommitted live tail [tailOffset .. totalLength - 1] in RAM.
    private readonly snapshots = new Map<string, {
        committedCount: number;
        committedAnchor?: object;
        committedRevision?: number;
        historyRevision?: number;
        totalLength: number;
        lastRawAnchor?: object;
        tailOffset: number;
        tailJson: string[];
        tailImmutable: Array<object | undefined>;
        tailRawImmutable: Array<object | undefined>;
        deps?: DependencyCheckpoint;
        committedDeps?: DependencyCheckpoint;
        turnDeps?: DependencyCheckpoint;
        liveStamp?: TranscriptStamp;
    }>();
    private readonly strippedImages = new WeakMap<object, SnapshotEntries[number]['event']>();
    private readonly reads = new Map<string, Promise<SourceEventIndex>>();
    private readonly fastReads = new Map<string, number>();
    private readonly workspaceUnavailableUntil = new Map<string, { until: number; message: string }>();
    private readonly lifetime = new AbortController();
    private readonly operations: OperationLedger;
    private readonly creations: CreationLedger;
    private readonly controls: ReceiptLedger<CodexCallResult>;
    private portValue: AcpSourcePort | undefined;

    constructor(private readonly config: DirectAcpConfig, private readonly directory: string,
        private readonly connect: () => AcpSourcePort, private readonly files: boolean,
        private readonly changesTracker?: NativeTurnChanges) {
        this.engine = config.engine; this.id = config.id; this.machineId = config.machineId;
        this.operations = new OperationLedger(join(directory, 'operations'));
        this.creations = new CreationLedger(join(directory, 'creations'), JSON.stringify([this.machineId, this.id, this.engine]), [], true);
        this.controls = new ReceiptLedger(join(directory, 'controls'), undefined, true);
        this.nativeAccess = {
            capabilities: async () => {
                const portCaps = await this.port().capabilities?.();
                const unavailable = { ...portCaps?.unavailable };
                const syncTier: SourceSyncTier = portCaps?.syncTier ?? 'baseline';
                const traits: SourceCapabilityTraits = portCaps?.traits ?? {
                    steer: syncTier === 'lifecycle-bridged' ? 'in-step-inject' : 'turn-boundary',
                    approval: syncTier === 'lifecycle-bridged' || Boolean(this.port().approve) ? 'interactive-bridge' : 'preauthorized-only',
                    externalSync: syncTier === 'lifecycle-bridged' ? 'lease-coordinated' : 'eventual-mtime',
                    configApply: 'turn-boundary',
                    continuation: syncTier === 'lifecycle-bridged' ? 'in-loop-continue' : 'turn-respawn',
                };
                return {
                    protocolVersion: 'remote-acp-v1',
                    runtime: { antigravity: 'Antigravity', claude: 'Claude', cursor: 'Cursor', pi: 'Pi', opencode: 'OpenCode', hermes: 'Hermes' }[this.engine],
                    syncTier,
                    traits,
                    methods: Object.fromEntries(Object.entries(ACP_NATIVE_METHODS).filter(([method]) => !Object.hasOwn(unavailable, method))),
                    unavailable,
                };
            },
            call: (request, lookup, signal) => this.control(request, lookup ?? false, signal),
            reply: async () => { throw new SourceError('UNSUPPORTED', 'This backend does not expose approval replies.'); },
            readEvents: () => { throw new SourceError('UNSUPPORTED', 'Use the source history subscription for this backend.'); },
        };
    }
    private port(): AcpSourcePort { this.lifetime.signal.throwIfAborted(); return this.portValue ??= this.connect(); }
    canCreate(): boolean { return this.port().canCreate?.() ?? true; }
    private get supportsImages(): boolean { return this.engine === 'antigravity'; }
    private unsealSessionSnapshot(nativeId: string): void {
        const snap = this.snapshots.get(nativeId);
        if (snap?.liveStamp) delete snap.liveStamp;
        const idx = this.indexes.get(nativeId);
        if (idx && !idx.disposed) idx.putCacheDirect('acp/source-meta', null);
    }
    private identity(sessionId: string): string {
        const identity = parseSourceSessionId(sessionId);
        if (identity.machineId !== this.machineId || identity.sourceId !== this.id || identity.engine !== this.engine)
            throw new SourceError('INVALID_REQUEST', 'This operation belongs to another native source.');
        return identity.nativeId;
    }
    private metadata(value: AcpSourceSnapshot): SourceSession {
        if (!value.nativeId || !isAbsolute(value.cwd))
            throw new SourceError('HISTORY_UNAVAILABLE', 'The backend returned an invalid source identity.');
        const identity = { machineId: this.machineId, sourceId: this.id, engine: this.engine, nativeId: value.nativeId };
        const rawTitle = value.title.replace(/\s+/gu, ' ').trim() || value.title;
        const title = rawTitle.length <= 240 ? rawTitle : rawTitle.slice(0, 240).replace(/[\uD800-\uDBFF]$/, '');
        if (value.readonly) this.readOnlySessions.add(value.nativeId);
        else this.readOnlySessions.delete(value.nativeId);
        const writable = this.canCreate() && !value.readonly;
        const awaitingBg = value.queueOwner !== 'client'
            && value.backgroundActivity?.state === 'running'
            && value.backgroundActivity.awaitingWakeup;
        const effectiveRunning = value.running || Boolean(awaitingBg);
        const turnId = value.queueOwner === 'client'
            ? (value.activeTurnId === value.nativeId ? null : value.activeTurnId ?? null)
            : value.activeTurnId ?? value.nativeId;
        const session: SourceSession = { ...identity, id: sourceSessionId(identity), cwd: value.cwd, title,
            ...(typeof value.createdAt === 'number' && Number.isFinite(value.createdAt) ? { [catalogCreatedAt]: value.createdAt } : {}),
            updatedAt: Number.isFinite(value.updatedAt) ? Math.trunc(value.updatedAt) : 0,
            status: value.pendingRequests?.length ? 'waiting' : effectiveRunning ? 'running' : 'idle',
            connection: sourceOnlineConnection(this.catalogById.get(value.nativeId)),
            activeTurnId: (effectiveRunning || Boolean(value.pendingRequests?.length)) ? turnId : null,
            capabilities: { send: writable, steer: writable && (value.steerSupported ?? true), cancel: writable && (value.steerSupported ?? true), approve: writable && (value.approveSupported ?? Boolean(this.port().approve)), files: this.files, images: writable && this.supportsImages,
                ...(value.queueOwner && { queueOwner: value.queueOwner }), ...(value.imageDelivery && { imageDelivery: value.imageDelivery }) },
            pendingRequests: value.pendingRequests ?? [],
            ...(value.backgroundActivity ? { backgroundActivity: value.backgroundActivity } : {}),
            ...(typeof value.queueRevision === 'number' && Number.isInteger(value.queueRevision) && value.queueRevision >= 0 ? { queueRevision: value.queueRevision } : {}),
            agent: (value.inputIssue || value.parentNativeId || value.agentRole || value.mode || value.contextPressure || value.availableCommands?.length) ? {
                ...(value.selection ?? { provider: this.engine, model: '' }),
                ...(value.parentNativeId && { parentNativeId: value.parentNativeId }),
                ...(value.agentRole && { agentRole: value.agentRole }),
                ...(value.mode && { mode: value.mode }),
                ...(value.inputIssue && { inputIssue: value.inputIssue }),
                ...(value.contextPressure && (value.contextPressure.pressureTokens !== undefined || value.contextPressure.contextWindow !== undefined) && { contextPressure: value.contextPressure }),
                ...(value.availableCommands?.length && { availableCommands: value.availableCommands }),
            } : value.selection };
        this.catalogById.set(value.nativeId, session);
        return session;
    }
    async list(signal?: AbortSignal): Promise<SourceSession[]> {
        return (await waitFor(this.port().list(), signal)).map(value => this.metadata(value));
    }
    async resolve(sessionId: string, signal?: AbortSignal): Promise<SourceSession> {
        const nativeId = this.identity(sessionId);
        signal?.throwIfAborted();
        this.lifetime.signal.throwIfAborted();
        const port = this.port();
        if (!port.resolve) return this.refresh(sessionId, signal, index => index.session);
        const cached = this.catalogById.get(nativeId);
        if (cached) {
            if (cached.capabilities.send === (this.canCreate() && !this.readOnlySessions.has(nativeId))) return cached;
            this.catalogById.delete(nativeId);
        }
        const found = await waitFor(port.resolve(nativeId), signal);
        if (found?.nativeId !== nativeId) throw new SourceError('HISTORY_UNAVAILABLE', 'The native conversation is unavailable.', 'not-dispatched');
        return this.metadata(found);
    }
    async resumeContext(sessionId: string, signal?: AbortSignal): Promise<SourceResumeContext> {
        const session = await this.resolve(sessionId, signal);
        const platformOs = process.platform === 'win32' ? 'windows' : process.platform === 'darwin' ? 'macos' : process.platform;
        const platformFamily = process.platform === 'win32' ? 'windows' : 'unix';
        return sourceResumeContext.parse({ sessionId, machineId: session.machineId, sourceId: session.sourceId,
            engine: session.engine, nativeId: session.nativeId, cwd: session.cwd, platformOs, platformFamily });
    }
    async locatePosition(sessionId: string, position: SourcePositionRequest['position'], signal: AbortSignal): Promise<SourcePositionResult> {
        const nativeId = this.identity(sessionId);
        signal.throwIfAborted();
        this.lifetime.signal.throwIfAborted();
        const target = position.itemId !== undefined ? { turnId: position.turnId, itemId: position.itemId } : { turnId: position.turnId };
        const existing = !this.importing.has(nativeId) ? this.indexes.get(nativeId) : undefined;
        const existingSeq = existing && !existing.disposed ? existing.locatePosition(target) : undefined;
        if (existing && !existing.disposed && existingSeq !== undefined) {
            return { epoch: existing.epoch, seq: existingSeq };
        }
        return this.refresh(sessionId, signal, index => {
            const seq = index.locatePosition(target);
            if (seq === undefined) {
                throw new SourceError('TARGET_UNAVAILABLE', 'The original native position is no longer available.');
            }
            return { epoch: index.epoch, seq };
        });
    }
    private trimIndexes(): void {
        for (const [id, index] of this.indexes) {
            if (index.disposed) {
                this.indexes.delete(id);
                this.snapshots.delete(id);
                continue;
            }
            if (this.indexes.size <= 24) break;
            if (this.watchers.has(id) || this.reads.has(id) || this.fastReads.has(id)) continue;
            index.dispose();
            this.indexes.delete(id);
            this.snapshots.delete(id);
        }
    }
    private refresh(sessionId: string, signal?: AbortSignal): Promise<void>;
    private refresh<T>(sessionId: string, signal: AbortSignal | undefined, use: (index: SourceEventIndex) => T): Promise<T>;
    private refresh<T>(sessionId: string, signal?: AbortSignal, use?: (index: SourceEventIndex) => T) {
        if (signal?.aborted) return Promise.reject(signal.reason ?? new DOMException('The source read was cancelled.', 'AbortError'));
        const nativeId = this.identity(sessionId);
        let work = this.reads.get(nativeId);
        if (!work) {
            const started = this.refreshOnce(nativeId);
            work = started.finally(() => {
                if (this.reads.get(nativeId) === work) this.reads.delete(nativeId);
                this.trimIndexes();
            });
            // Keep a rejection observer on the shared flight so an aborted waiter never
            // turns a backend HISTORY_UNAVAILABLE into a fatal unhandledRejection.
            void work.catch(() => {});
            this.reads.set(nativeId, work);
        }
        return waitFor(work.then(index => use?.(index)), signal);
    }
    private async refreshOnce(nativeId: string): Promise<SourceEventIndex> {
        const unavailable = this.workspaceUnavailableUntil.get(nativeId);
        if (unavailable) {
            if (unavailable.until > Date.now()) {
                throw workspaceUnavailableError(unavailable.message);
            }
            this.workspaceUnavailableUntil.delete(nativeId);
        }
        const readSnapshot = async (options?: {
            knownCount?: number;
            anchorEvent?: object;
            knownRevision?: number;
            committedCount?: number;
            committedAnchor?: object;
            committedRevision?: number;
        }) => {
            try {
                const res = await this.port().read(nativeId, options);
                this.workspaceUnavailableUntil.delete(nativeId);
                return res;
            } catch (error) {
                if (isWorkspaceUnavailableError(error)) {
                    const message = error instanceof Error && error.message ? error.message : 'The ACP session has no trusted workspace.';
                    this.workspaceUnavailableUntil.delete(nativeId);
                    this.workspaceUnavailableUntil.set(nativeId, { until: Date.now() + WORKSPACE_UNAVAILABLE_COOLDOWN_MS, message });
                    if (this.workspaceUnavailableUntil.size > WORKSPACE_UNAVAILABLE_MAX_ENTRIES) {
                        const oldest = this.workspaceUnavailableUntil.keys().next().value;
                        if (oldest !== undefined) this.workspaceUnavailableUntil.delete(oldest);
                    }
                    throw workspaceUnavailableError(message);
                }
                throw error;
            }
        };
        const stampBefore = await readLocalTranscriptStamp(this.engine, nativeId);
        const accepted = this.snapshots.get(nativeId);
        const existingIndex = this.indexes.get(nativeId);
        // Fast stamp short-circuit ONLY when already idle and source metadata has not advanced
        // (live turns, running->idle transitions, and in-memory queued drain completions must read $O(\Delta)$ tail).
        if (stampBefore && accepted?.liveStamp && existingIndex
            && existingIndex.session.status === 'idle'
            && sameTranscriptStamp(stampBefore, accepted.liveStamp)
            && this.port().resolve) {
            const metaSnap = await this.port().resolve!(nativeId).catch(() => undefined);
            if (metaSnap && metaSnap.nativeId === nativeId
                && !metaSnap.running && !(metaSnap.pendingRequests?.length) && metaSnap.diskAuthoritative !== false
                && (metaSnap.committedRevision === undefined || accepted.committedRevision === undefined || metaSnap.committedRevision === accepted.committedRevision)
                && (metaSnap.historyRevision === undefined || accepted.historyRevision === undefined || metaSnap.historyRevision === accepted.historyRevision)
                && metaSnap.updatedAt <= existingIndex.session.updatedAt) {
                const nextSession = this.metadata(metaSnap);
                const prev = existingIndex.session;
                const metaDiff = nextSession.title !== prev.title || nextSession.cwd !== prev.cwd
                    || nextSession.updatedAt !== prev.updatedAt || nextSession.status !== prev.status
                    || nextSession.activeTurnId !== prev.activeTurnId || JSON.stringify(nextSession.agent) !== JSON.stringify(prev.agent)
                    || JSON.stringify(nextSession.pendingRequests) !== JSON.stringify(prev.pendingRequests)
                    || JSON.stringify(nextSession.backgroundActivity) !== JSON.stringify(prev.backgroundActivity)
                    || nextSession.queueRevision !== prev.queueRevision
                    || JSON.stringify(nextSession.capabilities) !== JSON.stringify(prev.capabilities);
                if (metaDiff) existingIndex.edit(nextSession, () => {});
                existingIndex.putCacheDirect('acp/source-meta', {
                    version: 5,
                    entryCount: accepted.totalLength,
                    stamp: stampBefore,
                    ...(accepted.committedRevision !== undefined ? { committedRevision: accepted.committedRevision } : {}),
                    ...(accepted.historyRevision !== undefined ? { historyRevision: accepted.historyRevision } : {}),
                } satisfies AcpSourceMeta);
                return existingIndex;
            }
        }
        const committedAnchor = accepted && accepted.committedCount > 0
            ? accepted.committedAnchor
            : undefined;
        const anchorEvent = accepted && accepted.totalLength > 0
            ? (accepted.totalLength > accepted.tailOffset
                ? accepted.tailRawImmutable.at(-1)
                : accepted.lastRawAnchor)
            : undefined;
        let snapshot = await readSnapshot(anchorEvent || committedAnchor ? {
            ...(anchorEvent ? { knownCount: accepted!.totalLength, anchorEvent } : {}),
            ...(accepted!.historyRevision !== undefined ? { knownRevision: accepted!.historyRevision } : {}),
            ...(committedAnchor ? {
                committedCount: accepted!.committedCount,
                committedAnchor,
                ...(accepted!.committedRevision !== undefined ? { committedRevision: accepted!.committedRevision } : {}),
            } : {}),
        } : undefined);
        this.lifetime.signal.throwIfAborted();
        if (snapshot.nativeId !== nativeId || !Array.isArray(snapshot.entries))
            throw new SourceError('HISTORY_UNAVAILABLE', 'The backend did not return the requested complete history.');
        let baseOffset = snapshot.baseOffset ?? 0;
        const revisionChanged = snapshot.historyRevision !== undefined
            && accepted?.historyRevision !== undefined
            && snapshot.historyRevision !== accepted.historyRevision;
        const committedRevisionUnchanged = snapshot.committedRevision !== undefined
            && accepted?.committedRevision !== undefined
            && snapshot.committedRevision === accepted.committedRevision;
        const canKeepBaseOnTailCutover = committedRevisionUnchanged
            && accepted !== undefined
            && baseOffset < accepted.committedCount;
        const expectedRawAtBase = accepted
            ? (baseOffset >= accepted.tailOffset
                ? accepted.tailRawImmutable[baseOffset - accepted.tailOffset]
                : baseOffset === accepted.committedCount - 1
                    ? committedAnchor
                    : undefined)
            : undefined;
        if (baseOffset > 0 && (!accepted || (revisionChanged && !canKeepBaseOnTailCutover) || baseOffset >= accepted.totalLength || expectedRawAtBase === undefined || snapshot.entries[0]?.event !== expectedRawAtBase)) {
            snapshot = await readSnapshot();
            this.lifetime.signal.throwIfAborted();
            if (snapshot.nativeId !== nativeId || !Array.isArray(snapshot.entries))
                throw new SourceError('HISTORY_UNAVAILABLE', 'The backend did not return the requested complete history.');
            baseOffset = 0;
        }
        const session = this.metadata(snapshot);
        const stripEntry = (entry: SnapshotEntries[number]): SnapshotEntries[number] => {
            const cached = this.strippedImages.get(entry.event);
            if (cached) return { type: entry.type, event: cached };
            const normalizedEvent = normalizeTurnEndEvent(unwrapLegacyToolResultEvent(entry.event));
            const data = normalizedEvent.data as Record<string, unknown>;
            const hasNestedMessage = normalizedEvent.type === 'assistant/message' || normalizedEvent.type === 'tool/result';
            const body = hasNestedMessage ? data.message as Record<string, unknown> : data;
            const needsImageStrip = Array.isArray(body?.content) && body.content.some(part => part && typeof part === 'object' && part.type === 'image' && part.attachment && 'data' in part);
            // Older ACP snapshots can lack RC2 message provenance. Never synthesize a correlation ID.
            const legacySource = body?.source == null && body?.role === 'user' && normalizedEvent.type === 'user/message'
                ? { kind: 'user' }
                : body?.source == null && body?.role === 'assistant' && normalizedEvent.type === 'assistant/message'
                    ? { kind: 'model', provider: this.engine, model: 'native' } : undefined;
            if (!needsImageStrip && !legacySource && normalizedEvent === entry.event) return entry;
            let event = normalizedEvent;
            if (needsImageStrip || legacySource) {
                const content = needsImageStrip ? (body.content as Array<Record<string, unknown> | null>).map(part => {
                    if (!part || typeof part !== 'object' || part.type !== 'image' || !part.attachment) return part;
                    const { data: _bytes, ...reference } = part; return reference;
                }) : body.content;
                const stripped = { ...body, content, ...(legacySource ? { source: legacySource } : {}) };
                event = { ...normalizedEvent, data: hasNestedMessage ? { ...data, message: stripped } : stripped } as typeof normalizedEvent;
            }
            if (immutableJson(entry.event)) {
                this.strippedImages.set(entry.event, event);
                if (snapshot.committedCount === undefined) {
                    serializedEvents.set(event, eventJson(event, false));
                }
            } else if (needsImageStrip) {
                // Older ports may mutate borrowed message parts during the next await.
                event = structuredClone(event);
            }
            return { type: entry.type, event };
        };
        let rawSlice = snapshot.entries;
        let totalLength = baseOffset + rawSlice.length;
        // Attachment bytes remain in the source attachment reader, never in a
        // history row whose page budget could otherwise hide the whole turn.
        let deltaEntries = rawSlice.map(stripEntry);
        let index = this.indexes.get(nativeId);
        if (index?.disposed) {
            this.indexes.delete(nativeId);
            this.snapshots.delete(nativeId);
            index = undefined;
        }
        if (!index) {
            index = new SourceEventIndex(join(this.directory, 'history', `${createHash('sha256').update(nativeId).digest('hex')}.sqlite`), session);
        }
        this.indexes.delete(nativeId);
        this.indexes.set(nativeId, index);
        this.trimIndexes();
        const store = index;
        const graphCurrent = store.cached<number>('acp/dependency-version') === ACP_DEPENDENCY_VERSION;
        const legacySnapshot = !accepted ? store.cached<SnapshotEntries>('acp/snapshot') : undefined;
        const storedCount = graphCurrent ? store.storedEventCount() : 0;
        const oldLength = accepted ? accepted.totalLength : (graphCurrent ? storedCount : (legacySnapshot?.length ?? 0));
        const computeResetAt = async (startFrom: number): Promise<number> => {
            if (!graphCurrent) return 0;
            const end = Math.min(oldLength, totalLength);
            let cursor = startFrom;
            const committedBoundary = Math.min(end, accepted ? accepted.tailOffset : storedCount);
            if (accepted && cursor === accepted.committedCount - 1 && cursor < committedBoundary
                && committedAnchor !== undefined && rawSlice[cursor - baseOffset]?.event === committedAnchor
                && deltaEntries[cursor - baseOffset]?.type === 'event') {
                cursor++;
            }
            if (cursor < committedBoundary) {
                let afterSeq = cursor > 0 ? store.sequence(`acp:${cursor - 1}`) : 0;
                let matchedAll = true;
                while (cursor < committedBoundary) {
                    const chunkLimit = Math.min(500, committedBoundary - cursor);
                    const storedChunk = afterSeq !== undefined
                        ? store.storedEventBodiesSlice(cursor, chunkLimit, afterSeq)
                        : store.storedEventBodiesSlice(cursor, chunkLimit);
                    if (storedChunk.length === 0) {
                        matchedAll = false;
                        break;
                    }
                    for (let k = 0; k < storedChunk.length && cursor < committedBoundary; k++) {
                        const row = deltaEntries[cursor - baseOffset]!;
                        if (row.type !== 'event' || storedChunk[k]!.body !== eventJson(row.event, accepted !== undefined)) {
                            matchedAll = false;
                            break;
                        }
                        afterSeq = storedChunk[k]!.seq;
                        cursor++;
                    }
                    if (!matchedAll) return cursor;
                    if (cursor < committedBoundary) {
                        await new Promise<void>(resolve => setImmediate(resolve));
                        this.lifetime.signal.throwIfAborted();
                    }
                }
            }
            if (accepted && cursor >= accepted.tailOffset) {
                while (cursor < end) {
                    const tailIdx = cursor - accepted.tailOffset;
                    const row = deltaEntries[cursor - baseOffset]!;
                    if (row.type !== 'event' || (row.event !== accepted.tailImmutable[tailIdx] && accepted.tailJson[tailIdx] !== eventJson(row.event))) {
                        break;
                    }
                    cursor++;
                }
            }
            return cursor;
        };
        let resetAt = await computeResetAt(baseOffset);
        const nothingToWrite = graphCurrent && resetAt === oldLength && totalLength === oldLength && legacySnapshot === undefined;
        const canResumeIncremental = baseOffset === 0
            || nothingToWrite
            || (accepted?.deps !== undefined && resetAt > 0 && resetAt === accepted.deps.length)
            || (accepted?.committedDeps !== undefined && resetAt >= accepted.committedDeps.length && accepted.committedDeps.length >= baseOffset)
            || (accepted?.turnDeps !== undefined && resetAt >= accepted.turnDeps.length && accepted.turnDeps.length >= baseOffset);
        if (!canResumeIncremental) {
            snapshot = await readSnapshot();
            this.lifetime.signal.throwIfAborted();
            if (snapshot.nativeId !== nativeId || !Array.isArray(snapshot.entries))
                throw new SourceError('HISTORY_UNAVAILABLE', 'The backend did not return the requested complete history.');
            baseOffset = 0;
            rawSlice = snapshot.entries;
            totalLength = rawSlice.length;
            deltaEntries = rawSlice.map(stripEntry);
            resetAt = await computeResetAt(0);
        }
        const previous = store.session;
        const metadataChanged = session.title !== previous.title || session.cwd !== previous.cwd
            || session.updatedAt !== previous.updatedAt || session.status !== previous.status
            || session.activeTurnId !== previous.activeTurnId || JSON.stringify(session.agent) !== JSON.stringify(previous.agent)
            || JSON.stringify(session.pendingRequests) !== JSON.stringify(previous.pendingRequests)
            || JSON.stringify(session.backgroundActivity) !== JSON.stringify(previous.backgroundActivity)
            || session.queueRevision !== previous.queueRevision
            || JSON.stringify(session.capabilities) !== JSON.stringify(previous.capabilities);
        const unchanged = graphCurrent && resetAt === oldLength && totalLength === oldLength && !metadataChanged && legacySnapshot === undefined;
        for (let i = resetAt; i < totalLength; i++) {
            const row = deltaEntries[i - baseOffset]!;
            if (row.type !== 'event' || !Number.isSafeInteger(row.event.seq))
                throw new SourceError('HISTORY_UNAVAILABLE', 'Invalid native history entry.');
        }
        const acceptedCommittedCount = graphCurrent
            ? (accepted?.committedCount
                ?? store.cached<number>('acp/committed-count')
                ?? (store.cached<AcpSourceMeta | null>('acp/source-meta') ? oldLength : 0))
            : 0;
        const nextCommittedCount = snapshot.committedCount !== undefined
            ? Math.max(0, Math.min(totalLength, snapshot.committedCount))
            : (snapshot.running || snapshot.diskAuthoritative === false
                ? Math.min(acceptedCommittedCount, resetAt, totalLength)
                : totalLength);
        let nextDeps = accepted?.deps;
        let nextCommittedDeps = accepted?.committedDeps
            && accepted.committedDeps.length <= resetAt
            && accepted.committedDeps.length <= nextCommittedCount
            ? accepted.committedDeps
            : undefined;
        let nextTurnDeps = accepted?.turnDeps && accepted.turnDeps.length <= resetAt ? accepted.turnDeps : undefined;
        const hydrateDepsFromFullSliceIfMissing = async (): Promise<void> => {
            if (baseOffset !== 0 || (nextDeps !== undefined && (nextCommittedCount === 0 || nextCommittedDeps !== undefined))) return;
            const calls = new Map<string, string>();
            let turnStart: string | undefined;
            let stepStart: string | undefined;
            let stepMessage: string | undefined;
            let lastTurnStartOffset = -1;
            for (let scan = totalLength - 1; scan >= 0; scan--) {
                if (deltaEntries[scan]!.event.type === 'turn/start') {
                    lastTurnStartOffset = scan;
                    break;
                }
            }
            for (let offset = 0; offset < totalLength; offset++) {
                if (offset === nextCommittedCount) {
                    nextCommittedDeps = { length: offset, calls: new Map(calls), turnStart, stepStart, stepMessage };
                }
                const entry = deltaEntries[offset]!;
                const key = `acp:${offset}`;
                const event = entry.event;
                const data = event.data as Record<string, unknown>;
                if (event.type === 'turn/start') {
                    if (offset === lastTurnStartOffset) {
                        nextTurnDeps = { length: offset, calls: new Map(calls), turnStart: undefined, stepStart: undefined, stepMessage: undefined };
                    }
                    turnStart = key;
                    stepStart = undefined;
                    stepMessage = undefined;
                } else {
                    if (event.type === 'step/start') {
                        stepStart = key;
                        stepMessage = undefined;
                    } else if (event.type === 'assistant/message') {
                        stepMessage = key;
                    } else if (event.type === 'tool/call') {
                        const source = (data.message as Record<string, unknown> | undefined)?.source as Record<string, unknown> | undefined;
                        const callId = typeof data.callId === 'string' ? data.callId : typeof source?.callId === 'string' ? source.callId : undefined;
                        if (callId) calls.set(callId, key);
                    }
                }
                if ((offset + 1) % 500 === 0 && offset + 1 < totalLength) {
                    await new Promise<void>(resolve => setImmediate(resolve));
                    this.lifetime.signal.throwIfAborted();
                }
            }
            nextDeps = { length: totalLength, calls, turnStart, stepStart, stepMessage };
            if (nextCommittedCount === totalLength) nextCommittedDeps = nextDeps;
            else if (nextCommittedCount === 0) {
                nextCommittedDeps = { length: 0, calls: new Map(), turnStart: undefined, stepStart: undefined, stepMessage: undefined };
            }
        };
        if (!unchanged) {
            if (graphCurrent && resetAt === oldLength && resetAt === totalLength && legacySnapshot === undefined) {
                await hydrateDepsFromFullSliceIfMissing();
                store.edit(session, () => {
                    store.cache('acp/committed-count', nextCommittedCount);
                    if (nextCommittedCount === totalLength && nextDeps) nextCommittedDeps = nextDeps;
                });
            } else {
                const resumeCheckpoint = graphCurrent && accepted?.deps !== undefined && resetAt > 0 && resetAt === accepted.deps.length
                    ? accepted.deps
                    : (graphCurrent && accepted?.committedDeps !== undefined && resetAt >= accepted.committedDeps.length && accepted.committedDeps.length >= baseOffset)
                        ? accepted.committedDeps
                        : (graphCurrent && accepted?.turnDeps !== undefined && resetAt >= accepted.turnDeps.length && accepted.turnDeps.length >= baseOffset)
                            ? accepted.turnDeps
                            : undefined;
                const startOffset = resumeCheckpoint ? resumeCheckpoint.length : 0;
                const calls = resumeCheckpoint ? new Map(resumeCheckpoint.calls) : new Map<string, string>();
                let turnStart = resumeCheckpoint?.turnStart;
                let stepStart = resumeCheckpoint?.stepStart;
                let stepMessage = resumeCheckpoint?.stepMessage;
                let lastTurnStartOffset = -1;
                for (let scan = totalLength - 1; scan >= startOffset; scan--) {
                    if (deltaEntries[scan - baseOffset]!.event.type === 'turn/start') {
                        lastTurnStartOffset = scan;
                        break;
                    }
                }
                const advanceOffset = (offset: number, shouldPut: boolean, useContiguousSeq: boolean): void => {
                    if (offset === nextCommittedCount) {
                        nextCommittedDeps = { length: offset, calls: new Map(calls), turnStart, stepStart, stepMessage };
                    }
                    const entry = deltaEntries[offset - baseOffset]!;
                    const key = `acp:${offset}`, { seq: _seq, ...event } = entry.event;
                    const data = event.data as Record<string, unknown>;
                    if (event.type === 'turn/start') {
                        if (offset === lastTurnStartOffset) {
                            nextTurnDeps = { length: offset, calls: new Map(calls), turnStart: undefined, stepStart: undefined, stepMessage: undefined };
                        }
                        turnStart = undefined; stepStart = undefined; stepMessage = undefined;
                    }
                    if (event.type === 'step/start') { stepStart = undefined; stepMessage = undefined; }
                    const source = (data.message as Record<string, unknown> | undefined)?.source as Record<string, unknown> | undefined;
                    const callId = typeof data.callId === 'string' ? data.callId : typeof source?.callId === 'string' ? source.callId : undefined;
                    if (shouldPut) {
                        // Full-snapshot ports have no committed cursor. The next read
                        // must compare every row, even if the viewport did not move.
                        if (snapshot.committedCount === undefined && immutableJson(entry.event)) eventJson(entry.event);
                        const deps: string[] = [];
                        if (turnStart) deps.push(turnStart);
                        if (stepStart) deps.push(stepStart);
                        if (stepMessage && (event.type === 'tool/call' || event.type === 'tool/result')) deps.push(stepMessage);
                        if (callId && calls.has(callId)) deps.push(calls.get(callId)!);
                        store.put(key, event, deps, useContiguousSeq ? offset + 1 : undefined);
                        if (event.type === 'tool/result' && this.changesTracker?.has(session.id)) {
                            this.changesTracker.tool(session.id, String(data.turn), entry.event.seq);
                        }
                    }
                    if (event.type === 'turn/start') turnStart = key;
                    if (event.type === 'step/start') stepStart = key;
                    if (event.type === 'assistant/message') stepMessage = key;
                    if (event.type === 'tool/call' && callId) calls.set(callId, key);
                };

                for (let offset = startOffset; offset < resetAt; offset++) {
                    advanceOffset(offset, false, false);
                    if ((offset - startOffset + 1) % 500 === 0 && offset + 1 < resetAt) {
                        await new Promise<void>(resolve => setImmediate(resolve));
                        this.lifetime.signal.throwIfAborted();
                    }
                }

                const rowsToWrite = Math.max(0, totalLength - resetAt);
                const useBatchedCheckpoint = (!graphCurrent || storedCount === 0 || resetAt === 0 || (revisionChanged && resetAt < acceptedCommittedCount))
                    ? rowsToWrite > 500
                    : rowsToWrite > 1000;
                const batchSize = useBatchedCheckpoint ? 500 : Math.max(1, rowsToWrite);
                const editOptions = useBatchedCheckpoint ? { journalMode: 'checkpoint-only' as const } : undefined;
                let useContiguousSeq = false;
                let batchStart = resetAt;
                if (useBatchedCheckpoint) this.importing.add(nativeId);
                try {
                    do {
                        const isFirstBatch = batchStart === resetAt;
                        const batchEnd = Math.min(totalLength, batchStart + batchSize);
                        const isLastBatch = batchEnd === totalLength;
                        store.edit(session, () => {
                            if (isFirstBatch) {
                                if (legacySnapshot !== undefined) store.forget('acp/snapshot');
                                let didSameEpochTailTrim = false;
                                if (!graphCurrent && store.count > 0) {
                                    store.removeFrom(1);
                                } else if (revisionChanged && resetAt < oldLength) {
                                    const firstResetSeq = store.sequence(`acp:${resetAt}`);
                                    if (firstResetSeq !== undefined) {
                                        if (resetAt < acceptedCommittedCount) store.removeFrom(firstResetSeq);
                                        else {
                                            store.trimFrom(firstResetSeq);
                                            didSameEpochTailTrim = true;
                                        }
                                    }
                                } else if (totalLength < oldLength) {
                                    const firstTrimSeq = store.sequence(`acp:${totalLength}`);
                                    if (firstTrimSeq !== undefined) {
                                        store.trimFrom(firstTrimSeq);
                                        didSameEpochTailTrim = true;
                                    }
                                }
                                const currentCount = store.count;
                                const prevAnchorSeq = resetAt > 0 ? store.sequence(`acp:${resetAt - 1}`) : 0;
                                useContiguousSeq = currentCount === 0 || (!didSameEpochTailTrim && currentCount === resetAt && prevAnchorSeq === resetAt);
                            }
                            for (let offset = batchStart; offset < batchEnd; offset++) {
                                advanceOffset(offset, true, useContiguousSeq);
                            }
                            if (isLastBatch) {
                                nextDeps = { length: totalLength, calls, turnStart, stepStart, stepMessage };
                                if (nextCommittedCount === totalLength) nextCommittedDeps = nextDeps;
                                else if (nextCommittedCount === 0) {
                                    nextCommittedDeps = { length: 0, calls: new Map(), turnStart: undefined, stepStart: undefined, stepMessage: undefined };
                                }
                                store.cache('acp/committed-count', nextCommittedCount);
                                store.cache('acp/dependency-version', ACP_DEPENDENCY_VERSION);
                            }
                        }, editOptions);
                        batchStart = batchEnd;
                        if (!isLastBatch) {
                            await new Promise<void>(resolve => setImmediate(resolve));
                            this.lifetime.signal.throwIfAborted();
                        }
                    } while (batchStart < totalLength);
                } finally {
                    if (useBatchedCheckpoint) this.importing.delete(nativeId);
                }
            }
        } else {
            await hydrateDepsFromFullSliceIfMissing();
        }
        // Only a previously observed idle -> live transition can start a snapshot.
        // Initial history loads and already completed historical turns never start one.
        if (this.changesTracker && !unchanged && (accepted || this.changesTracker.has(session.id))) {
            for (let offset = totalLength - 1; offset >= Math.max(baseOffset, Math.min(resetAt, totalLength - 1)); offset--) {
                const event = deltaEntries[offset - baseOffset]!.event;
                if (event.type !== 'turn/start' && event.type !== 'turn/end') continue;
                const { turn } = event.data as { turn: number };
                if (event.type === 'turn/start' && accepted && offset >= oldLength && snapshot.running && previous.status === 'idle') {
                    this.changesTracker.start(session, String(turn));
                }
                if (event.type === 'turn/end' && !snapshot.running) {
                    this.changesTracker.bind(session.id, String(turn), store.epoch, store.sequence(`acp:${offset}`), turn);
                }
                break;
            }
        }
        const canSealSourceMeta = Boolean(
            stampBefore
            && !snapshot.running
            && !(snapshot.pendingRequests?.length)
            && snapshot.diskAuthoritative !== false
            && nextCommittedCount === totalLength,
        );
        if (canSealSourceMeta && stampBefore) {
            store.putCacheDirect('acp/source-meta', {
                version: 5,
                entryCount: totalLength,
                stamp: stampBefore,
                ...(snapshot.committedRevision !== undefined ? { committedRevision: snapshot.committedRevision } : {}),
                ...(snapshot.historyRevision !== undefined ? { historyRevision: snapshot.historyRevision } : {}),
            } satisfies AcpSourceMeta);
        } else if (snapshot.running || snapshot.pendingRequests?.length || snapshot.diskAuthoritative === false || nextCommittedCount < totalLength) {
            store.putCacheDirect('acp/source-meta', null);
        }
        const nextTailOffset = nextCommittedCount;
        const nextTailJson: string[] = [];
        const nextTailImmutable: Array<object | undefined> = [];
        const nextTailRawImmutable: Array<object | undefined> = [];
        for (let i = nextTailOffset; i < totalLength; i++) {
            if (i >= baseOffset) {
                const entry = deltaEntries[i - baseOffset]!;
                const rawEntry = rawSlice[i - baseOffset]!;
                const json = (accepted && i < resetAt && i >= accepted.tailOffset)
                    ? accepted.tailJson[i - accepted.tailOffset]!
                    : eventJson(entry.event);
                nextTailJson.push(json);
                const immutable = immutableJson(rawEntry.event);
                nextTailImmutable.push(immutable ? entry.event : undefined);
                nextTailRawImmutable.push(immutable ? rawEntry.event : undefined);
            } else if (accepted && i >= accepted.tailOffset && i - accepted.tailOffset < accepted.tailJson.length) {
                const prevIdx = i - accepted.tailOffset;
                nextTailJson.push(accepted.tailJson[prevIdx]!);
                nextTailImmutable.push(accepted.tailImmutable[prevIdx]);
                nextTailRawImmutable.push(accepted.tailRawImmutable[prevIdx]);
            } else {
                nextTailJson.push(store.storedEventBodyAt(`acp:${i}`)?.body ?? '');
                nextTailImmutable.push(undefined);
                nextTailRawImmutable.push(undefined);
            }
        }
        let nextCommittedAnchor: object | undefined;
        if (nextCommittedCount > 0) {
            const anchorIdx = nextCommittedCount - 1;
            if (anchorIdx >= baseOffset) {
                const raw = rawSlice[anchorIdx - baseOffset]?.event;
                if (raw && immutableJson(raw)) nextCommittedAnchor = raw;
            } else if (accepted && nextCommittedCount === accepted.committedCount) {
                nextCommittedAnchor = accepted.committedAnchor;
            } else if (accepted && anchorIdx >= accepted.tailOffset && anchorIdx - accepted.tailOffset < accepted.tailRawImmutable.length) {
                const raw = accepted.tailRawImmutable[anchorIdx - accepted.tailOffset];
                if (raw) nextCommittedAnchor = raw;
            }
        }
        let nextLastRawAnchor: object | undefined;
        if (totalLength > 0 && totalLength === nextCommittedCount) {
            nextLastRawAnchor = nextCommittedAnchor;
        } else if (totalLength > 0) {
            if (rawSlice.length > 0) {
                const lastRaw = rawSlice.at(-1)?.event;
                if (lastRaw && immutableJson(lastRaw)) nextLastRawAnchor = lastRaw;
            } else if (accepted && totalLength === accepted.totalLength) {
                nextLastRawAnchor = accepted.lastRawAnchor;
            }
        }
        this.snapshots.delete(nativeId);
        const authoritativeLiveStamp = canSealSourceMeta ? stampBefore : undefined;
        this.snapshots.set(nativeId, accepted && unchanged && nextDeps === accepted.deps
            && snapshot.historyRevision === accepted.historyRevision
            && snapshot.committedRevision === accepted.committedRevision
            && nextCommittedCount === accepted.committedCount
            && Boolean(authoritativeLiveStamp) === Boolean(accepted.liveStamp)
            && (!authoritativeLiveStamp || sameTranscriptStamp(authoritativeLiveStamp, accepted.liveStamp ?? { size: -2, mtimeMs: -2 })) ? accepted : {
            committedCount: nextCommittedCount,
            ...(nextCommittedAnchor ? { committedAnchor: nextCommittedAnchor } : {}),
            ...(snapshot.committedRevision !== undefined ? { committedRevision: snapshot.committedRevision } : {}),
            ...(snapshot.historyRevision !== undefined ? { historyRevision: snapshot.historyRevision } : {}),
            totalLength,
            ...(nextLastRawAnchor ? { lastRawAnchor: nextLastRawAnchor } : {}),
            tailOffset: nextTailOffset,
            tailJson: nextTailJson,
            tailImmutable: nextTailImmutable,
            tailRawImmutable: nextTailRawImmutable,
            ...(nextDeps ? { deps: nextDeps } : {}),
            ...(nextCommittedDeps ? { committedDeps: nextCommittedDeps } : {}),
            ...(nextTurnDeps ? { turnDeps: nextTurnDeps } : {}),
            ...(authoritativeLiveStamp ? { liveStamp: authoritativeLiveStamp } : {}),
        });
        return store;
    }
    private async tryFastIndex(sessionId: string, signal?: AbortSignal): Promise<SourceEventIndex | undefined> {
        const port = this.port();
        if (!port.resolve) return undefined;
        const nativeId = this.identity(sessionId);
        if (this.reads.has(nativeId)) return undefined;
        this.fastReads.set(nativeId, (this.fastReads.get(nativeId) ?? 0) + 1);
        try {
            const mem = this.indexes.get(nativeId);
            if (mem?.disposed) {
                this.indexes.delete(nativeId);
                this.snapshots.delete(nativeId);
            } else if (mem && mem.session.status === 'idle') {
                const meta = mem.cached<AcpSourceMeta | null>('acp/source-meta');
                const memGraphCurrent = mem.cached<number>('acp/dependency-version') === ACP_DEPENDENCY_VERSION;
                if (memGraphCurrent && meta?.version === 5) {
                    const [stamp, found] = await Promise.all([
                        readLocalTranscriptStamp(this.engine, nativeId),
                        waitFor(port.resolve(nativeId), signal).catch(() => undefined),
                    ]);
                    if (mem.disposed || this.indexes.get(nativeId) !== mem) return undefined;
                    if (stamp && sameTranscriptStamp(meta.stamp, stamp)
                        && found && found.nativeId === nativeId
                        && !found.running && !(found.pendingRequests?.length) && found.diskAuthoritative !== false
                        && (found.committedRevision === undefined || meta.committedRevision === undefined || found.committedRevision === meta.committedRevision)
                        && (found.historyRevision === undefined || meta.historyRevision === undefined || found.historyRevision === meta.historyRevision)
                        && found.updatedAt <= mem.session.updatedAt) {
                        const resolvedSession = this.metadata(found);
                        const merged: SourceSession = {
                            ...resolvedSession,
                            connection: mem.session.connection?.state === 'online' ? mem.session.connection : resolvedSession.connection,
                            updatedAt: Math.max(resolvedSession.updatedAt, mem.session.updatedAt),
                            ...(mem.session.agent && !resolvedSession.agent ? { agent: mem.session.agent } : {}),
                        };
                        if (mem.sessionChanged(merged)) mem.edit(merged, () => {});
                        this.catalogById.set(nativeId, merged);
                        this.indexes.delete(nativeId);
                        this.indexes.set(nativeId, mem);
                        return mem;
                    }
                }
            }
            const sqlitePath = join(this.directory, 'history', `${createHash('sha256').update(nativeId).digest('hex')}.sqlite`);
            if (!existsSync(sqlitePath)) return undefined;
            const [stamp, found] = await Promise.all([
                readLocalTranscriptStamp(this.engine, nativeId),
                waitFor(port.resolve(nativeId), signal).catch(() => undefined),
            ]);
            if (!stamp || !found || found.nativeId !== nativeId || found.running || (found.pendingRequests?.length ?? 0) > 0 || found.diskAuthoritative === false) return undefined;
            const baseSession = this.metadata(found);
            let store = this.indexes.get(nativeId);
            if (store?.disposed) {
                this.indexes.delete(nativeId);
                this.snapshots.delete(nativeId);
                store = undefined;
            }
            if (!store) store = new SourceEventIndex(sqlitePath, baseSession);
            const graphCurrent = store.cached<number>('acp/dependency-version') === ACP_DEPENDENCY_VERSION;
            if (!graphCurrent) {
                if (this.indexes.get(nativeId) !== store) store.dispose();
                else {
                    this.indexes.delete(nativeId);
                    this.snapshots.delete(nativeId);
                    store.dispose();
                }
                return undefined;
            }
            const count = store.count;
            const meta = store.cached<AcpSourceMeta | null>('acp/source-meta');
            const exactMatch = meta?.version === 5
                && meta.entryCount === count
                && sameTranscriptStamp(meta.stamp, stamp)
                && (found.committedRevision === undefined || meta.committedRevision === undefined || found.committedRevision === meta.committedRevision)
                && (found.historyRevision === undefined || meta.historyRevision === undefined || found.historyRevision === meta.historyRevision)
                && baseSession.updatedAt <= store.session.updatedAt;
            this.indexes.delete(nativeId);
            this.indexes.set(nativeId, store);
            this.trimIndexes();
            if (!exactMatch) return undefined;
            const mergedSession: SourceSession = {
                ...baseSession,
                connection: store.session.connection?.state === 'online' ? store.session.connection : baseSession.connection,
                updatedAt: Math.max(baseSession.updatedAt, store.session.updatedAt),
                ...(store.session.agent && !baseSession.agent ? { agent: store.session.agent } : {}),
            };
            this.catalogById.set(nativeId, mergedSession);
            if (store.sessionChanged(mergedSession)) store.edit(mergedSession, () => {});
            return store;
        } finally {
            const remaining = (this.fastReads.get(nativeId) ?? 1) - 1;
            if (remaining > 0) this.fastReads.set(nativeId, remaining);
            else this.fastReads.delete(nativeId);
        }
    }
    async read(request: SourceReadRequest, signal?: AbortSignal) {
        const nativeId = this.identity(request.sessionId);
        const existing = this.indexes.get(nativeId);
        if (existing?.disposed) {
            this.indexes.delete(nativeId);
            this.snapshots.delete(nativeId);
        } else if (existing && !this.importing.has(nativeId) && existing.session.capabilities.send === (this.canCreate() && !this.readOnlySessions.has(nativeId))
            && (this.watchers.get(nativeId) ?? 0) > 0 && request.epoch !== undefined && request.epoch === existing.epoch
            && (request.before !== undefined || request.after !== undefined || request.around !== undefined)) {
            recordWideCardinality(existing.count);
            return existing.read(request);
        }
        const fast = await this.tryFastIndex(request.sessionId, signal);
        if (fast) {
            recordWideCardinality(fast.count);
            return fast.read(request);
        }
        return this.refresh(request.sessionId, signal, index => {
            recordWideCardinality(index.count);
            return index.read(request);
        });
    }
    async *changes(request: SourceChangesRequest, signal?: AbortSignal) {
        const lifetime = AbortSignal.any([this.lifetime.signal, ...(signal ? [signal] : [])]);
        const nativeId = this.identity(request.sessionId);
        const polling = new AbortController();
        const combined = AbortSignal.any([lifetime, polling.signal]);
        let wake = new AbortController();
        let debounce: ReturnType<typeof setTimeout> | undefined;
        const onChange = () => {
            clearTimeout(debounce);
            debounce = setTimeout(() => wake.abort(), 80);
        };
        let watcher: FSWatcher | undefined;
        let work: Promise<void> | undefined;
        let failure: unknown;
        try {
            this.watchers.set(nativeId, (this.watchers.get(nativeId) ?? 0) + 1);
            watcher = await watchLocalTranscript(this.engine, nativeId, combined, onChange);
            const index = (await this.tryFastIndex(request.sessionId, combined)) ?? await this.refresh(request.sessionId, combined, store => store);
            let waitingWhileIdle = false;
            work = (async () => {
                let transientFailures = 0;
                let unsealedPostTurnPolls = 0;
                const postTurnRetryDelaysMs = [250, 500, 1000, 2000];
                try {
                    while (!combined.aborted) {
                        // A notification during refresh stays latched for the next wait.
                        const tick = AbortSignal.any([combined, wake.signal]);
                        waitingWhileIdle = index.session.status !== 'running';
                        if (!waitingWhileIdle) {
                            unsealedPostTurnPolls = 0;
                        }
                        const unsealedIdleDelay = waitingWhileIdle
                            && watcher !== undefined
                            && unsealedPostTurnPolls < postTurnRetryDelaysMs.length
                            && index.cached<AcpSourceMeta | null>('acp/source-meta') === null
                            ? postTurnRetryDelaysMs[unsealedPostTurnPolls++]
                            : undefined;
                        const waitMs = transientFailures > 0
                            ? 120
                            : !waitingWhileIdle
                                ? 400
                                : unsealedIdleDelay !== undefined
                                    ? unsealedIdleDelay
                                    : watcher
                                        ? 15_000
                                        : 750;
                        try { await delay(waitMs, undefined, { signal: tick }); }
                        catch (error) { if (!tick.aborted) throw error; }
                        waitingWhileIdle = false;
                        if (combined.aborted) break;
                        wake = new AbortController();
                        try {
                            if (!(await this.tryFastIndex(request.sessionId, combined))) {
                                await this.refresh(request.sessionId, combined);
                            }
                            transientFailures = 0;
                        } catch (error) {
                            if (combined.aborted) break;
                            if (isWorkspaceUnavailableError(error)) throw error;
                            if (++transientFailures >= 12) throw error;
                        }
                    }
                } catch (error) { if (!combined.aborted) { failure = error; polling.abort(error); } }
            })();
            for await (const frame of index.changes(request, combined)) {
                // An admitted prompt can update the index before the native log is flushed.
                if (waitingWhileIdle && frame.session.status === 'running') wake.abort();
                yield frame;
            }
        } catch (error) { throw failure ?? error; }
        finally {
            polling.abort();
            watcher?.close();
            clearTimeout(debounce);
            await work;
            const remaining = this.watchers.get(nativeId)! - 1;
            if (remaining) this.watchers.set(nativeId, remaining); else this.watchers.delete(nativeId);
            this.trimIndexes();
        }
    }
    async operate(request: SourceOperation): Promise<SourceReceipt> {
        const nativeId = this.identity(request.sessionId);
        const assertWritable = (session: SourceSession | undefined) => {
            if (this.readOnlySessions.has(nativeId)) throw new SourceError('UNSUPPORTED', 'This conversation is read-only.', 'not-dispatched');
            if (session?.capabilities.imageDelivery === 'remote-path' && request.images?.length)
                throw new SourceError('INVALID_REQUEST', 'Upload images to the source before sending this prompt.', 'not-dispatched');
        };
        const writableSession = async () => {
            const session = this.catalogById.get(nativeId) ?? (this.port().resolve
                ? await this.resolve(request.sessionId).catch(portError)
                : (await this.list().catch(portError)).find(value => value.nativeId === nativeId));
            if (!session) throw new SourceError('INVALID_REQUEST', 'This conversation could not be found.', 'not-dispatched');
            assertWritable(session);
            return session;
        };
        assertWritable(this.catalogById.get(nativeId));
        if (request.kind === 'approve') {
            const port = this.port();
            if (!port.approve) throw new SourceError('UNSUPPORTED', 'This backend cannot answer approvals.');
            const { requestId, response } = request;
            let decision = request.decision;
            if (!decision && response && typeof response.action === 'string') {
                if (response.action === 'accept') decision = 'accept';
                else if (response.action === 'cancel') decision = 'cancel';
                else if (response.action === 'decline') decision = 'decline';
            }
            if (!requestId || !decision || !['accept', 'acceptForSession', 'decline', 'cancel'].includes(decision))
                throw new SourceError('INVALID_REQUEST', 'Select a pending request and a supported decision.');
            const resolvedDecision = decision;
            return this.operations.run(request, async () => {
                await writableSession();
                this.unsealSessionSnapshot(nativeId);
                await callPort(() => port.approve!(nativeId, requestId, resolvedDecision, this.lifetime.signal, response));
                this.catalogById.delete(nativeId);
                return { operationId: request.operationId, sessionId: request.sessionId, status: 'accepted', message: 'The native source accepted the decision.' };
            });
        }
        if (!['send', 'steer', 'cancel'].includes(request.kind))
            throw new SourceError('UNSUPPORTED', 'This backend does not support the requested operation.');
        if (!this.supportsImages && request.images?.length) throw new SourceError('UNSUPPORTED', 'This backend does not support image prompts.');
        const uploadsDir = join(this.directory, 'uploads');
        const content: Record<string, unknown>[] = [...(request.text ? [{ type: 'text', text: request.text }] : [])];
        if (request.images?.length) {
            await mkdir(uploadsDir, { recursive: true, mode: 0o700 });
            for (const image of request.images) {
                const rawBytes = Buffer.from(image.data, 'base64');
                if (rawBytes.length === 0 || rawBytes.length > 8 * 1024 * 1024)
                    throw new SourceError('INVALID_REQUEST', 'Invalid attachment identity or bytes.');
                const ext = image.mediaType === 'image/png' ? '.png'
                    : image.mediaType === 'image/jpeg' ? '.jpg'
                        : image.mediaType === 'image/webp' ? '.webp'
                            : image.mediaType === 'image/gif' ? '.gif' : '';
                const digest = createHash('sha256').update(rawBytes).digest('hex');
                const stagedPath = join(uploadsDir, `${digest}${ext}`);
                if (!existsSync(stagedPath)) {
                    await writeFileAtomic(stagedPath, rawBytes, { mode: 0o600 });
                }
                content.push({
                    type: 'image_ref',
                    attachmentId: `sha256:${digest}`,
                    path: stagedPath,
                    mimeType: image.mediaType,
                    bytes: rawBytes.length,
                });
            }
        }
        for (const receipt of request.files ?? []) {
            const stored = await storedCodexUpload(uploadsDir, request.sessionId, receipt);
            if (!stored) throw new SourceError('INVALID_REQUEST', 'This attachment receipt is unavailable on the selected source.');
            if (this.supportsImages && stored.image && stored.mimeType) {
                const fileStat = await stat(stored.path).catch(() => undefined);
                if (!fileStat?.isFile() || fileStat.size !== stored.bytes || fileStat.size > 8 * 1024 * 1024)
                    throw new SourceError('INVALID_REQUEST', 'The source attachment has changed or exceeds its limit.');
                content.push({
                    type: 'image_ref',
                    attachmentId: receipt,
                    path: stored.path,
                    mimeType: stored.mimeType,
                    bytes: stored.bytes,
                });
            } else content.push({ type: 'text', text: `Attached file ${JSON.stringify(stored.name)}: ${JSON.stringify(stored.path)}` });
        }
        const isPrompt = request.kind === 'send' || request.kind === 'steer';
        return this.operations.run(request, async () => {
            const session = await writableSession();
            const prompt = session.capabilities.imageDelivery === 'remote-path'
                ? content.map(block => block.type === 'image_ref' ? { type: 'text', text: block.path } : block)
                : content;
            this.unsealSessionSnapshot(nativeId);
            this.workspaceUnavailableUntil.delete(nativeId);
            const buildPromptArgs = (blocks: Record<string, unknown>[]) => ({
                requestId: request.operationId,
                content: blocks,
                ...(request.kind === 'steer' ? { steer: true, ...(request.turnId ? { expectedTurnId: request.turnId } : {}) } : {}),
            });
            const hasImageRef = isPrompt && prompt.some(block => block.type === 'image_ref');
            const retryablePreEnterCodes = new Set(['AGENT_BUSY', 'ACP_PASTE_ROLLED_BACK', 'ACP_TERMINAL_UNAVAILABLE']);
            const invokePort = async (attempt = 0): Promise<unknown> => {
                try {
                    return await this.port().call(
                        nativeId,
                        isPrompt ? 'session/prompt' : 'session/cancel',
                        isPrompt ? buildPromptArgs(prompt) : (request.turnId ? { turnId: request.turnId } : {}),
                        this.lifetime.signal,
                    );
                } catch (error) {
                    const rawCode = error && typeof error === 'object'
                        ? String((error as { code?: unknown }).code ?? '').replaceAll('-', '_').toUpperCase()
                        : '';
                    if (attempt === 0 && !this.lifetime.signal.aborted && retryablePreEnterCodes.has(rawCode)) {
                        await new Promise(resolve => setTimeout(resolve, 400));
                        if (!this.lifetime.signal.aborted) return invokePort(1);
                    }
                    if (isPrompt && session.capabilities.queueOwner === 'client') {
                        const message = terminalRejections.get(rawCode);
                        if (message) throw new SourceError('TARGET_UNAVAILABLE', message, 'not-dispatched', { cause: error });
                    }
                    if (hasImageRef && ['ATTACHMENT_ERROR', 'INVALID_PARAMS', 'INVALID_MESSAGE'].includes(rawCode)) {
                        const fallbackContent = await Promise.all(content.map(async block => {
                            if (block.type !== 'image_ref') return block;
                            const bytes = await readFile(String(block.path));
                            return {
                                type: 'image',
                                mediaType: String(block.mimeType),
                                data: bytes.toString('base64'),
                            };
                        }));
                        return await this.port().call(
                            nativeId,
                            'session/prompt',
                            buildPromptArgs(fallbackContent),
                            this.lifetime.signal,
                        );
                    }
                    throw error;
                }
            };
            // The terminal can finish before its first busy snapshot. Take the baseline
            // at admission, anchored to the last accepted DSH turn, never on steer.
            const index = this.indexes.get(nativeId);
            const tail = this.changesTracker && request.kind === 'send' && index && !index.disposed
                && !this.importing.has(nativeId) && index.session.status === 'idle'
                ? index.read({ sessionId: session.id, limit: 1 }) : undefined;
            const last = tail?.entries.at(-1)?.event;
            const next = last?.type === 'turn/end' ? last.data.turn + 1 : tail && !last && !tail.hasBefore ? 1 : undefined;
            const baseline = next === undefined ? undefined : this.changesTracker?.start(session, String(next));
            if (baseline) await baseline.ready().catch(() => this.changesTracker?.discard(session.id, String(next)));
            const result = await callPort(invokePort).catch((error: unknown) => {
                if (baseline && next !== undefined) this.changesTracker?.discard(session.id, String(next));
                throw error;
            });
            // Accepted means source admission, not turn completion. For cancel,
            // refresh before returning so idle state settles immediately; for
            // sends, a failed refresh cannot turn a confirmed send into a rejected draft.
            if (request.kind === 'cancel') await this.refresh(request.sessionId).catch(() => undefined);
            else void this.refresh(request.sessionId).catch(() => undefined);
            const queued = isPrompt && Boolean(result && typeof result === 'object' && (result as { queued?: boolean }).queued);
            return {
                operationId: request.operationId,
                sessionId: request.sessionId,
                status: 'accepted',
                message: 'The native source accepted this operation.',
                ...(queued ? { ownerAdmission: { localId: request.operationId, state: 'queued' as const } } : {}),
            };
        }, isPrompt ? () => this.reconcileSend(request) : undefined);
    }
    private async reconcileSend(request: SourceOperationId): Promise<SourceReceipt | undefined> {
        const observe = (index: SourceEventIndex) => {
            const seq = index.userMessageSequence(request.operationId);
            if (seq !== undefined) return { epoch: index.epoch, seq };
        };
        const nativeId = this.identity(request.sessionId);
        const index = !this.importing.has(nativeId) ? this.indexes.get(nativeId) : undefined;
        const observed = (index && observe(index)) ?? await this.refresh(request.sessionId, this.lifetime.signal, observe);
        if (observed) return { operationId: request.operationId, sessionId: request.sessionId, status: 'accepted',
            message: 'The native source accepted this operation.', observed };
    }
    receiptById(request: SourceOperationId, signal?: AbortSignal) {
        this.identity(request.sessionId);
        signal?.throwIfAborted();
        return this.operations.lookupById(request, () => this.reconcileSend(request));
    }
    receipt(request: SourceOperation) {
        this.identity(request.sessionId);
        return (request.kind === 'send' || request.kind === 'steer') ? this.operations.lookup(request, () => this.reconcileSend(request)) : this.operations.stored(request);
    }
    async upload(request: SourceUploadRequest, signal?: AbortSignal): Promise<FileUploadValue> {
        await this.resolve(request.sessionId, signal);
        if (!/^[0-9a-f-]{36}$/i.test(request.operationId) || request.data.length > Math.ceil(8 * 1024 * 1024 / 3) * 4)
            throw new SourceError('INVALID_REQUEST', 'Invalid attachment identity or bytes.');
        const bytes = Buffer.from(request.data, 'base64'), directory = join(this.directory, 'uploads');
        if (bytes.length > 8 * 1024 * 1024 || bytes.toString('base64') !== request.data)
            throw new SourceError('INVALID_REQUEST', 'Invalid attachment identity or bytes.');
        const mimeType = imageMimeType(bytes, request.name);
        const rawExt = extname(basename(request.name.replace(/\\/g, '/'))).toLowerCase();
        const safeExt = /^\.[a-z0-9]{1,10}$/.test(rawExt) ? rawExt : '';
        const path = join(directory, `${createHash('sha256').update(bytes).digest('hex')}${safeExt}`);
        await mkdir(directory, { recursive: true, mode: 0o700 });
        await writeFileAtomic(path, bytes, { mode: 0o600 });
        const value: FileUploadValue = { receiptId: request.operationId as FileUploadValue['receiptId'],
            file: { attachmentId: request.operationId as FileUploadValue['file']['attachmentId'], name: request.name, bytes: bytes.length } };
        await registerStoredCodexUpload(directory, request.operationId, { sessionId: request.sessionId, path,
            name: request.name, bytes: bytes.length, image: mimeType !== undefined, ...(mimeType ? { mimeType } : {}), value }, signal);
        return value;
    }
    /** Read existing session-owned upload receipt metadata for structured prompt submission. */
    async uploadInputs(sessionId: string, receiptIds: readonly string[], signal?: AbortSignal, _clientUserMessageId?: string): Promise<SourceUploadInput[]> {
        this.identity(sessionId);
        signal?.throwIfAborted();
        this.lifetime.signal.throwIfAborted();
        const directory = join(this.directory, 'uploads');
        const inputs: SourceUploadInput[] = [];
        for (const receipt of receiptIds) {
            signal?.throwIfAborted();
            const stored = await storedCodexUpload(directory, sessionId, receipt, signal);
            if (!stored) throw new SourceError('INVALID_REQUEST', 'This attachment receipt is unavailable on the selected source.');
            if (stored.image) {
                inputs.push({ type: 'localImage', path: stored.path });
            } else {
                inputs.push({ type: 'file', path: stored.path, name: stored.name });
            }
        }
        return inputs;
    }
    async readResource(request: SourceResourceRequest, signal?: AbortSignal): Promise<SourceResource> {
        const nativeId = this.identity(request.sessionId);
        if (!request.path.startsWith('attachment:')) throw new SourceError('INVALID_REQUEST', 'The requested native resource is not an attachment.');
        signal?.throwIfAborted();
        const value = await this.port().call(nativeId, 'session/attachment', { attachmentId: request.path.slice(11) }, this.lifetime.signal) as {
            data?: string; attachment?: SourceResource['attachment'] };
        if (typeof value.data !== 'string' || !value.attachment) throw new SourceError('HISTORY_UNAVAILABLE', 'The source image is unavailable.');
        return { encoding: 'base64', content: value.data, mimeType: value.attachment.mediaType, attachment: value.attachment };
    }
    async create(request: SourceCreateRequest, prepareWorktree?: () => Promise<string>) {
        if (request.sourceId !== this.id) throw new SourceError('INVALID_REQUEST', 'This creation belongs to another source.');
        const result = await this.creations.run(request, async () => {
            if (request.worktree && !prepareWorktree) throw new SourceError('UNSUPPORTED', 'Worktree creation requires the source workspace.');
            const cwd = request.worktree ? await prepareWorktree!() : request.cwd ?? this.config.cwd;
            if (!cwd || !isAbsolute(cwd)) throw new SourceError('INVALID_REQUEST', 'Select an existing source directory.', 'not-dispatched');
            const path = await realpath(cwd).catch(portError);
            if (!(await stat(path).catch(portError)).isDirectory()) throw new SourceError('INVALID_REQUEST', 'The source directory is unavailable.', 'not-dispatched');
            const created = await callPort(() => this.port().create(path, this.lifetime.signal, request.antigravityAccount));
            return { sourceId: this.id, operationId: request.operationId, status: 'accepted',
                message: 'The native source created the session.', session: this.metadata(created) };
        });
        return result.session ? { ...result, session: await this.resolve(result.session.id) } : result;
    }
    private async control(request: CodexCall, lookup: boolean, signal?: AbortSignal): Promise<CodexCallResult> {
        if (request.sourceId !== this.id) throw new SourceError('INVALID_REQUEST', 'The control belongs to another source.');
        const mode = Object.hasOwn(ACP_NATIVE_METHODS, request.method) ? ACP_NATIVE_METHODS[request.method] : undefined;
        if (!mode) throw new SourceError('UNSUPPORTED', 'This native method is not supported by the selected backend.');
        const portUnavailable = (await this.port().capabilities?.())?.unavailable;
        if (portUnavailable && Object.hasOwn(portUnavailable, request.method)) throw new SourceError('UNSUPPORTED', portUnavailable[request.method]!);
        const params = request.params ?? {}, rawNativeId = typeof params.sessionId === 'string' ? params.sessionId : params.threadId;
        if (mode === 'write' && request.operationId && typeof params.operationId === 'string' && params.operationId !== request.operationId) {
            throw new SourceError('INVALID_REQUEST', 'Conflicting operationId in native control parameters.', 'not-dispatched');
        }
        const isGlobal = ACP_GLOBAL_METHODS.has(request.method);
        if (typeof rawNativeId !== 'string' && !isGlobal) throw new SourceError('INVALID_REQUEST', 'A valid conversation ID is required.');
        const nativeId = typeof rawNativeId === 'string' ? rawNativeId : '';
        const id = nativeId ? sourceSessionId({ machineId: this.machineId, sourceId: this.id, engine: this.engine, nativeId }) : '';
        const execute = async (): Promise<CodexCallResult> => {
            if (nativeId && !this.catalogById.has(nativeId)) await this.resolve(id, signal).catch(portError);
            const result = await callPort(() => this.port().call(nativeId, request.method, {
                ...params,
                ...(nativeId ? { sessionId: nativeId } : {}),
                ...(request.operationId ? { operationId: request.operationId } : {}),
            }, this.lifetime.signal));
            const isMetadataOnlyWrite = [
                'session/selectModel',
                'thread/settings/update',
                'turn/settings/update',
                'thread/name/set',
            ].includes(request.method);
            if (nativeId && mode === 'write') {
                if (!isMetadataOnlyWrite) this.unsealSessionSnapshot(nativeId);
                this.workspaceUnavailableUntil.delete(nativeId);
                this.catalogById.delete(nativeId);
                if (request.method === 'thread/delete') {
                    const idx = this.indexes.get(nativeId);
                    if (idx) {
                        idx.dispose();
                        this.indexes.delete(nativeId);
                    }
                    this.snapshots.delete(nativeId);
                }
            }
            if (nativeId && isMetadataOnlyWrite) {
                const existingIndex = this.indexes.get(nativeId);
                const resolvePort = this.port().resolve;
                if (existingIndex && !existingIndex.disposed && resolvePort) {
                    void resolvePort(nativeId).then(metaSnap => {
                        if (!metaSnap || metaSnap.nativeId !== nativeId || existingIndex.disposed) return;
                        existingIndex.edit(this.metadata(metaSnap), () => {});
                    }).catch(() => undefined);
                } else {
                    void this.refresh(id).catch(() => undefined);
                }
            } else if (nativeId && [
                'thread/queue/start',
                'hhpi/queue/steer',
                'hhpi/queue/pause',
                'hhpi/queue/resume',
                'hhpi/queue/resolveUnverified',
                'turn/start',
                'turn/steer',
                'turn/interrupt',
                'review/start',
                'thread/shellCommand',
                'thread/revert',
                'thread/inject_items',
                'thread/compact/start',
                'rollout/compress',
            ].includes(request.method)) {
                void this.refresh(id).catch(() => undefined);
            }
            return {
                status: 'accepted',
                message: 'The native source confirmed this operation.',
                result,
            };
        };
        if (mode === 'read') return execute();
        if (!request.operationId) throw new SourceError('INVALID_REQUEST', 'Native control write requires a stable operation identity.');
        const identity = [this.id, request.operationId], payload = [request.method, params];
        const reconcileStart = request.method === 'thread/queue/start' && nativeId
            ? async (): Promise<CodexCallResult | undefined> => {
                const res = await this.port().call(nativeId, 'thread/queue/start', {
                    ...params,
                    sessionId: nativeId,
                    operationId: request.operationId,
                    lookupOnly: true,
                }, this.lifetime.signal).catch(() => undefined) as { found?: boolean; started?: boolean; deferred?: boolean; indeterminate?: boolean; preWriteRejected?: boolean; alreadyClaimed?: boolean; existingReceiptState?: string; reason?: string } | undefined;
                if (res?.found === true && res.started === true) {
                    return {
                        status: 'accepted',
                        message: 'The native source confirmed this operation.',
                        result: { started: true, ...(res.deferred ? { deferred: true } : {}), replayed: true },
                    };
                }
                if (res?.found === true && res.alreadyClaimed === true) {
                    return {
                        status: 'rejected',
                        message: '原消息已有源机收据记录，本次重复启动已拒绝，当前队列项不再处于排队状态，请刷新查看最新状态。',
                    };
                }
                if (res?.found === true && res.started === false && res.preWriteRejected === true && res.indeterminate !== true) {
                    return {
                        status: 'rejected',
                        message: res.reason === 'engine_not_ready'
                            ? '源机引擎尚未就绪，排队消息已保留，请刷新后重试。'
                            : '排队消息未被派发，已保留在队列中。',
                    };
                }
                return undefined;
            }
            : undefined;
        if (lookup) {
            return (reconcileStart
                ? await this.controls.lookup(identity, payload, validOutcome, reconcileStart, true)
                : await this.controls.stored(identity, payload, validOutcome))
                ?? { status: 'rejected', message: 'This operation has not been dispatched.' };
        }
        return this.controls.run(
            identity,
            payload,
            { status: 'indeterminate', message: 'The control operation may have been dispatched. Refresh the current source state before trying again.' },
            validOutcome,
            execute,
            reconcileStart ? { retry: () => false, reconcile: reconcileStart, allowRejectedReconcile: true } : undefined,
        );
    }
    async dispose() { this.lifetime.abort(); await this.portValue?.close(); for (const index of this.indexes.values()) index.dispose(); }
}
