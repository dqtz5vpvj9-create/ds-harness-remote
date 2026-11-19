import { imageMimeType } from '../shared/image-mime.ts';
/** Durable source contract around Remote's existing ACP execution and DSH projection. */
import { watch, type FSWatcher } from 'node:fs';
import { homedir } from 'node:os';
import { createHash } from 'node:crypto';
import { join, isAbsolute, dirname, relative, sep, basename } from 'node:path';
import { realpath, stat, readFile, mkdir, glob } from 'node:fs/promises';
import { writeFileAtomic } from '@deepseek-ai/dsh-atomic-write';
import type { FileUploadValue } from '@deepseek-ai/dsh-client-file-upload/types';
import { storedCodexUpload, registerStoredCodexUpload } from './codex-uploads.ts';
import { setTimeout as delay } from 'node:timers/promises';
import { sourceResumeContext, type SourceResumeContext } from '../workspace/source-navigation-api.ts';
import { sourceOnlineConnection } from '../shared/source-connectivity.ts';
import { SourceEventIndex, type EventInput } from './event-index.ts';
import { OperationLedger, CreationLedger, ReceiptLedger } from './operation-ledger.ts';
import { SourceError, waitFor } from './errors.ts';
import { parseSourceSessionId, sourceSessionId, type DirectAcpConfig, type SourceAdapter, type SourceSession,
    type SourceOperation, type SourceReceipt, type SourceCreateRequest, type SourceReadRequest, type SourceChangesRequest,
    type SourceUploadRequest, type SourceResourceRequest, type SourceResource } from './protocol.ts';
import type { CodexCall, CodexCallResult } from './codex-access.ts';

export interface AcpSourceSnapshot {
    nativeId: string; cwd: string; title: string; updatedAt: number; running: boolean;
    parentNativeId?: string | undefined; agentRole?: string | undefined;
    selection?: { provider: string; model: string; reasoningEffort?: string } | undefined;
    pendingRequests?: SourceSession['pendingRequests'];
    entries?: Array<{ type: 'event'; event: EventInput & { seq: number } }>;
}
export interface AcpSourcePort {
    resolve?(nativeId: string): Promise<AcpSourceSnapshot | undefined>;
    approve?(nativeId: string, requestId: string, decision: 'accept' | 'decline', signal: AbortSignal): Promise<void>;
    list(): Promise<AcpSourceSnapshot[]>;
    read(nativeId: string): Promise<AcpSourceSnapshot>;
    create(cwd: string, signal: AbortSignal): Promise<AcpSourceSnapshot>;
    call(nativeId: string, endpoint: string, args: Record<string, unknown>, signal: AbortSignal): Promise<unknown>;
    close(): Promise<void>;
}
const validOutcome = (value: unknown): value is CodexCallResult => !!value && typeof value === 'object'
    && 'status' in value && ['accepted', 'rejected', 'indeterminate'].includes(String(value.status))
    && 'message' in value && typeof value.message === 'string';

const unavailablePortCodes = new Set([
    'ANTIGRAVITY_UNAVAILABLE', 'ANTIGRAVITY_BINARY_UNAVAILABLE', 'CLAUDE_BINARY_UNAVAILABLE', 'CURSOR_UNAVAILABLE',
    'CURSOR_BINARY_UNAVAILABLE', 'RATE_LIMITED', 'ACP_PROCESS_LIMIT', 'ACP_WORKSPACE_UNAVAILABLE',
]);
const invalidPortCodes = new Set([
    'INVALID_MESSAGE', 'INVALID_PARAMS', 'INVALID_REQUEST', 'BAD_REQUEST', 'METHOD_NOT_ALLOWED', 'METHOD_NOT_SUPPORTED',
    'METHOD_NOT_FOUND', 'UNSUPPORTED', 'SESSION_MISMATCH', 'SESSION_NOT_FOUND', 'ENOENT', 'ENOTDIR', 'CURSOR_PATH_NOT_ALLOWED',
    'MODEL_UNAVAILABLE', 'ATTACHMENT_ERROR', 'PROMPT_IN_PROGRESS', 'ACP_SESSION_BUSY', 'ACP_SESSION_ARCHIVED', 'ACP_SESSION_NOT_LOADED',
]);
function portError(error: unknown): never {
    if (error instanceof SourceError || !(error instanceof Error)) throw error;
    const code = String((error as Error & { code?: string }).code ?? '').replaceAll('-', '_').toUpperCase();
    if (unavailablePortCodes.has(code)) throw new SourceError('TARGET_UNAVAILABLE', error.message, 'not-dispatched');
    const untyped = !code || code === 'INTERNAL' || code === 'HISTORY_UNAVAILABLE';
    const invalidInput = /not found|does not exist|no such (?:file|directory|pending permission)|invalid (?:model|request|argument|session|directory)|(?:directory|binary|executable|model|workspace|transcript|session) (?:is |was )?(?:invalid|unavailable)/i;
    if (invalidPortCodes.has(code) || untyped && invalidInput.test(error.message))
        throw new SourceError('INVALID_REQUEST', error.message, 'not-dispatched');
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
const serializedEvents = new WeakMap<object, string>();
const deepFrozen = new WeakSet<object>();
function immutableJson(value: unknown): boolean {
    if (!value || typeof value !== 'object') return true;
    if (deepFrozen.has(value)) return true;
    if (!Object.isFrozen(value) || !Object.values(value).every(immutableJson)) return false;
    deepFrozen.add(value);
    return true;
}
function eventJson(event: object): string {
    const cached = serializedEvents.get(event);
    if (cached !== undefined) return cached;
    const { seq: _seq, ...body } = event as Record<string, unknown>;
    const json = JSON.stringify(body);
    // Older source ports can reuse mutable input objects. Only cache a value
    // whose nested data cannot change behind the accepted fingerprint.
    if (immutableJson(event)) serializedEvents.set(event, json);
    return json;
}

function inside(root: string, path: string): boolean {
    const entry = relative(root, path);
    return entry !== '..' && !entry.startsWith('..' + sep) && !isAbsolute(entry);
}

async function watchLocalTranscript(engine: DirectAcpConfig['engine'], nativeId: string, signal: AbortSignal, wake: () => void): Promise<FSWatcher | undefined> {
    if (!/^[A-Za-z0-9_-]{1,256}$/.test(nativeId)) return;
    try {
        if (engine === 'claude') {
            const root = await realpath(join(homedir(), '.claude/projects'));
            const file = nativeId + '.jsonl';
            for await (const entry of glob([`*/${file}`, `*/*/subagents/${file}`], { cwd: root })) {
                const path = await realpath(join(root, entry));
                if (!inside(root, path) || !(await stat(path)).isFile()) continue;
                const watcher = watch(dirname(path), { signal, persistent: false }, (_event, changed) => {
                    if (!changed || changed === basename(path)) wake();
                });
                watcher.on('error', () => watcher.close());
                return watcher;
            }
            return;
        }
        const brain = await realpath(join(homedir(), '.gemini/antigravity-cli/brain'));
        const logs = await realpath(join(brain, nativeId, '.system_generated/logs'));
        if (!inside(brain, logs) || !(await stat(logs)).isDirectory() || signal.aborted) return;
        const watcher = watch(logs, { signal, persistent: false }, (_event, filename) => {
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
    // 3. Input Queue (8)
    'thread/queue/add': 'write',
    'thread/queue/list': 'read',
    'hhpi/queue/list': 'read',
    'thread/queue/update': 'write',
    'thread/queue/delete': 'write',
    'thread/queue/reorder': 'write',
    'thread/queue/start': 'write',
    'hhpi/queue/steer': 'write',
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
    // 8. Background Terminals & MCP Status (4)
    'mcpServerStatus/list': 'read',
    'thread/backgroundTerminals/list': 'read',
    'thread/backgroundTerminals/terminate': 'write',
    'thread/backgroundTerminals/clean': 'write',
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
    'skills/list',
    'plugin/installed',
    'hooks/list',
    'memory/status',
    'mcpServerStatus/list',
]);

export class DirectAcpAdapter implements SourceAdapter {
    readonly id: string;
    readonly machineId: string;
    readonly engine: DirectAcpConfig['engine'];
    readonly nativeAccess: NonNullable<SourceAdapter['nativeAccess']>;
    private readonly catalogById = new Map<string, SourceSession>();
    private readonly watchers = new Map<string, number>();
    private readonly indexes = new Map<string, SourceEventIndex>();
    // SQLite supplies the restart baseline. Keep accepted fingerprints in memory
    // so a refresh never decodes that baseline twice for an active session.
    private readonly snapshots = new Map<string, { json: string[]; immutable: Array<object | undefined>; deps?: DependencyCheckpoint }>();
    private readonly strippedImages = new WeakMap<object, SnapshotEntries[number]['event']>();
    private readonly reads = new Map<string, Promise<SourceEventIndex>>();
    private readonly lifetime = new AbortController();
    private readonly operations: OperationLedger;
    private readonly creations: CreationLedger;
    private readonly controls: ReceiptLedger<CodexCallResult>;
    private portValue: AcpSourcePort | undefined;

    constructor(private readonly config: DirectAcpConfig, private readonly directory: string,
        private readonly connect: () => AcpSourcePort, private readonly files: boolean) {
        this.engine = config.engine; this.id = config.id; this.machineId = config.machineId;
        this.operations = new OperationLedger(join(directory, 'operations'));
        this.creations = new CreationLedger(join(directory, 'creations'), JSON.stringify([this.machineId, this.id, this.engine]), [], true);
        this.controls = new ReceiptLedger(join(directory, 'controls'), undefined, true);
        this.nativeAccess = {
            capabilities: async () => ({ protocolVersion: 'remote-acp-v1', runtime: this.engine === 'claude' ? 'Claude' : 'Antigravity',
                methods: { ...ACP_NATIVE_METHODS }, unavailable: {} }),
            call: (request, lookup, signal) => this.control(request, lookup ?? false, signal),
            reply: async () => { throw new SourceError('UNSUPPORTED', 'This backend does not expose approval replies.'); },
            readEvents: () => { throw new SourceError('UNSUPPORTED', 'Use the source history subscription for this backend.'); },
        };
    }
    private port(): AcpSourcePort { this.lifetime.signal.throwIfAborted(); return this.portValue ??= this.connect(); }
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
        const session: SourceSession = { ...identity, id: sourceSessionId(identity), cwd: value.cwd, title,
            updatedAt: Number.isFinite(value.updatedAt) ? Math.trunc(value.updatedAt) : 0,
            status: value.pendingRequests?.length ? 'waiting' : value.running ? 'running' : 'idle',
            connection: sourceOnlineConnection(this.catalogById.get(value.nativeId)),
            activeTurnId: value.running ? value.nativeId : null,
            capabilities: { send: true, steer: true, cancel: true, approve: Boolean(this.port().approve), files: this.files, images: this.engine === 'antigravity' },
            pendingRequests: value.pendingRequests ?? [], agent: value.parentNativeId || value.agentRole ? {
                ...(value.selection ?? { provider: this.engine, model: '' }),
                ...(value.parentNativeId && { parentNativeId: value.parentNativeId }),
                ...(value.agentRole && { agentRole: value.agentRole }),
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
        if (cached) return cached;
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
    private trimIndexes(): void {
        for (const [id, index] of this.indexes) {
            if (this.indexes.size <= 24) break;
            if (this.watchers.has(id) || this.reads.has(id)) continue;
            index.dispose();
            this.indexes.delete(id);
            this.snapshots.delete(id);
        }
    }
    private refresh(sessionId: string, signal?: AbortSignal): Promise<void>;
    private refresh<T>(sessionId: string, signal: AbortSignal | undefined, use: (index: SourceEventIndex) => T): Promise<T>;
    private refresh<T>(sessionId: string, signal?: AbortSignal, use?: (index: SourceEventIndex) => T) {
        const nativeId = this.identity(sessionId);
        let work = this.reads.get(nativeId);
        if (!work) {
            work = this.refreshOnce(nativeId);
            this.reads.set(nativeId, work);
        }
        return waitFor(work.then(index => use?.(index)).finally(() => {
            if (this.reads.get(nativeId) === work) this.reads.delete(nativeId);
            this.trimIndexes();
        }), signal);
    }
    private async refreshOnce(nativeId: string): Promise<SourceEventIndex> {
        const snapshot = await this.port().read(nativeId);
        this.lifetime.signal.throwIfAborted();
        if (snapshot.nativeId !== nativeId || !Array.isArray(snapshot.entries))
            throw new SourceError('HISTORY_UNAVAILABLE', 'The backend did not return the requested complete history.');
        const session = this.metadata(snapshot);
        // Attachment bytes remain in the source attachment reader, never in a
        // history row whose page budget could otherwise hide the whole turn.
        const entries = snapshot.entries.map(entry => {
            const stripped = this.strippedImages.get(entry.event);
            if (stripped) return { type: entry.type, event: stripped };
            const data = entry.event.data as Record<string, unknown>;
            const body = entry.event.type === 'assistant/message' ? data.message as Record<string, unknown> : data;
            if (!Array.isArray(body?.content) || !body.content.some(part => part && typeof part === 'object' && part.type === 'image' && part.attachment && 'data' in part)) return entry;
            const event = structuredClone(entry.event), clonedData = event.data as Record<string, unknown>;
            const clonedBody = event.type === 'assistant/message' ? clonedData.message as Record<string, unknown> : clonedData;
            clonedBody.content = (clonedBody.content as Array<Record<string, unknown> | null>).map(part => {
                if (!part || typeof part !== 'object' || part.type !== 'image' || !part.attachment) return part;
                const { data: _bytes, ...reference } = part; return reference;
            });
            if (immutableJson(entry.event)) {
                this.strippedImages.set(entry.event, event);
                const { seq: _seq, ...body } = event as Record<string, unknown>;
                serializedEvents.set(event, JSON.stringify(body));
            }
            return { type: entry.type, event };
        });
        let index = this.indexes.get(nativeId);
        if (!index) {
            index = new SourceEventIndex(join(this.directory, 'history', `${createHash('sha256').update(nativeId).digest('hex')}.sqlite`), session);
        }
        this.indexes.delete(nativeId);
        this.indexes.set(nativeId, index);
        this.trimIndexes();
        const store = index;
        const accepted = this.snapshots.get(nativeId);
        const graphCurrent = store.cached<number>('acp/dependency-version') === 1;
        const legacySnapshot = !accepted ? store.cached<SnapshotEntries>('acp/snapshot') : undefined;
        const old = accepted?.json ?? (graphCurrent ? store.storedEventBodies() : legacySnapshot?.map(row => eventJson(row.event)) ?? []);
        let resetAt = 0;
        if (graphCurrent) {
            const end = Math.min(old.length, entries.length);
            while (resetAt < end) {
                const row = entries[resetAt]!;
                if (row.type !== 'event' || (row.event !== accepted?.immutable[resetAt] && old[resetAt] !== eventJson(row.event))) break;
                resetAt++;
            }
        }
        const previous = store.session;
        const metadataChanged = session.title !== previous.title || session.cwd !== previous.cwd
            || session.updatedAt !== previous.updatedAt || session.status !== previous.status
            || session.activeTurnId !== previous.activeTurnId || JSON.stringify(session.agent) !== JSON.stringify(previous.agent)
            || JSON.stringify(session.pendingRequests) !== JSON.stringify(previous.pendingRequests) || session.capabilities.approve !== previous.capabilities.approve;
        const unchanged = graphCurrent && resetAt === old.length && entries.length === old.length && !metadataChanged && legacySnapshot === undefined;
        // The existing projection owns DSH event conversion. Persist its accepted
        // snapshot atomically, preserving paging cursors across transcript revisions.
        let fingerprints = old;
        if (resetAt < old.length || resetAt < entries.length) {
            fingerprints = old.slice(0, resetAt);
            for (let i = resetAt; i < entries.length; i++) {
                const row = entries[i]!;
                if (row.type !== 'event' || !Number.isSafeInteger(row.event.seq)) throw new SourceError('HISTORY_UNAVAILABLE', 'Invalid native history entry.');
                fingerprints.push(eventJson(row.event));
            }
        }
        let nextDeps = accepted?.deps;
        if (!unchanged) store.edit(session, () => {
            if (legacySnapshot !== undefined) store.forget('acp/snapshot');
            // Approval and title changes can publish metadata without serializing the history again.
            if (graphCurrent && resetAt === old.length && resetAt === entries.length) return;
            if (entries.length < old.length) store.trimFrom(entries.length + 1);
            const canResumeDeps = accepted?.deps !== undefined && resetAt > 0 && resetAt === accepted.deps.length;
            const calls = canResumeDeps ? new Map(accepted!.deps!.calls) : new Map<string, string>();
            let turnStart = canResumeDeps ? accepted!.deps!.turnStart : undefined;
            let stepStart = canResumeDeps ? accepted!.deps!.stepStart : undefined;
            let stepMessage = canResumeDeps ? accepted!.deps!.stepMessage : undefined;
            for (let offset = canResumeDeps ? resetAt : 0; offset < entries.length; offset++) {
                const entry = entries[offset]!;
                const key = `acp:${offset}`, { seq: _seq, ...event } = entry.event;
                const data = event.data as Record<string, unknown>;
                if (event.type === 'turn/start') { turnStart = undefined; stepStart = undefined; stepMessage = undefined; }
                if (event.type === 'step/start') { stepStart = undefined; stepMessage = undefined; }
                const deps: string[] = [];
                if (turnStart) deps.push(turnStart);
                if (stepStart) deps.push(stepStart);
                if (stepMessage && (event.type === 'tool/call' || event.type === 'tool/result')) deps.push(stepMessage);
                const source = (data.message as Record<string, unknown> | undefined)?.source as Record<string, unknown> | undefined;
                const callId = typeof data.callId === 'string' ? data.callId : typeof source?.callId === 'string' ? source.callId : undefined;
                if (callId && calls.has(callId)) deps.push(calls.get(callId)!);
                if (offset >= resetAt) store.put(key, event, deps, offset + 1);
                if (event.type === 'turn/start') turnStart = key;
                if (event.type === 'step/start') stepStart = key;
                if (event.type === 'assistant/message') stepMessage = key;
                if (event.type === 'tool/call' && callId) calls.set(callId, key);
            }
            nextDeps = { length: entries.length, calls, turnStart, stepStart, stepMessage };
            store.cache('acp/dependency-version', 1);
        });
        this.snapshots.delete(nativeId);
        this.snapshots.set(nativeId, accepted && fingerprints === old && nextDeps === accepted.deps ? accepted : {
            json: fingerprints, immutable: entries.map(row => serializedEvents.has(row.event) ? row.event : undefined),
            ...(nextDeps ? { deps: nextDeps } : {}),
        });
        return store;
    }
    async read(request: SourceReadRequest, signal?: AbortSignal) {
        const nativeId = this.identity(request.sessionId);
        const existing = this.indexes.get(nativeId);
        if (existing && (this.watchers.get(nativeId) ?? 0) > 0 && request.epoch !== undefined && request.epoch === existing.epoch
            && (request.before !== undefined || request.after !== undefined || request.around !== undefined)) {
            return existing.read(request);
        }
        return this.refresh(request.sessionId, signal, index => index.read(request));
    }
    async *changes(request: SourceChangesRequest, signal?: AbortSignal) {
        const lifetime = AbortSignal.any([this.lifetime.signal, ...(signal ? [signal] : [])]);
        const nativeId = this.identity(request.sessionId);
        const polling = new AbortController();
        const combined = AbortSignal.any([lifetime, polling.signal]);
        let wake = new AbortController();
        let debounce: ReturnType<typeof setTimeout> | undefined;
        const onChange = () => {
            if (this.engine === 'claude') { wake.abort(); return; }
            clearTimeout(debounce);
            debounce = setTimeout(() => wake.abort(), 80);
        };
        this.watchers.set(nativeId, (this.watchers.get(nativeId) ?? 0) + 1);
        let watcher = await watchLocalTranscript(this.engine, nativeId, combined, onChange);
        let work: Promise<void> | undefined;
        let failure: unknown;
        try {
            const index = await this.refresh(request.sessionId, combined, store => store);
            let waitingWhileIdle = false;
            work = (async () => {
                let transientFailures = 0;
                try {
                    while (!combined.aborted) {
                        // A notification during refresh stays latched for the next wait.
                        const tick = AbortSignal.any([combined, wake.signal]);
                        waitingWhileIdle = index.session.status !== 'running';
                        try { await delay(transientFailures > 0 ? 120 : !waitingWhileIdle ? 400 : watcher ? 15_000 : 750, undefined, { signal: tick }); }
                        catch (error) { if (!tick.aborted) throw error; }
                        waitingWhileIdle = false;
                        if (combined.aborted) break;
                        wake = new AbortController();
                        try {
                            if (!watcher && this.engine === 'claude') watcher = await watchLocalTranscript(this.engine, nativeId, combined, onChange);
                            await this.refresh(request.sessionId, combined);
                            transientFailures = 0;
                        } catch (error) {
                            if (combined.aborted) break;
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
        if (request.kind === 'approve') {
            const port = this.port();
            if (!port.approve) throw new SourceError('UNSUPPORTED', 'This backend cannot answer approvals.');
            const { requestId, decision } = request;
            if (!requestId || (decision !== 'accept' && decision !== 'decline'))
                throw new SourceError('INVALID_REQUEST', 'Select a pending request and a single-use decision.');
            return this.operations.run(request, async () => {
                await callPort(() => port.approve!(nativeId, requestId, decision, this.lifetime.signal));
                this.catalogById.delete(nativeId);
                return { operationId: request.operationId, sessionId: request.sessionId, status: 'accepted', message: 'The native source accepted the decision.' };
            });
        }
        if (!['send', 'steer', 'cancel'].includes(request.kind))
            throw new SourceError('UNSUPPORTED', 'This backend does not support the requested operation.');
        if (this.engine === 'claude' && request.images?.length) throw new SourceError('UNSUPPORTED', 'Claude requires text prompts.');
        const content: Record<string, unknown>[] = [...(request.text ? [{ type: 'text', text: request.text }] : []),
            ...(request.images ?? []).map(image => ({ type: 'image', mediaType: image.mediaType, data: image.data }))];
        for (const receipt of request.files ?? []) {
            const stored = await storedCodexUpload(join(this.directory, 'uploads'), request.sessionId, receipt);
            if (!stored) throw new SourceError('INVALID_REQUEST', 'This attachment receipt is unavailable on the selected source.');
            if (this.engine === 'antigravity' && stored.image && stored.mimeType) {
                const bytes = await readFile(stored.path);
                if (bytes.length !== stored.bytes || bytes.length > 8 * 1024 * 1024) throw new SourceError('INVALID_REQUEST', 'The source attachment has changed or exceeds its limit.');
                content.push({ type: 'image', mediaType: stored.mimeType, data: bytes.toString('base64') });
            } else content.push({ type: 'text', text: `Attached file ${JSON.stringify(stored.name)}: ${JSON.stringify(stored.path)}` });
        }
        const isPrompt = request.kind === 'send' || request.kind === 'steer';
        return this.operations.run(request, async () => {
            if (isPrompt && !this.catalogById.has(nativeId)) {
                if (this.port().resolve) await this.resolve(request.sessionId).catch(portError);
                else if (!(await this.list().catch(portError)).some(session => session.nativeId === nativeId))
                    throw new SourceError('INVALID_REQUEST', 'The native session was not found.', 'not-dispatched');
            }
            const result = await callPort(() => this.port().call(nativeId, isPrompt ? 'session/prompt' : 'session/cancel',
                isPrompt ? { requestId: request.operationId, content, ...(request.kind === 'steer' ? { steer: true } : {}) } : {}, this.lifetime.signal));
            // Accepted means source admission, not turn completion. A failed
            // refresh cannot turn the confirmed send into a rejected draft.
            void this.refresh(request.sessionId).catch(() => undefined);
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
    private async reconcileSend(request: SourceOperation): Promise<SourceReceipt | undefined> {
        const observe = (index: SourceEventIndex) => {
            const seq = index.userMessageSequence(request.operationId);
            if (seq !== undefined) return { epoch: index.epoch, seq };
        };
        const index = this.indexes.get(this.identity(request.sessionId));
        const observed = (index && observe(index)) ?? await this.refresh(request.sessionId, this.lifetime.signal, observe);
        if (observed) return { operationId: request.operationId, sessionId: request.sessionId, status: 'accepted',
            message: 'The native source accepted this operation.', observed };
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
        const path = join(directory, createHash('sha256').update(bytes).digest('hex'));
        await mkdir(directory, { recursive: true, mode: 0o700 });
        await writeFileAtomic(path, bytes, { mode: 0o600 });
        const value: FileUploadValue = { receiptId: request.operationId as FileUploadValue['receiptId'],
            file: { attachmentId: request.operationId as FileUploadValue['file']['attachmentId'], name: request.name, bytes: bytes.length } };
        await registerStoredCodexUpload(directory, request.operationId, { sessionId: request.sessionId, path,
            name: request.name, bytes: bytes.length, image: mimeType !== undefined, ...(mimeType ? { mimeType } : {}), value }, signal);
        return value;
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
    async create(request: SourceCreateRequest) {
        if (request.sourceId !== this.id) throw new SourceError('INVALID_REQUEST', 'This creation belongs to another source.');
        const result = await this.creations.run(request, async () => {
            const cwd = request.cwd ?? this.config.cwd;
            if (!cwd || !isAbsolute(cwd)) throw new SourceError('INVALID_REQUEST', 'Select an existing source directory.', 'not-dispatched');
            const path = await realpath(cwd).catch(portError);
            if (!(await stat(path).catch(portError)).isDirectory()) throw new SourceError('INVALID_REQUEST', 'The source directory is unavailable.', 'not-dispatched');
            const created = await callPort(() => this.port().create(path, this.lifetime.signal));
            return { sourceId: this.id, operationId: request.operationId, status: 'accepted',
                message: 'The native source created the session.', session: this.metadata(created) };
        });
        return result.session ? { ...result, session: await this.resolve(result.session.id) } : result;
    }
    private async control(request: CodexCall, lookup: boolean, signal?: AbortSignal): Promise<CodexCallResult> {
        if (request.sourceId !== this.id) throw new SourceError('INVALID_REQUEST', 'The control belongs to another source.');
        const mode = Object.hasOwn(ACP_NATIVE_METHODS, request.method) ? ACP_NATIVE_METHODS[request.method] : undefined;
        if (!mode) throw new SourceError('UNSUPPORTED', 'This native method is not supported by the selected backend.');
        const params = request.params ?? {}, rawNativeId = typeof params.sessionId === 'string' ? params.sessionId : params.threadId;
        const isGlobal = ACP_GLOBAL_METHODS.has(request.method);
        if (typeof rawNativeId !== 'string' && !isGlobal) throw new SourceError('INVALID_REQUEST', 'An explicit native session identity is required.');
        const nativeId = typeof rawNativeId === 'string' ? rawNativeId : '';
        const id = nativeId ? sourceSessionId({ machineId: this.machineId, sourceId: this.id, engine: this.engine, nativeId }) : '';
        const execute = async (): Promise<CodexCallResult> => {
            if (nativeId && !this.catalogById.has(nativeId)) await this.resolve(id, signal).catch(portError);
            const result = await callPort(() => this.port().call(nativeId, request.method, {
                ...params,
                ...(nativeId ? { sessionId: nativeId } : {}),
            }, this.lifetime.signal));
            if (nativeId && [
                'session/selectModel',
                'thread/settings/update',
                'turn/settings/update',
                'thread/name/set',
                'thread/archive',
                'thread/unarchive',
                'thread/delete',
                'thread/metadata/update',
                'thread/compact/start',
                'rollout/compress',
                'thread/revert',
                'thread/inject_items',
            ].includes(request.method)) {
                this.catalogById.delete(nativeId);
            }
            if (nativeId && [
                'session/selectModel',
                'thread/settings/update',
                'turn/settings/update',
                'thread/name/set',
                'thread/queue/start',
                'hhpi/queue/steer',
                'turn/start',
                'turn/steer',
                'turn/interrupt',
                'review/start',
                'thread/shellCommand',
                'thread/revert',
                'thread/inject_items',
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
        if (lookup) return await this.controls.stored(identity, payload, validOutcome) ?? { status: 'rejected', message: 'This operation has not been dispatched.' };
        return this.controls.run(identity, payload, { status: 'indeterminate', message: 'The control operation may have been dispatched. Refresh the current source state before trying again.' }, validOutcome, execute);
    }
    async dispose() { this.lifetime.abort(); await this.portValue?.close(); for (const index of this.indexes.values()) index.dispose(); }
}
