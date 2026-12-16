/** Complete source-level native carrier. All execution and validation remain in Codex. */
import { join } from 'node:path';
import { CodexRpc, CodexRpcError, type NativeRequest } from './codex-rpc.ts';
import { ReceiptLedger } from './operation-ledger.ts';
import { SourceError, waitFor } from './errors.ts';
import { CodexQueueSteer } from './codex-queue-steer.ts';
import { QUEUED_STEER_METHOD, QUEUE_VIEW_METHOD } from './codex-access.ts';
import { codexMethods, codexUnavailable, type CodexMethod } from './codex-methods.ts';
import { isRecord, nativeText } from './codex-native.ts';
import type { CodexCall, CodexCallResult, CodexCapabilities, CodexEvents, CodexEventsRequest, CodexPendingRequest, CodexReply, CodexEvent } from './codex-access.ts';

type CodexGoalStatus = 'active' | 'paused' | 'blocked' | 'usageLimited' | 'budgetLimited' | 'complete';
const CODEX_GOAL_STATES = new Set<string>(['active', 'paused', 'blocked', 'usageLimited', 'budgetLimited', 'complete']);

function modelSelection(params: CodexCall['params']) {
    const threadId = typeof params?.threadId === 'string' ? params.threadId : nativeText(params?.sessionId);
    const model = nativeText(params?.model).trim();
    if (!threadId || !model) throw new SourceError('INVALID_REQUEST', 'A native thread and model are required.');
    const effort = typeof params?.reasoningEffort === 'string' ? params.reasoningEffort : nativeText(params?.effort);
    return { threadId, model, ...(effort ? { effort } : {}) };
}

export class CodexAccessBridge {
    private readonly ledger: ReceiptLedger<CodexCallResult>;
    /** Auxiliary read-through cache of native Codex goals; Codex App Server is the single source of truth. */
    private readonly goalCache = new Map<string, Record<string, unknown> | null>();
    private readonly queuedSteer: CodexQueueSteer | undefined;
    private readonly results = new Map<string, CodexCallResult>();
    private readonly pending = new Map<string, { request: NativeRequest; submitted: boolean }>();
    private events: CodexEvent[] = [];
    private bytes = 0;
    private sequence = 0;
    private readonly modelPages = new Map<string, { expires: number; value: Record<string, unknown> | null }>();
    private readonly modelFlights = new Map<string, Promise<Record<string, unknown> | null>>();
    private eventsReadAt = Date.now();
    private droppedThrough = 0;
    private readonly stops: Array<() => void>;
    constructor(private readonly sourceId: string, private readonly rpc: CodexRpc, directory: string,
        private readonly beforeWrite: (method: string, params: Record<string, unknown> | null) => Promise<Record<string, unknown> | void>,
        private readonly afterCall: (method: string, params: Record<string, unknown> | null, result: unknown) => void,
        private readonly replyThread: (request: NativeRequest, operationId: string, result: unknown) => Promise<CodexCallResult>,
        private readonly reconcileWrite?: (method: string, params: Record<string, unknown> | null) => Promise<CodexCallResult | undefined>,
        private readonly sourceRead?: (method: string, params: Record<string, unknown> | null, signal?: AbortSignal) => Promise<CodexCallResult | undefined>,
        private readonly queuePresentation?: (threadId: string, rows: unknown[]) => unknown[]) {
        this.ledger = new ReceiptLedger(join(directory, 'native-operations'));
        if (this.reconcileWrite) this.queuedSteer = new CodexQueueSteer(sourceId, directory,
            (request, lookup) => this.call(request, lookup, undefined, true),
            async params => (await this.reconcileWrite!('turn/steer', params))?.status === 'accepted');
        this.stops = [rpc.onNotification(value => {
            this.append(value.method, value.params);
            if (value.method === 'serverRequest/resolved') {
                for (const [id, pending] of this.pending) if (pending.request.id === value.params.requestId) this.pending.delete(id);
            }
            if (value.method === 'thread/goal/updated' && typeof value.params.threadId === 'string' && isRecord(value.params.goal)) {
                this.rememberGoal(value.params.threadId, value.params.goal);
            } else if (value.method === 'thread/goal/cleared' && typeof value.params.threadId === 'string') {
                this.rememberGoal(value.params.threadId, null);
            }
        }), rpc.onRequest(request => {
            const id = JSON.stringify([request.generation, typeof request.id, request.id]);
            this.pending.set(id, { request, submitted: false });
            this.append('$request', { requestId: id, method: request.method, params: request.params });
        }), rpc.onDisconnect(() => { this.pending.clear(); this.goalCache.clear(); this.events = []; this.bytes = 0; })];
    }
    private rememberGoal(threadId: string, goal: Record<string, unknown> | null): void {
        this.goalCache.delete(threadId);
        this.goalCache.set(threadId, goal);
        if (this.goalCache.size > 512) this.goalCache.delete(this.goalCache.keys().next().value!);
    }
    private append(method: string, params: Record<string, unknown>): void {
        const event = { sequence: ++this.sequence, generation: this.rpc.currentGeneration, method, params };
        // Normal chat consumes the existing source stream. Retain startup events and keep the window open while a native client is reading.
        if (Date.now() - this.eventsReadAt > 300_000) { this.droppedThrough = event.sequence; return; }
        this.events.push(event); this.bytes += JSON.stringify(event).length;
        while (this.events.length > 512 || this.bytes > 2 * 1024 * 1024) {
            const first = this.events.shift(); if (!first) break;
            this.bytes -= JSON.stringify(first).length; this.droppedThrough = first.sequence;
        }
    }
    async capabilities(signal?: AbortSignal): Promise<CodexCapabilities> {
        const initialized = await this.rpc.connect(signal);
        return {
            protocolVersion: '0.165.0',
            runtime: initialized.userAgent,
            syncTier: 'lifecycle-bridged',
            traits: {
                steer: 'in-step-inject',
                approval: 'interactive-bridge',
                externalSync: 'lease-coordinated',
                configApply: 'hot-apply',
                continuation: 'in-loop-continue',
            },
            methods: {
                ...codexMethods,
                'session/models': 'read',
                'session/selectModel': 'write',
                ...(this.queuedSteer ? { [QUEUED_STEER_METHOD]: 'write' as const, [QUEUE_VIEW_METHOD]: 'read' as const } : {}),
            },
            unavailable: codexUnavailable,
        };
    }
    readEvents(request: CodexEventsRequest): CodexEvents {
        this.assertSource(request.sourceId);
        this.eventsReadAt = Date.now();
        const generation = this.rpc.currentGeneration;
        const reset = request.generation !== generation || request.after === undefined || request.after < this.droppedThrough || request.after < (this.events[0]?.sequence ?? this.sequence + 1) - 1 || request.after > this.sequence;
        const pending: CodexPendingRequest[] = [...this.pending].map(([id, { request: native }]) => ({ id, method: native.method, params: native.params, generation: native.generation }));
        return { generation, cursor: this.sequence, reset, events: reset ? [] : this.events.filter(event => event.sequence > request.after!), pending };
    }
    private assertSource(sourceId: string): void {
        if (sourceId !== this.sourceId) throw new SourceError('INVALID_REQUEST', 'Native request belongs to another source.');
    }
    private mode(method: string): 'read' | 'write' {
        if (method === 'session/models') return 'read';
        if (method === 'session/selectModel') return 'write';
        if (method === QUEUED_STEER_METHOD && this.queuedSteer) return 'write';
        if (method === QUEUE_VIEW_METHOD && this.queuedSteer) return 'read';
        if (!Object.hasOwn(codexMethods, method)) throw new SourceError('UNSUPPORTED', 'This native method is not exposed by the pinned Codex carrier.');
        return codexMethods[method as CodexMethod];
    }
    private modelList(params: CodexCall['params'], signal?: AbortSignal) {
        signal?.throwIfAborted();
        const key = JSON.stringify(params ?? {});
        const cached = this.modelPages.get(key);
        if (cached && Date.now() < cached.expires) return Promise.resolve(cached.value);
        let flight = this.modelFlights.get(key);
        if (!flight) {
            flight = this.rpc.request<Record<string, unknown> | null>('model/list', params ?? {}, { write: false }).then(value => {
                this.modelPages.delete(key);
                this.modelPages.set(key, { value, expires: Date.now() + 60_000 });
                if (this.modelPages.size > 32) this.modelPages.delete(this.modelPages.keys().next().value!);
                return value;
            }).finally(() => { this.modelFlights.delete(key); });
            this.modelFlights.set(key, flight);
        }
        return waitFor(flight, signal);
    }
    private async sessionModels(params: CodexCall['params'], signal?: AbortSignal): Promise<CodexCallResult> {
        const threadId = nativeText(params?.threadId) || nativeText(params?.sessionId);
        const options = signal ? { signal } : {};
        const catalog = await this.modelList({}, signal);
        const rows: unknown[] = Array.isArray(catalog?.data) ? catalog.data : Array.isArray(catalog?.models) ? catalog.models : [];
        const models = rows.filter(isRecord).flatMap(row => {
            const id = nativeText(row.id) || nativeText(row.model);
            if (!id) return [];
            const efforts = (Array.isArray(row.supportedReasoningEfforts) ? row.supportedReasoningEfforts : []).flatMap((value: unknown) => {
                const effortId = nativeText(isRecord(value) ? value.reasoningEffort ?? value.id : value);
                if (!effortId) return [];
                const description = isRecord(value) ? nativeText(value.description) : '';
                const name = isRecord(value) ? nativeText(value.name) || effortId : effortId;
                return [{ id: effortId, name, ...(description ? { description } : {}) }];
            });
            const defaultEffort = nativeText(row.defaultReasoningEffort) || efforts[0]?.id;
            return [{ id, name: nativeText(row.displayName) || nativeText(row.name) || id,
                ...(defaultEffort && efforts.length ? { reasoning: { efforts, defaultEffort } } : {}) }];
        });
        const response = threadId ? await this.rpc.request<{ thread?: unknown }>('thread/read', { threadId, includeTurns: false }, options).catch(() => undefined) : undefined;
        signal?.throwIfAborted();
        const thread = isRecord(response?.thread) ? response.thread : undefined;
        const settings = isRecord(thread?.threadSettings) ? thread.threadSettings : undefined;
        const model = nativeText(thread?.model) || nativeText(settings?.model) || models[0]?.id || 'default';
        const reasoningEffort = nativeText(thread?.reasoningEffort) || nativeText(settings?.reasoningEffort) || nativeText(settings?.effort);
        return { status: 'accepted', message: 'Session models read.', result: {
            current: { provider: 'codex', model, ...(reasoningEffort ? { reasoningEffort } : {}) },
            routable: true,
            groups: [{ id: 'codex', name: 'Codex', models }],
            failures: [],
        } };
    }
    private valid(value: unknown): value is CodexCallResult {
        return !!value && typeof value === 'object' && 'status' in value && ['accepted', 'rejected', 'indeterminate'].includes(String(value.status)) && 'message' in value && typeof value.message === 'string';
    }
    private async write(operationId: string | undefined, payload: unknown, execute: () => Promise<CodexCallResult>, lookup = false, targetMethod?: string, distinguishAbsent = false, retainQueueIdentity = false): Promise<CodexCallResult> {
        if (!operationId) throw new SourceError('INVALID_REQUEST', 'Native writes require a stable operation identity.');
        const uncertain: CodexCallResult = { status: 'indeterminate', message: 'Native outcome is unknown. This operation will not be resent.' };
        const work = async (): Promise<CodexCallResult> => {
            const response = await execute();
            this.results.set(operationId, response);
            if (this.results.size > 512) this.results.delete(this.results.keys().next().value!);
            // Persist only target/delete/restore identity correlations and the chosen model. Native
            // tokens, configuration and response content stay outside this receipt.
            const result = response.result;
            const thread = result && typeof result === 'object' && 'thread' in result ? result.thread : undefined;
            const id = thread && typeof thread === 'object' && 'id' in thread ? thread.id : undefined;
            const queued = result && typeof result === 'object' && 'queuedSubmission' in result ? result.queuedSubmission : undefined;
            const selected = targetMethod === 'session/selectModel' && isRecord(result) ? result.selected : undefined;
            const target = response.status === 'accepted' && selected ? { selected }
                : response.status === 'accepted' && (targetMethod === 'thread/fork' || targetMethod === 'thread/start')
                && typeof id === 'string' && id.length > 0 ? { thread: { id } }
                : response.status === 'accepted' && targetMethod === 'thread/queue/delete' && result && typeof result === 'object'
                    && 'deleted' in result && typeof result.deleted === 'boolean' ? { deleted: result.deleted }
                    : response.status === 'accepted' && retainQueueIdentity && queued && typeof queued === 'object'
                        && 'id' in queued && typeof queued.id === 'string' && 'clientUserMessageId' in queued && typeof queued.clientUserMessageId === 'string'
                        ? { queuedSubmission: { id: queued.id, clientUserMessageId: queued.clientUserMessageId } } : undefined;
            return { status: response.status, message: response.status === 'accepted' ? 'Native request accepted.' : response.message,
                ...(target ? { result: target } : { resultUnavailable: true as const }) };
        };
        const reconcile = (targetMethod === 'thread/queue/add' || targetMethod === 'turn/steer') && this.reconcileWrite
            ? () => this.reconcileWrite!(targetMethod, (payload as [string, Record<string, unknown> | null])[1]) : undefined;
        const receipt = lookup
            ? await this.ledger.lookup([this.sourceId, operationId], payload, value => this.valid(value), reconcile)
            : await this.ledger.run([this.sourceId, operationId], payload, uncertain, value => this.valid(value), work, {
                retry: value => value.status === 'rejected' && value.retryable === true,
                reconcile: reconcile ?? (() => Promise.resolve(undefined)),
            });
        const current = this.results.get(operationId);
        return receipt ? current?.status === receipt.status ? current : receipt
            : distinguishAbsent ? { status: 'rejected', message: 'This native step has not been attempted.', result: { notAttempted: true } }
            : { status: 'indeterminate', message: 'No native operation receipt confirms this action. It will not be resent.' };
    }
    async call(request: CodexCall, lookup = false, signal?: AbortSignal, transferChild = false): Promise<CodexCallResult> {
        this.assertSource(request.sourceId);
        const mode = this.mode(request.method);
        if (request.method === QUEUE_VIEW_METHOD) {
            if (lookup || !this.queuedSteer || typeof request.params?.threadId !== 'string') throw new SourceError('INVALID_REQUEST', 'A source queue read requires its exact native thread.');
            const rows: unknown[] = [], cursors = new Set<string>();
            let cursor: string | null = null;
            do {
                signal?.throwIfAborted();
                const page = await this.call({ sourceId: this.sourceId, method: 'thread/queue/list', params: { threadId: request.params.threadId, cursor, limit: 100 } }, false, signal);
                const result = page.result;
                if (page.status !== 'accepted' || page.message === 'Archived thread queue is empty.') return page;
                if (!result || typeof result !== 'object' || !('data' in result) || !Array.isArray(result.data)) throw new SourceError('TARGET_UNAVAILABLE', 'The source queue could not be read.');
                rows.push(...this.queuePresentation?.(request.params.threadId, result.data) ?? result.data);
                cursor = 'nextCursor' in result && typeof result.nextCursor === 'string' && result.nextCursor ? result.nextCursor : null;
                if (cursor && (cursors.has(cursor) || cursors.size >= 1600)) throw new SourceError('TARGET_UNAVAILABLE', 'The queue view could not be completed. Nothing was changed.');
                if (cursor) cursors.add(cursor);
            } while (cursor);
            const projected = await this.queuedSteer.project(request.params.threadId, rows);
            return { status: 'accepted', message: 'Source queue read.', result: { data: this.queuePresentation?.(request.params.threadId, projected) ?? projected, nextCursor: null } };
        }
        if (request.method === QUEUED_STEER_METHOD) {
            if (!this.queuedSteer) throw new SourceError('UNSUPPORTED', 'This source has no queued-input transfer owner. Nothing was sent.');
            if (!lookup) await this.beforeWrite('turn/steer', request.params);
            return this.queuedSteer.run(request, lookup);
        }
        const selection = request.method === 'session/selectModel' ? modelSelection(request.params) : undefined;
        if (request.method === 'thread/goal/get') {
            if (lookup) throw new SourceError('INVALID_REQUEST', 'Read requests do not have write receipts.');
            const threadId = nativeText(request.params?.threadId) || nativeText(request.params?.sessionId);
            if (!threadId) throw new SourceError('INVALID_REQUEST', 'A native thread is required.');
            const nativeRes = await this.rpc.request<{ goal?: Record<string, unknown> | null }>(
                'thread/goal/get',
                { threadId },
                { write: false, ...(signal ? { signal } : {}) },
            );
            const goal = isRecord(nativeRes?.goal) ? nativeRes.goal : null;
            this.rememberGoal(threadId, goal);
            return { status: 'accepted', message: 'Goal read.', result: { goal } };
        }
        const execute = async (): Promise<CodexCallResult> => {
            try {
                if (request.method === 'session/models') return await this.sessionModels(request.params, signal);
                if (request.method === 'thread/goal/set') {
                    const threadId = nativeText(request.params?.threadId) || nativeText(request.params?.sessionId);
                    const objective = nativeText(request.params?.objective).trim();
                    const requestedStatus = nativeText(request.params?.status);
                    if (!threadId || (!objective && !requestedStatus)) {
                        throw new SourceError('INVALID_REQUEST', 'A native thread and goal objective or status are required.');
                    }
                    const rawBudget = request.params?.tokenBudget;
                    const tokenBudget = rawBudget === undefined ? undefined : rawBudget === null ? null : Number(rawBudget);
                    if (tokenBudget !== undefined && tokenBudget !== null && (!Number.isSafeInteger(tokenBudget) || tokenBudget <= 0)) {
                        throw new SourceError('INVALID_REQUEST', 'Token budget must be a positive integer or null.');
                    }
                    const status: CodexGoalStatus | undefined = requestedStatus && CODEX_GOAL_STATES.has(requestedStatus)
                        ? (requestedStatus as CodexGoalStatus)
                        : undefined;
                    const origin = request.params?.origin === 'automatic' ? 'automatic' : 'user';
                    const nativeParams: Record<string, unknown> = {
                        threadId,
                        origin,
                        ...(objective ? { objective } : {}),
                        ...(tokenBudget !== undefined ? { tokenBudget } : {}),
                        ...(status ? { status } : {}),
                    };
                    const patched = (await this.beforeWrite('thread/goal/set', nativeParams)) ?? nativeParams;
                    const nativeRes = await this.rpc.request<{ goal?: Record<string, unknown> | null }>(
                        'thread/goal/set',
                        patched,
                        { write: true, ...(signal ? { signal } : {}) },
                    );
                    const goal = isRecord(nativeRes?.goal) ? nativeRes.goal : null;
                    this.rememberGoal(threadId, goal);
                    this.afterCall(request.method, request.params, { goal });
                    return { status: 'accepted', message: 'Goal updated.', result: { goal } };
                }
                if (request.method === 'thread/goal/clear') {
                    const threadId = nativeText(request.params?.threadId) || nativeText(request.params?.sessionId);
                    if (!threadId) throw new SourceError('INVALID_REQUEST', 'A native thread is required.');
                    const origin = request.params?.origin === 'automatic' ? 'automatic' : 'user';
                    const nativeParams = { threadId, origin };
                    const patched = (await this.beforeWrite('thread/goal/clear', nativeParams)) ?? nativeParams;
                    const nativeRes = await this.rpc.request<{ cleared?: boolean }>(
                        'thread/goal/clear',
                        patched,
                        { write: true, ...(signal ? { signal } : {}) },
                    );
                    this.rememberGoal(threadId, null);
                    this.afterCall(request.method, request.params, { goal: null });
                    return { status: 'accepted', message: 'Goal cleared.', result: { goal: null, cleared: nativeRes?.cleared ?? true } };
                }
                if (selection) {
                    const patched = (await this.beforeWrite('thread/settings/update', selection)) ?? selection;
                    const nativeRes = await this.rpc.request<{ thread?: unknown }>('thread/settings/update', patched, { write: true });
                    this.afterCall('thread/settings/update', patched, nativeRes);
                    const { model, effort } = selection;
                    return { status: 'accepted', message: 'Model selection updated.', result: {
                        selected: { provider: 'codex', model, ...(effort ? { reasoningEffort: effort } : {}) }, thread: nativeRes?.thread,
                    } };
                }
                // Restoring a definitely rejected transfer never resumes another owner.
                const dispatchParams = mode === 'write' ? await this.beforeWrite(transferChild && request.method === 'thread/queue/add' ? 'turn/steer' : request.method, request.params) ?? request.params : request.params;
                if (mode === 'read') {
                    const source = await this.sourceRead?.(request.method, request.params, signal);
                    if (source !== undefined) return source;
                }
                let result = request.method === 'model/list'
                    ? await this.modelList(request.params, signal) : await this.rpc.request(request.method, dispatchParams, { write: mode === 'write', ...(signal ? { signal } : {}) });
                if (transferChild && request.method === 'thread/queue/list' && request.params && typeof request.params.threadId === 'string'
                    && result && typeof result === 'object' && 'data' in result && Array.isArray(result.data) && this.queuePresentation)
                    result = { ...result, data: this.queuePresentation(request.params.threadId, result.data) };
                this.afterCall(request.method, request.params, result);
                return { status: 'accepted', message: 'Native request accepted.', result };
            } catch (error) {
                if ((request.method === 'thread/delete' || request.method === 'thread/archive') && error instanceof CodexRpcError && /\b(?:no rollout found|not materialized yet|thread not found)\b/i.test(error.message)) {
                    this.afterCall(request.method, request.params, {});
                    return { status: 'accepted', message: 'Native request accepted.', result: {} };
                }
                if (request.method === 'thread/queue/list' && error instanceof CodexRpcError && /\b(?:is archived|no rollout found|not materialized yet|thread not found)\b/i.test(error.message)) {
                    return { status: 'accepted', message: 'Archived thread queue is empty.', result: { data: [], nextCursor: null } };
                }
                if (request.method === 'thread/backgroundTerminals/list' && error instanceof CodexRpcError && /\b(?:thread not found|thread not loaded|is archived|no rollout found|not materialized yet)\b/i.test(error.message)) {
                    return { status: 'accepted', message: 'Unloaded thread has no active background terminals.', result: { data: [], nextCursor: null } };
                }
                if (error instanceof CodexRpcError) return { status: 'rejected', message: error.message, error: { code: error.code, message: error.message, ...(error.data === undefined ? {} : { data: error.data }) } };
                throw error;
            }
        };
        if (mode === 'read') {
            if (lookup) throw new SourceError('INVALID_REQUEST', 'Read requests do not have write receipts.');
            return execute();
        }
        const write = () => this.write(request.operationId, [request.method, request.params], execute, lookup, request.method, transferChild && lookup,
            transferChild && request.method === 'thread/queue/add');
        return !lookup && !transferChild && this.queuedSteer && ['thread/queue/update', 'thread/queue/delete', 'thread/queue/start'].includes(request.method)
            ? this.queuedSteer.mutate(request, write) : write();
    }
    async reply(reply: CodexReply): Promise<CodexCallResult> {
        this.assertSource(reply.sourceId);
        return this.write(reply.operationId, ['$reply', reply.requestId, reply.result], async () => {
            const pending = this.pending.get(reply.requestId);
            if (!pending || pending.request.generation !== this.rpc.currentGeneration || pending.submitted) throw new SourceError('INVALID_REQUEST', 'The native request is no longer answerable.');
            pending.submitted = true;
            if (typeof pending.request.params.threadId === 'string') return this.replyThread(pending.request, reply.operationId, reply.result);
            await this.rpc.respond(pending.request, reply.result);
            this.pending.delete(reply.requestId);
            return { status: 'accepted', message: 'Native response delivered; execution remains owned by Codex.' };
        });
    }
    dispose(): void { for (const stop of this.stops) stop(); this.pending.clear(); this.results.clear(); this.events = []; }
}
