import type { NativeTurnChanges } from './turn-changes.ts';
import type { SourceUploadRequest } from './protocol.ts';
/** Source registry and exact-scope router. Authentication remains with the official DSH carrier. */
import { describeSourceError, SourceAccessDenied, SourceError, waitFor } from './errors.ts';
import { getCodexReadDiagnostic } from './codex-adapter.ts';
import { activeWideScope, createWideScope, finalizeWideScope, recordWideCardinality, runWithWideScope } from './wide-trace.ts';
import { SourceRegistry } from './source-registry.ts';
import type { CodexCall, CodexEventsRequest, CodexReply } from './codex-access.ts';
import { sourceOffline } from '../shared/source-connectivity.ts';
import { SourceWorkspaceRegistry, type SourceWorkspaceRegistration } from '../workspace/source-services.ts';
import type { WorkspaceAccess, WorkspaceAction, WorkspaceServices } from '../workspace/service-types.ts';
import type { WorkspaceTarget } from '../workbench-types.ts';
import type { SourceUploadInput, SourceUploadInputsProvider } from '../workspace/source-api.ts';
import type { SourceDirectoryRequest, SourceDirectoryListing } from '../workspace/source-api.ts';
import type { NotificationCursor, SourceAttentionBatch, SourceAttentionFeed, SourceAttentionSourceBatch, SourceAttentionSourceFeed } from '../workspace/notification-events.ts';
import { sourcePositionRequest, sourcePositionResult, sourceResumeRequest, sourceResumeContext, type SourceResumeRequest, type SourceResumeContext, type SourcePositionRequest, type SourcePositionResult } from '../workspace/source-navigation-api.ts';
import { parseSourceSessionId, sourceSessionId, type SourceAdapter, type SourceCatalog, type SourceCatalogDelta, type SourceCatalogDeltaRequest, type SourceCatalogSourceEntry, type SourceChanges, type SourceChangesRequest,
    type SourceCreateRequest, type SourceCreationReceipt, type SourceOperation, type SourceOperationId, type SourcePage, type SourceReadRequest,
    type SourceReceipt, type SourceResource, type SourceResourceRequest, catalogCreatedAt, type SourceSession } from './protocol.ts';

export type SourcePermission = { kind: 'source'; id: string } | { kind: 'session'; id: string };
export type SourceAccess = (resource: SourcePermission) => boolean;
/** In-process diagnostics for trusted hosts. Error text can contain source data. */
export interface SourceGatewayTraceEvent {
    method: string;
    sourceId?: string;
    sessionId?: string;
    nativeMethod?: string;
    durationMs: number;
    ok: boolean;
    code?: string;
    errorMessage?: string;
    cause?: string;
    detail?: Record<string, unknown>;
}
type TraceMeta = Pick<SourceGatewayTraceEvent, 'method' | 'sourceId' | 'sessionId' | 'nativeMethod'> & {
    outlier?: boolean | undefined;
    detail?: () => Record<string, unknown> | undefined;
};
type TraceSink = (event: SourceGatewayTraceEvent) => void;
interface CatalogOptions { turnChanges?: NativeTurnChanges | undefined; initialWaitMs?: number; sourceTimeoutMs?: number; refreshMs?: number; onTrace?: TraceSink }
function safeErrorCode(error: unknown, fallback = 'CATALOG_REFRESH_FAILED'): string {
    if (error instanceof SourceError) return error.code;
    if (error && typeof error === 'object') {
        try {
            const { code } = error as { code?: unknown };
            if (typeof code === 'string' && /^[A-Za-z0-9._:-]{1,120}$/.test(code)) return code;
        } catch { /* An error with an unreadable code still has a fallback. */ }
    }
    return fallback;
}
const MAX_CATALOG_DELTA_RING = 128;
const sessionWireCache = new WeakMap<SourceSession, string>();
function sessionWireJson(session: SourceSession): string {
    let cached = sessionWireCache.get(session);
    if (cached === undefined) {
        cached = JSON.stringify(session);
        sessionWireCache.set(session, cached);
    }
    return cached;
}
interface CatalogSnapshotCache {
    stateVersion: number;
    revision: number;
    sessions: SourceSession[];
    byId: Map<string, { session: SourceSession; json: string }>;
}
interface CatalogDeltaEntry {
    revision: number;
    upserted: SourceSession[];
    removedIds: string[];
}
export class SourceGateway {
    private readonly adapters = new Map<string, SourceAdapter>();
    private readonly registry = new SourceRegistry();
    private readonly lifetime = new AbortController();
    private readonly workspaces = new SourceWorkspaceRegistry(this.lifetime.signal);
    private readonly traceSinks = new Set<TraceSink>();
    private stateVersion = 1;
    private catalogRevision = 0;
    private snapshotCache: CatalogSnapshotCache | undefined;
    private readonly deltaRing: CatalogDeltaEntry[] = [];
    private disposed = false;
    constructor(adapters: readonly SourceAdapter[], private readonly catalogOptions: CatalogOptions = {}) {
        for (const adapter of adapters) {
            if (this.adapters.has(adapter.id)) throw new Error('HHPI source IDs must be unique on one Host');
            this.adapters.set(adapter.id, adapter);
        }
        if (catalogOptions.onTrace) this.setTraceSink(catalogOptions.onTrace);
    }
    setTraceSink(listener: TraceSink): () => void {
        const subscription: TraceSink = event => listener(event);
        this.traceSinks.add(subscription);
        return () => { this.traceSinks.delete(subscription); };
    }
    private emitTrace(meta: TraceMeta, startedAt: number, failure?: { error: unknown }, signal?: AbortSignal): void {
        if (!this.traceSinks.size) return;
        const aborted = failure !== undefined && (Boolean(signal?.aborted)
            || (failure.error instanceof DOMException && failure.error.name === 'AbortError')
            || (failure.error instanceof Error && (failure.error.name === 'AbortError' || failure.error.message === 'Remote stream socket closed')));
        const optionalUnsupported = failure !== undefined
            && (meta.method === 'attentionEvents' || meta.method === 'notificationEvents')
            && failure.error instanceof SourceError && failure.error.code === 'UNSUPPORTED';
        const absentHistory = (meta.method === 'read' || meta.method === 'resolve' || (meta.method === 'nativeCall' && meta.nativeMethod === 'hhpi/queue/list'))
            && failure?.error instanceof SourceError
            && failure.error.code === 'HISTORY_UNAVAILABLE'
            && (failure.error.message === 'The native conversation is unavailable.' || failure.error.message === 'The native owner removed this thread.');
        const streamError = meta.method === 'changes' && failure ? describeSourceError(failure.error) : undefined;
        const closedStream = streamError && (streamError.message === 'Remote stream socket closed'
            || streamError.message === 'INTERNAL_ERROR: Remote stream socket closed'
            || streamError.cause instanceof Error && streamError.cause.message === 'Remote stream socket closed');
        if (aborted || optionalUnsupported || absentHistory || closedStream) return;
        const { detail: resolveDetail, outlier, ...baseMeta } = meta;
        const durationMs = performance.now() - startedAt;
        const event: SourceGatewayTraceEvent = { ...baseMeta, durationMs, ok: failure === undefined };
        if (resolveDetail && (outlier || failure !== undefined)) {
            try {
                const detail = resolveDetail();
                if (detail) event.detail = detail;
            } catch { /* Diagnostics never break tracing. */ }
        }
        if (event.sourceId === undefined && event.sessionId !== undefined) {
            try { event.sourceId = parseSourceSessionId(event.sessionId).sourceId; } catch { /* Request validation owns the error. */ }
        }
        if (failure) {
            const { error } = failure;
            const details = describeSourceError(error);
            event.code = safeErrorCode(error, meta.method === 'refreshCatalog' ? 'CATALOG_REFRESH_FAILED' : 'INTERNAL_ERROR');
            event.errorMessage = details.message;
            if (error instanceof Error && details.cause !== undefined) {
                const cause = describeSourceError(details.cause);
                event.cause = `${cause.name ? `${cause.name}: ` : ''}${cause.code ? `[${cause.code}] ` : ''}${cause.message}`.slice(0, 512);
            }
        }
        for (const sink of [...this.traceSinks]) {
            try {
                const result = sink({ ...event });
                if (result !== undefined) void Promise.resolve(result).catch(() => undefined);
            } catch { /* Tracing cannot change the request result. */ }
        }
    }
    private async traced<T>(meta: TraceMeta, work: () => Promise<T>, signal?: AbortSignal): Promise<T> {
        const startedAt = performance.now();
        const outerScope = activeWideScope();
        const scope = outerScope ?? createWideScope(`gateway:${meta.method}`);
        const invoke = async (): Promise<T> => {
            try {
                const result = await work();
                const wide = !outerScope ? finalizeWideScope(scope) : undefined;
                const isOutlier = Boolean(wide?.timing.outlier);
                const enrichedMeta: TraceMeta = wide && isOutlier
                    ? { ...meta, outlier: true, detail: () => ({ ...(meta.detail?.() ?? {}), wide: wide.timing, attribution: wide.attribution }) }
                    : meta;
                this.emitTrace(enrichedMeta, startedAt, undefined, signal);
                return result;
            } catch (error) {
                this.emitTrace(meta, startedAt, { error }, signal);
                throw error;
            }
        };
        return outerScope ? invoke() : runWithWideScope(scope, invoke);
    }
    private async *tracedStream<T>(meta: TraceMeta, work: () => AsyncIterable<T>, signal?: AbortSignal): AsyncIterable<T> {
        const startedAt = performance.now();
        let failure: { error: unknown } | undefined;
        try { yield* work(); }
        catch (error) { failure = { error }; throw error; }
        finally { this.emitTrace(meta, startedAt, failure, signal); }
    }
    private assertLive(): void { if (this.disposed) throw new SourceError('DISPOSED', 'The source gateway is closed.'); }
    private assertAllowed(access: SourceAccess, resource: SourcePermission): void {
        if (!access(resource)) throw new SourceAccessDenied();
    }
    private adapterFor(sessionId: string, access: SourceAccess): SourceAdapter {
        this.assertLive();
        let identity;
        try { identity = parseSourceSessionId(sessionId); } catch { throw new SourceError('INVALID_REQUEST', 'The source session identity is invalid.'); }
        this.assertAllowed(access, { kind: 'session', id: sessionId });
        const adapter = this.adapters.get(identity.sourceId);
        if (!adapter || adapter.machineId !== identity.machineId || adapter.engine !== identity.engine) throw new SourceError('TARGET_UNAVAILABLE', 'No registered source owns this session identity.');
        return adapter;
    }
    private checkSession(adapter: SourceAdapter, session: SourceSession, expected?: string): void {
        if (session.id !== sourceSessionId(session) || expected !== undefined && session.id !== expected
            || session.sourceId !== adapter.id || session.machineId !== adapter.machineId || session.engine !== adapter.engine) {
            throw new SourceError('INVALID_REQUEST', 'A source response crossed its registered session scope.');
        }
    }
    private refreshCatalog(adapter: SourceAdapter): Promise<void> {
        const state = this.registry.entry(adapter.id);
        if (state.pending) return state.pending;
        if (state.nextRefresh > Date.now()) return Promise.resolve();
        const deadline = new AbortController();
        const timer = setTimeout(() => deadline.abort(new SourceError('TARGET_UNAVAILABLE', 'The source catalog is still unavailable.')), this.catalogOptions.sourceTimeoutMs ?? 30_000);
        timer.unref();
        const signal = AbortSignal.any([this.lifetime.signal, deadline.signal]);
        const work = Promise.resolve().then(() => this.traced({ method: 'refreshCatalog', sourceId: adapter.id }, async () => {
            signal.throwIfAborted();
            const sessions = await waitFor(adapter.list(signal), signal);
            signal.throwIfAborted();
            for (const session of sessions) this.checkSession(adapter, session);
            state.sessions = sessions;
            state.online = true;
            delete state.error;
            delete state.lastErrorCode;
            delete state.lastErrorMessage;
            this.stateVersion++;
        })).catch((error: unknown) => {
            if (this.disposed) return;
            const code = safeErrorCode(error);
            state.lastErrorCode = code;
            state.lastErrorMessage = error instanceof Error ? error.message.slice(0, 1024) : String(error).slice(0, 1024);
            const hasActiveSession = state.online === true && (state.sessions ?? []).some(s => s.status === 'running' || s.status === 'waiting');
            const isTransientRefreshTimeout = code === 'TARGET_UNAVAILABLE' || code === 'HISTORY_INCOMPLETE' || code === 'CATALOG_REFRESH_FAILED';
            if (hasActiveSession && isTransientRefreshTimeout
                && !(error instanceof SourceError && (error.code === 'UNSUPPORTED' || error.code === 'INVALID_REQUEST'))) {
                this.stateVersion++;
                return;
            }
            state.online = false;
            if (error instanceof SourceError && error.code === 'UNSUPPORTED') delete state.sessions;
            if (error instanceof SourceError && error.code === 'INVALID_REQUEST') {
                delete state.sessions;
                state.error = error;
            } else delete state.error;
            const known = state.sessions;
            if (known) state.sessions = known.map(session => sourceOffline(session));
            this.stateVersion++;
        }).finally(() => {
            clearTimeout(timer);
            if (state.pending === work) { delete state.pending; state.nextRefresh = Date.now() + (this.catalogOptions.refreshMs ?? 0); }
        });
        state.pending = work;
        return work;
    }
    warmCatalog(): void {
        if (this.disposed) return;
        for (const adapter of this.adapters.values()) {
            void this.refreshCatalog(adapter).catch(() => undefined);
        }
    }
    private async admitCatalogObservations(signal?: AbortSignal): Promise<void> {
        this.assertLive(); signal?.throwIfAborted();
        const initial = !this.registry.observed;
        const observations = [...this.adapters.values()].map(adapter => this.refreshCatalog(adapter));
        const refreshing = Promise.all(observations);
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
            await waitFor(Promise.race([refreshing, new Promise<void>(resolve => {
                timer = setTimeout(resolve, initial ? this.catalogOptions.initialWaitMs ?? 100 : 0);
            })]), signal);
            if (initial && !this.registry.observed && observations.length) {
                await waitFor(Promise.race(observations), signal);
            }
        } finally { clearTimeout(timer); }
        this.assertLive(); signal?.throwIfAborted();
    }
    private collectAuthorizedSources(access: SourceAccess): SourceCatalogSourceEntry[] {
        const sources: SourceCatalogSourceEntry[] = [];
        for (const adapter of this.adapters.values()) {
            const state = this.registry.entry(adapter.id);
            if (state.online === undefined) continue;
            const canCreate = typeof (adapter as SourceAdapter & { canCreate?: () => boolean }).canCreate === 'function'
                ? (adapter as SourceAdapter & { canCreate(): boolean }).canCreate()
                : typeof adapter.create === 'function';
            if (access({ kind: 'source', id: adapter.id })) {
                sources.push({
                    id: adapter.id, machineId: adapter.machineId, engine: adapter.engine, online: state.online, create: canCreate,
                    ...(state.lastErrorCode ? { lastErrorCode: state.lastErrorCode } : {}),
                    ...(state.lastErrorMessage ? { lastErrorMessage: state.lastErrorMessage } : {}),
                });
            }
        }
        sources.sort((a, b) => a.id.localeCompare(b.id));
        return sources;
    }
    private ensureCatalogSnapshot(): CatalogSnapshotCache {
        if (this.snapshotCache && this.snapshotCache.stateVersion === this.stateVersion) {
            return this.snapshotCache;
        }
        const merged: SourceSession[] = [];
        for (const adapter of this.adapters.values()) {
            const state = this.registry.entry(adapter.id);
            if (state.online === undefined) continue;
            const sessions = state.online ? state.sessions ?? []
                : (state.sessions ?? []).map(session => sourceOffline(session));
            merged.push(...sessions);
        }
        const createdAt = (session: SourceSession) => session[catalogCreatedAt] ?? 0;
        merged.sort((a, b) => b.updatedAt - a.updatedAt || createdAt(b) - createdAt(a) || a.id.localeCompare(b.id));
        const nextById = new Map<string, { session: SourceSession; json: string }>();
        const upserted: SourceSession[] = [];
        const prevById = this.snapshotCache?.byId;
        for (const session of merged) {
            const json = sessionWireJson(session);
            nextById.set(session.id, { session, json });
            const prior = prevById?.get(session.id);
            if (!prior || prior.json !== json) upserted.push(session);
        }
        const removedIds: string[] = [];
        if (prevById) {
            for (const id of prevById.keys()) {
                if (!nextById.has(id)) removedIds.push(id);
            }
        }
        if (this.catalogRevision === 0 || upserted.length > 0 || removedIds.length > 0) {
            this.catalogRevision++;
            if (prevById) {
                this.deltaRing.push({ revision: this.catalogRevision, upserted, removedIds });
                if (this.deltaRing.length > MAX_CATALOG_DELTA_RING) this.deltaRing.shift();
            }
        }
        const next: CatalogSnapshotCache = {
            stateVersion: this.stateVersion,
            revision: this.catalogRevision,
            sessions: merged,
            byId: nextById,
        };
        this.snapshotCache = next;
        return next;
    }
    async catalog(access: SourceAccess, signal?: AbortSignal): Promise<SourceCatalog> {
        return this.traced({ method: 'catalog' }, async () => {
            await this.admitCatalogObservations(signal);
            const snap = this.ensureCatalogSnapshot();
            const sources = this.collectAuthorizedSources(access);
            const sessions = snap.sessions.filter(session => access({ kind: 'session', id: session.id }));
            recordWideCardinality(sessions.length);
            return { protocol: 1, legacyHapi: false, revision: snap.revision, sessions, sources };
        }, signal);
    }
    async catalogDelta(request: SourceCatalogDeltaRequest, access: SourceAccess, signal?: AbortSignal): Promise<SourceCatalogDelta> {
        return this.traced({ method: 'catalogDelta' }, async () => {
            await this.admitCatalogObservations(signal);
            const snap = this.ensureCatalogSnapshot();
            const sources = this.collectAuthorizedSources(access);
            recordWideCardinality(snap.sessions.length);
            if (request.sinceRevision !== undefined && request.sinceRevision === snap.revision) {
                return { protocol: 1, legacyHapi: false, revision: snap.revision, reset: false, upserted: [], removedIds: [], sources };
            }
            if (request.sinceRevision !== undefined && request.sinceRevision < snap.revision
                && this.deltaRing.length > 0 && this.deltaRing[0]!.revision <= request.sinceRevision + 1) {
                const upsertedMap = new Map<string, SourceSession>();
                const removedSet = new Set<string>();
                for (const entry of this.deltaRing) {
                    if (entry.revision <= request.sinceRevision) continue;
                    for (const id of entry.removedIds) { upsertedMap.delete(id); removedSet.add(id); }
                    for (const session of entry.upserted) { removedSet.delete(session.id); upsertedMap.set(session.id, session); }
                }
                const upserted: SourceSession[] = [];
                for (const [id, session] of upsertedMap) {
                    if (access({ kind: 'session', id })) upserted.push(session);
                    else removedSet.add(id);
                }
                return { protocol: 1, legacyHapi: false, revision: snap.revision, reset: false, upserted, removedIds: [...removedSet], sources };
            }
            const authorized = snap.sessions.filter(session => access({ kind: 'session', id: session.id }));
            if (request.limit !== undefined && request.limit < authorized.length) {
                return {
                    protocol: 1, legacyHapi: false, revision: snap.revision, reset: true, partial: true,
                    upserted: authorized.slice(0, request.limit), removedIds: [], sources,
                };
            }
            return { protocol: 1, legacyHapi: false, revision: snap.revision, reset: true, upserted: authorized, removedIds: [], sources };
        }, signal);
    }
    private markAdapterReachable(adapterId: string): void {
        const state = this.registry.entry(adapterId);
        if (state.online === false) state.nextRefresh = 0;
    }
    async read(request: SourceReadRequest, access: SourceAccess, signal?: AbortSignal): Promise<SourcePage> {
        return this.traced({ method: 'read', sessionId: request.sessionId, detail: () => getCodexReadDiagnostic(request) }, async () => {
            const adapter = this.adapterFor(request.sessionId, access), page = await adapter.read(request, signal);
            signal?.throwIfAborted(); this.assertLive(); this.assertAllowed(access, { kind: 'session', id: request.sessionId }); this.checkSession(adapter, page.session, request.sessionId);
            this.markAdapterReachable(adapter.id);
            recordWideCardinality(page.entries.length);
            const changes = this.catalogOptions.turnChanges;
            if (!changes) return page;
            const entries = await changes.project(page.session, page.epoch, page.entries);
            signal?.throwIfAborted();
            this.assertAllowed(access, { kind: 'session', id: request.sessionId });
            return entries === page.entries ? page : { ...page, entries };
        }, signal);
    }
    async resolve(sessionId: string, access: SourceAccess, signal?: AbortSignal): Promise<SourceSession> {
        return this.traced({ method: 'resolve', sessionId }, async () => {
            const adapter = this.adapterFor(sessionId, access);
            const session = adapter.resolve ? await adapter.resolve(sessionId, signal)
                : (await adapter.list(signal)).find(value => value.id === sessionId);
            signal?.throwIfAborted(); this.assertLive();
            this.assertAllowed(access, { kind: 'session', id: sessionId });
            if (!session) throw new SourceError('TARGET_UNAVAILABLE', 'The original source cannot resolve this session.');
            this.checkSession(adapter, session, sessionId);
            this.markAdapterReachable(adapter.id);
            return session;
        }, signal);
    }
    async *changes(request: SourceChangesRequest, access: SourceAccess, signal?: AbortSignal): AsyncIterable<SourceChanges> {
        yield* this.tracedStream({ method: 'changes', sessionId: request.sessionId }, () => this.sessionChanges(request, access, signal), signal);
    }
    private async *sessionChanges(request: SourceChangesRequest, access: SourceAccess, signal?: AbortSignal): AsyncIterable<SourceChanges> {
        const adapter = this.adapterFor(request.sessionId, access);
        for await (const change of adapter.changes(request, signal)) {
            signal?.throwIfAborted(); this.assertLive(); this.assertAllowed(access, { kind: 'session', id: request.sessionId });
            this.checkSession(adapter, change.session, request.sessionId);
            const changes = this.catalogOptions.turnChanges;
            const upserts = changes ? await changes.project(change.session, change.epoch, change.upserts) : change.upserts;
            signal?.throwIfAborted();
            this.assertAllowed(access, { kind: 'session', id: request.sessionId });
            yield upserts === change.upserts ? change : { ...change, upserts };
        }
    }
    /** Application background transport, deliberately outside the HHPI v1 wire contract. */
    async *notificationEvents(sessionId: string, cursor: NotificationCursor | undefined, access: SourceAccess, signal: AbortSignal): AsyncIterable<SourceAttentionBatch> {
        yield* this.tracedStream({ method: 'notificationEvents', sessionId }, () => this.sessionNotifications(sessionId, cursor, access, signal), signal);
    }
    private async *sessionNotifications(sessionId: string, cursor: NotificationCursor | undefined, access: SourceAccess, signal: AbortSignal): AsyncIterable<SourceAttentionBatch> {
        const adapter = this.adapterFor(sessionId, access) as SourceAdapter & Partial<SourceAttentionFeed>;
        if (!adapter.notificationEvents) throw new SourceError('UNSUPPORTED', 'This source has not provided lightweight attention events.');
        for await (const batch of adapter.notificationEvents(sessionId, cursor, signal)) {
            signal.throwIfAborted(); this.adapterFor(sessionId, access);
            yield batch;
        }
    }
    supportsAttentionEvents(sourceId: string): boolean {
        const adapter = this.adapters.get(sourceId) as (SourceAdapter & Partial<SourceAttentionSourceFeed>) | undefined;
        return typeof adapter?.attentionEvents === 'function';
    }
    /** One authenticated native source stream, independent of the current session catalog. */
    async *attentionEvents(sourceId: string, cursor: NotificationCursor | undefined, access: SourceAccess, signal: AbortSignal): AsyncIterable<SourceAttentionSourceBatch> {
        yield* this.tracedStream({ method: 'attentionEvents', sourceId }, () => this.sourceAttention(sourceId, cursor, access, signal), signal);
    }
    private async *sourceAttention(sourceId: string, cursor: NotificationCursor | undefined, access: SourceAccess, signal: AbortSignal): AsyncIterable<SourceAttentionSourceBatch> {
        this.assertLive(); signal.throwIfAborted(); this.assertAllowed(access, { kind: 'source', id: sourceId });
        const adapter = this.adapters.get(sourceId) as SourceAdapter & Partial<SourceAttentionSourceFeed> | undefined;
        if (!adapter?.attentionEvents) throw new SourceError('UNSUPPORTED', 'This source has not provided source-level attention events.');
        for await (const batch of adapter.attentionEvents(cursor, signal)) {
            signal.throwIfAborted(); this.assertLive(); this.assertAllowed(access, { kind: 'source', id: sourceId });
            const events = batch.events.filter(item => {
                let identity;
                try { identity = parseSourceSessionId(item.sessionId); }
                catch { throw new SourceError('INVALID_REQUEST', 'The attention event has an invalid session ID.'); }
                if (identity.sourceId !== adapter.id || identity.machineId !== adapter.machineId || identity.engine !== adapter.engine) {
                    throw new SourceError('INVALID_REQUEST', 'The attention event does not belong to its original source.');
                }
                return access({ kind: 'session', id: item.sessionId });
            });
            yield { ...batch, events };
        }
    }
    nativeAccess(sourceId: string, access: SourceAccess) {
        this.assertLive(); this.assertAllowed(access, { kind: 'source', id: sourceId });
        const native = this.adapters.get(sourceId)?.nativeAccess;
        if (!native) throw new SourceError('UNSUPPORTED', 'This source has no native Codex interface.');
        return native;
    }
    private invokeNative<T>(meta: TraceMeta & { sourceId: string }, access: SourceAccess,
        invoke: (native: ReturnType<SourceGateway['nativeAccess']>) => T | Promise<T>, signal?: AbortSignal): Promise<T> {
        return this.traced(meta, async () => {
            signal?.throwIfAborted();
            const result = await invoke(this.nativeAccess(meta.sourceId, access));
            signal?.throwIfAborted();
            this.nativeAccess(meta.sourceId, access); // Recheck revocation before releasing native data.
            return result;
        }, signal);
    }
    nativeCapabilities(sourceId: string, access: SourceAccess, signal?: AbortSignal) {
        return this.invokeNative({ method: 'nativeCapabilities', sourceId }, access, native => native.capabilities(signal), signal);
    }
    nativeCall(request: CodexCall, access: SourceAccess, signal?: AbortSignal) {
        return this.invokeNative({ method: 'nativeCall', sourceId: request.sourceId, nativeMethod: request.method }, access, async native => {
            const result = await native.call(request, false, signal);
            if (request.method === 'thread/delete' && result.status === 'accepted' && typeof request.params?.threadId === 'string') {
                const adapter = this.adapters.get(request.sourceId);
                if (adapter) this.catalogOptions.turnChanges?.forget(sourceSessionId({
                    sourceId: adapter.id, machineId: adapter.machineId, engine: adapter.engine, nativeId: request.params.threadId,
                }));
            }
            if (['thread/archive', 'thread/unarchive', 'thread/delete', 'thread/name/set', 'thread/fork', 'thread/start'].includes(request.method)) {
                this.registry.entry(request.sourceId).nextRefresh = 0;
            }
            return result;
        }, signal);
    }
    nativeReceipt(request: CodexCall, access: SourceAccess, signal?: AbortSignal) {
        return this.invokeNative({ method: 'nativeReceipt', sourceId: request.sourceId, nativeMethod: request.method }, access, native => native.call(request, true, signal), signal);
    }
    nativeReply(request: CodexReply, access: SourceAccess) {
        return this.invokeNative({ method: 'nativeReply', sourceId: request.sourceId }, access, native => native.reply(request));
    }
    nativeEvents(request: CodexEventsRequest, access: SourceAccess, signal?: AbortSignal) {
        return this.invokeNative({ method: 'nativeEvents', sourceId: request.sourceId }, access, native => {
            signal?.throwIfAborted(); return native.readEvents(request);
        }, signal);
    }
    async locatePosition(raw: SourcePositionRequest, access: SourceAccess, signal: AbortSignal): Promise<SourcePositionResult> {
        return this.traced({ method: 'locatePosition', ...(typeof raw?.sessionId === 'string' ? { sessionId: raw.sessionId } : {}) }, async () => {
            const request = sourcePositionRequest.parse(raw), adapter = this.adapterFor(request.sessionId, access) as SourceAdapter & {
                locatePosition?(sessionId: string, position: SourcePositionRequest['position'], signal: AbortSignal): Promise<SourcePositionResult>;
            };
            if (!adapter.locatePosition) throw new SourceError('UNSUPPORTED', 'This source cannot resolve native reading coordinates.');
            const result = sourcePositionResult.parse(await adapter.locatePosition(request.sessionId, request.position, signal));
            signal.throwIfAborted(); this.adapterFor(request.sessionId, access); return result;
        }, signal);
    }
    async resumeContext(raw: SourceResumeRequest, access: SourceAccess, signal: AbortSignal): Promise<SourceResumeContext> {
        return this.traced({ method: 'resumeContext', ...(typeof raw?.sessionId === 'string' ? { sessionId: raw.sessionId } : {}) }, async () => {
            const request = sourceResumeRequest.parse(raw), adapter = this.adapterFor(request.sessionId, access) as SourceAdapter & {
                resumeContext?(sessionId: string, signal: AbortSignal): Promise<SourceResumeContext>;
            };
            this.assertAllowed(access, { kind: 'source', id: adapter.id }); signal.throwIfAborted();
            if (!adapter.resumeContext) throw new SourceError('UNSUPPORTED', 'This source does not report its original CLI store.');
            const result = sourceResumeContext.parse(await adapter.resumeContext(request.sessionId, signal));
            signal.throwIfAborted(); this.adapterFor(request.sessionId, access); this.assertAllowed(access, { kind: 'source', id: adapter.id });
            if (result.sessionId !== request.sessionId || sourceSessionId(result) !== request.sessionId) {
                throw new SourceError('INVALID_REQUEST', 'The original CLI store belongs to another source session.');
            }
            return result;
        }, signal);
    }
    async upload(request: SourceUploadRequest, access: SourceAccess, signal?: AbortSignal) {
        return this.traced({ method: 'upload', sessionId: request.sessionId }, async () => {
            const adapter = this.adapterFor(request.sessionId, access);
            if (!adapter.upload) throw new SourceError('UNSUPPORTED', 'This source does not support file uploads.');
            const result = await adapter.upload(request, signal);
            signal?.throwIfAborted(); this.assertLive(); this.assertAllowed(access, { kind: 'session', id: request.sessionId });
            return result;
        });
    }
    async operate(request: SourceOperation, access: SourceAccess): Promise<SourceReceipt> {
        return this.traced({ method: 'operate', sessionId: request.sessionId }, async () => {
            const adapter = this.adapterFor(request.sessionId, access), receipt = await adapter.operate(request);
            this.assertLive(); this.assertAllowed(access, { kind: 'session', id: request.sessionId });
            if (receipt.sessionId !== request.sessionId || receipt.operationId !== request.operationId) throw new SourceError('OUTCOME_UNKNOWN', 'The source acknowledgement belongs to another operation.');
            this.markAdapterReachable(adapter.id);
            return receipt;
        });
    }
    receipt(request: SourceOperation, access: SourceAccess, signal?: AbortSignal): Promise<SourceReceipt | null> {
        return this.readReceipt(request, access, adapter => {
            if (!adapter.receipt) throw new SourceError('UNSUPPORTED', 'This source does not expose operation receipt lookup.');
            return adapter.receipt(request, signal);
        }, signal);
    }
    /** Owner-side continuity only. The public receipt RPC still verifies the full operation. */
    receiptById(request: SourceOperationId, access: SourceAccess, signal?: AbortSignal): Promise<SourceReceipt | null> {
        return this.readReceipt(request, access, adapter => {
            if (!adapter.receiptById) throw new SourceError('UNSUPPORTED', 'This source does not expose delivery receipts by ID.');
            return adapter.receiptById(request, signal);
        }, signal);
    }
    private readReceipt(request: SourceOperationId, access: SourceAccess, lookup: (adapter: SourceAdapter) => Promise<SourceReceipt | null>, signal?: AbortSignal): Promise<SourceReceipt | null> {
        return this.traced({ method: 'receipt', sessionId: request.sessionId }, async () => {
            signal?.throwIfAborted();
            const receipt = await lookup(this.adapterFor(request.sessionId, access));
            signal?.throwIfAborted(); this.assertLive(); this.assertAllowed(access, { kind: 'session', id: request.sessionId });
            if (receipt && (receipt.sessionId !== request.sessionId || receipt.operationId !== request.operationId)) throw new SourceError('OUTCOME_UNKNOWN', 'The receipt belongs to another operation.');
            return receipt;
        });
    }
    async create(request: SourceCreateRequest, access: SourceAccess): Promise<SourceCreationReceipt> {
        return this.traced({ method: 'create', sourceId: request.sourceId }, async () => {
            this.assertLive(); this.assertAllowed(access, { kind: 'source', id: request.sourceId });
            const adapter = this.adapters.get(request.sourceId);
            if (!adapter?.create) throw new SourceError('UNSUPPORTED', 'This source does not expose native thread creation.');
            if (request.antigravityAccount !== undefined && (adapter.engine !== 'antigravity' || !request.antigravityAccount.trim())) {
                throw new SourceError('INVALID_REQUEST', 'Invalid Antigravity account selection.', 'not-dispatched');
            }
            const prepare = request.worktree ? async () => {
                this.assertLive(); this.assertAllowed(access, { kind: 'source', id: adapter.id });
                if (!request.cwd || this.adapters.get(adapter.id) !== adapter) throw new SourceError('INVALID_REQUEST', 'The selected source changed.');
                const path = await this.workspaces.createWorktree({ machineId: adapter.machineId, sourceId: adapter.id, engine: adapter.engine }, request.cwd, request.operationId);
                this.assertLive(); this.assertAllowed(access, { kind: 'source', id: adapter.id });
                return path;
            } : undefined;
            const receipt = prepare ? await adapter.create(request, prepare) : await adapter.create(request);
            this.registry.entry(adapter.id).nextRefresh = 0;
            this.assertLive(); this.assertAllowed(access, { kind: 'source', id: request.sourceId });
            if (receipt.operationId !== request.operationId || receipt.sourceId !== request.sourceId) throw new SourceError('OUTCOME_UNKNOWN', 'The source creation acknowledgement belongs to another operation.');
            if (receipt.session) this.checkSession(adapter, receipt.session);
            return receipt;
        });
    }
    async resource(request: SourceResourceRequest, access: SourceAccess, signal?: AbortSignal): Promise<SourceResource> {
        return this.traced({ method: 'resource', sessionId: request.sessionId }, async () => {
            const adapter = this.adapterFor(request.sessionId, access);
            if (!adapter.readResource) throw new SourceError('UNSUPPORTED', 'File and image preview is not available on this machine.');
            const value = await adapter.readResource(request, signal);
            signal?.throwIfAborted(); this.assertLive(); this.assertAllowed(access, { kind: 'session', id: request.sessionId }); return value;
        });
    }
    /** Registration is explicit source OS composition, independent of Agent capabilities. */
    registerWorkspace(registration: SourceWorkspaceRegistration): () => Promise<void> {
        this.assertLive();
        const adapter = this.adapters.get(registration.source.sourceId);
        if (!adapter || adapter.machineId !== registration.source.machineId || adapter.engine !== registration.source.engine) {
            throw new SourceError('INVALID_REQUEST', 'The workspace registration does not belong to a configured source.');
        }
        return this.workspaces.register(registration);
    }
    async directories(request: SourceDirectoryRequest, access: SourceAccess, signal?: AbortSignal): Promise<SourceDirectoryListing> {
        return this.traced({ method: 'directories', sourceId: request.sourceId }, async () => {
            this.assertLive(); signal?.throwIfAborted();
            const source = { machineId: request.machineId, sourceId: request.sourceId, engine: request.engine };
            const adapter = this.adapters.get(source.sourceId);
            this.assertAllowed(access, { kind: 'source', id: source.sourceId });
            if (!adapter || adapter.machineId !== source.machineId || adapter.engine !== source.engine) throw new SourceError('TARGET_UNAVAILABLE', 'The selected source machine is unavailable.');
            const result = await this.workspaces.directories(source, request.path, AbortSignal.any([this.lifetime.signal, ...(signal ? [signal] : [])]));
            this.assertLive(); signal?.throwIfAborted(); this.assertAllowed(access, { kind: 'source', id: source.sourceId });
            if (this.adapters.get(source.sourceId) !== adapter) throw new SourceError('TARGET_UNAVAILABLE', 'The selected source owner changed.');
            return { source, ...result };
        });
    }
    async workspace(target: WorkspaceTarget, sourceAccess: SourceAccess, access: WorkspaceAccess, action: WorkspaceAction): Promise<WorkspaceServices> {
        return this.traced({ method: 'workspace', sessionId: target.sessionId }, async () => {
            await access.assertAllowed(target, action);
            const session = await this.resolve(target.sessionId, sourceAccess, access.signal);
            const services = await this.workspaces.resolve(session, target, access);
            this.assertLive(); this.adapterFor(target.sessionId, sourceAccess); access.signal.throwIfAborted();
            await access.assertAllowed(target, action);
            return services;
        });
    }
    /** Read existing session-owned receipt metadata; this cannot upload files or dispatch a native turn. */
    async uploadInputs(request: { sessionId: string; receiptIds: readonly string[]; clientUserMessageId?: string }, access: SourceAccess, signal?: AbortSignal): Promise<SourceUploadInput[]> {
        return this.traced({ method: 'uploadInputs', sessionId: request.sessionId }, async () => {
            const adapter = this.adapterFor(request.sessionId, access) as SourceAdapter & Partial<SourceUploadInputsProvider>;
            if (typeof adapter.uploadInputs !== 'function') throw new SourceError('UNSUPPORTED', 'This source does not expose uploaded-file receipt resolution.');
            const result = await waitFor(adapter.uploadInputs(request.sessionId, request.receiptIds, signal, request.clientUserMessageId), signal);
            signal?.throwIfAborted(); this.assertLive(); this.adapterFor(request.sessionId, access);
            return result;
        });
    }
    async dispose(): Promise<void> {
        return this.traced({ method: 'dispose' }, async () => {
            if (this.disposed) return; this.disposed = true;
            this.lifetime.abort(new SourceError('DISPOSED', 'The source gateway is closed.'));
            const outcomes = await Promise.allSettled([this.workspaces.dispose(), ...[...this.adapters.values()].map(async adapter => { await adapter.dispose(); })]);
            this.adapters.clear(); this.registry.clear();
            const failures = outcomes.filter((outcome): outcome is PromiseRejectedResult => outcome.status === 'rejected');
            if (failures.length) throw new AggregateError(failures.map(outcome => outcome.reason), 'Some HHPI source connections could not close.');
        });
    }
}
