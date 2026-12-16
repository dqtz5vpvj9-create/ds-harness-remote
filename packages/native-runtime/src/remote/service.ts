import { forgeCheckout, repositories } from '../workspace/forge-checkout.ts';
import type { ForgeTarget } from '../workspace/source-api.ts';
import type { ForgeLocalScope, ForgeLocalWrite, ForgeLensRequest } from '@deepseek-ai/dsh-experimental-client-ui-forge/types';
import type { NativeTurnChanges } from './turn-changes.ts';
import type { SourceUploadRequest } from './protocol.ts';
/** HHPI methods use the official authenticated Typert carrier and its resource policies. */
import type { CodexCall, CodexReply, CodexEventsRequest } from './codex-access.ts';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import type { Context } from '@deepseek-ai/cordis';
import { Remote, RemoteError, TypertRemoteService, principalOf, type RemoteStream, type TypertResource } from '@deepseek-ai/dsh-typert-protocol';
import type {} from '@deepseek-ai/dsh-typert-registry';
import type { RemoteAccessService } from '@deepseek-ai/dsh-api-remote-access';
import type {} from '@deepseek-ai/dsh-host-webserver';
import type { SessionId } from '@deepseek-ai/dsh-session';
import { HHPI_REMOTE } from '../hhpi-api.ts';
import { SourceGateway, type SourceAccess } from './gateway.ts';
import { installWideServerTiming } from './wide-trace.ts';
import { DirectCodexAdapter } from './codex-adapter.ts';
import { DirectAcpAdapter, type AcpSourcePort } from './acp-adapter.ts';
import { describeSourceError, describeSourceRecovery, isProgrammingCrash, SourceAccessDenied, SourceError } from './errors.ts';
import { withWorkspaceService } from '../shared/source-access.ts';
import { createSourceWorkspaceProviders } from '../workspace/source-services.ts';
import { SOURCE_WORKSPACE_HOST_CONTRACT, sourceUploadChunk, type SourceUploadChunk, type SourceDirectoryRequest, type SourceDirectoryListing, type SourceWorkspaceDescription } from '../workspace/source-api.ts';
import { SOURCE_UPLOAD_CHUNK_BYTES } from '../shared/source-upload.ts';
import { SOURCE_TERMINAL_HOST_CONTRACT } from '../workspace/terminal-api.ts';
import { SOURCE_NAVIGATION_HOST_CONTRACT } from '../workspace/source-navigation-api.ts';
import { SourceNavigationService } from '../workspace/source-navigation-service.ts';
import { SourceTerminalService } from '../workspace/source-terminal-service.ts';
import { requireTerminalOwnerFactory } from '../workspace/terminal-owner.ts';
import { installSourceUploadRoute } from '../workspace/source-upload-route.ts';
import { installSourceDownloadRoute } from '../workspace/source-download-route.ts';
import { installLocalSourceWorkspaces } from '../workspace/local-source.ts';
import type { SourceWorkspaceConfig } from './config.ts';
import type { WorkspaceAccess, WorkspaceAction, WorkspaceServices } from '../workspace/service-types.ts';
import type { WorkspaceGitQuery, WorkspaceDocumentRef, WorkspaceFileManageRequest, WorkspaceFileSaveRequest, WorkspaceUploadStart, WorkspaceUploadRequest } from '../workbench-types.ts';
import type { WorkspaceByteReadOptions, WorkspaceFileRange, WorkspaceFileSearchRequest, WorkspaceFileWatchFrame } from '@deepseek-ai/dsh-api-workspace-files/types';
import type { DirectAcpConfig, DirectSourceConfig, SourceCatalog, SourceCatalogDelta, SourceCatalogDeltaRequest, SourceChanges, SourceChangesRequest, SourceCreateRequest, SourceCreationReceipt,
    SourceOperation, SourcePage, SourceReadRequest, SourceReceipt, SourceResource, SourceResourceRequest, SourceSession } from './protocol.ts';

declare module '@deepseek-ai/cordis' { interface Context { hhpi: HhpiSourceService; sourceWorkspace: SourceWorkspaceService } }
declare module '@deepseek-ai/dsh-typert-protocol' { interface TypertResourceMap { hhpiSource: TypertResource<string> } }
function remoteError(error: unknown, reading = false): never {
    if (error instanceof RemoteError || error instanceof DOMException && error.name === 'AbortError') throw error;
    if (error instanceof SourceAccessDenied) throw new RemoteError('remote-access/denied', error.message, { action: 'hhpi/source', reason: 'no-allow' });
    const sanitizedMessage = (error instanceof Error ? error.message.replace(/[\x00-\x1f\x7f]+/g, ' ').trim().slice(0, 512) : '')
        || 'The source returned data that could not be accepted.';
    const programmingCrash = isProgrammingCrash(error);
    const source = programmingCrash
        ? new SourceError('INTERNAL_ERROR', sanitizedMessage, undefined, { cause: error })
        : error instanceof SourceError
            ? error
            : new SourceError('HISTORY_UNAVAILABLE', sanitizedMessage);
    const original = describeSourceError(error);
    const cause = original.cause == null ? original : describeSourceError(original.cause);
    const sourceCode = programmingCrash
        ? 'INTERNAL_ERROR'
        : reading && source.code === 'UNSUPPORTED'
            ? 'HISTORY_UNAVAILABLE'
            : source.code;
    const recovery = describeSourceRecovery(sourceCode, cause.name);
    throw new RemoteError('hhpi/source', source.message, {
        sourceCode,
        outcome: source.code === 'OUTCOME_UNKNOWN' ? 'indeterminate' : 'rejected',
        retryable: recovery.retryable,
        recoveryAction: recovery.recoveryAction,
        recoveryHint: recovery.recoveryHint,
        ...(cause.name === undefined ? {} : { causeName: cause.name }),
        ...(cause.code === undefined ? {} : { causeCode: cause.code }),
        causeMessage: cause.message,
    }, { cause: error });
}
const addressedSession = (request: { sessionId: string }): readonly SessionId[] => [request.sessionId as SessionId];
const addressedSource = (request: { sourceId: string }): readonly string[] => [request.sourceId];
// Host and Client augment the same Cordis key with different service types.
// Keep the invocation-derived accessor while naming this Host-only dependency.
const hostRemoteAccess = (ctx: Context): RemoteAccessService => ctx.remoteAccess as unknown as RemoteAccessService;
export const HHPI_HOST_CONTRACT = {
    invocations: HHPI_REMOTE.descriptors,
    services: [{ key: 'hhpi', exportName: 'HhpiSourceService', tags: [], members: [], types: [], summary: 'Scoped native source access.' }],
};
/** One package face registration; independent namespaces do not change HHPI v1. */
export const SOURCE_HOST_CONTRACT = {
    invocations: [...HHPI_HOST_CONTRACT.invocations, ...SOURCE_WORKSPACE_HOST_CONTRACT.invocations, ...SOURCE_TERMINAL_HOST_CONTRACT.invocations, ...SOURCE_NAVIGATION_HOST_CONTRACT.invocations],
    services: [...HHPI_HOST_CONTRACT.services, ...SOURCE_WORKSPACE_HOST_CONTRACT.services, ...SOURCE_TERMINAL_HOST_CONTRACT.services, ...SOURCE_NAVIGATION_HOST_CONTRACT.services],
};
/** Principal fields are JSON identity, never credentials. Canonical ordering keeps one account scope across restarts. */
export function sourceStorageScope(directory: string, principal: unknown = { kind: 'owner' }): string {
    const canonical = (value: unknown): unknown => Array.isArray(value) ? value.map(canonical)
        : value && typeof value === 'object' ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b)).map(([key, item]) => [key, canonical(item)])) : value;
    return createHash('sha256').update(JSON.stringify([directory, canonical(principal)])).digest('hex');
}
/** Runner-only composition; display Hosts publish the combined workspace face. */
export function registerSourceContract(ctx: Context): void {
    ctx.effect(() => ctx.typert.register({ package: 'hapi-dsh', face: 'host', schemas: [], invocations: SOURCE_HOST_CONTRACT.invocations,
        model: { services: SOURCE_HOST_CONTRACT.services, events: [], objects: [] } }), 'hhpi: source Remote contract');
}

/** Register beside the source contract through the existing authenticated Gateway. */
export function registerSourceWorkspaceContract(ctx: Context): void {
    ctx.effect(() => ctx.typert.register({ package: 'hapi-dsh', face: 'host', schemas: [], invocations: SOURCE_WORKSPACE_HOST_CONTRACT.invocations,
        model: { services: SOURCE_WORKSPACE_HOST_CONTRACT.services, events: [], objects: [] } }), 'hhpi: source workspace Remote contract');
}

/** Source OS services have their own namespace; no Agent workspaceFileScope lookup is performed. */
export class SourceWorkspaceService extends TypertRemoteService {
    constructor(ctx: Context, private readonly gateway: SourceGateway, private readonly options: { localHostId: string; scopeId: string }) {
        super(ctx, 'sourceWorkspace');
    }
    @Remote({ name: 'directories', resources: { hhpiSource: addressedSource } })
    async directories(request: SourceDirectoryRequest, signal?: AbortSignal): Promise<SourceDirectoryListing> {
        try {
            const { sourceAccess, access } = this.callAccess(signal);
            return await this.gateway.directories(request, sourceAccess, access.signal);
        } catch (error) { remoteError(error); }
    }
    private callAccess(signal?: AbortSignal): { access: WorkspaceAccess; sourceAccess: SourceAccess } {
        const ctx = this.ctx, invocation = ctx.invocation;
        if (!invocation) throw new SourceAccessDenied();
        const remoteAccess = hostRemoteAccess(ctx);
        const owner = invocation.peer.principal.kind === 'owner';
        const access: WorkspaceAccess = {
            gitOwner: owner,
            get forge() { return owner ? (ctx as unknown as { get(name: string): WorkspaceAccess['forge'] }).get('forge') : undefined; },
            scope: sourceStorageScope(this.options.scopeId, principalOf(invocation)),
            signal: AbortSignal.any([invocation.signal, invocation.peer.signal, ...(signal ? [signal] : [])]),
            assertAllowed: (target, action) => {
                if (target.hostId !== this.options.localHostId || !remoteAccess.allows({ kind: 'session', id: target.sessionId as SessionId })) throw new SourceAccessDenied();
                // A document read also asks whether Save should be offered. `allows`
                // checks the current endpoint, so its read grant cannot answer that question.
                if ((action === 'save' || action === 'manage') && invocation.request.method !== action) {
                    const snapshot = remoteAccess.snapshotFor(invocation.peer.principal);
                    if (!snapshot.owner && !snapshot.grants.some(grant => grant.resource.kind === 'session'
                        && grant.resource.id === target.sessionId && grant.actions.includes(`sourceWorkspace/${action}`))) throw new SourceAccessDenied();
                }
            },
        };
        const sourceAccess: SourceAccess = resource => remoteAccess.allows(resource.kind === 'source'
            ? { kind: 'hhpiSource', id: resource.id } : { kind: 'session', id: resource.id as SessionId });
        return { access, sourceAccess };
    }
    private async execute<T>(sessionId: string, action: WorkspaceAction, signal: AbortSignal | undefined,
        invoke: (services: WorkspaceServices, access: WorkspaceAccess) => Promise<T>): Promise<T> {
        try {
            const { access, sourceAccess } = this.callAccess(signal);
            return await withWorkspaceService({ hostId: this.options.localHostId, sessionId }, action, access,
                createSourceWorkspaceProviders({ localHostId: this.options.localHostId, gateway: this.gateway, sourceAccess, action }), invoke);
        } catch (error) { remoteError(error); }
    }
    @Remote({ name: 'resolve', resources: { session: addressedSession } })
    resolve(request: { sessionId: string }, signal?: AbortSignal): Promise<SourceWorkspaceDescription> {
        return this.execute(request.sessionId, 'read', signal, async services => ({ binding: services.binding,
            registered: { files: true, documents: true, mutations: !!services.mutations, uploads: !!services.uploads && this.ctx.invocation?.peer.principal.kind === 'owner', terminals: !!services.terminals } }));
    }
    @Remote({ name: 'read', resources: { session: (sessionId: string) => [sessionId as SessionId] } })
    read(sessionId: string, path: string, range: WorkspaceFileRange, signal?: AbortSignal) {
        return this.execute(sessionId, 'read', signal, (services, access) => services.files.read(path, range, access));
    }
    @Remote({ name: 'readBytes', resources: { session: (sessionId: string) => [sessionId as SessionId] } })
    readBytes(sessionId: string, path: string, options: WorkspaceByteReadOptions, signal?: AbortSignal) {
        return this.execute(sessionId, 'read', signal, (services, access) => services.files.readBytes(path, options, access));
    }
    @Remote({ name: 'stat', resources: { session: (sessionId: string) => [sessionId as SessionId] } })
    stat(sessionId: string, path: string, signal?: AbortSignal) {
        return this.execute(sessionId, 'read', signal, (services, access) => services.files.stat(path, access));
    }
    @Remote({ name: 'searchFiles', resources: { session: (sessionId: string) => [sessionId as SessionId] } })
    searchFiles(sessionId: string, request: WorkspaceFileSearchRequest, signal?: AbortSignal) {
        return this.execute(sessionId, 'read', signal, (services, access) => services.files.search(request, access));
    }
    @Remote({ name: 'list', resources: { session: (sessionId: string) => [sessionId as SessionId] } })
    list(sessionId: string, path: string, signal?: AbortSignal) {
        return this.execute(sessionId, 'list', signal, (services, access) => services.files.list(path, access));
    }
    @Remote({ name: 'changes', mode: 'stream', resources: { session: (sessionId: string) => [sessionId as SessionId] } })
    async *changes(sessionId: string, path: string, signal?: AbortSignal): RemoteStream<WorkspaceFileWatchFrame> {
        const { services, access } = await this.execute(sessionId, 'watch', signal, async (services, access) => ({ services, access }));
        try {
            for await (const frame of services.files.changes(path, access)) {
                access.signal.throwIfAborted(); await access.assertAllowed(services.binding.target, 'watch'); yield frame;
            }
        } catch (error) { remoteError(error); }
    }
    @Remote({ name: 'openDocument', resources: { session: addressedSession } })
    openDocument(request: { sessionId: string; document: WorkspaceDocumentRef }, signal?: AbortSignal) {
        return this.execute(request.sessionId, 'read', signal, (services, access) => services.documents.open(request.document, access));
    }
    @Remote({ name: 'readDocumentBytes', resources: { session: addressedSession } })
    readDocumentBytes(request: { sessionId: string; document: WorkspaceDocumentRef; options: WorkspaceByteReadOptions }, signal?: AbortSignal) {
        return this.execute(request.sessionId, 'read', signal, (services, access) => services.documents.bytes(request.document, request.options, access));
    }
    @Remote({ name: 'inspect', resources: { session: addressedSession } })
    inspect(request: { sessionId: string; path: string }, signal?: AbortSignal) {
        return this.execute(request.sessionId, 'read', signal, (services, access) => services.documents.inspect(request.path, access));
    }
    @Remote({ name: 'search', resources: { session: addressedSession } })
    search(request: { sessionId: string; query: string; limit: number }, signal?: AbortSignal) {
        return this.execute(request.sessionId, 'read', signal, (services, access) => services.documents.search(request.query, request.limit, access));
    }
    @Remote({ name: 'repositories', resources: { session: addressedSession } })
    repositories(request:{sessionId:string}, signal?: AbortSignal) {
        return this.execute(request.sessionId,'read',signal, async ({binding},access)=>{
            if (!access.gitOwner) throw new SourceAccessDenied();
            return repositories(binding,access.signal);
        });
    }
    private readonly views = new Map<string,Set<SessionId>>();
    private target(request:ForgeTarget, signal?:AbortSignal, write=false) {
        return this.execute(request.sessionId,write?'manage':'read',signal,async ({binding,mutations},access)=>{
            if(!access.gitOwner || (write && !mutations)) throw new SourceAccessDenied();
            const view = await forgeCheckout(this.ctx,binding,request,access.signal);
            await access.assertAllowed(binding.target,write?'manage':'read');
            return {...view,access,binding,key:JSON.stringify([request.sessionId,request.workspaceId,request.path])};
        });
    }
    @Remote({ name:'follow',mode:'stream',resources:{session:addressedSession} })
    async *follow(request:ForgeTarget, signal?:AbortSignal) {
        const {panel,session,key,access,binding} = await this.target(request,signal);
        const views=this.views.get(key)??new Set<SessionId>();
        this.views.set(key,views); views.add(session.id);
        try {
            for await (const frame of panel.follow(session,access.signal)) {
                await access.assertAllowed(binding.target,'read'); yield frame;
            }
        } finally { views.delete(session.id); if (!views.size) this.views.delete(key); }
    }
    @Remote({ name:'changesLens',mode:'stream',resources:{session:addressedSession} })
    async *changesLens(request:ForgeTarget, lens:ForgeLensRequest, signal?:AbortSignal) {
        const {panel,session,access,binding} = await this.target(request,signal);
        for await (const frame of panel.changesLens(session,lens,access.signal)) {
            await access.assertAllowed(binding.target,'read'); yield frame;
        }
    }
    @Remote({ name:'localDiff',resources:{session:addressedSession} })
    async localDiff(request:ForgeTarget,scope:ForgeLocalScope,signal?:AbortSignal) {
        const {panel,session,access}=await this.target(request,signal);
        return panel.localDiff(session,scope,access.signal);
    }
    @Remote({ name:'localText',resources:{session:addressedSession} })
    async localText(request:ForgeTarget,scope:ForgeLocalScope,path:string,signal?:AbortSignal) {
        const {panel,session,access}=await this.target(request,signal);
        return panel.localText(session,scope,path,access.signal);
    }
    @Remote({ name:'localCommits',resources:{session:addressedSession} })
    async localCommits(request:ForgeTarget,head:string|null,base:string|null,signal?:AbortSignal) {
        const {panel,session,access}=await this.target(request,signal);
        return panel.localCommits(session,head,base,access.signal);
    }
    @Remote({ name:'diffBases',resources:{session:addressedSession} })
    async diffBases(request:ForgeTarget,head:string|null,query:string,signal?:AbortSignal) {
        const {panel,session,access}=await this.target(request,signal);
        return panel.diffBases(session,head,query,access.signal);
    }
    @Remote({ name:'localWrite',resources:{session:addressedSession} })
    async localWrite(request:ForgeTarget,write:ForgeLocalWrite,signal?:AbortSignal) {
        const {panel,session,access}=await this.target(request,signal,true);
        return panel.localWrite(session,write,access.signal);
    }
    @Remote({ name:'refresh',resources:{session:addressedSession} })
    async refresh(request:ForgeTarget,signal?:AbortSignal) {
        const {panel,key,access}=await this.target(request,signal);
        for (const id of this.views.get(key)??[]) await panel.refresh(id,access.signal);
    }
    @Remote({ name:'revisit',resources:{session:addressedSession} })
    async revisit(request:ForgeTarget,signal?:AbortSignal) {
        const {panel,key,access}=await this.target(request,signal);
        for (const id of this.views.get(key)??[]) await panel.revisit(id,access.signal);
    }
    @Remote({ name: 'git', resources: { session: addressedSession } })
    git(request: WorkspaceGitQuery & {sessionId:string}, signal?: AbortSignal) {
        const { sessionId, ...query } = request;
        return this.execute(sessionId, 'read', signal, (services, access) => services.documents.git(query, access));
    }
    @Remote({ name: 'uploadInputs', resources: { session: addressedSession } })
    async uploadInputs(request: { sessionId: string; receiptIds: readonly string[]; clientUserMessageId?: string }, signal?: AbortSignal) {
        try {
            const { access, sourceAccess } = this.callAccess(signal), target = { hostId: this.options.localHostId, sessionId: request.sessionId };
            await access.assertAllowed(target, 'read');
            const input = await this.gateway.uploadInputs(request, sourceAccess, access.signal);
            access.signal.throwIfAborted(); await access.assertAllowed(target, 'read');
            return { input };
        } catch (error) { remoteError(error); }
    }
    private assertUploadOwner(): void {
        if (this.ctx.invocation?.peer.principal.kind !== 'owner') remoteError(new SourceAccessDenied());
    }
    @Remote({ name: 'beginUpload', resources: { session: (request: WorkspaceUploadStart) => [request.target.sessionId as SessionId] } })
    beginUpload(request: WorkspaceUploadStart, signal?: AbortSignal) {
        this.assertUploadOwner();
        return this.execute(request.target.sessionId, 'upload', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.uploads) throw new RemoteError('workspace-service/unavailable', 'Source uploads are not registered.', { reason: 'unconfigured' });
            return services.uploads.begin(request, access);
        });
    }
    @Remote({ name: 'uploadStatus', resources: { session: (request: WorkspaceUploadRequest) => [request.target.sessionId as SessionId] } })
    uploadStatus(request: WorkspaceUploadRequest, signal?: AbortSignal) {
        this.assertUploadOwner();
        return this.execute(request.target.sessionId, 'upload', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.uploads) throw new RemoteError('workspace-service/unavailable', 'Source uploads are not registered.', { reason: 'unconfigured' });
            return services.uploads.status(request, access);
        });
    }
    @Remote({ name: 'appendUpload', resources: { session: (request: SourceUploadChunk) => [request.target.sessionId as SessionId] } })
    appendUpload(raw: SourceUploadChunk, signal?: AbortSignal) {
        this.assertUploadOwner();
        const parsed = sourceUploadChunk.safeParse(raw);
        if (!parsed.success) remoteError(parsed.error);
        const request = parsed.data;
        return this.execute(request.target.sessionId, 'upload', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.uploads) throw new RemoteError('workspace-service/unavailable', 'Source uploads are not registered.', { reason: 'unconfigured' });
            const data = Buffer.from(request.data, 'base64');
            if (data.byteLength > SOURCE_UPLOAD_CHUNK_BYTES || data.toString('base64') !== request.data) {
                throw new SourceError('INVALID_REQUEST', 'The source upload chunk is not canonical or exceeds its limit.');
            }
            return services.uploads.append({ ...request, data }, access);
        });
    }
    @Remote({ name: 'finishUpload', resources: { session: (request: WorkspaceUploadRequest) => [request.target.sessionId as SessionId] } })
    finishUpload(request: WorkspaceUploadRequest, signal?: AbortSignal) {
        this.assertUploadOwner();
        return this.execute(request.target.sessionId, 'upload', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.uploads) throw new RemoteError('workspace-service/unavailable', 'Source uploads are not registered.', { reason: 'unconfigured' });
            return services.uploads.finish(request, access);
        });
    }
    @Remote({ name: 'cancelUpload', resources: { session: (request: WorkspaceUploadRequest) => [request.target.sessionId as SessionId] } })
    cancelUpload(request: WorkspaceUploadRequest, signal?: AbortSignal) {
        this.assertUploadOwner();
        return this.execute(request.target.sessionId, 'upload', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.uploads) throw new RemoteError('workspace-service/unavailable', 'Source uploads are not registered.', { reason: 'unconfigured' });
            return services.uploads.cancel(request, access);
        });
    }
    @Remote({ name: 'save', resources: { session: (request: WorkspaceFileSaveRequest) => [request.target.sessionId as SessionId] } })
    save(request: WorkspaceFileSaveRequest, signal?: AbortSignal) {
        return this.execute(request.target.sessionId, 'save', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.mutations) throw new RemoteError('workspace-service/unavailable', 'Source file mutations are not registered.', { reason: 'unconfigured' });
            return services.mutations.save(request, access);
        });
    }
    @Remote({ name: 'manage', resources: { session: (request: WorkspaceFileManageRequest) => [request.target.sessionId as SessionId] } })
    manage(request: WorkspaceFileManageRequest, signal?: AbortSignal) {
        return this.execute(request.target.sessionId, 'manage', signal, (services, access) => {
            if (request.target.hostId !== services.binding.target.hostId) throw new SourceAccessDenied();
            if (!services.mutations) throw new RemoteError('workspace-service/unavailable', 'Source file mutations are not registered.', { reason: 'unconfigured' });
            return services.mutations.manage(request, access);
        });
    }
    @Remote({ name: 'receipt', resources: { session: addressedSession } })
    receipt(request: { sessionId: string; operationId: string }, signal?: AbortSignal) {
        return this.execute(request.sessionId, 'read', signal, (services, access) => {
            if (!services.mutations) throw new RemoteError('workspace-service/unavailable', 'Source file mutations are not registered.', { reason: 'unconfigured' });
            return services.mutations.receipt(request.operationId, access);
        });
    }
}

export class HhpiSourceService extends TypertRemoteService {
    constructor(ctx: Context, private readonly gateway: SourceGateway, private readonly directory?: string) {
        super(ctx, 'hhpi');
        ctx.typert.resources.register('hhpiSource', { field: 'sourceId' });
    }
    private get access(): SourceAccess {
        // Capture this invocation-derived Context once per RPC, avoiding O(N) Cordis ReflectService Proxy allocations inside catalog filters.
        const remoteAccess = hostRemoteAccess(this.ctx);
        return resource => resource.kind === 'source' ? remoteAccess.allows({ kind: 'hhpiSource', id: resource.id })
            : remoteAccess.allows({ kind: 'session', id: resource.id as SessionId });
    }
    private async nativeInvocation<T>(invoke: (access: SourceAccess) => Promise<T>): Promise<T> {
        const access = this.access;
        try { return await invoke(access); } catch (error) { remoteError(error); }
    }
    @Remote({ name: 'nativeCapabilities', resources: { hhpiSource: addressedSource } })
    async nativeCapabilities(request: { sourceId: string }, signal?: AbortSignal) {
        return this.nativeInvocation(access => this.gateway.nativeCapabilities(request.sourceId, access, signal));
    }
    @Remote({ name: 'nativeCall', resources: { hhpiSource: addressedSource } })
    async nativeCall(request: CodexCall, signal?: AbortSignal) {
        return this.nativeInvocation(access => this.gateway.nativeCall(request, access, signal));
    }
    @Remote({ name: 'nativeReceipt', resources: { hhpiSource: addressedSource } })
    async nativeReceipt(request: CodexCall, signal?: AbortSignal) {
        return this.nativeInvocation(access => this.gateway.nativeReceipt(request, access, signal));
    }
    @Remote({ name: 'nativeReply', resources: { hhpiSource: addressedSource } })
    async nativeReply(request: CodexReply) {
        return this.nativeInvocation(access => this.gateway.nativeReply(request, access));
    }
    @Remote({ name: 'nativeEvents', resources: { hhpiSource: addressedSource } })
    async nativeEvents(request: CodexEventsRequest, signal?: AbortSignal) {
        return this.nativeInvocation(access => this.gateway.nativeEvents(request, access, signal));
    }
    @Remote('catalog')
    async catalog(signal?: AbortSignal): Promise<SourceCatalog> {
        try {
            const catalog = await this.gateway.catalog(this.access, signal);
            return { ...catalog, ...(this.directory ? { storageScope: sourceStorageScope(this.directory, principalOf(this.ctx.invocation)) } : {}) };
        } catch (error) { remoteError(error); }
    }
    @Remote('catalogDelta')
    async catalogDelta(request: SourceCatalogDeltaRequest, signal?: AbortSignal): Promise<SourceCatalogDelta> {
        try {
            const delta = await this.gateway.catalogDelta(request, this.access, signal);
            return { ...delta, ...(this.directory ? { storageScope: sourceStorageScope(this.directory, principalOf(this.ctx.invocation)) } : {}) };
        } catch (error) { remoteError(error); }
    }
    @Remote({ name: 'read', resources: { session: addressedSession } })
    async read(request: SourceReadRequest, signal?: AbortSignal): Promise<SourcePage> { try { return await this.gateway.read(request, this.access, signal); } catch (error) { remoteError(error, true); } }
    @Remote({ name: 'resolve', resources: { session: addressedSession } })
    async resolve(request: { sessionId: string }, signal?: AbortSignal): Promise<SourceSession> {
        try { return await this.gateway.resolve(request.sessionId, this.access, signal); } catch (error) { remoteError(error); }
    }
    @Remote({ name: 'changes', mode: 'stream', resources: { session: addressedSession } })
    async *changes(request: SourceChangesRequest, signal?: AbortSignal): RemoteStream<SourceChanges> {
        try { yield* this.gateway.changes(request, this.access, signal); } catch (error) { remoteError(error, true); }
    }
    @Remote({ name: 'upload', resources: { session: addressedSession } })
    async upload(request: SourceUploadRequest, signal?: AbortSignal) { try { return await this.gateway.upload(request, this.access, signal); } catch (error) { remoteError(error); } }
    @Remote({ name: 'operate', resources: { session: addressedSession } })
    async operate(request: SourceOperation): Promise<SourceReceipt> { try { return await this.gateway.operate(request, this.access); } catch (error) { remoteError(error); } }
    @Remote({ name: 'receipt', resources: { session: addressedSession } })
    async receipt(request: SourceOperation, signal?: AbortSignal): Promise<SourceReceipt | null> {
        try { return await this.gateway.receipt(request, this.access, signal); } catch (error) { remoteError(error); }
    }
    @Remote({ name: 'create', resources: { hhpiSource: addressedSource } })
    async create(request: SourceCreateRequest): Promise<SourceCreationReceipt> { try { return await this.gateway.create(request, this.access); } catch (error) { remoteError(error); } }
    @Remote({ name: 'resource', resources: { session: addressedSession } })
    async resource(request: SourceResourceRequest, signal?: AbortSignal): Promise<SourceResource> { try { return await this.gateway.resource(request, this.access, signal); } catch (error) { remoteError(error); } }
}
export function installSources(ctx: Context, sources: readonly DirectSourceConfig[], directory: string, workspaces: readonly SourceWorkspaceConfig[] = [], turnChanges?: NativeTurnChanges): SourceGateway {
    if (workspaces.length) requireTerminalOwnerFactory();
    const uploadReceipts = new Map<string, string>();
    const local = new Set(workspaces.filter(entry => entry.provider === 'local-system').map(entry => entry.sourceId));
    const adapters = sources.map(source => {
        const cache = join(directory, createHash('sha256').update(JSON.stringify([source.machineId, source.id, source.engine])).digest('hex'));
        uploadReceipts.set(source.id, join(cache, 'uploads'));
        if (source.engine !== 'codex') return new DirectAcpAdapter(source, cache, () => {
            // Cordis property access requires injection even when it is provided.
            const runtime = ctx.get('dshRemote') as { createAcpSourcePort(backend: DirectAcpConfig['engine'], storageDir?: string): AcpSourcePort } | undefined;
            if (!runtime) throw new SourceError('TARGET_UNAVAILABLE', 'The Remote Agent service is unavailable on this Host.');
            return runtime.createAcpSourcePort(source.engine, cache);
        }, local.has(source.id), local.has(source.id) ? turnChanges : undefined);
        return new DirectCodexAdapter(source, cache, { localImageFiles: local.has(source.id), changes: local.has(source.id) ? turnChanges : undefined });
    });
    const gateway = new SourceGateway(adapters, { refreshMs: 15_000, turnChanges });
    const warmTimer = setTimeout(() => { gateway.warmCatalog(); }, 25);
    warmTimer.unref?.();
    new HhpiSourceService(ctx, gateway, directory);
    new SourceWorkspaceService(ctx, gateway, { localHostId: 'local', scopeId: directory });
    new SourceTerminalService(ctx, gateway, { localHostId: 'local', scopeId: directory });
    new SourceNavigationService(ctx, gateway);
    installLocalSourceWorkspaces(ctx, gateway, sources, workspaces, directory, uploadReceipts);
    // The official exact Fetch registry admits only owner Peers. It supplies
    // the same account scope as owner RPC, and the same exact source resolver.
    installSourceUploadRoute(ctx, (sessionId, signal) => {
        const target = { hostId: 'local', sessionId };
        const access: WorkspaceAccess = { scope: sourceStorageScope(directory), signal,
            assertAllowed(value) { signal.throwIfAborted(); if (value.hostId !== target.hostId || value.sessionId !== target.sessionId) throw new SourceAccessDenied(); } };
        return withWorkspaceService(target, 'upload', access,
            createSourceWorkspaceProviders({ localHostId: 'local', gateway, sourceAccess: () => true, action: 'upload' }),
            async services => ({ services, access }));
    });
    installSourceDownloadRoute(ctx, (sessionId, signal) => {
        const target = { hostId: 'local', sessionId };
        const access: WorkspaceAccess = { scope: sourceStorageScope(directory), signal,
            assertAllowed(value) { signal.throwIfAborted(); if (value.hostId !== target.hostId || value.sessionId !== target.sessionId) throw new SourceAccessDenied(); } };
        return withWorkspaceService(target, 'read', access,
            createSourceWorkspaceProviders({ localHostId: 'local', gateway, sourceAccess: () => true, action: 'read' }),
            async services => ({ services, access }));
    });
    // The official index belongs to the owner. Non-owner clients adopt their
    // invocation-derived scope from catalog before any retained write can run.
    ctx.inject(['webServer'], webCtx => {
        webCtx.effect(() => installWideServerTiming(webCtx.webServer), 'hhpi: wide Server-Timing');
        webCtx.on('webserver/index-inject', table => { table.push({ kind: 'global', name: '__HHPI_STORAGE_SCOPE__', value: sourceStorageScope(directory) }); });
    });
    ctx.effect(() => () => { clearTimeout(warmTimer); return gateway.dispose(); }, 'hhpi: native source ownership');
    return gateway;
}
