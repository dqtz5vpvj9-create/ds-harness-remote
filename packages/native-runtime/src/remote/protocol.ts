import { z } from 'zod';
import type { FileUploadValue } from '@deepseek-ai/dsh-client-file-upload/types'
/** HHPI source wire, v1. Native DSH continues using its unchanged federation wire. */
import type { CodexAccessBridge } from './codex-access-bridge.ts';
import type { SessionEvent } from '@deepseek-ai/dsh-session';
import type { ImageAttachmentRef } from '@deepseek-ai/dsh-attachment';

export interface SourceIdentity { machineId: string; sourceId: string; engine: string; nativeId: string }
export function sourceSessionId(source: SourceIdentity): string {
    return `hhpi:${[source.machineId, source.sourceId, source.engine, source.nativeId].map(encodeURIComponent).join(':')}`;
}
/** Prefix recognition also captures invalid IDs, so they never fall through to local resources. */
export function isSourceSessionId(value: string): boolean { return value.startsWith('hhpi:'); }
const PARSED_SOURCE_SESSION_ID_CACHE = new Map<string, Readonly<SourceIdentity>>();
export function parseSourceSessionId(value: string): SourceIdentity {
    const cached = PARSED_SOURCE_SESSION_ID_CACHE.get(value);
    if (cached) return { ...cached };
    const parts = value.split(':');
    if (parts.length !== 5 || parts.shift() !== 'hhpi') throw new Error('Invalid source session identity');
    let decoded: string[];
    try { decoded = parts.map(decodeURIComponent); } catch { throw new Error('Invalid source session identity'); }
    if (decoded.some(part => part.length === 0 || part.includes('\0'))) throw new Error('Invalid source session identity');
    const [machineId, sourceId, engine, nativeId] = decoded as [string, string, string, string];
    const identity = Object.freeze({ machineId, sourceId, engine, nativeId });
    if (sourceSessionId(identity) !== value) throw new Error('Non-canonical source session identity');
    if (PARSED_SOURCE_SESSION_ID_CACHE.size >= 8192) PARSED_SOURCE_SESSION_ID_CACHE.clear();
    PARSED_SOURCE_SESSION_ID_CACHE.set(value, identity);
    return { ...identity };
}

/** seq is allocated once by the source index, never by a browser or a page. */
export interface SourceEntry { type: 'event'; event: SessionEvent }
export interface SourceCapabilities { send: boolean; steer: boolean; cancel: boolean; approve: boolean; files: boolean; images?: boolean | undefined; queueOwner?: 'source' | 'client' | 'none' | undefined; imageDelivery?: 'inline' | 'remote-path' | undefined }
export interface SourceApproval { id: string; method: string; turnId: string | null; itemId: string | null; params: Record<string, unknown> }
export interface SourceBackgroundActivity {
    state: 'running' | 'interrupted';
    runningCount: number;
    interruptedCount: number;
    awaitingWakeup: boolean;
    cause?: 'engine_restarted' | 'user_canceled' | 'task_canceled' | 'provider_error' | undefined;
    interruptionId?: string | undefined;
    summary?: string | undefined;
    updatedAt: number;
}
/** Catalog tie-breaker retained on local projections, outside the wire schema. */
export const catalogCreatedAt = Symbol('catalogCreatedAt');
export interface SourceSession extends SourceIdentity {
    [catalogCreatedAt]?: number;
    id: string; title: string; cwd: string; updatedAt: number;
    status: 'idle' | 'running' | 'waiting' | 'offline'; activeTurnId: string | null;
    /** Legacy status=offline remains readable; new sources retain execution state across outages. */
    connection?: { state: 'online' | 'offline'; observedAt: number } | undefined;
    capabilities: SourceCapabilities; pendingRequests: SourceApproval[];
    backgroundActivity?: SourceBackgroundActivity | undefined;
    queueRevision?: number | undefined;
    codex?: { model: string | null; reasoningEffort: string | null; parentThreadId: string | null; agentNickname: string | null; settings?: Record<string, unknown> | undefined } | undefined;
    agent?: {
        provider: string;
        model: string;
        inputIssue?: 'quota_exhausted' | undefined;
        reasoningEffort?: string | undefined;
        parentNativeId?: string | undefined;
        agentRole?: string | undefined;
        mode?: string | undefined;
        contextPressure?: { pressureTokens?: number | undefined; contextWindow?: number | undefined } | undefined;
        availableCommands?: Array<{ name: string; description?: string | undefined }> | undefined;
    } | undefined;
    /** Exact pre-cutover resource, advertised only by its verified native owner. */
    legacyOrigin?: { hubId: string; sessionId: string } | undefined;
}
export interface SourceReadRequest { sessionId: string; before?: number; after?: number; around?: number; limit?: number; epoch?: string }
export interface SourcePage {
    session: SourceSession; epoch: string; version: number; entries: SourceEntry[];
    /** Exclusive boundaries of body entries; dependencies never advance these. */
    before: number | null; after: number | null; hasBefore: boolean; hasAfter: boolean;
    context: number[];
    turns?: SourceTurnSummary[] | undefined;
}
export const sourceTurnSummarySchema = z.strictObject({
    turn: z.number().int().nonnegative(), anchorSeq: z.number().int().nonnegative(),
    title: z.string(), toolCount: z.number().int().nonnegative(), time: z.number(),
});
export type SourceTurnSummary = z.infer<typeof sourceTurnSummarySchema>;
const id = z.string().min(1).max(2048).refine(value => !value.includes('\0'));
const seq = z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER);
const approval = z.strictObject({ id, method: z.string(), turnId: id.nullable(), itemId: id.nullable(), params: z.record(z.string(), z.unknown()) });
export const sourceBackgroundActivitySchema: z.ZodType<SourceBackgroundActivity> = z.strictObject({
    state: z.enum(['running', 'interrupted']),
    runningCount: z.number().int().nonnegative(),
    interruptedCount: z.number().int().nonnegative(),
    awaitingWakeup: z.boolean(),
    cause: z.enum(['engine_restarted', 'user_canceled', 'task_canceled', 'provider_error']).optional(),
    interruptionId: z.string().max(256).optional(),
    summary: z.string().max(512).optional(),
    updatedAt: z.number().finite(),
});
export const sourceSessionSchema: z.ZodType<SourceSession> = z.strictObject({ id, sourceId: id, machineId: id, engine: z.string(), nativeId: id,
    title: z.string(), cwd: z.string(), updatedAt: z.number().finite(), status: z.enum(['idle', 'running', 'waiting', 'offline']), activeTurnId: id.nullable(),
    connection: z.strictObject({ state: z.enum(['online', 'offline']), observedAt: z.number().finite() }).optional(),
    capabilities: z.strictObject({ send: z.boolean(), steer: z.boolean(), cancel: z.boolean(), approve: z.boolean(), files: z.boolean(), images: z.boolean().optional(), queueOwner: z.enum(['source', 'client', 'none']).optional(), imageDelivery: z.enum(['inline', 'remote-path']).optional() }), pendingRequests: z.array(approval),
    backgroundActivity: sourceBackgroundActivitySchema.optional(),
    queueRevision: z.number().int().nonnegative().optional(),
    codex: z.strictObject({ model: z.string().nullable(), reasoningEffort: z.string().nullable(), parentThreadId: z.string().nullable(), agentNickname: z.string().nullable(), settings: z.record(z.string(), z.unknown()).optional() }).optional(),
    agent: z.strictObject({
        provider: id,
        model: z.string(),
        inputIssue: z.literal('quota_exhausted').optional(),
        reasoningEffort: z.string().optional(),
        parentNativeId: z.string().optional(),
        agentRole: z.string().optional(),
        mode: z.string().optional(),
        contextPressure: z.strictObject({
            pressureTokens: seq.optional(),
            contextWindow: z.number().int().positive().max(Number.MAX_SAFE_INTEGER).optional(),
        }).optional(),
        availableCommands: z.array(z.strictObject({
            name: z.string().min(1).max(256),
            description: z.string().max(2048).optional(),
        })).max(256).optional(),
    }).optional(),
    legacyOrigin: z.strictObject({ hubId: id, sessionId: id }).optional() });
// The source normalizer uses the pinned DSH event validator. The wire additionally
// bounds structural identity; browser code cannot submit event payloads to Host.
export const sourceEntrySchema = z.strictObject({ type: z.literal('event'), event: z.object({ seq, type: z.string().min(1), time: z.number().finite(), data: z.unknown() }).passthrough() }) as unknown as z.ZodType<SourceEntry>;
export const sourcePageSchema = z.strictObject({
    session: sourceSessionSchema, epoch: id, version: seq, entries: z.array(sourceEntrySchema),
    before: seq.nullable(), after: seq.nullable(), hasBefore: z.boolean(), hasAfter: z.boolean(),
    context: z.array(seq), turns: z.array(sourceTurnSummarySchema).optional(),
});
export interface SourceChanges {
    session: SourceSession; epoch: string; base: number; version: number; reset: boolean;
    upserts: SourceEntry[]; removed: number[];
}
export interface SourceChangesRequest { sessionId: string; epoch: string; version: number }
export interface SourceOperationId { sessionId: string; operationId: string }
export interface SourceOperation extends SourceOperationId {
    kind: 'send' | 'steer' | 'cancel' | 'approve';
    text?: string; turnId?: string; requestId?: string;
    response?: Record<string, unknown>;
    files?: string[];
    images?: Array<{ mediaType: 'image/png' | 'image/jpeg' | 'image/webp' | 'image/gif'; data: string }>;
    decision?: 'accept' | 'acceptForSession' | 'decline' | 'cancel';
}
export interface SourceReceipt {
    operationId: string; sessionId: string; status: 'accepted' | 'rejected' | 'indeterminate';
    message: string; turnId?: string;
    /** A native write was proven not to have been dispatched. Only this result permits the same ID to retry. */
    retryable?: true;
    /** Native user-message coordinates, never inferred from matching text. */
    observed?: { epoch: string; seq: number };
    /** The original execution owner durably stores this exact local ID; this says nothing about native execution or completion. */
    ownerAdmission?: { localId: string; state: 'queued' | 'dispatching' | 'indeterminate' | 'consumed' };
}
export interface SourceUploadRequest { sessionId: string; operationId: string; name: string; data: string }
export interface SourceResourceRequest { sessionId: string; path: string }
export interface SourceResource { encoding: 'base64'; content: string; mimeType: string; attachment?: ImageAttachmentRef }
export interface SourceCreateRequest { sourceId: string; operationId: string; cwd?: string; antigravityAccount?: string; worktree?: true }
export interface SourceCreationReceipt { sourceId: string; operationId: string; status: 'accepted' | 'rejected' | 'indeterminate'; message: string; session?: SourceSession }
export type SourceCatalogSourceEntry = { id: string; machineId: string; engine: string; online: boolean; create: boolean; lastErrorCode?: string | undefined; lastErrorMessage?: string | undefined };
export interface SourceCatalog {
    protocol: 1;
    legacyHapi: boolean;
    storageScope?: string;
    revision?: number | undefined;
    sessions: SourceSession[];
    sources: SourceCatalogSourceEntry[];
}
export interface SourceCatalogDeltaRequest {
    sinceRevision?: number | undefined;
    limit?: number | undefined;
}
export interface SourceCatalogDelta {
    protocol: 1;
    legacyHapi: boolean;
    storageScope?: string;
    revision: number;
    reset: boolean;
    partial?: boolean | undefined;
    upserted: SourceSession[];
    removedIds: string[];
    sources: SourceCatalogSourceEntry[];
}

/** Each adapter owns its native protocol and operations. It never creates a DSH Agent. */
/** Internal to the owner Host. No prompt or re-dispatch capability is needed. */
export interface DeliveryReceiptReader {
    receiptById(request: SourceOperationId, signal?: AbortSignal): Promise<SourceReceipt | null>;
}
export interface SourceAdapter extends Partial<DeliveryReceiptReader> {
    readonly id: string; readonly machineId: string; readonly engine: string;
    readonly nativeAccess?: Pick<CodexAccessBridge, 'capabilities' | 'call' | 'reply' | 'readEvents'>;
    upload?(request: SourceUploadRequest, signal?: AbortSignal): Promise<FileUploadValue>;
    list(signal?: AbortSignal): Promise<SourceSession[]>;
    /** Resolve an authorized original identity without waiting for the complete directory. */
    resolve?(sessionId: string, signal?: AbortSignal): Promise<SourceSession>;
    read(request: SourceReadRequest, signal?: AbortSignal): Promise<SourcePage>;
    changes(request: SourceChangesRequest, signal?: AbortSignal): AsyncIterable<SourceChanges>;
    operate(request: SourceOperation): Promise<SourceReceipt>;
    /** Read an existing immutable operation identity without creating or executing it. */
    receipt?(request: SourceOperation, signal?: AbortSignal): Promise<SourceReceipt | null>;
    create?(request: SourceCreateRequest, prepareWorktree?: () => Promise<string>): Promise<SourceCreationReceipt>;
    readResource?(request: SourceResourceRequest, signal?: AbortSignal): Promise<SourceResource>;
    dispose(): void | Promise<void>;
}
export interface DirectCodexConfig {
    id: string; machineId: string; engine: 'codex'; endpoint?: string;
    command?: string; args?: string[]; cwd?: string; codexHome?: string;
    /** shared/default: explicit sends may resume the same persisted thread when
     * the operator verified that all writers use the native cross-process lock.
     * exclusive: the operator assigns this Codex home to this app-server and
     * also permits explicit resume on older runtimes. Reads never resume. */
    ownership?: 'shared' | 'exclusive';
    /** Operator-verified source capability; never inferred from a version string. */
    writerLock?: 'native';
    /** Source-local, read-only native metadata helper for a forwarded app-server. */
    historyMetadata?: { command: string; args?: string[] };
}
/** Native DSH uses its official paired Host, without an HHPI adapter. */
export type DirectAcpEngine = 'antigravity' | 'claude' | 'cursor' | 'pi' | 'opencode' | 'hermes';
export const directAcpEngineSchema = z.enum(['antigravity', 'claude', 'cursor', 'pi', 'opencode', 'hermes']);
export interface DirectAcpConfig { id: string; machineId: string; engine: DirectAcpEngine; cwd?: string }
export type DirectSourceConfig = DirectCodexConfig | DirectAcpConfig;
