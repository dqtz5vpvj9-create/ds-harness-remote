import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Context } from '@deepseek-ai/cordis';
import { RemoteError } from '@deepseek-ai/dsh-typert-protocol';
import { DirectAcpAdapter, type AcpSourcePort, type AcpSourceSnapshot } from '../src/remote/acp-adapter.ts';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import { CodexRpc, type NativeNotification } from '../src/remote/codex-rpc.ts';
import { SourceEventIndex } from '../src/remote/event-index.ts';
import { SourceGateway } from '../src/remote/gateway.ts';
import { nativeMetadataGenerations } from '../src/remote/codex-metadata-core.mjs';
import { sourceSessionId, type DirectCodexConfig, type SourceSession } from '../src/remote/protocol.ts';
import { LocalSourceFileOwner } from '../src/workspace/source-files.ts';
import { SourceArtifactDocuments } from '../src/workspace/source-artifacts.ts';
import { SourceNavigationService } from '../src/workspace/source-navigation-service.ts';
import { SOURCE_NAVIGATION_REMOTE } from '../src/workspace/source-navigation-api.ts';
import type { WorkspaceAccess, WorkspaceBinding, WorkspaceDocumentService } from '../src/workspace/service-types.ts';
import { MAX_DOCUMENT_BYTES } from '../src/workbench-types.ts';

const TMP_BASE = '/mnt/cache/data-cache';

async function makeTempDir(t: test.TestContext, prefix: string): Promise<string> {
    const dir = await mkdtemp(join(TMP_BASE, prefix));
    t.after(() => rm(dir, { recursive: true, force: true }));
    return dir;
}

function makeSession(overrides: Partial<SourceSession> = {}): SourceSession {
    const base = {
        machineId: 'm1',
        sourceId: 'src-1',
        engine: 'codex',
        nativeId: 'thread-1',
    };
    const id = sourceSessionId({
        machineId: overrides.machineId ?? base.machineId,
        sourceId: overrides.sourceId ?? base.sourceId,
        engine: overrides.engine ?? base.engine,
        nativeId: overrides.nativeId ?? base.nativeId,
    });
    return {
        ...base,
        id,
        title: 'Initial Title',
        cwd: '/workspace',
        updatedAt: 100,
        status: 'idle',
        activeTurnId: null,
        pendingRequests: [],
        capabilities: { send: true, steer: true, cancel: true, approve: false, files: true },
        ...overrides,
    };
}

// ============================================================================
// BUG 1: DirectCodexAdapter owner.rewrite livelock after thread/reverted or compact
// ============================================================================
test('BUG-1: DirectCodexAdapter recovers cleanly after thread/reverted instead of livelocking with SupersededObservation', async t => {
    const root = await makeTempDir(t, 'utg-audit-codex-rewrite-');
    const config: DirectCodexConfig = { id: 'codex-rw', machineId: 'm1', engine: 'codex', ownership: 'shared', writerLock: 'native' };
    const listeners = new Set<(value: NativeNotification) => void>();
    let generationCoords = 'coord-v1';
    let messageText = 'before revert';
    const thread = () => ({ id: 't-revert', name: 'Revert Test', cwd: root, createdAt: 1, updatedAt: 100, status: { type: 'idle' as const } });

    const adapter = new DirectCodexAdapter(config, root, {
        readMetadata: async () => ({
            coordinates: generationCoords,
            items: [{
                turnId: 'turn-1',
                itemId: 'msg-1',
                predecessorId: null,
                ordinal: 1,
                startedAtMs: 1000,
                completedAtMs: 1001,
                revision: 1,
                item: { id: 'msg-1', type: 'userMessage', content: [{ type: 'text', text: messageText }] },
            }],
            turns: [{ id: 'turn-1', ordinal: 1, endOrdinal: 1, status: 'completed', startedAt: 1, completedAt: 2 }],
            first: 1,
            last: 1,
            hasBefore: false,
            hasAfter: false,
        }),
        readQuestions: async () => ({ coordinates: generationCoords, items: [], reset: false, more: false, through: 1 }),
        rpc: new class extends CodexRpc {
            override onNotification(listener: (value: NativeNotification) => void) {
                listeners.add(listener);
                return () => { listeners.delete(listener); };
            }
            override get online() { return true; }
            override get currentGeneration() { return 1; }
            override async connect() { return { userAgent: 'Codex fixture', codexHome: root, platformOs: 'linux', platformFamily: 'unix' }; }
            override async request<T>(method: string): Promise<T> {
                if (method === 'thread/read') return { thread: thread() } as T;
                if (method === 'thread/loaded/list') return { data: ['t-revert'], nextCursor: null } as T;
                if (method === 'thread/list') return { data: [thread()], nextCursor: null } as T;
                throw new Error(`Unexpected method ${method}`);
            }
        }(config),
    });
    t.after(() => adapter.dispose());

    const sid = sourceSessionId({ machineId: 'm1', sourceId: 'codex-rw', engine: 'codex', nativeId: 't-revert' });
    const before = await adapter.read({ sessionId: sid, limit: 160 });
    assert.ok(before.entries.some(e => e.event.type === 'user/message'));

    // Simulate thread/reverted notification (sets owner.rewrite = true, owner.full = true)
    generationCoords = 'coord-v2';
    messageText = 'after revert';
    for (const fn of listeners) fn({ method: 'thread/reverted', params: { threadId: 't-revert' } });

    // Reading after revert MUST clear old epoch and return the rewritten history instead of throwing SupersededObservation
    const after = await adapter.read({ sessionId: sid, limit: 160 });
    assert.notEqual(after.epoch, before.epoch);
    const userMsg = after.entries.find(e => e.event.type === 'user/message');
    assert.ok(userMsg);
    assert.equal((userMsg.event.data as { content: Array<{ text?: string }> }).content[0]?.text, 'after revert');
});

// ============================================================================
// BUG 2: DirectAcpAdapter incremental refresh (baseOffset > 0) loses turn/step/call deps
// ============================================================================
test('BUG-2: DirectAcpAdapter preserves turn/step/message dependencies on incremental slice edits where turn started before baseOffset', async t => {
    const root = await makeTempDir(t, 'utg-audit-acp-deps-');
    const freeze = <T extends object>(v: T): T => {
        for (const child of Object.values(v)) if (child && typeof child === 'object') freeze(child as object);
        return Object.freeze(v);
    };

    const e0 = freeze({ type: 'turn/start' as const, seq: 1, time: 1000, data: { turn: 1 } });
    const e1 = freeze({ type: 'user/message' as const, seq: 2, time: 1001, surfaceOp: 'append' as const, data: { id: 'm1', role: 'user', content: [{ type: 'text', text: 'Run tool' }], source: { kind: 'user' } } });
    const e2 = freeze({ type: 'step/start' as const, seq: 3, time: 1002, data: { turn: 1, step: 1 } });
    const e3 = freeze({ type: 'assistant/message' as const, seq: 4, time: 1003, surfaceOp: 'append' as const, data: { turn: 1, step: 1, stream: [], message: { id: 'm2', role: 'assistant', content: [{ type: 'tool-call', id: 'c1', name: 'bash', arguments: '{}' }], source: { kind: 'model', provider: 'claude', model: 'sonnet' } } } });
    const e4 = freeze({ type: 'tool/call' as const, seq: 5, time: 1004, data: { turn: 1, step: 1, callId: 'c1', name: 'bash', arguments: '{}' } });
    const e5Initial = freeze({ type: 'tool/result' as const, seq: 6, time: 1005, surfaceOp: 'append' as const, data: { turn: 1, step: 1, message: { id: 'm3', role: 'tool', toolCallId: 'c1', source: { kind: 'tool', callId: 'c1' }, content: [{ type: 'text', text: 'partial' }] } } });
    const e5Updated = freeze({ type: 'tool/result' as const, seq: 6, time: 1006, surfaceOp: 'append' as const, data: { turn: 1, step: 1, message: { id: 'm3', role: 'tool', toolCallId: 'c1', source: { kind: 'tool', callId: 'c1' }, content: [{ type: 'text', text: 'final output' }] } } });
    const e6 = freeze({ type: 'assistant/message' as const, seq: 7, time: 1007, surfaceOp: 'append' as const, data: { turn: 1, step: 1, stream: [], message: { id: 'm4', role: 'assistant', content: [{ type: 'text', text: 'Done!' }], source: { kind: 'model', provider: 'claude', model: 'sonnet' } } } });

    let phase = 1;
    const allEntriesPhase1 = [e0, e1, e2, e3, e4, e5Initial].map(event => ({ type: 'event' as const, event }));
    const allEntriesPhase2 = [e0, e1, e2, e3, e4, e5Updated, e6].map(event => ({ type: 'event' as const, event }));

    const port: AcpSourcePort = {
        list: async () => [],
        read: async (_nativeId, options): Promise<AcpSourceSnapshot> => {
            if (phase === 1) {
                return { nativeId: 'acp-1', cwd: root, title: 'ACP Deps', updatedAt: 1005, running: true, entries: allEntriesPhase1 };
            }
            // When called with incremental options, return slice starting at baseOffset=4 (anchor e4 matches rawImmutable[4], e5 mutated, e6 appended)
            if (options?.knownCount) {
                return {
                    nativeId: 'acp-1', cwd: root, title: 'ACP Deps', updatedAt: 1007, running: false,
                    baseOffset: 4,
                    entries: [e4, e5Updated, e6].map(event => ({ type: 'event' as const, event })),
                };
            }
            return { nativeId: 'acp-1', cwd: root, title: 'ACP Deps', updatedAt: 1007, running: false, entries: allEntriesPhase2 };
        },
        create: async () => { throw new Error('unused'); },
        call: async () => ({}),
        close: async () => {},
    };

    const adapter = new DirectAcpAdapter({ id: 'acp-src', machineId: 'm1', engine: 'claude' }, root, () => port, false);
    t.after(() => adapter.dispose());
    const sid = sourceSessionId({ machineId: 'm1', sourceId: 'acp-src', engine: 'claude', nativeId: 'acp-1' });

    await adapter.read({ sessionId: sid, limit: 160 });
    phase = 2;
    // Page reading ONLY the newly appended assistant/message (seq=7)
    // MUST still include turn/start (seq=1) and step/start (seq=3) in context dependencies!
    const page = await adapter.read({ sessionId: sid, limit: 1 });
    const seqs = new Set(page.entries.map(e => e.event.seq));
    assert.ok(seqs.has(7), `expected appended assistant/message (seq=7), got seqs=${[...seqs]}`);
    assert.ok(seqs.has(1), `expected turn/start (seq=1) in context dependencies, got seqs=${[...seqs]}`);
    assert.ok(seqs.has(3), `expected step/start (seq=3) in context dependencies, got seqs=${[...seqs]}`);
    assert.equal(page.turns?.length, 1);
});

// ============================================================================
// BUG 3: SourceEventIndex.edit() nested inside batch() silently drops session metadata
// ============================================================================
test('BUG-3: SourceEventIndex.edit() nested inside batch() persists updated SourceSession metadata and publishes journal frame', () => {
    const initial = makeSession({ title: 'V1', status: 'idle', updatedAt: 100 });
    const updated = makeSession({ title: 'V2', status: 'running', activeTurnId: 'turn-9', updatedAt: 200 });
    const index = new SourceEventIndex(':memory:', initial);
    try {
        let notified = 0;
        const v0 = index.version;
        index.batch(initial, () => {
            index.edit(updated, () => {
                // Only session metadata changed inside nested edit
            });
        });
        assert.equal(index.session.title, 'V2');
        assert.equal(index.session.status, 'running');
        assert.equal(index.session.activeTurnId, 'turn-9');
        assert.equal(index.version, v0 + 1);
        void notified;
    } finally {
        index.dispose();
    }
});

// ============================================================================
// BUG 4: LocalSourceFileOwner.documents.inspect() allows workspace path escape
// ============================================================================
test('BUG-4: LocalSourceFileOwner.documents.inspect() rejects path traversal and symlink escapes outside workspace', async t => {
    const dir = await makeTempDir(t, 'utg-audit-inspect-escape-');
    const root = join(dir, 'ws');
    const secretDir = join(dir, 'secret');
    await mkdir(root);
    await mkdir(secretDir);
    await writeFile(join(secretDir, 'cred.txt'), 'top-secret');
    await symlink(secretDir, join(root, 'escape-link'));

    const lifetime = new AbortController();
    const owner = new LocalSourceFileOwner({ database: join(dir, 'receipts.sqlite'), signal: lifetime.signal });
    t.after(async () => { lifetime.abort(); await owner.close(); });

    const binding: WorkspaceBinding = {
        target: { hostId: 'local', sessionId: 's1' },
        machineId: 'm1',
        workspaceId: 'ws-1',
        root,
        pathStyle: 'posix',
    };
    const access: WorkspaceAccess = { scope: 'acct', signal: new AbortController().signal, assertAllowed() {} };
    const services = owner.workspace(binding);

    await assert.rejects(services.documents.inspect('../secret', access), error => error instanceof RemoteError);
    await assert.rejects(services.documents.inspect('../secret/cred.txt', access), error => error instanceof RemoteError);
    await assert.rejects(services.documents.inspect('escape-link/cred.txt', access), error => error instanceof RemoteError);
});

// ============================================================================
// BUG 5: SourceArtifactDocuments.collect rejects offset-only reads & exact 64MiB boundary reads
// ============================================================================
test('BUG-5: SourceArtifactDocuments.bytes() supports offset-only range reads and exact MAX_DOCUMENT_BYTES chunk boundaries', async t => {
    const receipts = await makeTempDir(t, 'utg-audit-artifact-range-');
    const smallId = crypto.randomUUID();
    const smallBytes = new Uint8Array([10, 20, 30, 40, 50]);
    const largeId = crypto.randomUUID();
    const largeTotal = MAX_DOCUMENT_BYTES + 1024;
    const session = makeSession();
    const binding: WorkspaceBinding = { target: { hostId: 'local', sessionId: session.id }, machineId: 'm1', workspaceId: 'ws', root: '/workspace', pathStyle: 'posix' };
    const access: WorkspaceAccess = { scope: 'acct', signal: new AbortController().signal, assertAllowed() {} };

    await writeFile(join(receipts, `${smallId}.json`), JSON.stringify({ sessionId: session.id, value: { file: { attachmentId: smallId, name: 'small.bin', bytes: smallBytes.length } } }));
    await writeFile(join(receipts, `${largeId}.json`), JSON.stringify({ sessionId: session.id, value: { file: { attachmentId: largeId, name: 'large.bin', bytes: largeTotal } } }));

    let largeChunksPulled = 0;
    const documents = new SourceArtifactDocuments({
        receipts,
        store: {
            async *readFileStream(file) {
                if (file.attachmentId === smallId) {
                    yield smallBytes;
                    return;
                }
                const chunk = new Uint8Array(1024 * 1024).fill(9);
                for (let remaining = largeTotal; remaining > 0; remaining -= chunk.length) {
                    largeChunksPulled++;
                    yield chunk.subarray(0, Math.min(chunk.length, remaining));
                }
            },
            async readImage() { throw new Error('unused'); },
        },
    }).compose(binding, {} as WorkspaceDocumentService);

    // 6a: Offset-only range read (length omitted) on a 5-byte file MUST succeed
    const tail = await documents.bytes({ kind: 'artifact', id: smallId }, { range: { offset: 2 } }, access);
    assert.deepEqual([...tail.data], [30, 40, 50]);
    assert.equal(tail.eof, true);

    // 6b: Reading exact range ending at MAX_DOCUMENT_BYTES on a >64MiB file MUST stop at exact boundary without over-reading
    const edge = await documents.bytes({ kind: 'artifact', id: largeId }, { range: { offset: MAX_DOCUMENT_BYTES - 1024, length: 1024 } }, access);
    assert.equal(edge.data.length, 1024);
    assert.equal(edge.eof, false);
    assert.equal(largeChunksPulled, 64, 'must stop immediately upon reaching offset + length without pulling chunk 65');
});

// ============================================================================
// BUG 6: SourceNavigationService.resumeContext unmapped errors & extractor crash on invalid sessionId
// ============================================================================
test('BUG-6: SourceNavigationService.resumeContext maps SourceError/SourceAccessDenied to RemoteError and handles malformed sessionId in resource extractor', async t => {
    const ctx = new Context();
    t.after(() => ctx.fiber.dispose());
    const gateway = new SourceGateway([]);
    t.after(() => gateway.dispose());

    // 7a: Resource extractor on malformed sessionId must not throw uncaught synchronously
    const resumeDescriptor = SOURCE_NAVIGATION_REMOTE.descriptors.find(d => d.method === 'resumeContext');
    assert.ok(resumeDescriptor);

    const svc = new SourceNavigationService(ctx, gateway);
    // Test calling resumeContext without invocation -> must throw RemoteError('remote-access/denied'), not raw SourceAccessDenied
    await assert.rejects(
        async () => svc.resumeContext({ sessionId: 'hhpi:m1:s1:codex:t1' }),
        error => error instanceof RemoteError && error.code === 'remote-access/denied',
    );

    // Also test calling with a mocked invocation where gateway throws SourceError('INVALID_REQUEST')
    const ctx2 = new Context();
    t.after(() => ctx2.fiber.dispose());
    const invocation = { signal: new AbortController().signal, peer: { signal: new AbortController().signal } };
    const remoteAccess = { allows: () => true };
    const invocationCtx = new Proxy(ctx2, {
        get(target, prop, receiver) {
            if (prop === 'invocation') return invocation;
            if (prop === 'remoteAccess') return remoteAccess;
            return Reflect.get(target, prop, receiver);
        },
    }) as Context;
    const svcWithInvocation = new SourceNavigationService(invocationCtx, gateway);
    await assert.rejects(
        async () => svcWithInvocation.resumeContext({ sessionId: 'malformed-not-hhpi' }),
        error => error instanceof RemoteError && error.code === 'hhpi/source',
    );

    // Also check @Remote metadata extractor attached to SourceNavigationService prototype
    const meta = (SourceNavigationService.prototype as unknown as Record<symbol, unknown>);
    const symbols = Object.getOwnPropertySymbols(SourceNavigationService.prototype);
    for (const sym of symbols) {
        const val = meta[sym] as Record<string, { resources?: Record<string, (req: unknown) => unknown> }> | undefined;
        const extractor = val?.resumeContext?.resources?.hhpiSource;
        if (typeof extractor === 'function') {
            assert.doesNotThrow(() => extractor({ sessionId: 'malformed-not-hhpi' }));
        }
    }
});

// ============================================================================
// BUG 7: nativeMetadataGenerations sorts rollout paths lexicographically instead of by header.ordinal
// ============================================================================
test('BUG-7: nativeMetadataGenerations orders generations by header.ordinal even when files span sessions/ and archived_sessions/', async t => {
    const home = await makeTempDir(t, 'utg-audit-meta-gen-');
    const threadId = '01950000-0000-7000-8000-000000000001';
    const gen1Id = '01950000-0000-7000-8000-000000000002';
    const gen2Id = '01950000-0000-7000-8000-000000000003';

    const sessionsDir = join(home, 'sessions', '2026', '01', '01');
    const archivedDir = join(home, 'archived_sessions');
    await mkdir(sessionsDir, { recursive: true });
    await mkdir(archivedDir, { recursive: true });

    // Base rollout (ordinal 0) in sessions/
    await writeFile(
        join(sessionsDir, `rollout-2026-01-01-${threadId}.jsonl`),
        JSON.stringify({ type: 'session_meta', ordinal: 0, payload: { id: threadId } }) + '\n',
    );
    // Gen 1 (ordinal 10) in sessions/
    await writeFile(
        join(sessionsDir, `rollout-2026-01-02-${threadId}_${gen1Id}.jsonl`),
        JSON.stringify({ type: 'session_meta', ordinal: 10, payload: { id: threadId } }) + '\n',
    );
    // Gen 2 (ordinal 20) in archived_sessions/ -> lexicographically 'archived_sessions' < 'sessions'!
    await writeFile(
        join(archivedDir, `rollout-2026-01-03-${threadId}_${gen2Id}.jsonl`),
        JSON.stringify({ type: 'session_meta', ordinal: 20, payload: { id: threadId } }) + '\n',
    );

    const gens = await nativeMetadataGenerations(home, threadId);
    assert.deepEqual(gens.ids, [threadId, gen1Id, gen2Id]);
    assert.equal(gens.cutovers.get(threadId), 10);
    assert.equal(gens.cutovers.get(gen1Id), 20);
    assert.equal(gens.cutovers.get(gen2Id), undefined);
});
