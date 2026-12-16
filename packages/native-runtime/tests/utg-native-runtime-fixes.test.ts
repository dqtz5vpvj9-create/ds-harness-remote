import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Context } from '@deepseek-ai/cordis';
import { TerminalController } from '@deepseek-ai/dsh-api-terminal-controller';
import type { SubprocessRuntime } from '@deepseek-ai/dsh-subprocess';
import { CreationLedger } from '../src/remote/operation-ledger.ts';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import { CodexRpc, type NativeNotification } from '../src/remote/codex-rpc.ts';
import { SourceEventIndex } from '../src/remote/event-index.ts';
import { sourceSessionId, type DirectCodexConfig, type SourceSession } from '../src/remote/protocol.ts';
import { SourceTerminalOwners } from '../src/workspace/source-terminal-service.ts';
import { SourceArtifactDocuments } from '../src/workspace/source-artifacts.ts';
import { appendSourceUpload } from '../src/workspace/source-upload-route.ts';
import type { WorkspaceBinding, WorkspaceDocumentService } from '../src/workspace/service-types.ts';
import { MAX_DOCUMENT_BYTES } from '../src/workbench-types.ts';

const identity = { machineId: 'machine', sourceId: 'source', nativeId: 'thread', engine: 'codex' };
const session: SourceSession = { ...identity, id: sourceSessionId(identity), title: 'Thread', cwd: '/workspace', updatedAt: 1,
    status: 'idle', activeTurnId: null, pendingRequests: [], capabilities: { send: true, steer: true, cancel: true, approve: false, files: false } };
const binding: WorkspaceBinding = { machineId: identity.machineId, workspaceId: 'workspace', pathStyle: 'posix', root: session.cwd!,
    target: { sessionId: session.id, hostId: 'local' } };
const access = { scope: 'test', signal: new AbortController().signal, assertAllowed() {} };

async function directory(t: test.TestContext) {
    const path = await mkdtemp(join(tmpdir(), 'utg-native-'));
    t.after(() => rm(path, { recursive: true, force: true }));
    return path;
}

test('a rejected terminal mount releases its fiber and the same workspace can remount', async t => {
    const ctx = new Context();
    t.after(() => ctx.fiber.dispose());
    let attempts = 0, disposed = false;
    const scope = {
        effect: ctx.effect.bind(ctx),
        plugin(plugin: Parameters<Context['plugin']>[0]) {
            if (++attempts === 1) return Object.assign(Promise.reject(new Error('mount failed')), { dispose() { disposed = true; } });
            return ctx.plugin(plugin);
        },
    };
    const owners = new SourceTerminalOwners(scope as Context, { subprocess: {} as SubprocessRuntime, async ensureDirectory() {} }, TerminalController.Config());
    const owner = { lifetimeId: 'generation', permissions: 'system-user' as const, signal: access.signal };
    const first = owners.forWorkspace(binding, owner);
    assert.equal(owners.forWorkspace(binding, owner), first);
    await assert.rejects(first, /mount failed/);
    assert.equal(disposed, true);
    const service = await owners.forWorkspace(binding, owner);
    assert.deepEqual(await service.list(access), []);
});

test('an indeterminate creation retains protected targets loaded from another ledger instance', async t => {
    const path = await directory(t), scope = JSON.stringify([identity.machineId, identity.sourceId, identity.engine]);
    const request = { sourceId: identity.sourceId, operationId: 'created' };
    await new CreationLedger(path, scope).run(request, async () => ({ ...request, status: 'accepted', message: 'created', session }));
    const ledger = new CreationLedger(path, scope);
    const targets = new Set([identity.nativeId]);
    assert.deepEqual(await ledger.protection(), { targets, unknown: false });
    const uncertain = { ...request, operationId: 'uncertain' };
    await ledger.run(uncertain, async () => ({ ...uncertain, status: 'indeterminate', message: 'connection lost' }));
    assert.deepEqual(await ledger.protection(), { targets, unknown: true });
});

test('an empty upload offset fails before resolving the workspace', async () => {
    const request = new Request('http://localhost/?sessionId=session&uploadId=upload&offset=', { method: 'POST', body: 'x' });
    const response = await appendSourceUpload(request, async () => assert.fail('unexpected workspace lookup'));
    assert.equal(response.status, 400);
});

test('artifact reads reject malformed escapes and stop a large file stream after its head', async t => {
    const receipts = await directory(t);
    const id = crypto.randomUUID(), file = { attachmentId: id, name: 'large.bin', bytes: MAX_DOCUMENT_BYTES + 1 };
    await writeFile(join(receipts, id + '.json'), JSON.stringify({ sessionId: session.id, value: { file } }));
    let chunks = 0;
    const documents = new SourceArtifactDocuments({ receipts, store: {
        async *readFileStream() {
            const chunk = new Uint8Array(1024 * 1024).fill(7);
            for (let remaining = file.bytes; remaining > 0; remaining -= chunk.length) {
                chunks++;
                yield chunk.subarray(0, Math.min(chunk.length, remaining));
            }
        },
        async readImage() { throw new Error('unexpected image read'); },
    } }).compose(binding, {} as WorkspaceDocumentService);
    await assert.rejects(documents.open({ kind: 'artifact', id: 'attachment:%ZZ/name' }, access), { code: 'INVALID_REQUEST' });
    const ref = { kind: 'artifact' as const, id };
    const head = await documents.bytes(ref, { range: { offset: 1, length: 3 } }, access);
    assert.deepEqual(head.data, Uint8Array.of(7, 7, 7));
    assert.equal(head.eof, false);
    assert.equal(chunks, 1);
    await assert.rejects(documents.bytes(ref, { range: { offset: MAX_DOCUMENT_BYTES, length: 1 } }, access), /invalid/);
    await assert.rejects(documents.bytes(ref, {}, access), /64 MiB/);
});

test('constructor preserves the SQLite error when a trigger rolls back initialization', async t => {
    const path = join(await directory(t), 'events.sqlite');
    const db = new DatabaseSync(path);
    try {
        db.exec(`CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TRIGGER reject_metadata BEFORE INSERT ON metadata
            BEGIN SELECT RAISE(ROLLBACK, 'metadata write failed'); END;`);
    } finally { db.close(); }
    assert.throws(() => new SourceEventIndex(path, session), { code: 'ERR_SQLITE_ERROR', message: 'metadata write failed' });
});

test('high-frequency streaming deltas and updatedAt ticks do not livelock DirectCodexAdapter.read with SupersededObservation', async t => {
    const root = await directory(t);
    const config: DirectCodexConfig = { id: 'win-native', machineId: 'win-host', engine: 'codex', ownership: 'shared', writerLock: 'native' };
    const listeners = new Set<(value: NativeNotification) => void>();
    let updatedAt = 100;
    const thread = () => ({ id: 'thesis-thread', name: '毕业论文-绪论 (3)', cwd: root, createdAt: 1, updatedAt: ++updatedAt, status: { type: 'active' } });
    const adapter = new DirectCodexAdapter(config, root, {
        readMetadata: async () => {
            await new Promise(resolve => setTimeout(resolve, 45));
            return {
                coordinates: 'coord-1',
                items: [{ turnId: 'turn-1', itemId: 'msg-1', predecessorId: null, ordinal: 1, revision: 1, item: { id: 'msg-1', type: 'userMessage', content: [{ type: 'text', text: 'hello' }] } }],
                turns: [{ id: 'turn-1', ordinal: 1, endOrdinal: null, status: 'inProgress', startedAt: 1 }],
                first: 1, last: 1, hasBefore: false, hasAfter: false,
            };
        },
        readQuestions: async () => {
            await new Promise(resolve => setTimeout(resolve, 45));
            return { coordinates: 'coord-1', through: 1, active: [], more: false };
        },
        rpc: new class extends CodexRpc {
            override onNotification(listener: (value: NativeNotification) => void) {
                listeners.add(listener);
                return () => { listeners.delete(listener); };
            }
            override get online() { return true; }
            override async connect() { return { userAgent: 'Codex fixture', codexHome: root, platformOs: 'windows', platformFamily: 'windows' }; }
            override async request<T>(method: string): Promise<T> {
                await new Promise(resolve => setTimeout(resolve, 35));
                if (method === 'thread/read') return { thread: thread() } as T;
                if (method === 'thread/loaded/list') return { data: ['thesis-thread'], nextCursor: null } as T;
                if (method === 'thread/list') return { data: [thread()], nextCursor: null } as T;
                throw new Error(`Unexpected method ${method}`);
            }
        }(config),
    });
    t.after(() => adapter.dispose());

    await adapter.list();
    // Flood 100Hz streaming deltas + tokenUsage telemetry + concurrent catalog polls while read() runs
    const flood = setInterval(() => {
        for (const fn of listeners) {
            fn({ method: 'item/agentMessage/delta', params: { threadId: 'thesis-thread', turnId: 'turn-1', itemId: 'ans-1', delta: '字' } });
            fn({ method: 'thread/tokenUsage/updated', params: { threadId: 'thesis-thread', totalTokens: 1234 } });
        }
    }, 8);
    try {
        const targetId = sourceSessionId({ machineId: 'win-host', sourceId: 'win-native', engine: 'codex', nativeId: 'thesis-thread' });
        const [page] = await Promise.all([
            adapter.read({ sessionId: targetId, limit: 160 }),
            adapter.list(),
        ]);
        assert.equal(page.session.title, '毕业论文-绪论 (3)');
        assert.ok(page.entries.length >= 1);
    } finally {
        clearInterval(flood);
    }
});
