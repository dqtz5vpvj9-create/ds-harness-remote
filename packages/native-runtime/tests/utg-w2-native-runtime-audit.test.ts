import assert from 'node:assert/strict';
import test from 'node:test';
import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import { Context } from '@deepseek-ai/cordis';

import { CodexAccessBridge } from '../src/remote/codex-access-bridge.ts';
import { CodexAttachments } from '../src/remote/codex-attachments.ts';
import { CodexImageReader } from '../src/remote/codex-image-reader.ts';
import { NativeMetadataReader } from '../src/remote/codex-metadata.ts';
import { CodexRpc, type NativeNotification } from '../src/remote/codex-rpc.ts';
import { NativeHistorySearch } from '../src/remote/codex-search-core.mjs';
import { CodexUploads } from '../src/remote/codex-uploads.ts';
import { SourceEventIndex } from '../src/remote/event-index.ts';
import { SourceGateway } from '../src/remote/gateway.ts';
import { sourceSessionId, type SourceAdapter, type SourceSession } from '../src/remote/protocol.ts';
import { SourceTerminalOwners } from '../src/workspace/source-terminal-service.ts';
import { appendSourceUpload } from '../src/workspace/source-upload-route.ts';
import { attentionFromDshEvent, SourceAttentionJournal, sourceAttentionEventSchema } from '../src/workspace/notification-events.ts';
import { LocalSourceFileOwner } from '../src/workspace/source-files.ts';
import type { WorkspaceAccess, WorkspaceBinding } from '../src/workspace/service-types.ts';

const TMP_BASE = '/mnt/cache/data-cache';
const TINY_PNG_BASE64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';

async function makeTempDir(t: test.TestContext, prefix: string): Promise<string> {
    const dir = await mkdtemp(join(TMP_BASE, prefix));
    t.after(() => rm(dir, { recursive: true, force: true }));
    return dir;
}

function makeSession(overrides: Partial<SourceSession> = {}): SourceSession {
    const machineId = overrides.machineId ?? 'm1';
    const sourceId = overrides.sourceId ?? 'src-1';
    const engine = overrides.engine ?? 'codex';
    const nativeId = overrides.nativeId ?? 'thread-1';
    return {
        machineId,
        sourceId,
        engine,
        nativeId,
        id: sourceSessionId({ machineId, sourceId, engine, nativeId }),
        title: 'Test',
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
// N1: CodexAccessBridge delegates thread/goal/* natively to Codex App Server (SSOT)
// ============================================================================
test('N1: CodexAccessBridge delegates thread/goal/get|set|clear directly to native Codex RPC without local auto-continuation', async t => {
    const dir = await makeTempDir(t, 'utg-w2-n1-');
    const notifyHandlers = new Set<(n: NativeNotification) => void>();
    const rpcCalls: Array<{ method: string; params: Record<string, unknown> }> = [];
    let nativeGoal: Record<string, unknown> | null = null;
    const fakeRpc = {
        currentGeneration: 1,
        onNotification: (fn: (n: NativeNotification) => void) => { notifyHandlers.add(fn); return () => notifyHandlers.delete(fn); },
        onRequest: () => () => {},
        onDisconnect: () => () => {},
        async request(method: string, params: Record<string, unknown>) {
            rpcCalls.push({ method, params });
            if (method === 'thread/goal/set') {
                nativeGoal = {
                    threadId: params.threadId,
                    objective: params.objective,
                    status: params.status ?? 'active',
                    tokenBudget: params.tokenBudget ?? null,
                    tokensUsed: 0,
                    timeUsedSeconds: 0,
                    createdAt: 1,
                    updatedAt: 2,
                };
                return { goal: nativeGoal };
            }
            if (method === 'thread/goal/get') return { goal: nativeGoal };
            if (method === 'thread/goal/clear') { nativeGoal = null; return { cleared: true }; }
            return {};
        },
    } as unknown as CodexRpc;

    const bridge = new CodexAccessBridge(
        'src-1',
        fakeRpc,
        dir,
        async () => undefined,
        () => {},
        async () => ({ status: 'accepted', message: 'ok' }),
    );

    const setRes = await bridge.call({
        sourceId: 'src-1',
        operationId: 'op-goal-1',
        method: 'thread/goal/set',
        params: { threadId: 't-1', objective: 'Finish audit' },
    });
    assert.equal(setRes.status, 'accepted');
    assert.deepEqual(rpcCalls.find(c => c.method === 'thread/goal/set')?.params, {
        threadId: 't-1',
        origin: 'user',
        objective: 'Finish audit',
    });

    // Native turn/completed must NOT cause CodexAccessBridge to fabricate local turn/start continuations
    for (const h of notifyHandlers) {
        h({ method: 'turn/started', params: { threadId: 't-1', turn: { id: 'turn-1' } } });
        h({ method: 'turn/completed', params: { threadId: 't-1', turn: { id: 'turn-1', status: 'completed', items: [] } } });
    }
    assert.equal(rpcCalls.some(c => c.method === 'turn/start'), false, 'Bridge must never fabricate local goal continuation turns');

    const goalRes = await bridge.call({
        sourceId: 'src-1',
        method: 'thread/goal/get',
        params: { threadId: 't-1' },
    });
    const goal = (goalRes.result as { goal: { status: string; objective: string } | null }).goal;
    assert.equal(goal?.status, 'active');
    assert.equal(goal?.objective, 'Finish audit');
    bridge.dispose();
});

// ============================================================================
// N2: CodexAttachments accepts Windows absolute localImage paths on non-Windows Hubs
// ============================================================================
test('N2: CodexAttachments.prepare accepts Windows localImage path (C:\\...) on Linux Hub when fetching via readSourceFile', async t => {
    const dir = await makeTempDir(t, 'utg-w2-n2-');
    const session = makeSession({ cwd: 'C:\\Users\\chris\\repo' });
    const index = new SourceEventIndex(join(dir, 'index.sqlite'), session);
    t.after(() => index.dispose());

    const winImagePath = 'C:\\Users\\chris\\Pictures\\shot.png';
    const item = {
        id: 'item-1',
        type: 'userMessage' as const,
        content: [{ type: 'localImage' as const, path: winImagePath }],
    };
    index.edit(session, () => {
        index.cache(JSON.stringify(['item', 'turn-1', 'item-1']), {
            item,
            turnId: 'turn-1',
            time: 1000,
            completed: true,
        });
    });

    const requestedPaths: string[] = [];
    const ac = new AbortController();
    t.after(() => ac.abort());

    let preparedDone!: () => void;
    const preparedPromise = new Promise<void>(resolve => { preparedDone = resolve; });
    const attachments = new CodexAttachments(
        index,
        join(dir, 'att'),
        async path => {
            requestedPaths.push(path);
            return { dataBase64: TINY_PNG_BASE64 };
        },
        ac.signal,
        () => { preparedDone(); },
    );
    t.after(() => attachments.dispose());

    attachments.schedule([{
        type: 'event',
        event: {
            seq: 0,
            type: 'user/message',
            time: 1000,
            data: { id: `codex:${encodeURIComponent(session.nativeId)}:turn-1:item-1`, role: 'user', content: [] },
        } as any,
    }]);

    await preparedPromise;
    assert.deepEqual(requestedPaths, [winImagePath]);
    const content = attachments.content('turn-1', item);
    assert.ok(content?.some(b => b.type === 'image'), 'Expected prepared image content block for Windows path');
});

// ============================================================================
// N3: CodexImageReader.read releases semaphore slot and drains waiters even if rpc.dispose() throws
// ============================================================================
test('N3: CodexImageReader releases semaphore slots even when rpc.dispose() rejects so subsequent reads do not deadlock', async t => {
    const reader = new CodexImageReader({ id: 'src-1', machineId: 'm1', engine: 'codex', endpoint: 'ws://127.0.0.1:1' }, 500, false);
    t.after(() => reader.dispose());

    const originalDispose = CodexRpc.prototype.dispose;
    let disposeCalls = 0;
    CodexRpc.prototype.dispose = async function patchedDispose() {
        disposeCalls += 1;
        await originalDispose.call(this).catch(() => undefined);
        if (disposeCalls <= 2) throw new Error('simulated dispose failure');
    };
    t.after(() => { CodexRpc.prototype.dispose = originalDispose; });

    // Exhaust MAX_READS (2) slots with failing reads whose rpc.dispose() ALSO throws
    await assert.rejects(() => reader.read('/tmp/nonexistent-1.png'));
    await assert.rejects(() => reader.read('/tmp/nonexistent-2.png'));

    // 3rd read MUST NOT deadlock waiting for leaked semaphore slots
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(new Error('DEADLOCK_TIMEOUT')), 1500);
    t.after(() => clearTimeout(timer));
    await assert.rejects(
        () => reader.read('/tmp/nonexistent-3.png', ac.signal),
        (err: unknown) => (err as Error)?.message !== 'DEADLOCK_TIMEOUT',
    );
});

// ============================================================================
// N4: NativeMetadataReader drains complete JSONL lines before enforcing 2 MiB partial-line cap and skips blank lines
// ============================================================================
test('N4: NativeMetadataReader handles blank lines and multi-line stdout bursts exceeding 2 MiB total buffer without killing helper', async t => {
    const dir = await makeTempDir(t, 'utg-w2-n4-');
    const helperScript = join(dir, 'helper.mjs');
    // Emits a blank line + 3 concurrent valid responses totaling >2.1 MiB in a single stdout.write()
    await writeFile(helperScript, `
import readline from 'node:readline';
const rl = readline.createInterface({ input: process.stdin });
const pending = [];
rl.on('line', line => {
  const msg = JSON.parse(line);
  pending.push(msg.id);
  if (pending.length === 3) {
    const pad = 'x'.repeat(7500);
    const results = pending.map(id => JSON.stringify({
      id,
      result: {
        data: Array.from({ length: 100 }, (_, i) => ({ threadId: 't-' + id + '-' + i, snippet: pad })),
        nextCursor: null,
      },
    }));
    // Total > 2.2 MiB written in one burst with blank lines
    process.stdout.write('\\n' + results.join('\\n\\n') + '\\n');
  }
});
`);

    const reader = new NativeMetadataReader(
        { id: 'src-1', machineId: 'm1', engine: 'codex', historyMetadata: { command: process.execPath, args: [helperScript] } },
        5000,
    );
    t.after(() => reader.dispose());

    const ac = new AbortController();
    const req = { home: dir, params: { searchTerm: 'x' } };
    const [r1, r2, r3] = await Promise.all([
        reader.search(req, ac.signal),
        reader.search(req, ac.signal),
        reader.search(req, ac.signal),
    ]);
    assert.equal(r1.data.length, 100);
    assert.equal(r2.data.length, 100);
    assert.equal(r3.data.length, 100);
});

// ============================================================================
// N5: CodexRpc.receive rejects malformed error frames that lack numeric error.code even when result: null is present
// ============================================================================
test('N5: CodexRpc rejects JSON-RPC response containing error without numeric code even if result: null is also present', async t => {
    const dir = await makeTempDir(t, 'utg-w2-n5-');
    const serverScript = join(dir, 'fake-codex.mjs');
    await writeFile(serverScript, `
import readline from 'node:readline';
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', line => {
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: { userAgent: 'test', codexHome: ${JSON.stringify(dir)}, platformFamily: 'unix', platformOs: 'linux' } }) + '\\n');
  } else if (msg.method === 'test/badError') {
    process.stdout.write(JSON.stringify({ id: msg.id, result: null, error: { message: 'upstream malformed failure' } }) + '\\n');
  }
});
`);
    const rpc = new CodexRpc({ id: 'src-1', machineId: 'm1', engine: 'codex', command: process.execPath, args: [serverScript] }, 5000);
    t.after(() => rpc.dispose());

    await assert.rejects(
        () => rpc.request('test/badError', {}),
        /upstream malformed failure|invalid response/i,
    );
});

// ============================================================================
// N6: NativeHistorySearch excerpt matches queries with multiple spaces / newlines / surrounding whitespace
// ============================================================================
test('N6: NativeHistorySearch matches multi-space and newline queries against normalized message text', async t => {
    const dir = await makeTempDir(t, 'utg-w2-n6-');
    const threadId = '11111111-2222-3333-4444-555555555555';
    const rolloutDir = join(dir, 'sessions', '2026', '01', '01');
    await mkdir(rolloutDir, { recursive: true });
    const rolloutPath = join(rolloutDir, `rollout-2026-01-01T00-00-00-${threadId}.jsonl`);
    await writeFile(
        rolloutPath,
        `${JSON.stringify({ type: 'session_meta', payload: { id: threadId, cwd: '/repo', source: 'cli' } })}\n`
        + `${JSON.stringify({ type: 'event_msg', payload: { type: 'user_message', message: 'hello   \n  world from codex' } })}\n`,
    );

    const stateDb = new DatabaseSync(join(dir, 'state_5.sqlite'));
    stateDb.exec(`
      CREATE TABLE threads (
        id TEXT PRIMARY KEY,
        rollout_path TEXT NOT NULL,
        source TEXT NOT NULL,
        history_mode TEXT NOT NULL,
        archived INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        recency_at INTEGER NOT NULL
      );
    `);
    stateDb.prepare('INSERT INTO threads VALUES (?, ?, ?, ?, ?, ?, ?, ?)').run(
        threadId, rolloutPath, 'cli', 'legacy', 0, 1000, 1000, 1000,
    );
    stateDb.close();

    const search = new NativeHistorySearch();
    t.after(() => search.dispose());
    const page = await search.search({ home: dir, params: { searchTerm: '  hello  \n world  ' } });
    assert.equal(page.data.length, 1);
    assert.equal(page.data[0]!.threadId, threadId);
    assert.match(page.data[0]!.snippet, /hello world/i);
});

// ============================================================================
// N7: CodexUploads enforces operationId immutability, trims trailing dot/space after slice, and matches key-reordered dispatch input
// ============================================================================
test('N7: CodexUploads rejects reused operationId with different payload, strips trailing dot after 120-char slice, and expands key-reordered image input', async t => {
    const dir = await makeTempDir(t, 'utg-w2-n7-');
    const writtenPaths: string[] = [];
    const fakeNative = {
        async call(req: { method: string; params: Record<string, unknown> }) {
            if (req.method === 'fs/writeFile') writtenPaths.push(String(req.params.path));
            return { status: 'accepted', message: 'ok' };
        },
    } as unknown as CodexAccessBridge;

    const uploads = new CodexUploads(join(dir, 'uploads'), fakeNative, true);
    t.after(() => uploads.close());
    const session = makeSession({ cwd: dir });
    const opId = '22222222-2222-4222-8222-222222222222';

    // 1. Filename whose 120th char is '.' must not end with '.' after truncation
    const trickyName = `${'a'.repeat(119)}.txt`;
    await uploads.upload(session, { sessionId: session.id, operationId: opId, name: trickyName, data: TINY_PNG_BASE64 });
    assert.ok(!writtenPaths[0]!.endsWith('.'), `Sanitized filename must not end with dot: ${writtenPaths[0]}`);

    // 2. Reusing same operationId with DIFFERENT bytes or name MUST reject instead of overwriting
    await assert.rejects(
        () => uploads.upload(session, { sessionId: session.id, operationId: opId, name: 'other.txt', data: Buffer.from('different').toString('base64') }),
        /another|different|upload/i,
    );

    // 3. dispatch() must still match pinned imagePlan when input object keys are reordered ({ path, type } vs { type, path })
    const imgPath = join(dir, 'pic.png');
    await writeFile(imgPath, Buffer.from(TINY_PNG_BASE64, 'base64'));
    const opId2 = '33333333-3333-4333-8333-333333333333';
    await writeFile(
        join(dir, 'uploads', `${opId2}.json`),
        JSON.stringify({ sessionId: session.id, path: imgPath, name: 'pic.png', bytes: 68, image: true }),
    );
    await uploads.associate(session.id, 'msg-1', [opId2]);
    const dispatched = await uploads.dispatch(session.id, {
        clientUserMessageId: 'msg-1',
        input: [{ path: imgPath, type: 'localImage' }],
    });
    const outInput = dispatched.input as Array<{ type: string; path: string; detail?: string }>;
    assert.equal(outInput[0]?.detail, 'original', 'Expected pinned imagePlan to expand even when object keys are reordered');
});

// ============================================================================
// N8: SourceTerminalOwners.dispose clears map even when one fiber throws, and abort removes entry on dispose failure
// ============================================================================
test('N8: SourceTerminalOwners.dispose clears cached owners even if one fiber fails to dispose', async () => {
    const scope = new Context();
    const owners = new SourceTerminalOwners(
        scope,
        {
            subprocess: {} as any,
            ensureDirectory: async () => {},
        },
        {} as any,
    );

    const map = (owners as unknown as { owners: Map<string, { fiber: { dispose(): Promise<void> }; service: Promise<unknown> }> }).owners;
    let disposedOk = false;
    map.set('k-fail', {
        fiber: { dispose: async () => { throw new Error('boom-dispose'); } },
        service: Promise.resolve({}),
    });
    map.set('k-ok', {
        fiber: { dispose: async () => { disposedOk = true; } },
        service: Promise.resolve({}),
    });

    await assert.rejects(() => owners.dispose(), AggregateError);
    assert.equal(disposedOk, true);
    assert.equal(map.size, 0, 'owners map must be cleared even when a fiber disposal rejects');
});

// ============================================================================
// N9: appendSourceUpload rejects offset mismatch before reading body (409) and returns 400 on empty chunk
// ============================================================================
test('N9: appendSourceUpload returns 409 on completed-upload offset mismatch (not 413) and 400 on empty 0-byte chunk', async () => {
    const makeResolve = (bytes: number, receivedBytes: number) => async () => ({
        services: {
            uploads: {
                status: async () => ({
                    state: 'uploading' as const,
                    transfer: {
                        uploadId: 'u1',
                        target: { hostId: 'local', sessionId: 's1' },
                        operationId: 'op1',
                        destination: { kind: 'file' as const, path: 'a.txt', baseline: { kind: 'absent' as const } },
                        bytes,
                        receivedBytes,
                        chunkBytes: 1024,
                        maxBytes: 1024 * 1024,
                    },
                }),
                append: async () => ({ receivedBytes: bytes }),
            },
        } as any,
        access: { scope: 'sc', signal: new AbortController().signal, assertAllowed: async () => {} } as WorkspaceAccess,
    });

    // Case 1: transfer already received all bytes (receivedBytes === bytes === 10), stale client retries offset=0 -> must return 409, NOT 413
    const req1 = new Request('http://localhost/upload?sessionId=s1&uploadId=u1&offset=0', {
        method: 'POST',
        body: new Uint8Array([1, 2, 3]),
    });
    const res1 = await appendSourceUpload(req1, makeResolve(10, 10));
    assert.equal(res1.status, 409);

    // Case 2: empty 0-byte chunk body -> must return 400 (not 409)
    const emptyBody = new ReadableStream<Uint8Array>({ start(c) { c.close(); } });
    const req2 = new Request('http://localhost/upload?sessionId=s1&uploadId=u1&offset=0', {
        method: 'POST',
        body: emptyBody,
        // @ts-expect-error duplex required by undici Request for ReadableStream body
        duplex: 'half',
    });
    const res2 = await appendSourceUpload(req2, makeResolve(10, 0));
    assert.equal(res2.status, 400);
});

// ============================================================================
// N10: attentionFromDshEvent normalizes fractional/negative timestamps and SourceAttentionJournal reports current cursor on reset
// ============================================================================
test('N10: attentionFromDshEvent produces schema-valid integer createdAt and SourceAttentionJournal reports active cursor version as base on mid-stream reset', async () => {
    const floatEvt = attentionFromDshEvent(
        { type: 'turn/end', seq: 5, time: 1712345678901.75, data: { reason: { kind: 'completed' } } },
        { kind: 'dsh', seq: 5 },
    );
    assert.ok(floatEvt);
    assert.doesNotThrow(() => sourceAttentionEventSchema.parse(floatEvt));
    assert.equal(floatEvt.createdAt, 1712345678901);

    const negEvt = attentionFromDshEvent(
        { type: 'turn/end', seq: 6, time: -42, data: { reason: { kind: 'error' } } },
        { kind: 'dsh', seq: 6 },
    );
    assert.ok(negEvt);
    assert.doesNotThrow(() => sourceAttentionEventSchema.parse(negEvt));
    assert.equal(negEvt.createdAt, 0);

    // Mid-stream reset base check
    const lifetime = new AbortController();
    const journal = new SourceAttentionJournal(lifetime.signal);
    const streamAc = new AbortController();
    const iter = journal.notificationEvents('s1', undefined, streamAc.signal)[Symbol.asyncIterator]();

    const b1 = await iter.next();
    assert.equal(b1.value?.reset, true);
    assert.equal(b1.value?.cursor.version, 0);

    journal.publish('s1', floatEvt);
    const b2 = await iter.next();
    assert.equal(b2.value?.cursor.version, 1);

    journal.reset();
    const b3 = await iter.next();
    assert.equal(b3.value?.reset, true);
    assert.equal(b3.value?.base, 1, 'Mid-stream reset must report previous cursor version (1) as base, not initial saved?.version (0)');

    streamAc.abort();
    await iter.return?.();
});

// ============================================================================
// N11: LocalSourceFileOwner.search skips unreadable subdirectories (EACCES) instead of failing the entire search
// ============================================================================
test('N11: LocalSourceFileOwner.search skips unreadable subdirectory and still finds matching sibling files', async t => {
    if (process.getuid?.() === 0) return; // root ignores chmod 000
    const root = await makeTempDir(t, 'utg-w2-n11-');
    const wsRoot = join(root, 'repo');
    const lockedDir = join(wsRoot, 'a-locked');
    const openDir = join(wsRoot, 'z-open');
    await mkdir(lockedDir, { recursive: true });
    await mkdir(openDir, { recursive: true });
    await writeFile(join(openDir, 'target-needle.ts'), 'export const x = 1;\n');
    await chmod(lockedDir, 0o000);
    t.after(() => chmod(lockedDir, 0o700).catch(() => undefined));

    const ac = new AbortController();
    const owner = new LocalSourceFileOwner({ database: ':memory:', signal: ac.signal });
    t.after(() => owner.close());
    const binding: WorkspaceBinding = {
        target: { hostId: 'local', sessionId: 's1' },
        machineId: 'm1',
        workspaceId: 'ws1',
        root: wsRoot,
        pathStyle: process.platform === 'win32' ? 'win32' : 'posix',
    };
    const access: WorkspaceAccess = {
        scope: 'sc',
        signal: ac.signal,
        assertAllowed: async () => {},
    };

    const hits = await owner.workspace(binding).documents.search('target-needle', 10, access);
    assert.equal(hits.length, 1);
    assert.equal(hits[0]!.name, 'target-needle.ts');
});

// ============================================================================
// N12: SourceGateway nativeCall/nativeCapabilities honor post-await AbortSignal and pass signal to trace filtering
// ============================================================================
test('N12: SourceGateway.nativeCall throws AbortError when signal aborts during call and suppresses spurious failure trace', async t => {
    const traces: Array<{ method: string; ok: boolean }> = [];
    const ac = new AbortController();
    const adapter: SourceAdapter = {
        id: 'src-1',
        machineId: 'm1',
        engine: 'codex',
        nativeAccess: {
            capabilities: async () => ({ protocolVersion: '1', runtime: 'test', methods: {}, unavailable: {} }),
            call: async () => {
                ac.abort(new DOMException('aborted', 'AbortError'));
                return { status: 'accepted', message: 'ok', result: { secret: true } };
            },
            reply: async () => ({ status: 'accepted', message: 'ok' }),
            readEvents: () => ({ generation: 1, cursor: 0, reset: false, events: [], pending: [] }),
        },
        list: async () => [],
        read: async () => { throw new Error('unused'); },
        async *changes() {},
        operate: async () => { throw new Error('unused'); },
        dispose: () => {},
    };

    const gateway = new SourceGateway([adapter], {
        onTrace: evt => traces.push({ method: evt.method, ok: evt.ok }),
    });
    t.after(() => gateway.dispose());

    await assert.rejects(
        () => gateway.nativeCall({ sourceId: 'src-1', method: 'thread/list', params: {} }, () => true, ac.signal),
        (err: unknown) => err instanceof DOMException && err.name === 'AbortError',
    );
    assert.equal(traces.length, 0, 'Aborted nativeCall must not emit spurious failure trace');
});
