import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DirectAcpAdapter, type AcpSourcePort } from '../src/remote/acp-adapter.ts';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import { CodexRpcError, type CodexRpc, type NativeNotification, type NativeRequest } from '../src/remote/codex-rpc.ts';
import { sourceSessionId } from '../src/remote/protocol.ts';

test('Item 1b: DirectAcpAdapter cools down ACP_WORKSPACE_UNAVAILABLE per session and avoids hammering port.read()', async t => {
    const dir = await mkdtemp(join(tmpdir(), 'acp-ws-cooldown-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    let readCalls = 0;
    const port: AcpSourcePort = {
        list: async () => [],
        read: async () => {
            readCalls++;
            throw Object.assign(new Error('The ACP session has no trusted workspace.'), { code: 'ACP_WORKSPACE_UNAVAILABLE' });
        },
        create: async () => { throw new Error('unused'); },
        call: async () => ({}),
        close: async () => undefined,
    };
    const adapter = new DirectAcpAdapter(
        { id: 'claude-local', machineId: 'm1', engine: 'claude', cwd: dir },
        dir,
        () => port,
        false,
    );
    t.after(() => adapter.dispose());
    const sid = sourceSessionId({ machineId: 'm1', sourceId: 'claude-local', engine: 'claude', nativeId: '3-missing-4c19' });

    await assert.rejects(() => adapter.read({ sessionId: sid }), /trusted workspace/i);
    await assert.rejects(() => adapter.read({ sessionId: sid }), /trusted workspace/i);
    await assert.rejects(() => adapter.read({ sessionId: sid }), /trusted workspace/i);
    assert.equal(readCalls, 1, 'repeated reads during cooldown must not hammer port.read()');
});

test('Item 6a: DirectCodexAdapter retains provisional approval and retries when uncached thread owner lookup fails', async t => {
    const dir = await mkdtemp(join(tmpdir(), 'codex-uncached-approval-'));
    t.after(() => rm(dir, { recursive: true, force: true }));

    let onRequest: ((req: NativeRequest) => void) | undefined;
    let onNotification: ((n: NativeNotification) => void) | undefined;
    let readAttempts = 0;
    const responses: Array<{ req: NativeRequest; result: unknown }> = [];
    const nativeThread = {
        id: 'thr-desktop-uncached',
        cwd: dir,
        createdAt: 1_700_000_000,
        updatedAt: 1_700_000_100,
        status: { type: 'active' as const, activeFlags: ['waitingOnApproval' as const] },
        title: 'Desktop thread',
    };
    const fakeRpc = {
        online: true,
        currentGeneration: 1,
        daemonIdentity: 'daemon-1',
        connect: async () => ({ codexHome: dir, platformOs: 'linux', platformFamily: 'unix' }),
        request: async (method: string) => {
            if (method === 'thread/read') {
                readAttempts++;
                if (readAttempts === 1) {
                    throw new CodexRpcError(-32600, 'thread not loaded yet');
                }
                return { thread: nativeThread };
            }
            if (method === 'thread/list') return { data: [nativeThread], nextCursor: null };
            if (method === 'thread/loaded/list') return { data: [nativeThread.id], nextCursor: null };
            return {};
        },
        respond: async (req: NativeRequest, result: unknown) => { responses.push({ req, result }); },
        onNotification: (cb: (n: NativeNotification) => void) => { onNotification = cb; return () => { onNotification = undefined; }; },
        onRequest: (cb: (req: NativeRequest) => void) => { onRequest = cb; return () => { onRequest = undefined; }; },
        onDisconnect: () => () => undefined,
        onConnect: () => () => undefined,
        dispose: async () => undefined,
        close: async () => undefined,
    } as unknown as CodexRpc;

    const warnings: unknown[][] = [];
    const origWarn = console.warn;
    console.warn = (...args: unknown[]) => { warnings.push(args); };
    t.after(() => { console.warn = origWarn; });

    const adapter = new DirectCodexAdapter(
        { id: 'codex-local', machineId: 'm1', engine: 'codex', transport: { kind: 'unix', path: join(dir, 'fake.sock') }, ownership: 'exclusive' } as never,
        dir,
        { rpc: fakeRpc },
    );
    t.after(() => adapter.dispose());

    const sid = sourceSessionId({ machineId: 'm1', sourceId: 'codex-local', engine: 'codex', nativeId: nativeThread.id });
    const req: NativeRequest = {
        id: 77,
        generation: 1,
        method: 'item/permissions/requestApproval',
        params: {
            threadId: nativeThread.id,
            turnId: 'turn-1',
            itemId: 'perm-77',
            reason: 'Need write',
            permissions: { fileSystem: { write: [dir] } },
        },
    };
    onRequest?.(req);

    // Wait for first failed lookup + 250ms retry to succeed
    let resolved = await adapter.resolve(sid);
    for (let i = 0; i < 20 && resolved.pendingRequests.length === 0; i++) {
        await new Promise(r => setTimeout(r, 30));
        resolved = await adapter.resolve(sid);
    }
    assert.ok(warnings.length >= 1, 'initial owner lookup failure must be logged clearly');
    assert.equal(resolved.pendingRequests.length, 1, 'approval must not be dropped when initial owner lookup fails');
    assert.equal(resolved.pendingRequests[0]!.method, 'item/permissions/requestApproval');

    // Also verify answering via decision maps cleanly to permissions response
    const approvePromise = adapter.operate({
        sessionId: sid,
        operationId: 'op-approve-perm-77',
        kind: 'approve',
        requestId: resolved.pendingRequests[0]!.id,
        decision: 'accept',
    });
    await new Promise(r => setTimeout(r, 20));
    onNotification?.({ method: 'serverRequest/resolved', params: { threadId: nativeThread.id, requestId: 77 } });
    const receipt = await approvePromise;
    assert.equal(receipt.status, 'accepted');
    assert.deepEqual(responses[0]?.result, {
        permissions: { fileSystem: { write: [dir] } },
        scope: 'turn',
    });
});
