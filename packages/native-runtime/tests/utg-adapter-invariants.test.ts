import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { DirectAcpAdapter, type AcpSourcePort, type AcpSourceSnapshot } from '../src/remote/acp-adapter.ts';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import { CodexRpc, type NativeNotification } from '../src/remote/codex-rpc.ts';
import { sourceSessionId, type DirectAcpEngine, type DirectCodexConfig, type SourceSession } from '../src/remote/protocol.ts';

const tmpDir = process.env.TMPDIR ?? '/mnt/cache/data-cache';

function assertWireSessionInvariants(session: SourceSession, snapshot: AcpSourceSnapshot, engine: DirectAcpEngine): void {
    const waiting = Boolean(snapshot.pendingRequests?.length);
    const active = snapshot.running || waiting;
    if (waiting) {
        assert.equal(session.status, 'waiting', 'pendingRequests must map to status=waiting');
        assert.equal(session.activeTurnId, snapshot.nativeId, 'waiting ACP turn must expose non-null activeTurnId');
    } else if (snapshot.running) {
        assert.equal(session.status, 'running', 'running snapshot must map to status=running');
        assert.equal(session.activeTurnId, snapshot.nativeId, 'running ACP turn must expose non-null activeTurnId');
    } else {
        assert.equal(session.status, 'idle', 'idle snapshot must map to status=idle');
        assert.equal(session.activeTurnId, null, 'idle ACP turn must clear activeTurnId');
    }
    const expectedSteer = snapshot.steerSupported ?? true;
    assert.equal(session.capabilities.steer, expectedSteer, 'capabilities.steer must match steerSupported');
    assert.equal(session.capabilities.cancel, expectedSteer, 'capabilities.cancel must match steerSupported');
    assert.equal(session.capabilities.send, true);
    assert.equal(session.capabilities.images, engine === 'antigravity');
    assert.equal(session.connection?.state, 'online');
    if (active && expectedSteer) {
        assert.ok(session.activeTurnId, 'active steerable turn must have activeTurnId so QueueDock steer stays enabled');
    }
}

test('DirectAcpAdapter satisfies UTG wire invariants on cold resolve(), list(), and invalid input rejection across all 6 engines', async () => {
    const engines: DirectAcpEngine[] = ['antigravity', 'claude', 'cursor', 'pi', 'opencode', 'hermes'];
    const states: Array<{ name: string; snap: AcpSourceSnapshot }> = [
        { name: 'idle', snap: { nativeId: 's-idle', cwd: tmpDir, title: 'Idle', running: false, updatedAt: 100 } },
        { name: 'running-local', snap: { nativeId: 's-run', cwd: tmpDir, title: 'Running', running: true, steerSupported: true, updatedAt: 200 } },
        { name: 'waiting-approval', snap: {
            nativeId: 's-wait', cwd: tmpDir, title: 'Waiting', running: false, steerSupported: true, updatedAt: 300,
            pendingRequests: [{ id: 'req-1', method: 'session/request_permission', turnId: null, itemId: null, params: { title: 'Approve' } }],
        } },
        { name: 'broker-survived', snap: { nativeId: 's-broker', cwd: tmpDir, title: 'Broker', running: true, steerSupported: true, updatedAt: 400 } },
        { name: 'external-only', snap: { nativeId: 's-ext', cwd: tmpDir, title: 'External', running: true, steerSupported: false, updatedAt: 500 } },
    ];

    for (const engine of engines) {
        let resolveHits = 0;
        const port: AcpSourcePort = {
            list: async () => states.map(s => s.snap),
            resolve: async nativeId => {
                resolveHits += 1;
                return states.find(s => s.snap.nativeId === nativeId)?.snap;
            },
            read: async nativeId => states.find(s => s.snap.nativeId === nativeId)?.snap ?? states[0]!.snap,
            create: async () => states[0]!.snap,
            call: async () => ({}),
            close: async () => {},
        };
        const adapter = new DirectAcpAdapter({ id: `src-${engine}`, machineId: 'm1', engine }, tmpDir, () => port, false);
        try {
            // 1. Cold resolve() BEFORE list() MUST actually invoke port.resolve()
            for (const { snap } of states) {
                const sid = sourceSessionId({ machineId: 'm1', sourceId: `src-${engine}`, engine, nativeId: snap.nativeId });
                const resolved = await adapter.resolve(sid);
                assertWireSessionInvariants(resolved, snap, engine);
            }
            assert.equal(resolveHits, states.length, `${engine}: cold resolve must hit port.resolve() for every session`);

            // 2. list() must preserve all invariants across all 5 states
            const listed = await adapter.list();
            assert.equal(listed.length, states.length);
            for (const session of listed) {
                const snap = states.find(s => s.snap.nativeId === session.nativeId)!.snap;
                assertWireSessionInvariants(session, snap, engine);
            }

            // 3. Invalid identity, resource path, upload, and unknown native method MUST be rejected
            const wrongId = sourceSessionId({ machineId: 'other-machine', sourceId: `src-${engine}`, engine, nativeId: 's-idle' });
            await assert.rejects(adapter.resolve(wrongId), { code: 'INVALID_REQUEST' });
            const validId = sourceSessionId({ machineId: 'm1', sourceId: `src-${engine}`, engine, nativeId: 's-idle' });
            await assert.rejects(adapter.readResource({ sessionId: validId, path: 'not-an-attachment' }), { code: 'INVALID_REQUEST' });
            await assert.rejects(adapter.upload({ sessionId: validId, operationId: 'not-a-uuid', name: 'x.png', data: 'AQ==' }), { code: 'INVALID_REQUEST' });
            await assert.rejects(adapter.nativeAccess.call({ sourceId: `src-${engine}`, operationId: 'op-1', method: 'unknown/method', params: {} }), { code: 'UNSUPPORTED' });
        } finally {
            await adapter.dispose();
        }
    }
});

test('DirectCodexAdapter satisfies UTG wire status/activeTurnId/capabilities invariants across idle and active threads', async t => {
    const root = await mkdtemp(join(tmpDir, 'utg-codex-wire-'));
    t.after(() => rm(root, { recursive: true, force: true }));
    const config: DirectCodexConfig = { id: 'codex-utg', machineId: 'm1', engine: 'codex', ownership: 'shared', writerLock: 'native' };
    const listeners = new Set<(value: NativeNotification) => void>();
    const threads = [
        { id: 'cx-idle', name: 'Idle Codex', cwd: root, createdAt: 1, updatedAt: 10, status: { type: 'idle' } },
        { id: 'cx-active', name: 'Active Codex', cwd: root, createdAt: 2, updatedAt: 20, status: { type: 'active' } },
        { id: 'cx-unloaded', name: 'Unloaded Codex', cwd: root, createdAt: 3, updatedAt: 30, status: { type: 'idle' } },
    ];
    const adapter = new DirectCodexAdapter(config, root, {
        readMetadata: async () => ({ coordinates: 'c1', items: [], turns: [], hasBefore: false, hasAfter: false }),
        readQuestions: async () => [],
        rpc: {
            get online() { return true; },
            get currentGeneration() { return 1; },
            onNotification(listener: (value: NativeNotification) => void) {
                listeners.add(listener);
                return () => listeners.delete(listener);
            },
            onRequest() {
                return () => {};
            },
            onDisconnect() {
                return () => {};
            },
            async connect() {
                return { codexHome: root, platformFamily: 'unix', platformOs: 'linux' };
            },
            async request(method: string, params?: Record<string, unknown>) {
                if (method === 'thread/loaded/list') return { data: ['cx-idle', 'cx-active'], nextCursor: null };
                if (method === 'thread/list') return { data: threads, nextCursor: null };
                if (method === 'thread/read') {
                    const thr = threads.find(row => row.id === params?.threadId) ?? threads[0]!;
                    return {
                        thread: {
                            ...thr,
                            turns: thr.id === 'cx-active'
                                ? [{ id: 'turn-live-1', status: 'inProgress', items: [{ id: 'u1', type: 'userMessage', content: [{ type: 'text', text: 'hi' }] }] }]
                                : [{ id: 'turn-done-1', status: 'completed', items: [{ id: 'u1', type: 'userMessage', content: [{ type: 'text', text: 'hi' }] }] }],
                        },
                    };
                }
                return {};
            },
            async dispose() {},
        } as unknown as CodexRpc,
    });
    try {
        const listed = await adapter.list();
        assert.equal(listed.length, 3);
        const idle = listed.find(s => s.nativeId === 'cx-idle')!;
        const active = listed.find(s => s.nativeId === 'cx-active')!;
        const unloaded = listed.find(s => s.nativeId === 'cx-unloaded')!;
        assert.equal(unloaded.status, 'idle');
        assert.equal(unloaded.activeTurnId, null);
        assert.equal(unloaded.capabilities.steer, false);
        assert.equal(unloaded.capabilities.cancel, false);
        assert.equal(idle.status, 'idle');
        assert.equal(idle.activeTurnId, null);
        assert.equal(idle.capabilities.steer, true);
        assert.equal(idle.capabilities.cancel, true);
        assert.equal(active.status, 'running');
        // Same-thread idle -> active -> idle transition on cx-idle
        threads[0]!.status = { type: 'active' };
        for (const listener of listeners) {
            listener({ method: 'thread/status/changed', params: { threadId: 'cx-idle', status: { type: 'active' } } });
            listener({ method: 'turn/started', params: { threadId: 'cx-idle', turn: { id: 'turn-same-1', status: 'inProgress' } } });
        }
        const promotedPage = await adapter.read({ sessionId: idle.id, limit: 10 });
        assert.equal(promotedPage.session.status, 'running');
        assert.equal(promotedPage.session.activeTurnId, 'turn-same-1');
        assert.equal(promotedPage.session.capabilities.steer, true);
        assert.equal(promotedPage.session.capabilities.cancel, true);
        threads[0]!.status = { type: 'idle' };
        for (const listener of listeners) {
            listener({ method: 'turn/completed', params: { threadId: 'cx-idle', turn: { id: 'turn-same-1', status: 'completed' } } });
            listener({ method: 'thread/status/changed', params: { threadId: 'cx-idle', status: { type: 'idle' } } });
        }
        const demotedPage = await adapter.read({ sessionId: idle.id, limit: 10 });
        assert.equal(demotedPage.session.status, 'idle');
        assert.equal(demotedPage.session.activeTurnId, null);
        assert.equal(demotedPage.session.capabilities.steer, true);
        assert.equal(demotedPage.session.capabilities.cancel, true);
        // Active -> idle transition on cx-active
        for (const listener of listeners) {
            listener({ method: 'turn/started', params: { threadId: 'cx-active', turn: { id: 'turn-live-1', status: 'inProgress' } } });
        }
        const activePage = await adapter.read({ sessionId: active.id, limit: 10 });
        assert.equal(activePage.session.status, 'running');
        assert.equal(activePage.session.activeTurnId, 'turn-live-1');
        assert.equal(activePage.session.capabilities.steer, true);
        assert.equal(activePage.session.capabilities.cancel, true);
        threads[1]!.status = { type: 'idle' };
        for (const listener of listeners) {
            listener({ method: 'turn/completed', params: { threadId: 'cx-active', turn: { id: 'turn-live-1', status: 'completed' } } });
            listener({ method: 'thread/status/changed', params: { threadId: 'cx-active', status: { type: 'idle' } } });
        }
        const settledPage = await adapter.read({ sessionId: active.id, limit: 10 });
        assert.equal(settledPage.session.status, 'idle');
        assert.equal(settledPage.session.activeTurnId, null);
        assert.equal(settledPage.session.capabilities.steer, true);
        assert.equal(settledPage.session.capabilities.cancel, true);
    } finally {
        await adapter.dispose();
    }
});

test('DirectAcpAdapter.resolve evicts poisoned catalogById cache when canCreate flips false -> true after transient restart', async () => {
    let available = false;
    const dataDir = await mkdtemp('/mnt/cache/data-cache/utg-acp-422-');
    const baseSnapshot: AcpSourceSnapshot = {
        nativeId: '422f0f07',
        cwd: '/repo',
        title: 'Transient Restart Session',
        updatedAt: 2_000,
        running: false,
        steerSupported: true,
        approveSupported: true,
        pendingRequests: [],
    };
    const port: AcpSourcePort = {
        canCreate: () => available,
        list: async () => [baseSnapshot],
        resolve: async nativeId => (nativeId === '422f0f07' ? baseSnapshot : undefined),
        read: async () => ({ ...baseSnapshot, entries: [] }),
        create: async () => baseSnapshot,
        call: async () => ({}),
        approve: async () => ({ accepted: true }),
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter({ id: 'chris-antigravity', machineId: 'chris', engine: 'antigravity' }, dataDir, () => port, false);
    const sessionId = 'hhpi:chris:chris-antigravity:antigravity:422f0f07';
    try {
        // 1. During transient agy restart window, canCreate() returns false and poisons catalogById
        const duringOutage = await adapter.resolve(sessionId);
        assert.equal(duringOutage.capabilities.send, false);
        assert.equal(duringOutage.capabilities.steer, false);

        // 2. Backend recovers -> canCreate() returns true; resolve() MUST NOT keep returning send: false
        available = true;
        const afterRecovery = await adapter.resolve(sessionId);
        assert.equal(afterRecovery.capabilities.send, true);
        assert.equal(afterRecovery.capabilities.steer, true);
        assert.equal(afterRecovery.capabilities.cancel, true);
        assert.equal(afterRecovery.capabilities.approve, true);
    } finally {
        await adapter.dispose();
        await rm(dataDir, { recursive: true, force: true });
    }
});
