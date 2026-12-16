import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { lstat, mkdir, mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import type { CodexRpc, NativeNotification, NativeRequest } from '../src/remote/codex-rpc.ts';
import type { NativeThread } from '../src/remote/codex-native.ts';
import { sourceSessionId, type DirectCodexConfig } from '../src/remote/protocol.ts';
import { nativeMetadataFixture, sliceNativeEntries } from './fixtures/hhpi-native-metadata.ts';
import { SyntheticResponsesModel } from './fixtures/hhpi/model.ts';

const require = createRequire(import.meta.url);
const WebSocket = require('ws') as typeof import('ws').default;

async function mockFixture(t: TestContext, initialStatus: NativeThread['status'] = { type: 'idle' }) {
    const root = await mkdtemp(join(tmpdir(), 'hhpi-codex-approval-sub-'));
    const nativeId = 'desktop-thread-01a230bd';
    const sessionId = sourceSessionId({ sourceId: 'win-native', machineId: 'win-machine', engine: 'codex', nativeId });
    const native: NativeThread = { id: nativeId, cwd: root, createdAt: 1, updatedAt: 2, name: 'Desktop thread', status: initialStatus };
    const calls: Array<{ method: string; params: Record<string, unknown>; write: boolean }> = [];
    const responses: Array<{ id: NativeRequest['id']; result: unknown; error?: { code: number; message: string } }> = [];
    let clock = 1_800_000_000_000;
    let resumeShouldFail = false;
    let replayOnResume: NativeRequest | undefined;
    const notifyListeners = new Set<(frame: NativeNotification) => void>();
    const requestListeners = new Set<(request: NativeRequest) => void>();
    const notify = (frame: NativeNotification) => { for (const fn of notifyListeners) fn(frame); };
    const deliver = (request: NativeRequest) => { for (const fn of requestListeners) fn(request); };
    const turn = { id: 'turn-1', status: 'inProgress' as const, startedAt: 1, completedAt: null };
    const item = { id: 'item-1', type: 'userMessage', content: [{ type: 'text', text: 'Run test' }] };
    const metadata = nativeMetadataFixture(() => [{ turn, items: [item] }]);
    const rpc = {
        online: true, currentGeneration: 1,
        connect: async () => ({ userAgent: 'codex/0.171.0', codexHome: root, platformFamily: 'windows', platformOs: 'windows' }),
        dispose: async () => {},
        onNotification: (fn: (frame: NativeNotification) => void) => { notifyListeners.add(fn); return () => { notifyListeners.delete(fn); }; },
        onRequest: (fn: (request: NativeRequest) => void) => { requestListeners.add(fn); return () => { requestListeners.delete(fn); }; },
        onDisconnect: () => () => {},
        respond: async (request: NativeRequest, result?: unknown, error?: { code: number; message: string }) => {
            responses.push({ id: request.id, result, ...(error ? { error } : {}) });
            if (!error) notify({ method: 'serverRequest/resolved', params: { threadId: nativeId, requestId: request.id } });
        },
        request: async (method: string, params: Record<string, unknown>, options?: { write?: boolean }) => {
            calls.push({ method, params: structuredClone(params), write: options?.write === true });
            if (method === 'thread/loaded/list') return { data: native.status.type === 'notLoaded' ? [] : [nativeId], nextCursor: null };
            if (method === 'thread/list') return { data: [native], nextCursor: null };
            if (method === 'thread/read') return { thread: native };
            if (method === 'thread/turns/list') return { data: [turn], nextCursor: null };
            if (method === 'thread/items/list') return sliceNativeEntries([{ turnId: turn.id, item }], params);
            if (method === 'thread/resume') {
                if (resumeShouldFail) throw new Error('synthetic resume failure');
                if (replayOnResume) {
                    const pending = replayOnResume;
                    replayOnResume = undefined;
                    deliver(pending);
                }
                return { thread: native };
            }
            throw new Error(`Unexpected native method: ${method}`);
        },
    } as unknown as CodexRpc;
    const config: DirectCodexConfig = { id: 'win-native', machineId: 'win-machine', engine: 'codex', ownership: 'shared', writerLock: 'native' };
    const adapter = new DirectCodexAdapter(config, join(root, 'view'), { rpc, readMetadata: metadata, pollMs: 60_000, now: () => clock });
    t.after(async () => { await adapter.dispose(); await rm(root, { recursive: true, force: true }); });
    return {
        adapter, sessionId, nativeId, native, calls, responses, notify, deliver,
        setReplay(req: NativeRequest) { replayOnResume = req; },
        setResumeShouldFail(v: boolean) { resumeShouldFail = v; },
        advance(ms: number) { clock += ms; },
    };
}

test('thread/status/changed waitingOnApproval rejoins Desktop thread, receives replayed approval, and accepts execpolicy amendment', async t => {
    const f = await mockFixture(t, { type: 'idle' });
    await f.adapter.list();
    assert.equal(f.calls.filter(c => c.method === 'thread/resume').length, 0, 'idle thread must not call thread/resume');

    const approvalReq: NativeRequest = {
        id: 7, generation: 1, method: 'item/commandExecution/requestApproval',
        params: {
            kind: 'command', threadId: f.nativeId, turnId: 'turn-1', itemId: 'call-1',
            command: 'git status',
            availableDecisions: ['accept', { acceptWithExecpolicyAmendment: { execpolicy_amendment: ['git', 'status'] } }, 'cancel'],
        },
    };
    f.setReplay(approvalReq);
    f.native.status = { type: 'active', activeFlags: ['waitingOnApproval'] };
    f.notify({ method: 'thread/status/changed', params: { threadId: f.nativeId, status: f.native.status } });

    let session = await f.adapter.resolve(f.sessionId);
    for (let i = 0; i < 40 && session.pendingRequests.length === 0; i++) {
        await new Promise(r => setTimeout(r, 10));
        session = await f.adapter.resolve(f.sessionId);
    }
    assert.equal(f.calls.filter(c => c.method === 'thread/resume').length, 1);
    assert.equal(f.calls.filter(c => c.method === 'thread/resume' && c.write).length, 0, 'live subscription join is not a write mutation');
    assert.equal(session.pendingRequests.length, 1);
    assert.equal(session.capabilities.approve, true);

    const reqId = session.pendingRequests[0]!.id;
    const receipt = await f.adapter.operate({
        sessionId: f.sessionId, operationId: 'approve-amendment', kind: 'approve', requestId: reqId,
        response: { decision: { acceptWithExecpolicyAmendment: { execpolicy_amendment: ['git', 'status'] } } },
    });
    assert.equal(receipt.status, 'accepted');
    assert.deepEqual(f.responses, [{ id: 7, result: { decision: { acceptWithExecpolicyAmendment: { execpolicy_amendment: ['git', 'status'] } } } }]);
});

test('read() on an already waitingOnApproval Desktop thread replays approval immediately and enforces retry cooldown on failure', async t => {
    const f = await mockFixture(t, { type: 'active', activeFlags: ['waitingOnApproval'] });
    f.setResumeShouldFail(true);
    const first = await f.adapter.read({ sessionId: f.sessionId });
    assert.equal(first.session.status, 'waiting');
    assert.equal(first.session.pendingRequests.length, 0);
    assert.equal(f.calls.filter(c => c.method === 'thread/resume').length, 1);

    // Within cooldown: does not hammer thread/resume
    await f.adapter.read({ sessionId: f.sessionId });
    assert.equal(f.calls.filter(c => c.method === 'thread/resume').length, 1);

    // After cooldown expires and resume recovers, approval is replayed cleanly
    f.advance(6_000);
    f.setResumeShouldFail(false);
    f.setReplay({
        id: 11, generation: 1, method: 'item/permissions/requestApproval',
        params: { threadId: f.nativeId, turnId: 'turn-1', itemId: 'perm-1', cwd: '/repo', reason: 'Need write', permissions: { network: null, fileSystem: { write: ['/repo'] } } },
    });
    f.notify({ method: 'thread/status/changed', params: { threadId: f.nativeId, status: f.native.status } });
    let session = await f.adapter.resolve(f.sessionId);
    for (let i = 0; i < 40 && session.pendingRequests.length === 0; i++) {
        await new Promise(r => setTimeout(r, 10));
        session = await f.adapter.resolve(f.sessionId);
    }
    assert.equal(session.pendingRequests.length, 1);
    assert.equal(session.pendingRequests[0]!.method, 'item/permissions/requestApproval');
});

test('incoming approval for an uncached thread resolves the owner read-only instead of rejecting with -32602', async t => {
    const f = await mockFixture(t, { type: 'active', activeFlags: ['waitingOnApproval'] });
    // Do NOT call list() or read() first so f.nativeId is not yet in this.threads
    f.deliver({
        id: 99, generation: 1, method: 'item/commandExecution/requestApproval',
        params: { kind: 'command', threadId: f.nativeId, turnId: 'turn-1', itemId: 'call-99', command: 'echo ok' },
    });
    await new Promise(r => setTimeout(r, 50));
    assert.equal(f.responses.length, 0, 'must never send -32602 error back to shared app-server');
    const session = await f.adapter.resolve(f.sessionId);
    assert.equal(session.pendingRequests.length, 1);
    assert.equal(session.pendingRequests[0]!.itemId, 'call-99');
});

test('real codex app-server: DirectCodexAdapter receives and resolves Desktop-started thread approval via live rejoin', {
    timeout: 25_000,
}, async t => {
    // Check if local codex CLI is available
    const probe = spawn('codex', ['--version'], { stdio: 'ignore' });
    const hasCodex = await new Promise<boolean>(res => {
        probe.once('error', () => res(false));
        probe.once('close', code => res(code === 0));
    });
    if (!hasCodex) { t.skip('codex binary not installed on PATH'); return; }

    const root = await mkdtemp(join(tmpdir(), 'hhpi-codex-live-approval-'));
    const sock = join(root, 'app.sock'), codexHome = join(root, 'home');
    await mkdir(codexHome, { recursive: true });
    const model = new SyntheticResponsesModel();
    await model.start();
    model.automatic = false;
    await writeFile(join(codexHome, 'config.toml'), model.config() + '\n[features]\nplugins = false\n');
    const srv = spawn('codex', ['app-server', '--listen', `unix://${sock}`], {
        env: { ...process.env, CODEX_HOME: codexHome },
        stdio: ['ignore', 'ignore', 'pipe'],
    });
    srv.stderr.resume();
    let adapter: DirectCodexAdapter | undefined;
    let desktopWs: InstanceType<typeof WebSocket> | undefined;
    try {
        let physical = '';
        for (let i = 0; i < 100 && !physical; i++) {
            try {
                const p = await realpath(sock);
                if ((await lstat(p)).isSocket()) physical = p;
            } catch {}
            if (!physical) await new Promise(r => setTimeout(r, 50));
        }
        assert.ok(physical, 'codex app-server socket must be ready');

        // Client A simulates Codex Desktop
        desktopWs = new WebSocket(`ws+unix://${physical}:/`, { headers: { Host: 'localhost' } });
        await new Promise<void>((res, rej) => { desktopWs!.once('open', () => res()); desktopWs!.once('error', rej); });
        let cid = 0;
        const pending = new Map<string, { res: (v: unknown) => void; rej: (e: unknown) => void }>();
        const desktopResolved: unknown[] = [];
        desktopWs.on('message', buf => {
            const msg = JSON.parse(buf.toString()) as { id?: string; method?: string; params?: unknown; result?: unknown; error?: unknown };
            if (msg.method === 'serverRequest/resolved') desktopResolved.push(msg.params);
            else if (msg.id && pending.has(msg.id)) {
                const p = pending.get(msg.id)!;
                pending.delete(msg.id);
                if (msg.error) p.rej(msg.error); else p.res(msg.result);
            }
        });
        const desktopCall = <T,>(method: string, params: unknown) => new Promise<T>((res, rej) => {
            const id = `desk-${++cid}`;
            pending.set(id, { res: res as (v: unknown) => void, rej });
            desktopWs!.send(JSON.stringify({ id, method, params }));
        });
        await desktopCall('initialize', { clientInfo: { name: 'desktop', title: 'Desktop', version: '1' }, capabilities: { experimentalApi: true } });
        desktopWs.send(JSON.stringify({ method: 'initialized', params: {} }));

        // Desktop starts thread and completes turn 1 to materialize rollout
        const started = await desktopCall<{ thread: { id: string } }>('thread/start', { cwd: root, approvalPolicy: 'on-request' });
        const threadId = started.thread.id;
        await desktopCall('turn/start', { threadId, input: [{ type: 'text', text: 'hello' }] });
        const r1 = await model.next(AbortSignal.timeout(10_000));
        r1.reply('hi');
        await new Promise(r => setTimeout(r, 300));

        // Desktop starts turn 2 and triggers an escalated exec_command approval
        await desktopCall('turn/start', { threadId, input: [{ type: 'text', text: 'run cmd' }] });
        const r2 = await model.next(AbortSignal.timeout(10_000));
        r2.tool('exec_command', { cmd: 'echo live-approval-ok', sandbox_permissions: 'require_escalated', justification: 'Need escalated shell' });
        await new Promise(r => setTimeout(r, 400));

        // Now HHPI DirectCodexAdapter connects fresh (never subscribed to threadId!) and reads the session
        const config: DirectCodexConfig = {
            id: 'live-codex', machineId: 'local', engine: 'codex',
            endpoint: `unix://${physical}`, ownership: 'shared', writerLock: 'native',
        };
        adapter = new DirectCodexAdapter(config, join(root, 'hhpi-view'), { pollMs: 60_000 });
        const sessionId = sourceSessionId({ sourceId: config.id, machineId: config.machineId, engine: 'codex', nativeId: threadId });
        const page = await adapter.read({ sessionId });

        let session = page.session;
        for (let i = 0; i < 40 && session.pendingRequests.length === 0; i++) {
            await new Promise(r => setTimeout(r, 50));
            session = await adapter.resolve(sessionId);
        }
        assert.equal(session.pendingRequests.length, 1, 'HHPI must receive the replayed approval from Codex app-server');
        assert.equal(session.pendingRequests[0]!.method, 'item/commandExecution/requestApproval');
        assert.equal(session.capabilities.approve, true);

        // Approve from HHPI!
        const approvePromise = adapter.operate({
            sessionId, operationId: 'hhpi-live-approve', kind: 'approve',
            requestId: session.pendingRequests[0]!.id, decision: 'accept',
        });
        const r3 = await model.next(AbortSignal.timeout(10_000));
        r3.reply('command finished');
        const receipt = await approvePromise;
        assert.equal(receipt.status, 'accepted');
        for (let i = 0; i < 40 && desktopResolved.length === 0; i++) await new Promise(r => setTimeout(r, 50));
        assert.equal(desktopResolved.length, 1, 'Codex Desktop must receive serverRequest/resolved after HHPI approves');
    } finally {
        desktopWs?.close();
        await adapter?.dispose();
        srv.kill('SIGTERM');
        await model.close();
        await rm(root, { recursive: true, force: true });
    }
});
