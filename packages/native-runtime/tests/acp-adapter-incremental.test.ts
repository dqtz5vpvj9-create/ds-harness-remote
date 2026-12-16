import assert from 'node:assert/strict';
import { appendFile, mkdir, mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { before, test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import type { AcpSourceSnapshot } from '../src/remote/acp-adapter.ts';
import { sourceSessionId } from '../src/remote/protocol.ts';
let DirectAcpAdapter: typeof import('../src/remote/acp-adapter.ts').DirectAcpAdapter;
before(async () => {
    // Native strip-only TS cannot load the runtime's parameter properties.
    const { tsImport } = await import('tsx/esm/api');
    ({ DirectAcpAdapter } = await tsImport('../src/remote/acp-adapter.ts', import.meta.url));
});

function entry(seq: number, turn = seq + 1) {
    return { type: 'event', event: Object.freeze({ type: 'turn/start' as const, seq, time: 1, data: Object.freeze({ turn }) }) } as const;
}

async function fixture(t: TestContext, nativeId: string, engine: 'antigravity' | 'claude' = 'antigravity') {
    const directory = await mkdtemp(join(tmpdir(), 'acp-incremental-'));
    const config = { id: engine === 'claude' ? 'claude' : 'agy', machineId: 'test', engine };
    const sessionId = sourceSessionId({ machineId: config.machineId, sourceId: config.id, engine: config.engine, nativeId });
    const value: AcpSourceSnapshot = { nativeId, cwd: directory, updatedAt: 1, title: 'Child', running: false, entries: [entry(0)] };
    let reads = 0;
    const adapter = new DirectAcpAdapter(config, directory, () => ({
        list: async () => [value], read: async () => { reads++; return value; },
        call: async () => undefined, close: async () => {}, create: async () => value,
    }), true);
    t.after(async () => { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); });
    return { adapter, value, directory, sessionId, reads: () => reads };
}

test('ACP file modification times reach the catalog and read response as integer milliseconds', async t => {
    const { adapter, value, sessionId } = await fixture(t, 'timestamp');
    value.running = true;
    value.updatedAt = 1795069216735.137;
    assert.equal((await adapter.list())[0]!.updatedAt, 1795069216735);
    const { session } = await adapter.read({ sessionId, limit: 1 });
    assert.equal(session.updatedAt, 1795069216735);
    assert.ok(Number.isSafeInteger(session.updatedAt));
    value.updatedAt = NaN;
    assert.equal((await adapter.list())[0]!.updatedAt, 0);
});

test('retains lineage with and without a model selection and detects an interior rewrite', async t => {
    const { adapter, value, sessionId } = await fixture(t, 'child');
    value.entries = Array.from({ length: 3000 }, (_, i) => entry(i));
    value.parentNativeId = 'parent';
    value.agentRole = 'UX auditor';
    const lineage = { parentNativeId: 'parent', agentRole: 'UX auditor' };
    assert.deepEqual((await adapter.list())[0]!.agent, { provider: 'antigravity', model: '', ...lineage });
    value.selection = { provider: 'antigravity', model: 'selected', reasoningEffort: 'high' };
    const before = await adapter.read({ sessionId, limit: 1 });
    assert.deepEqual(before.session.agent, { ...value.selection, ...lineage });

    // The discriminator is read once per row in the real prefix comparison.
    // Time its first through last row separately from the database page read.
    let started = 0;
    const comparisons: number[] = [];
    Object.defineProperty(value.entries[0]!, 'type', { enumerable: true, get() { started = performance.now(); return 'event'; } });
    Object.defineProperty(value.entries.at(-1)!, 'type', { enumerable: true, get() { comparisons.push(performance.now() - started); return 'event'; } });
    for (let i = 0; i < 25; ++i) await adapter.read({ sessionId, limit: 1 });
    const warmSamples = comparisons.slice(-15).sort((a, b) => a - b);
    t.diagnostic(`3,000-event warm prefix comparison median ${warmSamples[7]!.toFixed(3)} ms`);

    const stringify = t.mock.method(JSON, 'stringify');
    const warm = await adapter.read({ sessionId, limit: 1 });
    assert.equal(warm.version, before.version);
    assert.equal(stringify.mock.calls.filter(c => c.arguments[0]?.type === 'turn/start').length, 0);
    // An equivalent new object receives a fingerprint once. A fresh rewrite at
    // the same interior index must invalidate the reader despite identical ends.
    value.entries[1499] = entry(1499);
    assert.equal((await adapter.read({ sessionId, limit: 1 })).version, before.version);
    stringify.mock.resetCalls();
    assert.equal((await adapter.read({ sessionId, limit: 1 })).version, before.version);
    assert.equal(stringify.mock.calls.filter(c => c.arguments[0]?.type === 'turn/start').length, 0);
    stringify.mock.restore();
    value.entries[1499] = entry(1499, 9001);
    const changed = await adapter.read({ sessionId, around: 1500, limit: 3 });
    assert.ok(changed.version > before.version);
    assert.ok(changed.entries.some(row => row.event.type === 'turn/start' && row.event.data.turn === 9001));
    const mutable = { turn: 42 };
    value.entries[1499] = { type: 'event', event: Object.freeze({ ...entry(1499).event, data: mutable }) };
    await adapter.read({ sessionId, limit: 1 });
    mutable.turn = 9002;
    const mutated = await adapter.read({ sessionId, around: 1500, limit: 3 });
    assert.ok(mutated.entries.some(row => row.event.type === 'turn/start' && row.event.data.turn === 9002));
});

for (const local of ['watched', 'running', 'missing', 'symlink', 'internal symlink'] as const) {
    test(`changes receives appends with ${local} logs and stops on abort`, { timeout: 5000 }, async t => {
        const { adapter, value, directory, sessionId, reads } = await fixture(t, 'child');
        const original = process.env.HOME, originalWindows = process.env.USERPROFILE;
        process.env.HOME = process.env.USERPROFILE = directory;
        t.after(() => {
            if (original === undefined) delete process.env.HOME; else process.env.HOME = original;
            if (originalWindows === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = originalWindows;
        });
        const parent = join(directory, '.gemini/antigravity-cli/brain/child/.system_generated');
        const logs = join(parent, 'logs');
        await mkdir(parent, { recursive: true });
        if (local === 'watched' || local === 'running') await mkdir(logs);
        if (local === 'internal symlink') {
            const actual = join(parent, 'stored-logs');
            await mkdir(actual);
            await symlink(actual, logs, process.platform === 'win32' ? 'junction' : 'dir');
        }
        if (local === 'symlink') await symlink(directory, logs, process.platform === 'win32' ? 'junction' : 'dir');
        const baseline = await adapter.read({ sessionId });
        const abort = new AbortController();
        const stream = adapter.changes({ sessionId, epoch: baseline.epoch, version: baseline.version }, abort.signal);
        const next = stream.next();
        try {
            while (reads() < 2) await delay(2);
            await delay(10);
            if (local === 'running') {
                value.running = true;
                await adapter.read({ sessionId });
                assert.equal((await next).value?.session.status, 'running');
            }
            const change = local === 'running' ? stream.next() : next;
            value.entries!.push(entry(1));
            const start = performance.now();
            if (local !== 'missing' && local !== 'running') {
                for (let i = 0; i < 3; ++i) await appendFile(join(logs, 'transcript.jsonl'), '\n');
            }
            const frame = await change;
            const elapsed = performance.now() - start;
            assert.equal(frame.value?.upserts.length, 1);
            if (local === 'watched' || local === 'internal symlink') {
                assert.ok(elapsed < 600, `expected an fs.watch refresh before the fallback timer, got ${elapsed} ms`);
                t.diagnostic(`watch to change frame ${elapsed.toFixed(1)} ms`);
            } else if (local === 'running') {
                assert.ok(elapsed < 1800, 'in-memory changes must arrive without a transcript write');
                value.entries!.push(entry(2));
                const pollStart = performance.now();
                assert.equal((await stream.next()).value?.upserts.length, 1);
                assert.ok(performance.now() - pollStart < 1800, 'poll again while the native log stays idle');
            } else assert.ok(elapsed >= 600);
            if (local !== 'running') assert.equal(reads(), 3);
        } finally {
            abort.abort();
            await stream.return(undefined);
        }
        const final = reads();
        if (local === 'watched') await appendFile(join(logs, 'transcript_full.jsonl'), '\n');
        await delay(100);
        assert.equal(reads(), final);
    });
}

test('resume context identifies the native Antigravity conversation and its host directory', async t => {
    const { adapter, sessionId, directory } = await fixture(t, 'resume-child');
    const { sourceResumeContext } = await import('../src/workspace/source-navigation-api.ts');
    const context = await adapter.resumeContext(sessionId, new AbortController().signal);
    assert.deepEqual(sourceResumeContext.parse(context), {
        sessionId, machineId: 'test', sourceId: 'agy', engine: 'antigravity', nativeId: 'resume-child',
        cwd: directory, platformOs: process.platform === 'win32' ? 'windows'
            : process.platform === 'darwin' ? 'macos' : process.platform,
        platformFamily: process.platform === 'win32' ? 'windows' : 'unix',
    });
});

test('catalog resolution avoids history and approval receipts dispatch a single session-bound decision', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-resolution-'));
    const config = { id: 'claude', machineId: 'test', engine: 'claude' as const };
    const sessionId = sourceSessionId({ sourceId: config.id, machineId: config.machineId, engine: config.engine, nativeId: 'saved' });
    const value: AcpSourceSnapshot = { nativeId: 'saved', cwd: directory, title: 'Review', updatedAt: 1, running: true,
        pendingRequests: [{ id: 'req', turnId: null, itemId: null, method: 'session/request_permission', params: { toolName: 'Edit' } }] };
    let resolves = 0, reads = 0, approvals = 0;
    const adapter = new DirectAcpAdapter(config, directory, () => ({
        list: async () => [value], resolve: async id => { resolves++; return id === 'saved' ? value : undefined; },
        read: async () => { reads++; throw Error('metadata must not read history'); },
        approve: async (id, handle, decision) => {
            assert.deepEqual([id, handle, decision], ['saved', 'req', 'accept']);
            approvals++; value.pendingRequests = [];
        },
        call: async () => undefined, close: async () => {}, create: async () => value,
    }), true);
    t.after(async () => { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); });
    const resolved = await adapter.resolve(sessionId);
    assert.equal(resolved.capabilities.approve, true);
    assert.equal(resolved.pendingRequests[0]?.id, 'req');
    assert.equal(await adapter.resolve(sessionId), resolved);
    const [listed] = await adapter.list();
    assert.equal(await adapter.resolve(sessionId), listed);
    assert.equal(resolves, 1);
    await assert.rejects(adapter.resolve(sessionId + '-absent'), { code: 'HISTORY_UNAVAILABLE' });
    const operation = { sessionId, operationId: 'permission-once', kind: 'approve' as const, requestId: 'req', decision: 'accept' as const };
    const first = await adapter.operate(operation);
    assert.equal(first.status, 'accepted');
    assert.deepEqual(await adapter.operate(operation), first);
    await assert.rejects(adapter.operate({ ...operation, decision: 'acceptForSession' }), { code: 'INVALID_REQUEST' });
    assert.deepEqual((await adapter.resolve(sessionId)).pendingRequests, []);
    assert.equal(approvals, 1);
    assert.equal(reads, 0);
});

test('stop bypasses transcript reads and pre-dispatch errors retain their retryable receipt', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-stop-'));
    const session = { nativeId: 's', cwd: directory, title: 's', updatedAt: 1, running: true };
    const config = { machineId: 'host', id: 'agy', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 's' });
    const calls: string[] = [];
    let limited = true;
    const adapter = new DirectAcpAdapter(config, directory, () => ({
        list: async () => [session], read: async () => { calls.push('read'); throw new Error('Cannot read transcript'); },
        resolve: async () => session, create: async () => session, close: async () => {},
        call: async (_nativeId, method) => {
            calls.push(method);
            if (limited) throw Object.assign(new Error('Worker capacity reached'), { code: 'RATE_LIMITED' });
            if (method === 'session/prompt') throw new Error('Acknowledgement lost');
        },
    }), true);
    t.after(async () => { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); });
    const cancel = { kind: 'cancel' as const, operationId: 'stop', sessionId };
    const rejected = await adapter.operate(cancel);
    assert.deepEqual(calls, ['session/cancel']);
    assert.equal(rejected.status, 'rejected');
    assert.equal(rejected.retryable, true);
    assert.equal(rejected.message, 'Worker capacity reached');
    assert.deepEqual(await adapter.receipt(cancel), rejected);
    limited = false;
    assert.equal((await adapter.operate(cancel)).status, 'accepted');
    const send = { ...cancel, operationId: 'send', kind: 'send' as const, text: 'next' };
    assert.equal((await adapter.operate(send)).status, 'indeterminate');
    await adapter.operate(send);
    assert.equal(calls.filter(method => method === 'session/prompt').length, 1);
});

test('a rejected ACP create or model selection can be retried after restart under the same ID', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-controls-'));
    const session = { nativeId: 's', cwd: directory, title: 's', updatedAt: 1, running: false };
    const config = { machineId: 'host', id: 'agy', engine: 'antigravity' as const };
    let ready = false;
    const result = () => {
        if (!ready) throw Object.assign(new Error('The executable is unavailable'), { code: 'ANTIGRAVITY_BINARY_UNAVAILABLE' });
        return Promise.resolve(session);
    };
    const make = () => new DirectAcpAdapter(config, directory, () => ({
        list: async () => [session], resolve: async () => session, read: async () => session,
        create: result, call: result, close: async () => {},
    }), true);
    let adapter = make();
    t.after(async () => { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); });
    const create = () => adapter.create({ sourceId: 'agy', cwd: directory, operationId: 'create' });
    const select = () => adapter.nativeAccess.call({ sourceId: 'agy', method: 'session/selectModel', params: { sessionId: 's', model: 'a' }, operationId: 'select' });
    for (const response of [await create(), await select()]) {
        assert.equal(response.status, 'rejected');
        assert.equal(response.message, 'The executable is unavailable');
    }
    await adapter.dispose();
    adapter = make();
    ready = true;
    assert.equal((await create()).status, 'accepted');
    assert.equal((await select()).status, 'accepted');
});

test('evicts idle SQLite indexes in access order while a change subscriber retains its index', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-index-lru-'));
    const config = { id: 'agy', machineId: 'test', engine: 'antigravity' as const };
    const id = (n: number) => sourceSessionId({ sourceId: config.id, machineId: config.machineId, engine: config.engine, nativeId: String(n) });
    const snapshot = (nativeId: string) => ({ nativeId, cwd: directory, title: nativeId, updatedAt: 1, running: false, entries: [entry(0)] });
    let reads = 0;
    const adapter = new DirectAcpAdapter(config, directory, () => ({
        list: async () => [], read: async nativeId => { reads++; return snapshot(nativeId); }, create: async () => snapshot('0'),
        call: async () => undefined, close: async () => {},
    }), true);
    t.after(async () => { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); });
    const page = await adapter.read({ sessionId: id(0) });
    const abort = new AbortController();
    const stream = adapter.changes({ sessionId: id(0), epoch: page.epoch, version: page.version }, abort.signal);
    const next = stream.next().catch(() => undefined);
    try {
        while (reads < 2) await delay(2);
        for (let n = 1; n <= 23; n++) await adapter.read({ sessionId: id(n) });
        await adapter.read({ sessionId: id(1) });
        await adapter.read({ sessionId: id(24) });
        const { indexes } = adapter as unknown as { indexes: Map<string, unknown> };
        assert.equal(indexes.size, 24);
        assert.ok(indexes.has('0') && indexes.has('1') && !indexes.has('2'));
        const reopened = await adapter.read({ sessionId: id(2) });
        assert.equal(reopened.entries.length, 1);
        assert.equal(indexes.size, 24);
    } finally { abort.abort(); await next; await stream.return(undefined); }
});

test('the receipt and repeated send reconcile only the original echoed operation without dispatching again', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-ack-'));
    const config = { machineId: 'host', id: 'agy', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 's' });
    const snapshot: AcpSourceSnapshot = { nativeId: 's', cwd: directory, title: 'Test', updatedAt: 1, running: false, entries: [] };
    const calls: string[] = [];
    const make = () => new DirectAcpAdapter(config, directory, () => ({
        list: async () => [snapshot], read: async () => snapshot, create: async () => snapshot, close: async () => {},
        call: async (_id, method) => { calls.push(method); throw new Error('Lost acknowledgement'); },
    }), true);
    let adapter = make();
    t.after(async () => { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); });
    const send = (operationId: string) => ({ sessionId, operationId, kind: 'send' as const, text: 'same' });
    const echo = (rpcId: string, seq: number) => ({ type: 'event', event: { type: 'user/message', seq, time: 1, surfaceOp: 'append',
        data: { id: 'msg-' + seq, role: 'user', content: [{ type: 'text', text: 'same' }], source: { kind: 'user', rpcId } } } } as const);
    for (const id of ['first', 'second']) assert.equal((await adapter.operate(send(id))).status, 'indeterminate');
    assert.equal(await adapter.receipt(send('unsubmitted')), null);
    snapshot.entries = [echo('unrelated', 0)];
    assert.equal((await adapter.receipt(send('first')))?.status, 'indeterminate');
    snapshot.entries.push(echo('first', 1), echo('second', 2));
    const receipt = await adapter.receipt(send('first'));
    assert.equal(receipt?.status, 'accepted');
    assert.equal(receipt.observed?.seq, 2);
    assert.deepEqual((await adapter.operate(send('second'))).observed, { epoch: receipt.observed.epoch, seq: 3 });
    await adapter.dispose(); adapter = make();
    snapshot.entries = [];
    assert.deepEqual(await adapter.receipt(send('first')), receipt);
    assert.deepEqual(calls, ['session/prompt', 'session/prompt']);
});

test('cold restart serves unchanged local Antigravity transcript directly from SQLite without port.read', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-cold-fast-'));
    const home = process.env.HOME, profile = process.env.USERPROFILE;
    process.env.HOME = process.env.USERPROFILE = directory;
    t.after(async () => {
        if (home === undefined) delete process.env.HOME; else process.env.HOME = home;
        if (profile === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = profile;
        await rm(directory, { recursive: true, force: true });
    });
    const logs = join(directory, '.gemini/antigravity-cli/brain/cold-session/.system_generated/logs');
    await mkdir(logs, { recursive: true });
    const transcriptFile = join(logs, 'transcript.jsonl');
    await appendFile(transcriptFile, '{"type":"USER_INPUT"}\n');

    const config = { id: 'agy', machineId: 'win', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ sourceId: config.id, machineId: config.machineId, engine: config.engine, nativeId: 'cold-session' });
    const snapshot: AcpSourceSnapshot = {
        nativeId: 'cold-session', cwd: directory, title: 'Cold Session', updatedAt: Date.now(), running: false,
        entries: Array.from({ length: 50 }, (_, i) => entry(i)),
    };
    let reads = 0, resolves = 0, writable = true;
    const make = () => new DirectAcpAdapter(config, directory, () => ({
        canCreate: () => writable,
        list: async () => [snapshot],
        resolve: async id => { resolves++; return id === 'cold-session' ? { ...snapshot, entries: undefined } : undefined; },
        read: async () => { reads++; return snapshot; },
        call: async () => undefined, close: async () => {}, create: async () => snapshot,
    }), true);

    let adapter = make();
    const initial = await adapter.read({ sessionId, limit: 10 });
    assert.equal(initial.entries.length, 10);
    assert.equal(reads, 1);
    await adapter.dispose();

    // Cold restart: new DirectAcpAdapter instance with empty RAM maps over existing SQLite + unchanged transcript.jsonl
    reads = 0;
    resolves = 0;
    adapter = make();
    try {
        const coldPage = await adapter.read({ sessionId, limit: 10 });
        assert.equal(coldPage.entries.length, 10);
        assert.equal(coldPage.version, initial.version);
        assert.equal(reads, 0, 'cold read must skip full transcript port.read when transcript stamp is unchanged');
        assert.equal(resolves, 1);

        // Warm repeat read also skips port.read
        const warmPage = await adapter.read({ sessionId, limit: 10 });
        assert.equal(warmPage.version, initial.version);
        assert.equal(reads, 0);
        for (writable of [false, true]) {
            const current = await adapter.read({ sessionId, limit: 10 });
            assert.equal(current.session.capabilities.send, writable);
            assert.equal(reads, 0, 'backend availability changes do not require transcript replay');
        }

        // Appending bytes to transcript.jsonl invalidates stamp and triggers incremental refreshOnce
        snapshot.entries = [...snapshot.entries!, entry(50)];
        await appendFile(transcriptFile, '{"type":"PLANNER_RESPONSE"}\n');
        const updatedPage = await adapter.read({ sessionId, limit: 10 });
        assert.equal(reads, 1, 'changed transcript stamp must trigger port.read');
        assert.ok(updatedPage.version > initial.version);
    } finally {
        await adapter.dispose();
    }
});

test('tryFastIndex refreshes stale cached titles and never poisons the index cache with a disposed SQLite handle', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-fast-title-race-'));
    const home = process.env.HOME, profile = process.env.USERPROFILE;
    process.env.HOME = process.env.USERPROFILE = directory;
    t.after(async () => {
        if (home === undefined) delete process.env.HOME; else process.env.HOME = home;
        if (profile === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = profile;
        await rm(directory, { recursive: true, force: true });
    });
    const config = { id: 'agy', machineId: 'test', engine: 'antigravity' as const };
    const makeSession = async (nativeId: string, title: string): Promise<AcpSourceSnapshot> => {
        const logs = join(directory, '.gemini/antigravity-cli/brain', nativeId, '.system_generated/logs');
        await mkdir(logs, { recursive: true });
        await appendFile(join(logs, 'transcript.jsonl'), '{"type":"USER_INPUT"}\n');
        return { nativeId, cwd: directory, title, updatedAt: 10, running: false, entries: [entry(0)] };
    };
    const snapshots = new Map<string, AcpSourceSnapshot>();
    snapshots.set('target', await makeSession('target', 'Antigravity'));
    for (let i = 0; i < 26; i++) snapshots.set(`filler-${i}`, await makeSession(`filler-${i}`, `Filler ${i}`));

    let holdResolve: (() => void) | undefined;
    let delayTargetResolve = false;
    const adapter = new DirectAcpAdapter(config, directory, () => ({
        list: async () => [...snapshots.values()],
        resolve: async id => {
            if (id === 'target' && delayTargetResolve) {
                await new Promise<void>(resolve => { holdResolve = resolve; });
            }
            const s = snapshots.get(id);
            return s ? { ...s, entries: undefined } : undefined;
        },
        read: async id => snapshots.get(id)!,
        call: async () => undefined, close: async () => {}, create: async () => snapshots.get('target')!,
    }), true);
    t.after(async () => { await adapter.dispose(); });

    const targetId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'target' });
    const first = await adapter.read({ sessionId: targetId, limit: 10 });
    assert.equal(first.session.title, 'Antigravity');

    // Catalog/resolve now knows the real title while transcript stamp is unchanged.
    snapshots.get('target')!.title = 'Qzram Learning Notes Generation';
    const second = await adapter.read({ sessionId: targetId, limit: 10 });
    assert.equal(second.session.title, 'Qzram Learning Notes Generation');

    // Concurrent eviction pressure while tryFastIndex awaits port.resolve must not finalize the active handle.
    delayTargetResolve = true;
    const inFlight = adapter.read({ sessionId: targetId, limit: 10 });
    while (!holdResolve) await delay(2);
    for (let i = 0; i < 26; i++) {
        await adapter.read({ sessionId: sourceSessionId({ ...config, sourceId: config.id, nativeId: `filler-${i}` }), limit: 10 });
    }
    holdResolve();
    const afterPressure = await inFlight;
    assert.equal(afterPressure.session.title, 'Qzram Learning Notes Generation');
    delayTargetResolve = false;
    const followUp = await adapter.read({ sessionId: targetId, limit: 10 });
    assert.equal(followUp.session.title, 'Qzram Learning Notes Generation');
});

test('aborted caller signals during a failing HISTORY_UNAVAILABLE refresh never leak unhandledRejection', async t => {
    const directory = await mkdtemp(join(tmpdir(), 'acp-abort-reject-'));
    const config = { machineId: 'host', id: 'agy', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'missing-transcript' });
    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => { unhandled.push(reason); };
    process.on('unhandledRejection', onUnhandled);
    let rejectRead: ((err: Error) => void) | undefined;
    let readCalls = 0;
    const adapter = new DirectAcpAdapter(config, directory, () => ({
        list: async () => [],
        read: () => {
            readCalls++;
            return new Promise<AcpSourceSnapshot>((_resolve, reject) => { rejectRead = reject; });
        },
        call: async () => undefined,
        close: async () => {},
        create: async () => ({ nativeId: 'x', cwd: directory, title: 'x', updatedAt: 1, running: false, entries: [] }),
    }), true);
    t.after(async () => {
        process.off('unhandledRejection', onUnhandled);
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    });

    // Case 1: already-aborted signal must reject cleanly without even invoking port.read or leaking unhandledRejection
    const preAborted = new AbortController();
    preAborted.abort(new DOMException('already cancelled', 'AbortError'));
    await assert.rejects(() => adapter.read({ sessionId, limit: 10 }, preAborted.signal), /already cancelled|AbortError/i);
    assert.equal(readCalls, 0);

    // Case 2: signal aborts mid-flight and backend later rejects with HISTORY_UNAVAILABLE
    const midAbort = new AbortController();
    const pending = adapter.read({ sessionId, limit: 10 }, midAbort.signal);
    while (!rejectRead) await delay(2);
    midAbort.abort(new DOMException('caller left', 'AbortError'));
    await assert.rejects(() => pending, /caller left|AbortError/i);
    rejectRead!(Object.assign(new Error('The native transcript is unavailable.'), { code: 'HISTORY_UNAVAILABLE' }));
    await delay(30);
    assert.deepEqual(unhandled, [], 'aborted refresh whose underlying read rejects must never surface as unhandledRejection');
});
