import { test, mock } from 'node:test';
import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { DirectAcpAdapter, type AcpSourcePort, type AcpSourceSnapshot } from '../src/remote/acp-adapter.ts';
import { HHPI_REMOTE } from '../src/hhpi-api.ts';
import { sourceSessionId, sourceSessionSchema, type DirectAcpEngine } from '../src/remote/protocol.ts';
import { sourceFeature } from '../src/shared/source-capability.ts';
import { SourceError } from '../src/remote/errors.ts';
import { SourceGateway, type SourceGatewayTraceEvent } from '../src/remote/gateway.ts';
import { parseSources, parseSourceWorkspaces } from '../src/remote/config.ts';
import { SourceEventIndex } from '../src/remote/event-index.ts';
import { CodexHistory } from '../src/remote/codex-history.ts';
import { setTimeout as delay } from 'node:timers/promises';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';

const temporaryDirectory = process.env.TMPDIR ?? '/mnt/cache/data-cache';

test('ACP source configuration accepts all six engines and exposes their native identity', async () => {
    const engines = { antigravity: 'Antigravity', claude: 'Claude', cursor: 'Cursor', pi: 'Pi', opencode: 'OpenCode', hermes: 'Hermes' };
    const configs = (Object.keys(engines) as DirectAcpEngine[]).map(engine => ({ id: engine, machineId: 'machine', engine }));
    assert.deepEqual(parseSources([...configs, { id: 'codex', machineId: 'machine', engine: 'codex' }]),
        [...configs, { id: 'codex', machineId: 'machine', engine: 'codex' }]);
    const snapshot = { nativeId: 'native', cwd: temporaryDirectory, title: 'Native', running: false, updatedAt: 1 };
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => snapshot, resolve: async () => snapshot,
        create: async () => assert.fail('Unexpected create'), call: async () => assert.fail('Unexpected dispatch'), close: async () => {} };
    for (const config of configs) {
        const adapter = new DirectAcpAdapter(config, temporaryDirectory, () => port, false);
        try {
            const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: snapshot.nativeId });
            const session = await adapter.resolve(sessionId);
            assert.equal((await adapter.nativeAccess.capabilities()).runtime, engines[config.engine]);
            assert.equal((await adapter.resumeContext(sessionId)).engine, config.engine);
            const supportsImages = config.engine === 'antigravity';
            assert.equal(session.capabilities.images, supportsImages);
            if (!supportsImages) await assert.rejects(adapter.operate({ sessionId, operationId: 'image', kind: 'send',
                images: [{ mediaType: 'image/png', data: 'AQ==' }] }), { code: 'UNSUPPORTED' });
        } finally { await adapter.dispose(); }
    }
});

test('source trace sinks observe request outcomes and causes without affecting calls', async () => {
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const rootCause = Object.assign(new TypeError('History page is incomplete'), { code: 'HISTORY_INCOMPLETE' });
    const message = 'History read failed'.padEnd(512, '.');
    const failure = Object.assign(new Error(message + 'overflow', { cause: rootCause }), { code: 'HISTORY_READ_FAILED' });
    const identity = (nativeId: string) => sourceSessionId({ ...config, sourceId: config.id, nativeId });
    const snapshot = { nativeId: 'present', cwd: temporaryDirectory, title: 'Native', running: false, updatedAt: 1 };
    const port: AcpSourcePort = {
        list: async () => [snapshot],
        resolve: async nativeId => { if (nativeId === 'present') return snapshot; if (nativeId === 'deleted') return undefined; throw failure; },
        read: async () => assert.fail('Unexpected read'), create: async () => assert.fail('Unexpected create'),
        call: async () => assert.fail('Unexpected dispatch'), close: async () => {},
    };
    const events: SourceGatewayTraceEvent[] = [], constructorEvents: SourceGatewayTraceEvent[] = [];
    const adapter = new DirectAcpAdapter(config, temporaryDirectory, () => port, false);
    const gateway = new SourceGateway([adapter], { onTrace: event => constructorEvents.push(event) });
    gateway.setTraceSink(() => { throw new Error('Trace sink failed'); });
    const unsubscribe = gateway.setTraceSink(event => events.push(event));
    try {
        const allowed = () => true;
        assert.equal((await gateway.resolve(identity('present'), allowed)).nativeId, 'present');
        await assert.rejects(gateway.resolve(identity('missing'), allowed), error => error === failure);
        await assert.rejects(gateway.resolve(identity('deleted'), allowed), { code: 'HISTORY_UNAVAILABLE' });
        assert.equal(events.some(event => event.sessionId === identity('deleted')), false);
        assert.deepEqual(events.map(({ durationMs, ...event }) => {
            assert.ok(Number.isFinite(durationMs) && durationMs >= 0);
            return event;
        }), [
            { method: 'resolve', sourceId: config.id, sessionId: identity('present'), ok: true },
            { method: 'resolve', sourceId: config.id, sessionId: identity('missing'), ok: false,
                code: failure.code, errorMessage: message, cause: 'TypeError: [HISTORY_INCOMPLETE] History page is incomplete' },
        ]);
        assert.deepEqual(constructorEvents, events);
        unsubscribe();
        await gateway.nativeCapabilities(config.id, allowed);
        assert.equal(events.length, 2);
        assert.equal(constructorEvents.at(-1)?.method, 'nativeCapabilities');
    } finally { await gateway.dispose(); }
});

test('ACP catalog reports list failures and keeps active sessions online through transient refresh failures', async t => {
    const message = 'Catalog timed out reading /fixture/transcript.jsonl. '.padEnd(1024, 'x');
    const failures = [new SourceError('TARGET_UNAVAILABLE', message + 'overflow'), { code: 'HISTORY_INCOMPLETE' }];
    for (const failure of failures) {
        await t.test(failure.code, async () => {
            const expectedMessage = failure instanceof SourceError ? message : '[object Object]';
            let failList = true;
            const snapshot = { nativeId: 'native', cwd: temporaryDirectory, title: 'Native', running: true, updatedAt: 1 };
            const port: AcpSourcePort = {
                list: async () => { if (failList) throw failure; return [snapshot]; },
                read: async () => assert.fail('Unexpected read'), create: async () => assert.fail('Unexpected create'),
                call: async () => assert.fail('Unexpected dispatch'), close: async () => {},
            };
            const adapter = new DirectAcpAdapter({ id: 'agy', machineId: 'machine', engine: 'antigravity' }, temporaryDirectory, () => port, false);
            const gateway = new SourceGateway([adapter]);
            const catalog = () => gateway.catalog(() => true);
            try {
                const cold = await catalog();
                assert.equal(cold.sources[0]?.online, false);
                assert.equal(cold.sources[0]?.lastErrorCode, failure.code);
                assert.equal(cold.sources[0]?.lastErrorMessage, expectedMessage);
                assert.deepEqual(cold.sessions, []);

                failList = false;
                const active = await catalog();
                assert.equal(active.sources[0]?.online, true);
                assert.equal(active.sessions[0]?.status, 'running');
                assert.equal(active.sessions[0]?.connection?.state, 'online');

                failList = true;
                const sticky = await catalog();
                assert.equal(sticky.sources[0]?.online, true);
                assert.equal(sticky.sources[0]?.lastErrorCode, failure.code);
                assert.equal(sticky.sources[0]?.lastErrorMessage, expectedMessage);
                assert.deepEqual(sticky.sessions, active.sessions);

                failList = false;
                const recovered = await catalog();
                assert.deepEqual(recovered.sources, active.sources);
                assert.equal(Object.hasOwn(recovered.sources[0]!, 'lastErrorCode'), false);
                assert.equal(Object.hasOwn(recovered.sources[0]!, 'lastErrorMessage'), false);
            } finally { await gateway.dispose(); }
        });
    }
});

test('ACP native capabilities and dispatch honor dynamic port unavailability', async () => {
    const method = 'thread/backgroundTerminals/terminate';
    const message = 'No OS PID exposed by backend.';
    let unavailable = false;
    const port: AcpSourcePort = { capabilities: async () => ({ unavailable: unavailable ? { [method]: message } : {} }),
        list: async () => [], read: async () => assert.fail('Unexpected read'), create: async () => assert.fail('Unexpected create'),
        call: async () => assert.fail('Unexpected dispatch'), close: async () => {} };
    const adapter = new DirectAcpAdapter({ id: 'cursor', machineId: 'machine', engine: 'cursor' }, temporaryDirectory, () => port, false);
    try {
        assert.equal((await adapter.nativeAccess.capabilities()).methods[method], 'write');
        unavailable = true;
        const capabilities = await adapter.nativeAccess.capabilities();
        assert.equal(Object.hasOwn(capabilities.methods, method), false);
        assert.deepEqual(capabilities.unavailable, { [method]: message });
        await assert.rejects(adapter.nativeAccess.call({ sourceId: adapter.id, method, params: { threadId: 'native' }, operationId: 'terminate' }),
            { code: 'UNSUPPORTED', message });
    } finally { await adapter.dispose(); }
});

test('ACP transcript controls refresh the index after compaction and dispose it after deletion', async t => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-surgery-'));
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const nativeId = 'session';
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId });
    const snapshot: AcpSourceSnapshot = { nativeId, cwd: directory, title: 'Native', running: false, updatedAt: 1, entries: [] };
    const read = t.mock.fn(async () => structuredClone(snapshot));
    const port: AcpSourcePort = {
        list: async () => [snapshot], resolve: async () => snapshot, read,
        create: async () => assert.fail('Unexpected create'),
        call: async (_id, method) => {
            if (method !== 'thread/delete') snapshot.title = method;
            return {};
        },
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        await adapter.read({ sessionId });
        const index = adapter['indexes'].get(nativeId);
        assert.ok(index);
        const disposeIndex = t.mock.method(index, 'dispose');
        for (const method of ['thread/compact/start', 'rollout/compress']) {
            const reads = read.mock.callCount();
            await adapter.nativeAccess.call({ sourceId: config.id, method, params: { sessionId: nativeId }, operationId: method });
            await adapter['reads'].get(nativeId);
            assert.equal(read.mock.callCount(), reads + 1, method);
            assert.equal(index.session.title, method);
        }
        assert.ok(adapter['snapshots'].has(nativeId));
        await adapter.nativeAccess.call({ sourceId: config.id, method: 'thread/delete', params: { sessionId: nativeId }, operationId: 'delete' });
        assert.equal(disposeIndex.mock.callCount(), 1);
        assert.equal(adapter['indexes'].has(nativeId), false);
        assert.equal(adapter['snapshots'].has(nativeId), false);
        assert.equal(adapter['catalogById'].has(nativeId), false);
    } finally { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('ACP polling skips unchanged writes, appends only the suffix and retains tool context', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-poll-'));
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ machineId: 'machine', sourceId: 'agy', engine: 'antigravity', nativeId: 'session' });
    const session = { ...config, nativeId: 'session', id: sessionId, cwd: directory, title: 'Native', updatedAt: 1,
        status: 'idle' as const, activeTurnId: null, capabilities: { send: true, steer: false, cancel: true, approve: false, files: true, images: true }, pendingRequests: [] };
    const fixture = new SourceEventIndex(':memory:', session), history = new CodexHistory(fixture);
    history.beginTurn(session, { id: 'turn', status: 'inProgress' });
    history.acceptItem(session, 'turn', { id: 'tool', type: 'commandExecution', command: 'echo test', cwd: directory, aggregatedOutput: 'test', status: 'completed' }, true);
    const events = fixture.read({ sessionId }).entries as AcpSourceSnapshot['entries'];
    fixture.dispose();
    assert.ok(events && events.length >= 5);
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1, entries: events.slice(0, 3) };
    let reads = 0;
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => { reads++; return structuredClone(snapshot); },
        create: async () => snapshot, call: async () => ({}), close: async () => {} };
    let adapter = new DirectAcpAdapter(config, directory, () => port, true);
    const edit = mock.method(SourceEventIndex.prototype, 'edit');
    const put = mock.method(SourceEventIndex.prototype, 'put');
    const abort = new AbortController();
    try {
        const page = await adapter.read({ sessionId });
        edit.mock.resetCalls(); put.mock.resetCalls();
        const iterator = adapter.changes({ sessionId, epoch: page.epoch, version: page.version }, abort.signal)[Symbol.asyncIterator]();
        const next = iterator.next();
        while (reads < 3) await delay(50);
        assert.equal(edit.mock.callCount(), 0);
        assert.equal(put.mock.callCount(), 0);
        snapshot.entries = events;
        const frame = await next;
        assert.equal(frame.value!.upserts.length, events.length - 3);
        assert.equal(put.mock.callCount(), events.length - 3);
        const resultSequence = events.findIndex(entry => entry.event.type === 'tool/result') + 1;
        const last = await adapter.read({ sessionId, around: resultSequence, limit: 1 });
        assert.deepEqual(last.entries.map(entry => entry.event.type), ['turn/start', 'step/start', 'assistant/message', 'tool/call', 'tool/result']);
        assert.equal(last.context.length, 4);
        abort.abort(); await iterator.return?.().catch(() => undefined);
        const prior = await adapter.read({ sessionId });
        snapshot.entries = structuredClone(events);
        snapshot.entries[2]!.event.time += 1;
        const revised = await adapter.read({ sessionId, epoch: prior.epoch });
        assert.equal(revised.epoch, prior.epoch);
        assert.equal(revised.entries[2]!.event.time, snapshot.entries[2]!.event.time);
        snapshot.entries.pop();
        const subscription = new AbortController();
        const changes = adapter.changes({ sessionId, epoch: prior.epoch, version: prior.version }, subscription.signal);
        try {
            const rewrite = (await changes.next()).value!;
            assert.equal(rewrite.reset, false);
            assert.deepEqual(rewrite.upserts.map(row => row.event.seq), [3]);
            assert.deepEqual(rewrite.removed, []);
            const trimmed = (await changes.next()).value!;
            assert.equal(trimmed.reset, false);
            assert.deepEqual(trimmed.upserts, []);
            assert.deepEqual(trimmed.removed, [events.length]);
        } finally { subscription.abort(); await changes.return(undefined); }
        snapshot.entries = events;
        snapshot.title = 'Renamed';
        assert.equal((await adapter.resolve(sessionId)).title, 'Renamed');
        const beforeModels = reads;
        await adapter.nativeAccess.call({ sourceId: 'agy', method: 'session/models', params: { sessionId: 'session' } });
        assert.equal(reads, beforeModels);
        await adapter.dispose();
        const db = new DatabaseSync(join(directory, 'history', `${createHash('sha256').update('session').digest('hex')}.sqlite`));
        try { db.exec("DELETE FROM native_cache WHERE key='acp/dependency-version'; UPDATE events SET dependencies='[]'"); }
        finally { db.close(); }
        adapter = new DirectAcpAdapter(config, directory, () => port, true);
        const migrated = await adapter.read({ sessionId, around: resultSequence, limit: 1 });
        assert.equal(migrated.context.length, 4, 'legacy indexes regain tool dependencies on first refresh');
    } finally { abort.abort(); edit.mock.restore(); put.mock.restore(); await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
});

async function assertUploadedImages(engine: 'antigravity') {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-upload-'));
    const config = { id: engine, machineId: 'machine', engine };
    const sessionId = sourceSessionId({ machineId: config.machineId, sourceId: config.id, engine, nativeId: 'session' });
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1, entries: [] };
    const calls: Array<{ endpoint: string; args: Record<string, unknown> }> = [];
    let rejectImageRefOnce = false;
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => structuredClone(snapshot), create: async () => snapshot,
        call: async (_id, endpoint, args) => {
            const content = Array.isArray(args.content) ? args.content as Array<Record<string, unknown>> : [];
            if (rejectImageRefOnce && content.some(b => b.type === 'image_ref')) {
                rejectImageRefOnce = false;
                throw Object.assign(new Error('Unsupported ACP content.'), { code: 'ATTACHMENT_ERROR' });
            }
            calls.push({ endpoint, args });
            return {};
        }, close: async () => {} };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        const cases = [
            { name: 'image.bin', bytes: Buffer.from([137, 80, 78, 71, 13, 10, 26, 10, 1, 2]), mime: 'image/png', ext: '.bin' },
            { name: 'image.png', bytes: Buffer.from([0xff, 0xd8, 0xff, 1]), mime: 'image/jpeg', ext: '.png' },
            { name: 'image.bin', bytes: Buffer.from('GIF89a'), mime: 'image/gif', ext: '.bin' },
            { name: 'image.bin', bytes: Buffer.from('RIFF0000WEBP'), mime: 'image/webp', ext: '.bin' },
            { name: 'image.JPEG', bytes: Buffer.from('extension fallback'), mime: 'image/jpeg', ext: '.jpeg' },
        ];
        for (const [i, item] of cases.entries()) {
            const data = item.bytes.toString('base64');
            const expectedPath = join(directory, 'uploads', `${createHash('sha256').update(item.bytes).digest('hex')}${item.ext}`);
            const receipt = await adapter.upload({ sessionId, operationId: `00000000-0000-4000-8000-00000000000${i + 1}`, name: item.name, data });
            await adapter.operate({ sessionId, operationId: `send-image-${i}`, kind: 'send', files: [receipt.receiptId] });
            assert.deepEqual(calls.at(-1)?.args.content, [{
                type: 'image_ref',
                attachmentId: receipt.receiptId,
                path: expectedPath,
                mimeType: item.mime,
                bytes: item.bytes.length,
            }]);
        }
        // Inline base64 images are also staged to disk and passed as image_ref
        const inlineBytes = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10, 9, 9]);
        const inlineDigest = createHash('sha256').update(inlineBytes).digest('hex');
        await adapter.operate({
            sessionId,
            operationId: 'send-inline-image',
            kind: 'send',
            images: [{ mediaType: 'image/png', data: inlineBytes.toString('base64') }],
        });
        assert.deepEqual(calls.at(-1)?.args.content, [{
            type: 'image_ref',
            attachmentId: `sha256:${inlineDigest}`,
            path: join(directory, 'uploads', `${inlineDigest}.png`),
            mimeType: 'image/png',
            bytes: inlineBytes.length,
        }]);
        // Legacy downstream port rejecting image_ref transparently falls back to base64 image block
        rejectImageRefOnce = true;
        await adapter.operate({
            sessionId,
            operationId: 'send-legacy-fallback',
            kind: 'send',
            images: [{ mediaType: 'image/png', data: inlineBytes.toString('base64') }],
        });
        assert.deepEqual(calls.at(-1)?.args.content, [{
            type: 'image',
            mediaType: 'image/png',
            data: inlineBytes.toString('base64'),
        }]);
    } finally { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
}

test('ACP upload forwards supported images with the detected MIME type', async t => {
    await t.test('Antigravity', () => assertUploadedImages('antigravity'));
});

test('ACP upload preserves sanitized lowercase file extension and deduplicates deterministically', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-ext-'));
    const config = { id: 'claude', machineId: 'linux', engine: 'claude' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'session' });
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1, entries: [] };
    const calls: Array<{ endpoint: string; args: Record<string, unknown> }> = [];
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => structuredClone(snapshot), create: async () => snapshot,
        call: async (_id, endpoint, args) => { calls.push({ endpoint, args }); return {}; }, close: async () => {} };
    const adapter = new DirectAcpAdapter(config, directory, () => port, false);
    try {
        const payload = Buffer.from('hello attachment').toString('base64');
        const r1 = await adapter.upload({ sessionId, operationId: '00000000-0000-4000-8000-0000000000a1', name: 'dir/Report.PDF', data: payload });
        const r2 = await adapter.upload({ sessionId, operationId: '00000000-0000-4000-8000-0000000000a2', name: 'copy.pdf', data: payload });
        const r3 = await adapter.upload({ sessionId, operationId: '00000000-0000-4000-8000-0000000000a3', name: 'bad.ext with space!', data: payload });
        const r4 = await adapter.upload({ sessionId, operationId: '00000000-0000-4000-8000-0000000000a4', name: 'toolong.abcdefghijk', data: payload });
        await adapter.operate({ sessionId, operationId: 'send-files', kind: 'send', files: [r1.receiptId, r2.receiptId, r3.receiptId, r4.receiptId] });
        const content = calls.at(-1)?.args.content as Array<{ type: string; text: string }>;
        assert.equal(content.length, 4);
        const paths = content.map(c => JSON.parse(c.text.slice(c.text.lastIndexOf(': ') + 2)) as string);
        assert.match(paths[0]!, /uploads\/[0-9a-f]{64}\.pdf$/);
        assert.equal(paths[1], paths[0], 'same bytes and safe extension deduplicate to the same path');
        assert.match(paths[2]!, /uploads\/[0-9a-f]{64}$/);
        assert.equal(paths[3], paths[2], 'invalid or overlong extensions are stripped');
    } finally { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('ACP source preserves history, source identity and write receipts across restart', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-contract-'));
    const config = { id: 'agy', machineId: 'windows', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ machineId: 'windows', sourceId: 'agy', engine: 'antigravity', nativeId: 'session' });
    let dispatches = 0, unavailable = false;
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1,
        entries: [{ type: 'event', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } } as never] };
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => {
        if (unavailable) throw new Error('HISTORY_UNAVAILABLE'); return structuredClone(snapshot);
    }, create: async () => snapshot, call: async () => { dispatches++; return { accepted: true }; }, close: async () => {} };
    let adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        assert.deepEqual(parseSources([config]), [config]);
        assert.equal(parseSourceWorkspaces([{ sourceId: 'agy', provider: 'local-system' }], [config]).length, 1);
        const page = await adapter.read({ sessionId });
        assert.equal(page.entries.length, 1);
        const operation = { sessionId, operationId: 'send-one', kind: 'send' as const, text: 'hello' };
        assert.equal((await adapter.operate(operation)).status, 'accepted');
        assert.equal((await adapter.operate(operation)).status, 'accepted');
        assert.equal(dispatches, 1);
        await assert.rejects(adapter.operate({ ...operation, text: 'different' }), /reused/);
        await adapter.dispose();
        adapter = new DirectAcpAdapter(config, directory, () => port, true);
        assert.equal((await adapter.receipt(operation))?.status, 'accepted');
        assert.equal((await adapter.operate(operation)).status, 'accepted');
        assert.equal(dispatches, 1);
        unavailable = true;
        await assert.rejects(adapter.read({ sessionId }), /HISTORY_UNAVAILABLE/);
        unavailable = false;
        assert.deepEqual((await adapter.read({ sessionId })).entries, page.entries);
        await assert.rejects(adapter.resolve(sessionId.replace(':windows:', ':other:')), /another native source/);
        const caps = await adapter.nativeAccess.capabilities();
        assert.equal(Object.keys(caps.methods).length, 65);
        assert.equal(caps.methods['account/usage/read'], 'read');
        assert.equal(caps.methods['account/list'], 'read');
        assert.equal(caps.methods['account/select'], 'write');
        assert.equal(caps.methods['hhpi/queue/pause'], 'write');
        assert.equal(caps.methods['hhpi/queue/resume'], 'write');
        assert.equal(caps.methods['hhpi/queue/resolveUnverified'], 'write');
        assert.equal(caps.methods['thread/backgroundTerminals/dismiss'], 'write');
        assert.equal(caps.syncTier, 'baseline');
        assert.deepEqual(caps.traits, {
            steer: 'turn-boundary',
            approval: 'preauthorized-only',
            externalSync: 'eventual-mtime',
            configApply: 'turn-boundary',
            continuation: 'turn-respawn',
        });
        assert.equal(caps.methods['thread/goal/set'], 'write');
        assert.equal(caps.methods['thread/queue/reorder'], 'write');
        assert.equal(caps.methods['skills/list'], 'read');
        await assert.rejects(adapter.nativeAccess.call({ sourceId: 'agy', method: 'unsupported/method', params: {} }), /not supported/);
    } finally { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('a native source plugin can discover an optional Remote sibling service and preserve remote error causes', async t => {
    const { Context } = await import('@deepseek-ai/cordis');
    const { default: TypertRegistry } = await import('@deepseek-ai/dsh-typert-registry');
    const { default: RemoteAccessService } = await import('@deepseek-ai/dsh-api-remote-access');
    const { installSources } = await import('../src/remote/service.ts');
    const ctx = new Context();
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-cordis-'));
    let reads = 0;
    try {
        await ctx.plugin(TypertRegistry); new RemoteAccessService(ctx);
        await ctx.plugin({ name: 'remote-fixture', apply(scope: InstanceType<typeof Context>) {
            scope.provide('dshRemote', { createAcpSourcePort() { return {
                list: async () => { reads++; return [{ nativeId: 'native', cwd: directory, title: 'Native', updatedAt: 1, running: false }]; },
                close: async () => {},
            }; } });
        } });
        let source: ReturnType<typeof installSources> | undefined;
        await ctx.plugin({ name: 'native-fixture', inject: ['typert', 'remoteAccess'], apply(scope: InstanceType<typeof Context>) {
            source = installSources(scope, [{ id: 'agy', machineId: 'machine', engine: 'antigravity' }], directory);
        } });
        assert.ok(source);
        const catalog = await source.catalog(() => true);
        assert.equal(catalog.sources[0]?.online, true);
        assert.equal(catalog.sessions[0]?.nativeId, 'native');
        assert.equal(reads, 1);

        const cause = Object.assign(new TypeError('Bad native response'), { code: 'BAD_NATIVE_RESPONSE' });
        const error = new Error('Unable to refresh source', { cause });
        t.mock.method(source, 'catalog', async () => { throw error; });
        await assert.rejects(ctx.hhpi.catalog(), (received: unknown) => {
            assert.ok(received instanceof Error && received.cause === error);
            const details = (received as Error & { details: Record<string, unknown> }).details;
            assert.equal(details.sourceCode, 'INTERNAL_ERROR');
            assert.equal(details.outcome, 'rejected');
            assert.equal(details.causeName, 'TypeError');
            assert.equal(details.causeCode, 'BAD_NATIVE_RESPONSE');
            assert.equal(details.causeMessage, 'Bad native response');
            assert.equal(details.retryable, false);
            assert.equal(details.recoveryAction, 'reload_host');
            return true;
        });
    } finally { await ctx.fiber.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('disk-only ACP source marks sessions read-only and gateway suppresses remote stream close traces', async () => {
    const { SourceGateway } = await import('../src/remote/gateway.ts');
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-readonly-'));
    const config = { id: 'chris-claude', machineId: 'linux', engine: 'claude' as const };
    let writable = false;
    const snapshot: AcpSourceSnapshot = {
        nativeId: 'claude-disk-1', cwd: directory, title: 'Historical Claude', running: false, updatedAt: 10,
        entries: [{ type: 'event', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } } as never],
    };
    const port: AcpSourcePort = {
        canCreate: () => writable,
        list: async () => [snapshot],
        read: async () => structuredClone(snapshot),
        create: async () => snapshot,
        call: async () => ({}),
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    const traces: unknown[] = [];
    const gateway = new SourceGateway([adapter], { onTrace: event => { traces.push(event); } });
    try {
        const initialCatalog = await gateway.catalog(() => true);
        assert.equal(initialCatalog.sources[0]?.create, false);
        assert.equal(initialCatalog.sessions[0]?.capabilities.send, false);
        assert.equal(initialCatalog.sessions[0]?.capabilities.steer, false);
        assert.equal(initialCatalog.sessions[0]?.capabilities.cancel, false);

        const sessionId = initialCatalog.sessions[0]!.id;
        const page = await gateway.read({ sessionId }, () => true);
        assert.equal(page.session.capabilities.send, false);

        writable = true;
        const livePage = await gateway.read({ sessionId }, () => true);
        assert.equal(livePage.session.capabilities.send, true);

        assert.ok(traces.length > 0, 'trace sink is observing the gateway');
        traces.length = 0;
        const origChanges = adapter.changes.bind(adapter);
        adapter.changes = async function* () {
            throw new Error('Remote stream socket closed');
        };
        await assert.rejects(async () => {
            for await (const _ of gateway.changes({ sessionId }, () => true)) { /* stream disconnects */ }
        }, /Remote stream socket closed/);
        assert.equal(traces.length, 0, 'normal remote stream socket closure must not emit failure traces');
        adapter.changes = origChanges;
    } finally {
        await gateway.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('DirectAcpAdapter unwraps legacy user tool-result blocks into canonical DSH tool messages', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-unwrap-'));
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ machineId: config.machineId, sourceId: config.id, engine: config.engine, nativeId: 'session' });
    const snapshot: AcpSourceSnapshot = {
        nativeId: 'session',
        cwd: directory,
        title: 'Bash unwrap',
        running: false,
        updatedAt: 1,
        entries: [
            { type: 'event', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } },
            { type: 'event', event: { type: 'step/start', seq: 1, time: 1, data: { turn: 1, step: 1 } } },
            {
                type: 'event',
                event: {
                    type: 'tool/call',
                    seq: 2,
                    time: 2,
                    data: { turn: 1, step: 1, callId: 'c1', name: 'bash', arguments: JSON.stringify({ command: 'echo hi', description: 'Say hi' }) },
                },
            },
            {
                type: 'event',
                event: {
                    type: 'tool/result',
                    seq: 3,
                    time: 3,
                    surfaceOp: 'append',
                    data: {
                        turn: 1,
                        step: 1,
                        message: {
                            id: 'c1:result',
                            role: 'user',
                            source: { kind: 'tool', callId: 'c1' },
                            content: [{ type: 'tool-result', toolCallId: 'c1', content: [{ type: 'text', text: 'hi' }] }],
                        },
                    },
                },
            },
            {
                type: 'event',
                event: {
                    type: 'tool/call',
                    seq: 4,
                    time: 4,
                    data: { turn: 1, step: 1, callId: 'c2', name: 'read', arguments: JSON.stringify({ file_path: '/missing' }) },
                },
            },
            {
                type: 'event',
                event: {
                    type: 'tool/result',
                    seq: 5,
                    time: 5,
                    surfaceOp: 'append',
                    data: {
                        turn: 1,
                        step: 1,
                        message: {
                            id: 'c2:result',
                            role: 'user',
                            source: { kind: 'tool', callId: 'c2' },
                            content: [{ type: 'tool-result', toolCallId: 'c2', isError: true, content: [{ type: 'text', text: 'ENOENT' }] }],
                        },
                    },
                },
            },
        ],
    };
    const port: AcpSourcePort = {
        list: async () => [snapshot],
        read: async () => structuredClone(snapshot),
        create: async () => snapshot,
        call: async () => ({}),
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        const page = await adapter.read({ sessionId });
        const results = page.entries.filter(e => e.event.type === 'tool/result');
        assert.equal(results.length, 2);
        const okMsg = (results[0]!.event.data as { message: Record<string, unknown> }).message;
        assert.equal(okMsg.role, 'tool');
        assert.equal(okMsg.toolCallId, 'c1');
        assert.equal(okMsg.isError, undefined);
        assert.deepEqual(okMsg.content, [{ type: 'text', text: 'hi' }]);

        const errMsg = (results[1]!.event.data as { message: Record<string, unknown> }).message;
        assert.equal(errMsg.role, 'tool');
        assert.equal(errMsg.toolCallId, 'c2');
        assert.equal(errMsg.isError, true);
        assert.deepEqual(errMsg.content, [{ type: 'text', text: 'ENOENT' }]);
    } finally {
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('DirectAcpAdapter.uploadInputs resolves session-owned image and file receipts and publishes distinct activeTurnId', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-upload-inputs-'));
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const sessionA = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'sess-a' });
    const sessionB = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'sess-b' });
    const snapA: AcpSourceSnapshot = { nativeId: 'sess-a', cwd: directory, title: 'A', running: true, activeTurnId: 'turn:7', updatedAt: 1 };
    const snapB: AcpSourceSnapshot = { nativeId: 'sess-b', cwd: directory, title: 'B', running: false, activeTurnId: null, updatedAt: 1 };
    const port: AcpSourcePort = {
        list: async () => [snapA, snapB],
        resolve: async id => (id === 'sess-a' ? snapA : id === 'sess-b' ? snapB : undefined),
        read: async id => (id === 'sess-a' ? snapA : snapB),
        create: async () => snapA,
        call: async () => ({}),
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    const gateway = new SourceGateway([adapter]);
    try {
        const resolvedA = await adapter.resolve(sessionA);
        assert.equal(resolvedA.activeTurnId, 'turn:7');
        const resolvedB = await adapter.resolve(sessionB);
        assert.equal(resolvedB.activeTurnId, null);

        // Minimal valid 1x1 PNG
        const pngBase64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==';
        const textBase64 = Buffer.from('hello world', 'utf8').toString('base64');
        const imgId = '11111111-1111-4111-8111-111111111111';
        const txtId = '22222222-2222-4222-8222-222222222222';
        await adapter.upload({ sessionId: sessionA, operationId: imgId, name: 'photo.png', data: pngBase64 });
        await adapter.upload({ sessionId: sessionA, operationId: txtId, name: 'notes.txt', data: textBase64 });

        const inputs = await gateway.uploadInputs({ sessionId: sessionA, receiptIds: [imgId, txtId] }, () => true);
        assert.equal(inputs.length, 2);
        assert.equal(inputs[0]!.type, 'localImage');
        assert.ok((inputs[0] as { type: 'localImage'; path: string }).path.endsWith('.png'));
        assert.equal(inputs[1]!.type, 'file');
        assert.equal((inputs[1] as { type: 'file'; path: string; name: string }).name, 'notes.txt');
        assert.ok((inputs[1] as { type: 'file'; path: string; name: string }).path.endsWith('.txt'));

        // Cross-session receipt access must be rejected
        await assert.rejects(
            gateway.uploadInputs({ sessionId: sessionB, receiptIds: [imgId] }, () => true),
            { code: 'INVALID_REQUEST' },
        );
    } finally {
        await gateway.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('HHPI_REMOTE strict wire schemas accept interruptionId, mixed running+interrupted, provider_error, and classify INTERRUPTION_STALE as rejected', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-bg-schema-'));
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const sidMixed = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'bg-mixed' });
    const sidProvider = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'bg-provider' });
    const snapMixed: AcpSourceSnapshot = {
        nativeId: 'bg-mixed',
        cwd: directory,
        title: 'Mixed BG',
        running: false,
        updatedAt: 2000,
        backgroundActivity: {
            state: 'interrupted',
            runningCount: 1,
            interruptedCount: 1,
            awaitingWakeup: true,
            cause: 'engine_restarted',
            interruptionId: '3:1950',
            summary: 'Unit tests',
            updatedAt: 1950,
        },
        entries: [
            { type: 'event', event: { seq: 1, type: 'turn/start', time: 1000, data: { turn: 3 } } },
            { type: 'event', event: { seq: 2, type: 'turn/end', time: 1950, data: { turn: 3, reason: 'interrupted' } } },
        ],
    };
    const snapProvider: AcpSourceSnapshot = {
        nativeId: 'bg-provider',
        cwd: directory,
        title: 'Provider Error BG',
        running: false,
        updatedAt: 2100,
        backgroundActivity: {
            state: 'interrupted',
            runningCount: 0,
            interruptedCount: 1,
            awaitingWakeup: false,
            cause: 'provider_error',
            interruptionId: '2:2050',
            summary: 'Subagent',
            updatedAt: 2050,
        },
    };
    const port: AcpSourcePort = {
        list: async () => [snapMixed, snapProvider],
        resolve: async id => (id === 'bg-mixed' ? snapMixed : id === 'bg-provider' ? snapProvider : undefined),
        read: async id => (id === 'bg-mixed' ? snapMixed : snapProvider),
        create: async () => snapMixed,
        call: async (_nativeId, method, params) => {
            if (method === 'session/prompt' && typeof params?.requestId === 'string' && params.requestId.endsWith(':stale-id')) {
                throw Object.assign(new Error('A newer interruption occurred; please review before resuming.'), { code: 'INTERRUPTION_STALE' });
            }
            return { accepted: true };
        },
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    const gateway = new SourceGateway([adapter]);
    const outputSchema = (method: string) => {
        const desc = HHPI_REMOTE.descriptors.find(d => d.method === method);
        assert.ok(desc, `Missing descriptor for ${method}`);
        return (desc.result.create as () => { parse: (v: unknown) => unknown })();
    };
    try {
        const allow = () => true;
        const catalog = await gateway.catalog(allow);
        outputSchema('catalog').parse(catalog);
        const delta = await gateway.catalogDelta({ sinceRevision: 0 }, allow);
        outputSchema('catalogDelta').parse(delta);
        const resolvedMixed = await gateway.resolve(sidMixed, allow);
        outputSchema('resolve').parse(resolvedMixed);
        assert.equal(resolvedMixed.backgroundActivity?.interruptionId, '3:1950');
        assert.equal(resolvedMixed.backgroundActivity?.runningCount, 1);
        assert.equal(resolvedMixed.backgroundActivity?.interruptedCount, 1);
        const resolvedProvider = await gateway.resolve(sidProvider, allow);
        outputSchema('resolve').parse(resolvedProvider);
        assert.equal(resolvedProvider.backgroundActivity?.cause, 'provider_error');
        const page = await gateway.read({ sessionId: sidMixed }, allow);
        outputSchema('read').parse(page);
        assert.equal(page.session.backgroundActivity?.interruptionId, '3:1950');

        const staleReceipt = await gateway.operate({
            sessionId: sidMixed,
            operationId: 'resume-bg:bg-mixed:stale-id',
            kind: 'send',
            text: 'Continue',
        }, allow);
        outputSchema('operate').parse(staleReceipt);
        assert.equal(staleReceipt.status, 'rejected');
    } finally {
        await gateway.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('DirectAcpAdapter detects mid-history revision with unchanged tail object, rotates epoch on whole-turn rewrite, and rebuilds polluted v4 SQLite on v5 upgrade', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-rev-'));
    const config = { id: 'agy', machineId: 'm1', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'rev-sess' });
    const deepFreeze = <T>(v: T): T => {
        if (v && typeof v === 'object') {
            Object.freeze(v);
            for (const child of Object.values(v as Record<string, unknown>)) deepFreeze(child);
        }
        return v;
    };
    const tailEvent = deepFreeze({ seq: 4, type: 'user/message', time: 2000, surfaceOp: 'append' as const, data: { id: 'u2', role: 'user', content: [{ type: 'text', text: 'next turn' }] } });
    let historyRevision = 0;
    let currentEntries: NonNullable<AcpSourceSnapshot['entries']> = [
        { type: 'event', event: deepFreeze({ seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } }) },
        { type: 'event', event: deepFreeze({ seq: 2, type: 'turn/end', time: 1001, data: { turn: 1, reason: { kind: 'completed' } } }) },
        { type: 'event', event: deepFreeze({ seq: 3, type: 'turn/start', time: 2000, data: { turn: 2 } }) },
        { type: 'event', event: tailEvent },
    ];
    let lastReadOpts: { knownCount?: number; anchorEvent?: object; knownRevision?: number } | undefined;
    const makeSnap = (opts?: { knownCount?: number; anchorEvent?: object; knownRevision?: number }): AcpSourceSnapshot => {
        const canSlice = opts?.knownCount === currentEntries.length
            && opts.anchorEvent === currentEntries.at(-1)?.event
            && (opts.knownRevision === undefined || opts.knownRevision === historyRevision);
        return {
            nativeId: 'rev-sess',
            cwd: directory,
            title: 'Rev Test',
            updatedAt: 2000,
            running: false,
            historyRevision,
            ...(canSlice ? { baseOffset: currentEntries.length - 1, entries: [currentEntries.at(-1)!] } : { entries: currentEntries }),
        };
    };
    const port: AcpSourcePort = {
        list: async () => [makeSnap()],
        resolve: async () => makeSnap(),
        read: async (_id, opts) => { lastReadOpts = opts; return makeSnap(opts); },
        create: async () => makeSnap(),
        call: async () => ({}),
        close: async () => {},
    };
    let adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        const first = await adapter.read({ sessionId });
        assert.equal(first.entries.length, 4);
        assert.equal((first.entries[1]!.event.data as { reason?: { kind?: string } }).reason?.kind, 'completed');

        // 1. Mid-history revision on Turn 1 while tailEvent object identity stays identical -> knownRevision mismatch forces full refresh + epoch rotation!
        historyRevision = 1;
        currentEntries = [
            currentEntries[0]!,
            { type: 'event', event: Object.freeze({ seq: 2, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'interrupted' } } }) },
            currentEntries[2]!,
            tailEvent ? { type: 'event', event: tailEvent } : currentEntries[3]!,
        ];
        const second = await adapter.read({ sessionId });
        assert.equal(lastReadOpts?.knownRevision, 0);
        assert.notEqual(second.epoch, first.epoch, 'authoritative revision must rotate epoch');
        assert.equal((second.entries[1]!.event.data as { reason?: { kind?: string } }).reason?.kind, 'interrupted');

        // 2. Polluted v4 SQLite with trailing duplicate events is wiped & rebuilt cleanly on v5 migration!
        await adapter.dispose();
        const dbPath = join(directory, 'history', `${createHash('sha256').update('rev-sess').digest('hex')}.sqlite`);
        const db = new DatabaseSync(dbPath);
        try {
            db.exec("UPDATE native_cache SET value='4' WHERE key='acp/dependency-version'");
            db.prepare('INSERT INTO events(seq, source_key, event, dependencies) VALUES (?, ?, ?, ?)').run(
                5,
                'acp:4',
                JSON.stringify({ seq: 5, type: 'assistant/message', time: 1001, data: { turn: 1, step: 99, message: { id: 'dup', role: 'assistant', content: [{ type: 'text', text: 'DUPLICATE' }] } } }),
                '[1,2]',
            );
        } finally {
            db.close();
        }
        adapter = new DirectAcpAdapter(config, directory, () => port, true);
        const rebuilt = await adapter.read({ sessionId });
        assert.notEqual(rebuilt.epoch, second.epoch, 'v4 -> v5 rebuild must rotate epoch');
        assert.equal(rebuilt.entries.length, 4, 'polluted trailing v4 duplicate row must be removed');
        assert.equal(rebuilt.entries.some(e => JSON.stringify(e.event).includes('DUPLICATE')), false);
    } finally {
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('AcpAdapter forwards operationId on thread/queue/start and reconciles indeterminate receipt read-only', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-start-reconcile-'));
    const config = { id: 'agy', machineId: 'linux', engine: 'antigravity' as const };
    const snapshot: AcpSourceSnapshot = { nativeId: 'sess-start-1', cwd: directory, title: 'Start Reconcile', running: false, updatedAt: 1, entries: [] };
    const calls: Array<{ endpoint: string; args: Record<string, unknown> }> = [];
    let lookupResponse: Record<string, unknown> = { found: false };
    const port: AcpSourcePort = {
        list: async () => [snapshot],
        read: async () => structuredClone(snapshot),
        create: async () => snapshot,
        call: async (_id, endpoint, args) => {
            calls.push({ endpoint, args: { ...args } });
            if (endpoint === 'thread/queue/start' && args.lookupOnly === true) {
                return lookupResponse;
            }
            if (endpoint === 'thread/queue/start') {
                throw new Error('TRANSPORT_DROPPED_AFTER_BROKER_COMMIT');
            }
            return {};
        },
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        // 0. Conflicting inner params.operationId vs outer request.operationId MUST reject before dispatch!
        await assert.rejects(
            adapter.nativeAccess.call({
                sourceId: 'agy',
                operationId: 'op-outer-X',
                method: 'thread/queue/start',
                params: { threadId: 'sess-start-1', queuedSubmissionId: 'q-1', expectedVersion: 1, operationId: 'op-inner-Y' },
            }),
            /Conflicting operationId/,
        );
        assert.equal(calls.length, 0);

        const req = {
            sourceId: 'agy',
            operationId: 'op-start-outer-1',
            method: 'thread/queue/start',
            params: { threadId: 'sess-start-1', queuedSubmissionId: 'q-1', expectedVersion: 1 },
        };
        // 1. Initial call forwards outer `operationId` and records `indeterminate` on transport drop
        const first = await adapter.nativeAccess.call(req);
        assert.equal(first.status, 'indeterminate');
        assert.equal(calls.length, 1);
        assert.equal(calls[0]!.args.operationId, 'op-start-outer-1');
        assert.equal(calls[0]!.args.lookupOnly, undefined);

        // 2. When Broker reports `found: false` OR `{ found: true, indeterminate: true }`, lookup stays `indeterminate`!
        lookupResponse = { found: false };
        assert.equal((await adapter.nativeAccess.call(req, true)).status, 'indeterminate');
        lookupResponse = { found: true, indeterminate: true };
        assert.equal((await adapter.nativeAccess.call(req, true)).status, 'indeterminate');
        assert.equal(calls.length, 3);
        assert.equal(calls[1]!.args.lookupOnly, true);
        assert.equal(calls[2]!.args.lookupOnly, true);

        // 3. Once Broker confirms `found: true, started: true`, lookup upgrades `indeterminate -> accepted` read-only!
        lookupResponse = { found: true, started: true, replayed: true };
        const confirmed = await adapter.nativeAccess.call(req, true);
        assert.equal(confirmed.status, 'accepted');
        assert.deepEqual(confirmed.result, { started: true, replayed: true });
        assert.equal(calls.length, 4);

        // 4. Subsequent replay returns persisted `accepted` with ZERO extra RPCs!
        const replayed = await adapter.nativeAccess.call(req);
        assert.equal(replayed.status, 'accepted');
        assert.equal(calls.length, 4);

        // 5. Persisted pre-write failure (`preWriteRejected: true`) converges `indeterminate -> rejected`,
        //    whereas irreversible `post_claim_write_error` MUST stay `indeterminate`!
        const reqFail = {
            sourceId: 'agy',
            operationId: 'op-start-outer-fail',
            method: 'thread/queue/start',
            params: { threadId: 'sess-start-1', queuedSubmissionId: 'q-2', expectedVersion: 1 },
        };
        assert.equal((await adapter.nativeAccess.call(reqFail)).status, 'indeterminate');
        lookupResponse = { found: true, indeterminate: true, reason: 'post_claim_write_error' };
        assert.equal((await adapter.nativeAccess.call(reqFail, true)).status, 'indeterminate');
        lookupResponse = { found: true, started: false, reason: 'post_claim_write_error' };
        assert.equal((await adapter.nativeAccess.call(reqFail, true)).status, 'indeterminate');
        lookupResponse = { found: true, started: false, preWriteRejected: true, reason: 'engine_not_ready' };
        const convergedFail = await adapter.nativeAccess.call(reqFail, true);
        assert.equal(convergedFail.status, 'rejected');
        assert.match(convergedFail.message, /尚未就绪/);
        const callsAfterReject = calls.length;
        // Persisted `rejected` is returned on subsequent lookup with ZERO extra RPCs!
        assert.equal((await adapter.nativeAccess.call(reqFail, true)).status, 'rejected');
        assert.equal(calls.length, callsAfterReject);

        // 6. `alreadyClaimed: true` reports truthful existing-receipt & non-queued rejection (NEVER "已保留在队列中")!
        const reqClaimed = {
            sourceId: 'agy',
            operationId: 'op-start-outer-claimed',
            method: 'thread/queue/start',
            params: { threadId: 'sess-start-1', queuedSubmissionId: 'q-3', expectedVersion: 1 },
        };
        assert.equal((await adapter.nativeAccess.call(reqClaimed)).status, 'indeterminate');
        lookupResponse = { found: true, started: false, alreadyClaimed: true, existingReceiptState: 'confirmed_received', reason: 'already_claimed' };
        const convergedClaimed = await adapter.nativeAccess.call(reqClaimed, true);
        assert.equal(convergedClaimed.status, 'rejected');
        assert.match(convergedClaimed.message, /已有源机收据/);
        assert.doesNotMatch(convergedClaimed.message, /已保留在队列/);
    } finally {
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('DirectAcpAdapter cuts over live tail to disk suffix in same epoch via trimFrom and high-water seq without reusing removed seqs', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-tail-cutover-'));
    const config = { id: 'agy', machineId: 'linux', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'cutover-sess' });
    const deepFreeze = <T>(v: T): T => {
        if (v && typeof v === 'object') {
            Object.freeze(v);
            for (const child of Object.values(v as Record<string, unknown>)) deepFreeze(child);
        }
        return v;
    };
    const prefix = [
        { type: 'event' as const, event: deepFreeze({ seq: 1, type: 'turn/start', time: 1000, data: { turn: 1 } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 2, type: 'step/start', time: 1000, data: { turn: 1, step: 1 } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 3, type: 'user/message', time: 1001, surfaceOp: 'append' as const, data: { id: 'u1', role: 'user', content: [{ type: 'text', text: 'hello' }], source: { kind: 'user' } } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 4, type: 'turn/end', time: 1002, data: { turn: 1, reason: { kind: 'completed' } } }) },
    ];
    let currentEntries = [...prefix];
    let running = false;
    let diskAuthoritative = true;
    let historyRevision = 0;
    const committedRevision = 0;
    let committedCount = 4;
    let lastBaseOffset = -1;

    const makeSnap = (opts?: {
        knownCount?: number;
        anchorEvent?: object;
        knownRevision?: number;
        committedCount?: number;
        committedAnchor?: object;
        committedRevision?: number;
    }): AcpSourceSnapshot => {
        const canSliceTail = opts?.knownCount !== undefined
            && opts.knownCount > 0
            && opts.knownCount <= currentEntries.length
            && (opts.knownRevision === undefined || opts.knownRevision === historyRevision)
            && currentEntries[opts.knownCount - 1]?.event === opts.anchorEvent;
        const canSliceCommitted = !canSliceTail
            && opts?.committedCount !== undefined
            && opts.committedCount > 0
            && opts.committedCount <= currentEntries.length
            && opts.committedRevision === committedRevision
            && currentEntries[opts.committedCount - 1]?.event === opts.committedAnchor;
        const baseOffset = canSliceTail ? opts!.knownCount! - 1 : canSliceCommitted ? opts!.committedCount! - 1 : 0;
        lastBaseOffset = baseOffset;
        return {
            nativeId: 'cutover-sess',
            cwd: directory,
            title: 'Cutover Test',
            updatedAt: running ? 2000 : 3000,
            running,
            diskAuthoritative,
            historyRevision,
            committedRevision,
            committedCount,
            ...(baseOffset > 0 ? { baseOffset } : {}),
            entries: baseOffset > 0 ? currentEntries.slice(baseOffset) : currentEntries,
        };
    };

    const port: AcpSourcePort = {
        list: async () => [makeSnap()],
        resolve: async () => makeSnap(),
        read: async (_id, opts) => makeSnap(opts),
        create: async () => makeSnap(),
        call: async () => ({}),
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        // 1. Committed disk prefix K=4 => seq 1..4, epoch E0
        const initial = await adapter.read({ sessionId });
        assert.deepEqual(initial.entries.map(e => e.event.seq), [1, 2, 3, 4]);
        const initialEpoch = initial.epoch;

        // 2. Active live turn appends 4 live events (seq 5..8, user/message rpcId='req-H' at seq=7) while committedCount stays 4
        running = true;
        diskAuthoritative = false;
        currentEntries = [
            ...prefix,
            { type: 'event', event: deepFreeze({ seq: 5, type: 'turn/start', time: 2000, data: { turn: 99 } }) },
            { type: 'event', event: deepFreeze({ seq: 6, type: 'step/start', time: 2000, data: { turn: 99, step: 1 } }) },
            { type: 'event', event: deepFreeze({ seq: 7, type: 'user/message', time: 2001, surfaceOp: 'append' as const, data: { id: 'u-live', role: 'user', content: [{ type: 'text', text: '继续' }], source: { kind: 'user', rpcId: 'req-H' } } }) },
            { type: 'event', event: deepFreeze({ seq: 8, type: 'assistant/message', time: 2002, surfaceOp: 'append' as const, data: { turn: 99, step: 1, message: { id: 'a-live', role: 'assistant', content: [{ type: 'text', text: 'working...' }] } } }) },
        ];
        const livePage = await adapter.read({ sessionId });
        assert.equal(livePage.epoch, initialEpoch);
        assert.deepEqual(livePage.entries.map(e => e.event.seq), [1, 2, 3, 4, 5, 6, 7, 8]);

        // 3. Settlement cutover: Desktop message 'A' + Web 'H' land on disk (historyRevision bumps, committedRevision stays 0)
        running = false;
        diskAuthoritative = true;
        historyRevision = 1;
        currentEntries = [
            ...prefix,
            { type: 'event', event: deepFreeze({ seq: 5, type: 'turn/start', time: 2500, data: { turn: 2 } }) },
            { type: 'event', event: deepFreeze({ seq: 6, type: 'step/start', time: 2500, data: { turn: 2, step: 1 } }) },
            { type: 'event', event: deepFreeze({ seq: 7, type: 'user/message', time: 2501, surfaceOp: 'append' as const, data: { id: 'u-desk', role: 'user', content: [{ type: 'text', text: '继续' }], source: { kind: 'user' } } }) },
            { type: 'event', event: deepFreeze({ seq: 8, type: 'assistant/message', time: 2502, surfaceOp: 'append' as const, data: { turn: 2, step: 1, message: { id: 'a-desk', role: 'assistant', content: [{ type: 'text', text: 'done' }] } } }) },
            { type: 'event', event: deepFreeze({ seq: 9, type: 'step/end', time: 2503, data: { turn: 2, step: 1 } }) },
            { type: 'event', event: deepFreeze({ seq: 10, type: 'turn/end', time: 2503, data: { turn: 2, reason: { kind: 'completed' } } }) },
        ];
        committedCount = currentEntries.length;

        const subAbort = new AbortController();
        const stream = adapter.changes({ sessionId, epoch: livePage.epoch, version: livePage.version }, subAbort.signal);
        try {
            const settledPage = await adapter.read({ sessionId, epoch: initialEpoch });
            // O(delta) tail cutover sliced from committedCount - 1 = 3 without re-reading prefix 0..2
            assert.equal(lastBaseOffset, 3);
            // Same epoch preserved (no pagination reset!)
            assert.equal(settledPage.epoch, initialEpoch);
            // Prefix seqs 1..4 preserved; removed seqs 5..8 NEVER reused (disk suffix allocated 9..14)!
            assert.deepEqual(settledPage.entries.map(e => e.event.seq), [1, 2, 3, 4, 9, 10, 11, 12, 13, 14]);

            const changeFrame = (await stream.next()).value!;
            assert.equal(changeFrame.reset, false);
            assert.equal(changeFrame.epoch, initialEpoch);
            assert.deepEqual(changeFrame.removed, [5, 6, 7, 8]);
            assert.deepEqual(changeFrame.upserts.map(u => u.event.seq), [9, 10, 11, 12, 13, 14]);
        } finally {
            subAbort.abort();
            await stream.return(undefined);
        }
    } finally {
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('DirectAcpAdapter never seals liveStamp or acp/source-meta while diskAuthoritative is false even if transcript file stamp already settled', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-acp-unsealed-meta-'));
    const prevHome = process.env.HOME;
    process.env.HOME = directory;
    const nativeId = 'unsealed-turn2-sess';
    const config = { id: 'agy', machineId: 'linux', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId });
    const logDir = join(directory, '.gemini', 'antigravity-cli', 'brain', nativeId, '.system_generated', 'logs');
    await mkdir(logDir, { recursive: true });
    const transcriptFile = join(logDir, 'transcript.jsonl');
    await writeFile(transcriptFile, '{"step_index":0,"type":"USER_INPUT"}\n{"step_index":1,"type":"PLANNER_RESPONSE"}\n', 'utf8');

    const deepFreeze = <T>(v: T): T => {
        if (v && typeof v === 'object') {
            Object.freeze(v);
            for (const child of Object.values(v as Record<string, unknown>)) deepFreeze(child);
        }
        return v;
    };

    let diskAuthoritative = false;
    let historyRevision = 1;
    let committedCount = 0;
    const fiveEventSyntheticTurn = [
        { type: 'event' as const, event: deepFreeze({ seq: 1, type: 'turn/start', time: 1000, data: { turn: 2 } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 2, type: 'step/start', time: 1000, data: { turn: 2, step: 1 } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 3, type: 'user/message', time: 1001, surfaceOp: 'append' as const, data: { id: 'u2', role: 'user', content: [{ type: 'text', text: '帮我rephrase' }], source: { kind: 'user' } } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 4, type: 'step/end', time: 1002, data: { turn: 2, step: 1 } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 5, type: 'turn/end', time: 1002, data: { turn: 2, reason: { kind: 'completed' } } }) },
    ];
    const sixEventAuthoritativeTurn = [
        fiveEventSyntheticTurn[0]!,
        fiveEventSyntheticTurn[1]!,
        fiveEventSyntheticTurn[2]!,
        { type: 'event' as const, event: deepFreeze({ seq: 4, type: 'assistant/message', time: 1002, surfaceOp: 'append' as const, data: { turn: 2, step: 1, message: { id: 'a2', role: 'assistant', content: [{ type: 'text', text: '按不同使用场景提供 4 个改写版本' }] } } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 5, type: 'step/end', time: 1003, data: { turn: 2, step: 1 } }) },
        { type: 'event' as const, event: deepFreeze({ seq: 6, type: 'turn/end', time: 1003, data: { turn: 2, reason: { kind: 'completed' } } }) },
    ];
    let currentEntries = fiveEventSyntheticTurn;
    let updatedAt = 2000;
    let readCalls = 0;

    const makeSnap = (): AcpSourceSnapshot => ({
        nativeId,
        cwd: directory,
        title: 'Unsealed Stamp Test',
        updatedAt,
        running: false,
        diskAuthoritative,
        historyRevision,
        committedRevision: 0,
        committedCount,
        entries: currentEntries,
    });

    const port: AcpSourcePort = {
        list: async () => [makeSnap()],
        resolve: async () => makeSnap(),
        read: async () => {
            readCalls += 1;
            return makeSnap();
        },
        create: async () => makeSnap(),
        call: async () => ({}),
        close: async () => {},
    };

    const adapter = new DirectAcpAdapter(config, directory, () => port, true);
    try {
        // 1. Read while idle + diskAuthoritative === false + transcript.jsonl ALREADY at final stamp
        const firstRead = await adapter.read({ sessionId });
        assert.equal(readCalls, 1);
        assert.equal(firstRead.entries.some(e => e.event.type === 'assistant/message'), false);

        // 2. Backend finishes disk cutover WITHOUT transcript.jsonl changing size/mtime (e.g. summaries DB caught up)
        diskAuthoritative = true;
        historyRevision = 2;
        committedCount = 6;
        currentEntries = sixEventAuthoritativeTurn;

        // 3. Next read MUST NOT short-circuit on poisoned liveStamp or acp/source-meta!
        const secondRead = await adapter.read({ sessionId });
        assert.equal(readCalls, 2);
        assert.equal(secondRead.entries.some(e => e.event.type === 'assistant/message'), true);
        assert.match(JSON.stringify(secondRead.entries), /4 个改写版本/);
    } finally {
        if (prevHome === undefined) delete process.env.HOME;
        else process.env.HOME = prevHome;
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});

test('terminal and desktop snapshots advertise independent queue ownership, image transport and write access', async () => {
    const base = { nativeId: 'terminal', cwd: '/fixture', title: 'Session', running: true, updatedAt: 1 };
    const snapshots: AcpSourceSnapshot[] = [
        { ...base, activeTurnId: 'turn-99', readonly: false, queueOwner: 'client', imageDelivery: 'remote-path' },
        { ...base, nativeId: 'desktop', readonly: true, queueOwner: 'none' },
        { ...base, nativeId: 'legacy' },
        { ...base, nativeId: 'missing-turn', activeTurnId: 'missing-turn', queueOwner: 'client' },
    ];
    const port = { list: async () => snapshots, approve() {}, close: async () => {} } as unknown as AcpSourcePort;
    const adapter = new DirectAcpAdapter({ id: 'source', machineId: 'machine', engine: 'antigravity' }, temporaryDirectory, () => port, true);
    try {
        const sessions = await adapter.list();
        const [terminal, desktop, legacy] = sessions.map(session => sourceSessionSchema.parse(session));
        assert.deepEqual(terminal!.capabilities, { send: true, steer: true, cancel: true, approve: true,
            files: true, images: true, queueOwner: 'client', imageDelivery: 'remote-path' });
        assert.equal(terminal!.activeTurnId, 'turn-99');
        assert.equal(sessions.find(session => session.nativeId === 'missing-turn')?.activeTurnId, null);
        assert.deepEqual(desktop!.capabilities, { send: false, steer: false, cancel: false, approve: false, files: true, images: false, queueOwner: 'none' });
        for (const kind of ['send', 'steer', 'cancel', 'approve'] as const) {
            await assert.rejects(adapter.operate({ sessionId: desktop!.id, operationId: kind, kind }), { code: 'UNSUPPORTED' });
        }
        await assert.rejects(adapter.operate({ sessionId: terminal!.id, operationId: 'inline-image', kind: 'send', images: [{ mediaType: 'image/png', data: 'AQ==' }] }), { code: 'INVALID_REQUEST' });
        assert.equal(legacy!.capabilities.queueOwner, undefined);
        assert.equal(legacy!.capabilities.imageDelivery, undefined);
        const input = { integrated: true, online: true, authorized: true, native: await adapter.nativeAccess.capabilities() };
        assert.equal(sourceFeature('queue', { ...input, session: desktop! }).availability, 'unsupported');
        assert.equal(sourceFeature('queue', { ...input, session: terminal!, native: { ...input.native, methods: {} } }).availability, 'ready');
        assert.equal(sourceFeature('queue', { ...input, session: legacy! }).availability, 'ready');
        assert.equal(sourceSessionSchema.safeParse({ ...terminal, capabilities: { ...terminal!.capabilities, queueOwner: 'other' } }).success, false);
    } finally { await adapter.dispose(); }
});

test('terminal admission distinguishes pre-input, paste, Enter and native acceptance without replay', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-terminal-admission-'));
    const config = { id: 'agy', machineId: 'windows', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'session' });
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1, queueOwner: 'client', entries: [] };
    let calls = 0, code = '';
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => snapshot, create: async () => snapshot,
        call: async (_, method, payload) => {
            calls++;
            if (code) throw Object.assign(new Error('private context'), { code });
            if (payload.requestId === 'steer-op') {
                assert.equal(method, 'session/prompt');
                assert.equal(payload.steer, true);
                assert.equal(payload.expectedTurnId, 'native-target');
            }
            return { accepted: true };
        }, close: async () => {} };
    const adapter = new DirectAcpAdapter(config, directory, () => port, false);
    try {
        const steer = { sessionId, kind: 'steer' as const, operationId: 'steer-op', text: 'hello', turnId: 'native-target' };
        assert.equal((await adapter.operate(steer)).status, 'accepted');
        assert.equal((await adapter.operate(steer)).status, 'accepted');
        assert.equal((await adapter.receipt(steer))?.status, 'accepted');
        assert.equal(calls, 1);
        for (const cause of ['CANCEL_TARGET_MISMATCH', 'ACP_CANCEL_UNCONFIRMED', 'INVALID_MESSAGE', 'AGENT_BUSY', 'ACP_PANE_IDENTITY_UNCONFIRMED', 'AGY_CONVERSATION_IN_USE', 'AGY_DESKTOP_UNAVAILABLE', 'ACP_UNAVAILABLE', 'ACP_INPUT_UNCONFIRMED', 'ACP_PASTE_ROLLED_BACK', 'ACP_SUBMISSION_UNKNOWN', 'OTHER', '']) {
            code = cause;
            const operation = { sessionId, operationId: cause || 'ok', kind: 'send' as const, text: 'message' };
            const before = calls;
            const receipt = await adapter.operate(operation);
            const ambiguous = ['ACP_SUBMISSION_UNKNOWN','OTHER'].includes(cause);
            assert.equal(receipt.status, ambiguous ? 'indeterminate' : cause ? 'rejected' : 'accepted', cause);
            assert.equal(receipt.message.includes('private context'), false);
            assert.equal((await adapter.receipt(operation))?.status, receipt.status);
            assert.equal((await adapter.receiptById({ sessionId, operationId: operation.operationId }))?.status, receipt.status);
            if (ambiguous || !cause) {
                await adapter.operate(operation);
                assert.equal(calls, before + 1);
            } else {
                assert.equal(receipt.retryable, true);
                code = '';
                assert.equal((await adapter.operate(operation)).status, 'accepted');
            }
        }
    } finally { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('terminal health is independent of disk history and clears on recovery', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-input-health-'));
    const config = { id: 'agy', machineId: 'machine', engine: 'antigravity' as const };
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1, queueOwner: 'client', entries: [] };
    let available = false;
    const port: AcpSourcePort = { canCreate: () => available, list: async () => [snapshot], read: async () => snapshot, create: async () => snapshot,
        call: async () => assert.fail('reads cannot write to the terminal'), close: async () => {} };
    const adapter = new DirectAcpAdapter(config, directory, () => port, false);
    try {
        const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'session' });
        const read = async () => sourceSessionSchema.parse((await adapter.read({ sessionId })).session);
        assert.equal((await read()).capabilities.send, false);
        available = true;
        snapshot.inputIssue = 'quota_exhausted';
        const restored = await read();
        assert.equal(restored.capabilities.send, true);
        assert.equal(restored.agent?.inputIssue, 'quota_exhausted');
        delete snapshot.inputIssue;
        assert.equal((await read()).agent?.inputIssue, undefined);
    } finally { await adapter.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('AGY by-ID recovery after restart requires the user event rpcId, even with identical prompt text', async () => {
    const directory = await mkdtemp(join(temporaryDirectory, 'hhpi-agy-by-id-'));
    const config = { id: 'agy', machineId: 'windows', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId: 'session' });
    const snapshot: AcpSourceSnapshot = { nativeId: 'session', cwd: directory, title: 'Native', running: false, updatedAt: 1, queueOwner: 'client', entries: [] };
    let sends = 0;
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => snapshot, create: async () => snapshot,
        call: async () => { sends++; throw Object.assign(new Error('lost'), { code: 'ACP_SUBMISSION_UNKNOWN' }); },
        close: async () => {} };
    let adapter = new DirectAcpAdapter(config, directory, () => port, false);
    try {
        const op = { sessionId, operationId: 'delivered', kind: 'send' as const, text: 'same' };
        assert.equal((await adapter.operate(op)).status, 'indeterminate');
        assert.equal((await adapter.operate({ ...op, operationId: 'foreign' })).status, 'indeterminate');
        await adapter.dispose();
        snapshot.entries = [{ type: 'event', event: { seq: 1, type: 'user/message', time: 1, surfaceOp: 'append',
            data: { id: 'u', role: 'user', source: { kind: 'user', rpcId: op.operationId }, content: [{ type: 'text', text: op.text }] } } }];
        adapter = new DirectAcpAdapter(config, directory, () => port, false);
        assert.equal((await adapter.receiptById({ sessionId, operationId: 'foreign' }))?.status, 'indeterminate');
        const accepted = await adapter.receiptById({ sessionId, operationId: op.operationId });
        assert.equal(accepted?.status, 'accepted');
        assert.equal(accepted?.observed?.seq, 1);
        assert.equal(sends, 2);
    } finally {
        await adapter.dispose();
        await rm(directory, { recursive: true });
    }
});
