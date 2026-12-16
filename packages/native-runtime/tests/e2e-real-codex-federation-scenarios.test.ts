import { once } from 'node:events';
import { WebSocketServer, WebSocket } from 'ws';
import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import type { TerminalInput } from '@deepseek-ai/dsh-api-terminal-controller/types';
import { Context } from '@deepseek-ai/cordis';
import type { WebTerminalId } from '@deepseek-ai/dsh-api-terminal-controller/types';
import { CodexRpc } from '../src/remote/codex-rpc.ts';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import { SourceGateway, type SourceGatewayTraceEvent } from '../src/remote/gateway.ts';
import type { DirectCodexConfig, SourceOperation } from '../src/remote/protocol.ts';
import { installLocalSourceWorkspaces } from '../src/workspace/local-source.ts';
import { SyntheticResponsesModel } from './fixtures/hhpi/model.ts';

const command = process.env.HHPI_CODEX_TEST_COMMAND ?? '/home/chris/.local/bin/codex';
const allow = () => true;
async function fixture(t: TestContext, federation = false) {
    const root = await mkdtemp(join(import.meta.dirname, '../../../.codex-'));
    const model = new SyntheticResponsesModel();
    const ctx = new Context();
    const saved = { HOME: process.env.HOME, TMPDIR: process.env.TMPDIR, SHELL: process.env.SHELL };
    Object.assign(process.env, { HOME: root, TMPDIR: root, SHELL: '/bin/sh' });
    let gateway: SourceGateway;
    t.after(async () => {
        try { await ctx.fiber.dispose(); await gateway?.dispose(); await model.close(); }
        finally {
            for (const [key, value] of Object.entries(saved)) {
                if (value === undefined) delete process.env[key]; else process.env[key] = value;
            }
            await rm(root, { recursive: true, force: true });
        }
    });
    await model.start();
    await writeFile(join(root, 'config.toml'), model.config() + '\n[features]\nplugins = false\n');
    const cwd = join(root, 'work');
    await mkdir(cwd);
    const config: DirectCodexConfig = { id: 'healthy', machineId: 'local', engine: 'codex', cwd, codexHome: root,
        command, args: ['app-server'], ownership: 'exclusive' };
    const rpc = new CodexRpc(config);
    const completed = new Map<string, string>(), streamed = new Map<string, string>();
    rpc.onNotification(({ method, params }) => {
        if (method === 'item/agentMessage/delta' && typeof params.turnId === 'string' && typeof params.delta === 'string') {
            streamed.set(params.turnId, (streamed.get(params.turnId) ?? '') + params.delta);
        }
        if (method === 'turn/completed') {
            const turn = params.turn as { id: string; status: string };
            completed.set(turn.id, turn.status);
        }
    });
    const source = new DirectCodexAdapter(config, join(root, 'healthy'), { rpc });
    const adapters = [source];
    if (federation) adapters.push(new DirectCodexAdapter({ ...config, id: 'offline', endpoint: 'unix://' + join(root, 'absent.sock') }, join(root, 'offline')));
    const traces: SourceGatewayTraceEvent[] = [];
    gateway = new SourceGateway(adapters, { onTrace: e => traces.push(e) });
    installLocalSourceWorkspaces(ctx, gateway, [config], [{ sourceId: source.id, provider: 'local-system' }], root);
    const { session } = await gateway.create({ sourceId: source.id, operationId: randomUUID(), cwd }, allow);
    assert.ok(session);
    const sessionId = session.id, threadId = session.nativeId;
    const signal = AbortSignal.timeout(20_000);
    const read = () => gateway.read({ sessionId, limit: 200 }, allow, signal);
    const operate = (operation: Omit<SourceOperation, 'sessionId' | 'operationId'>, operationId = randomUUID()) =>
        gateway.operate({ ...operation, operationId, sessionId }, allow);
    const native = async (method: string, params: Record<string, unknown> = {}) => {
        const result = await gateway.nativeCall({ sourceId: source.id, method, params, operationId: randomUUID() }, allow, signal);
        assert.equal(result.status, 'accepted', result.message);
        return result.result;
    };
    const settled = async (reply: string) => {
        while (true) {
            for (const [id, text] of streamed) if (text.includes(reply) && completed.get(id) === 'completed') return id;
            await delay(20, undefined, { signal });
        }
    };
    return { gateway, model, traces, source, read, settled, completed, operate, native, signal, sessionId, threadId, cwd };
}

test('S42–S45/S47 catalog preserves a healthy writer and concurrent retries reach the model once', async t => {
    const f = await fixture(t, true);
    let catalog;
    do {
        catalog = await f.gateway.catalog(allow, f.signal);
        if (catalog.sources.length < 2) await delay(30, undefined, { signal: f.signal });
    } while (catalog.sources.length < 2);
    assert.equal(catalog.sources.find(s => s.id === 'offline')?.online, false);
    assert.ok(catalog.sessions.some(s => s.id === f.sessionId));
    const send = { kind: 'send' as const, text: 'one model invocation' }, id = randomUUID();
    const [one, two] = await Promise.all([f.operate(send, id), f.operate(send, id)]);
    assert.equal(one.status, 'accepted'); assert.deepEqual(two, one);
    await f.settled('Synthetic response 1');
    assert.equal(f.model.calls, 1);
    await assert.rejects(f.gateway.attentionEvents('absent', undefined, allow, f.signal)[Symbol.asyncIterator]().next(), { code: 'UNSUPPORTED' });
    const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
    await once(server, 'listening');
    const address = server.address(); assert.ok(address && typeof address !== 'string');
    const connected = once(server, 'connection');
    const client = new WebSocket('ws://127.0.0.1:' + address.port);
    try {
        const [peer] = await connected;
        const socket = new AbortController();
        peer.once('close', () => socket.abort(new Error('Remote stream socket closed')));
        await once(client, 'open');
        const page = await f.read();
        const changes = f.gateway.changes({ sessionId: f.sessionId, epoch: page.epoch, version: page.version }, allow, socket.signal);
        const reading = (async () => { for await (const _ of changes) socket.signal.throwIfAborted(); })();
        const closed = once(peer, 'close');
        client.terminate();
        await closed;
        await reading.catch(error => assert.equal(error.message, 'Remote stream socket closed'));
        assert.equal(socket.signal.reason.message, 'Remote stream socket closed');
    } finally {
        client.terminate();
        await new Promise<void>(resolve => server.close(() => resolve()));
    }
    assert.deepEqual(f.traces.filter(e => !e.ok && !(e.method === 'refreshCatalog' && e.sourceId === 'offline')), []);
});

test('S17–S21 steers and interrupts held native turns after a completed turn', async t => {
    const f = await fixture(t);
    await f.operate({ kind: 'send', text: 'first turn' }); await f.settled('Synthetic response 1');
    f.model.captureInput = true;
    for (const kind of ['steer', 'cancel'] as const) {
        f.model.automatic = false;
        await f.operate({ kind: 'send', text: 'held ' + kind });
        const held = await f.model.next(f.signal);
        const turnId = (await f.gateway.resolve(f.sessionId, allow, f.signal)).activeTurnId;
        assert.ok(turnId);
        const receipt = await f.operate({ kind, turnId, ...(kind === 'steer' ? { text: 'added feedback' } : {}) });
        assert.equal(receipt.status, 'accepted', receipt.message);
        if (kind === 'steer') {
            held.reply('superseded completion');
            const steered = await f.model.next(f.signal);
            assert.match(JSON.stringify(steered.input), /added feedback/);
            steered.reply('steered completion');
            await f.settled('steered completion');
        } else {
            while (f.completed.get(turnId) !== 'interrupted') await delay(30, undefined, { signal: f.signal });
        }
    }
    assert.deepEqual(f.traces.filter(e => !e.ok), []);
});

test('S25/S27/S28 plan settings expose and resolve an actual user-input request', async t => {
    const f = await fixture(t), threadId = f.threadId;
    assert.ok(Array.isArray((await f.native('model/list') as { data: unknown[] }).data));
    await f.native('thread/settings/update', { threadId, effort: 'high', collaborationMode: { mode: 'plan',
        settings: { model: 'hhpi-fixture', reasoning_effort: 'high', developer_instructions: null } } });
    f.model.automatic = false;
    await f.operate({ kind: 'send', text: 'Ask which option to use.' });
    (await f.model.next(f.signal)).tool('request_user_input', { questions: [{ id: 'choice', header: 'Choice', question: 'Continue?',
        options: [{ label: 'Continue', description: 'Complete the test' }] }] });
    let pending;
    while (!(pending = (await f.read()).session.pendingRequests[0])) await delay(30, undefined, { signal: f.signal });
    await f.operate({ kind: 'approve', requestId: pending.id, response: { answers: { choice: { answers: ['Continue'] } } } });
    (await f.model.next(f.signal)).reply('Choice confirmed');
    await f.settled('Choice confirmed');
    assert.deepEqual(f.traces.filter(e => !e.ok), []);
});

test('S39/S40 edits a workspace document and retains and attaches its real PTY', async t => {
    const f = await fixture(t), target = { hostId: 'local', sessionId: f.sessionId };
    const access = { scope: 'local', signal: f.signal, assertAllowed() {} };
    const services = await f.gateway.workspace(target, allow, access, 'read');
    const path = 'note.txt';
    const save = (text: string, baseline: { kind: 'absent' } | { kind: 'version'; version: string }) =>
        services.mutations!.save({ target, operationId: randomUUID(), path, baseline, text }, access);
    assert.equal((await save('original', { kind: 'absent' })).status, 'applied');
    assert.ok((await services.files.list('.', access)).entries.some(e => e.name === path));
    assert.equal((await services.files.read(path, {}, access)).text, 'original');
    assert.equal((await save('edited', { kind: 'version', version: (await services.files.stat(path, access)).version })).status, 'applied');
    assert.equal(await readFile(join(f.cwd, path), 'utf8'), 'edited');
    await assert.rejects(services.files.read('absent', {}, access), { code: 'workspace-file/not-found' });
    const term = services.terminals!;
    const { id } = await term.create({ id: randomUUID() as WebTerminalId, rows: 24, cols: 80 }, access);
    const hold = term.retain(id, access)[Symbol.asyncIterator]();
    const channel = new TransformStream<TerminalInput, TerminalInput>();
    const input = channel.writable.getWriter();
    const stopInput = () => { void input.abort().catch(() => {}); };
    f.signal.addEventListener('abort', stopInput, { once: true });
    const frames = term.attach(id, channel.readable, access)[Symbol.asyncIterator]();
    let phase = 'retain';
    try {
        assert.equal((await hold.next()).value.type, 'retained');
        phase = 'attach';
        assert.equal((await frames.next()).value.type, 'snapshot');
        await input.write({ type: 'write', sequence: 1, data: "echo CODEX_PTY_OK\r" });
        phase = 'output';
        let output = '';
        while (!/(?:^|\n)(?:\$ )?CODEX_PTY_OK\r?\n/.test(output)) {
            const frame = await frames.next(); assert.ok(!frame.done);
            if (frame.value.type === 'output') { output += frame.value.data; phase = 'command output'; }
        }
        phase = 'resize';
        await input.write({ type: 'resize', sequence: 2, cols: 96, rows: 32 });
        while (true) {
            const next = await frames.next(); assert.ok(!next.done); const frame = next.value;
            if (frame.type === 'ack' && frame.sequence === 2) {
                assert.equal(frame.refusal, undefined);
                phase = 'exit';
                await input.write({ type: 'write', sequence: 3, data: 'exit\r' });
            }
            if (frame.type === 'state' && frame.info.state === 'exited') break;
        }
    } catch (error) { throw new Error('PTY failed during ' + phase, { cause: error }); } finally {
        await input.close().catch(() => {}); await frames.return?.(); await hold.return?.(); await term.close(id, { ...access, signal: new AbortController().signal });
    }
    assert.deepEqual(f.traces.filter(e => !e.ok), []);
});

for (const decision of ['accept', 'decline'] as const) {
    test('S14/S23 native command approval ' + decision, async t => {
        const f = await fixture(t);
        f.model.automatic = false;
        await f.native('thread/settings/update', { threadId: f.threadId, approvalPolicy: 'on-request' });
        await f.operate({ kind: 'send', text: 'Request permission to run the fixture command.' });
        (await f.model.next(f.signal)).tool('exec_command', { cmd: "printf 'CODEX_TOOL_OK' >approval-result", workdir: f.cwd,
            sandbox_permissions: 'require_escalated', justification: 'Write the single fixture marker in the isolated workspace.' });
        let pending;
        while (!(pending = (await f.read()).session.pendingRequests[0])) await delay(25, undefined, { signal: f.signal });
        const receipt = await f.operate({ kind: 'approve', decision, requestId: pending.id });
        assert.equal(receipt.status, 'accepted', receipt.message);
        (await f.model.next(f.signal)).reply('Command decision received');
        await f.settled('Command decision received');
        const marker = readFile(join(f.cwd, 'approval-result'), 'utf8');
        if (decision === 'accept') assert.equal(await marker, 'CODEX_TOOL_OK');
        else await assert.rejects(marker, { code: 'ENOENT' });
        assert.deepEqual(f.traces.filter(e => !e.ok), []);
    });
}

test('S30–S34 renames, forks, reverts and archives the native thread', async t => {
    const f = await fixture(t), threadId = f.threadId;
    let beforeTurnId: string | undefined;
    for (let i = 1; i <= 2; i++) {
        await f.operate({ kind: 'send', text: 'Lifecycle turn ' + i });
        beforeTurnId = await f.settled('Synthetic response ' + i);
    }
    await f.native('thread/name/set', { threadId, name: 'Scenario thread' });
    const fork = await f.native('thread/fork', { threadId }) as { thread: { id: string } };
    assert.ok(fork.thread.id && fork.thread.id !== threadId);
    await f.native('thread/archive', { threadId: fork.thread.id });
    await f.native('thread/unarchive', { threadId: fork.thread.id });
    const reverted = await f.native('thread/revert', { threadId, beforeTurnId }) as { thread: { id: string } };
    assert.equal(reverted.thread.id, threadId);
    const restored = await f.native('thread/read', { threadId, includeTurns: true }) as { thread: { turns: { id: string }[] } };
    assert.equal(restored.thread.turns.length, 1);
    assert.notEqual(restored.thread.turns[0]?.id, beforeTurnId);
    assert.deepEqual(f.traces.filter(e => !e.ok), []);
});

test('S18/S19 reorders and deletes queued native submissions while a model request is held', async t => {
    const f = await fixture(t);
    f.model.automatic = false;
    await f.operate({ kind: 'send', text: 'Keep queue open' });
    const held = await f.model.next(f.signal);
    const { threadId } = f;
    const ids: string[] = [];
    for (const text of ['first queued prompt', 'second queued prompt']) {
        const added = await f.native('thread/queue/add', { threadId, clientUserMessageId: randomUUID(),
            input: [{ type: 'text', text, text_elements: [] }] }) as { queuedSubmission: { id: string } };
        ids.push(added.queuedSubmission.id);
    }
    const queued = async () => ((await f.native('thread/queue/list', { threadId })) as { data: { id: string }[] }).data.map(row => row.id);
    assert.deepEqual(await queued(), ids);
    await f.native('thread/queue/reorder', { threadId, queuedSubmissionIds: [...ids].reverse() });
    assert.deepEqual(await queued(), [...ids].reverse());
    for (const queuedSubmissionId of ids) await f.native('thread/queue/delete', { threadId, queuedSubmissionId });
    assert.deepEqual(await queued(), []);
    held.reply('Queue cleared');
    await f.settled('Queue cleared');
    assert.equal(f.model.calls, 1);
    assert.deepEqual(f.traces.filter(e => !e.ok), []);
});
