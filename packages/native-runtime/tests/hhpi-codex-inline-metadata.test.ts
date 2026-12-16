import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdir, mkdtemp, open, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test, { type TestContext } from 'node:test';
import { fileURLToPath } from 'node:url';
import { zstdCompressSync } from 'node:zlib';
import { DirectCodexAdapter } from '../src/remote/codex-adapter.ts';
import { readNativeMetadata } from '../src/remote/codex-metadata-core.mjs';
import { NativeMetadataReader } from '../src/remote/codex-metadata.ts';
import type { CodexRpc } from '../src/remote/codex-rpc.ts';
import { SourceEventIndex } from '../src/remote/event-index.ts';
import { sourceSessionId } from '../src/remote/protocol.ts';

async function forkFixture(t: TestContext) {
    const home = await mkdtemp(join(tmpdir(), 'codex-inline-'));
    const db = new DatabaseSync(join(home, 'thread_history_1.sqlite'));
    t.after(async () => { db.close(); await rm(home, { recursive: true, force: true }); });
    db.exec(`CREATE TABLE thread_items(thread_id TEXT,turn_id TEXT,item_id TEXT,item_type TEXT,item_json TEXT,
        rollout_ordinal INTEGER,created_at_ms INTEGER,started_at_ms INTEGER,completed_at_ms INTEGER,updated_at_ordinal INTEGER,
        PRIMARY KEY(thread_id,turn_id,item_id));
        CREATE TABLE thread_turns(thread_id TEXT,turn_id TEXT,status TEXT,started_at INTEGER,completed_at INTEGER,
        rollout_ordinal INTEGER,rollout_end_ordinal INTEGER,error_json TEXT,PRIMARY KEY(thread_id,turn_id));`);
    const dir = join(home, 'sessions', '2026', '11', '19');
    await mkdir(dir, { recursive: true });
    const item = db.prepare('INSERT INTO thread_items VALUES(?,?,?,?,?,?,?,?,?,?)');
    const turn = db.prepare("INSERT INTO thread_turns VALUES(?,?,'completed',?,?,?,?,NULL)");
    for (const [i, id] of ['root', 'middle', 'leaf'].entries()) {
        const header = JSON.stringify({ type: 'session_meta', ordinal: 0, payload: { id,
            ...(i && { forked_from_id: i === 1 ? 'root' : 'middle', forked_from_ordinal_exclusive: 100 }) } }) + '\n';
        const path = join(dir, `rollout-2026-11-19-${id}.jsonl`);
        if (i === 1) await writeFile(path + '.zst', zstdCompressSync(header));
        else await writeFile(path, header);
        const count = id === 'leaf' ? 8 : 1;
        for (let n = 0; n < count; n++) {
            const turnId = id + n, start = 1 + 5 * n, time = 100 * (i + 1) + n;
            turn.run(id, turnId, time, time + 1, start, start + 3);
            const user = { type: 'userMessage', id: turnId + '-user', content: [{ type: 'text', text: turnId }] };
            const tool = { type: 'commandExecution', id: turnId + '-tool', command: 'echo ' + turnId, status: 'completed' };
            item.run(id, turnId, user.id, user.type, JSON.stringify(user), start + 1, time * 1000, null, null, start + 1);
            item.run(id, turnId, tool.id, tool.type, JSON.stringify(tool), start + 2, time * 1000, null, null, start + 2);
        }
    }
    return { db, home, query: { home, threadId: 'leaf', limit: 100 } };
}

test('fork directory retains inherited titles, times and tool counts; inline bodies follow the winning generation', async t => {
    const { db, query } = await forkFixture(t);
    db.exec(`INSERT INTO thread_items SELECT 'leaf',turn_id,item_id,item_type,json_set(item_json,'$.command','echo revised'),
        60,created_at_ms,started_at_ms,completed_at_ms,61 FROM thread_items WHERE item_id='root0-tool'`);
    const page = await readNativeMetadata({ ...query, includeItems: true });
    const directory = page.turnDirectory!;
    assert.deepEqual(directory.map(row => [row.title, row.time, row.toolCount]), ['root0', 'middle0',
        ...Array.from({ length: 8 }, (_, i) => 'leaf' + i)].map((id, i) => [id, (i < 2 ? (i + 1) * 100 : 300 + i - 2) * 1000, 1]));
    assert.equal(page.items.filter(row => row.itemId === 'root0-tool').length, 1);
    assert.equal(page.items.find(row => row.itemId === 'root0-tool')?.item?.command, 'echo revised');
    directory[0]!.title = 'changed by caller';
    directory.pop();
    const sparse = await readNativeMetadata(query);
    assert.equal(sparse.turnDirectory?.length, 10);
    assert.equal(sparse.turnDirectory?.[0]?.title, 'root0');
    assert.ok(sparse.items.every(row => row.item === undefined));
    db.exec(`UPDATE thread_items SET item_json=json_set(item_json,'$.content[0].text','new title'), updated_at_ordinal=62
        WHERE item_id='leaf0-user'`);
    assert.equal((await readNativeMetadata(query)).turnDirectory?.[2]?.title, 'new title');

    // Replacing a compressed header changes the fork lineage on the next read.
    const header = JSON.stringify({ type: 'session_meta', ordinal: 0, payload: { id: 'middle' } });
    await writeFile(join(query.home, 'sessions', '2026', '11', '19', 'rollout-2026-11-19-middle.jsonl.zst'), zstdCompressSync(header));
    // Remove the child revision of the inherited item along with its absent parent turn.
    db.exec("DELETE FROM thread_items WHERE thread_id='leaf' AND turn_id='root0'");
    assert.equal((await readNativeMetadata(query)).turnDirectory?.[0]?.title, 'middle0');
});

test('the inline budget counts UTF-8 bytes and skips oversized, missing and malformed bodies', async t => {
    const { db, query } = await forkFixture(t);
    const update = db.prepare('UPDATE thread_items SET item_json=? WHERE item_id=?');
    const body = (id: string, length: number) => JSON.stringify({ id, type: 'agentMessage', text: '文'.repeat(length) });
    update.run(body('leaf7-tool', 250_000), 'leaf7-tool');
    update.run(body('leaf7-user', 200_000), 'leaf7-user');
    update.run(null, 'leaf6-tool');
    update.run('{', 'leaf6-user');
    update.run('[]', 'leaf5-tool');
    const page = await readNativeMetadata({ ...query, includeItems: true });
    const bodies = new Map(page.items.map(row => [row.itemId, row.item]));
    assert.equal(bodies.get('leaf7-tool')?.id, 'leaf7-tool');
    for (const id of ['leaf7-user', 'leaf6-tool', 'leaf6-user', 'leaf5-tool']) {
        assert.ok(bodies.has(id));
        assert.equal(bodies.get(id), undefined);
    }
    assert.equal(bodies.get('leaf5-user')?.id, 'leaf5-user');
    assert.ok(page.items.reduce((n, row) => n + (row.item ? Buffer.byteLength(JSON.stringify(row.item)) : 0), 0) <= 1_200_000);
    db.exec('ALTER TABLE thread_items DROP COLUMN item_json');
    const olderIndex = await readNativeMetadata({ ...query, includeItems: true });
    assert.equal(olderIndex.items.length, page.items.length);
    assert.ok(olderIndex.items.every(row => row.item === undefined));
    assert.ok(olderIndex.turnDirectory!.every(turn => turn.title === undefined));
});

test('historical fork pages use one SQLite snapshot and fetch only invalid inline items by RPC', async t => {
    const { db, home } = await forkFixture(t);
    const bodyReads: Record<string, unknown>[] = [];
    const metadata = t.mock.method(NativeMetadataReader.prototype, 'read');
    const rpc = { online: true, currentGeneration: 1, connect: async () => ({ codexHome: home }), dispose: async () => {},
        onNotification: () => () => {}, onRequest: () => () => {}, onDisconnect: () => () => {},
        request: async (method: string, params: Record<string, unknown>) => {
            if (method === 'thread/read') return { thread: { id: 'leaf', cwd: home, createdAt: 1, updatedAt: 2, status: { type: 'idle' } } };
            assert.equal(method, 'thread/items/list');
            bodyReads.push(params);
            return { data: [{ turnId: 'root0', item: { id: 'root0-tool', type: 'commandExecution', command: 'echo repaired', status: 'completed' } }], nextCursor: null };
        } } as unknown as CodexRpc;
    const source = new DirectCodexAdapter({ machineId: 'test', id: 'codex', engine: 'codex' }, join(home, 'projection'), { rpc });
    const sessionId = sourceSessionId({ machineId: 'test', sourceId: 'codex', engine: 'codex', nativeId: 'leaf' });
    try {
        const head = await source.read({ sessionId });
        assert.ok(!JSON.stringify(head.entries).includes('root0-user'));
        const request = { sessionId, before: 5 * 8, limit: 32 };
        metadata.mock.resetCalls();
        const page = await source.read(request);
        assert.match(JSON.stringify(page.entries), /root0/);
        assert.equal(bodyReads.length, 0);
        assert.equal(metadata.mock.callCount(), 1);

        metadata.mock.resetCalls();
        await source.read({ sessionId, around: 2 * 8, limit: 160 });
        const probes = metadata.mock.calls.map(call => call.arguments[0]);
        assert.ok(probes.some(probe => probe.around !== undefined) && probes.some(probe => probe.after !== undefined));
        assert.ok(probes.every(probe => probe.includeItems));
        assert.equal(bodyReads.length, 0);

        db.exec(`UPDATE thread_items SET item_json=json_set(item_json,'$.content[0].text','revised parent prompt'),
            updated_at_ordinal=98 WHERE item_id='root0-user'`);
        db.exec(`UPDATE thread_items SET item_json=json_set(item_json,'$.id','wrong'),updated_at_ordinal=99 WHERE item_id='root0-tool'`);
        metadata.mock.resetCalls();
        assert.match(JSON.stringify((await source.read(request)).entries), /revised parent prompt/);
        assert.equal(metadata.mock.callCount(), 2);
        assert.deepEqual(bodyReads, [{ threadId: 'leaf', turnId: 'root0', sortDirection: 'asc', limit: 1, cursor: { type: 'item', itemId: 'root0-user' } }]);
    } finally { await source.dispose(); }
});

test('the metadata helper serializes inline bodies with their source coordinates', async t => {
    const { home, query } = await forkFixture(t);
    const helper = fileURLToPath(new URL('../src/remote/codex-metadata-helper.mjs', import.meta.url));
    const request = { ...query, includeItems: true };
    const input = join(home, 'request.json'), output = join(home, 'response.json');
    await writeFile(input, JSON.stringify(request));
    const stdin = await open(input, 'r'), stdout = await open(output, 'w');
    try {
        const run = spawnSync(process.execPath, [helper], { stdio: [stdin.fd, stdout.fd, 'inherit'], timeout: 5000 });
        assert.ifError(run.error);
        assert.equal(run.status, 0);
    } finally { await Promise.all([stdin.close(), stdout.close()]); }
    assert.deepEqual(JSON.parse(await readFile(output, 'utf8')).result, await readNativeMetadata(request));
});

test('idle eviction drops the least recently used excess owner and keeps observed histories open', async t => {
    const { home } = await forkFixture(t);
    t.mock.timers.enable({ apis: ['setInterval'] });
    const closed: string[] = [];
    const dispose = SourceEventIndex.prototype.dispose;
    t.mock.method(SourceEventIndex.prototype, 'dispose', function (this: SourceEventIndex) {
        closed.push(this.session.nativeId);
        dispose.call(this);
    });
    let now = 0;
    const rpc = { online: true, currentGeneration: 1, connect: async () => ({ codexHome: home }), dispose: async () => {},
        onNotification: () => () => {}, onRequest: () => () => {}, onDisconnect: () => () => {},
        request: async (method: string, params: { threadId: string }) => {
            assert.equal(method, 'thread/read');
            return { thread: { id: params.threadId, cwd: home, createdAt: 1, updatedAt: 2, status: { type: 'idle' } } };
        } } as unknown as CodexRpc;
    const source = new DirectCodexAdapter({ machineId: 'test', id: 'codex', engine: 'codex' }, join(home, 'projection'),
        { rpc, now: () => now, pollMs: 1000 });
    const session = (n: number) => sourceSessionId({ machineId: 'test', sourceId: 'codex', engine: 'codex', nativeId: 'idle-' + n });
    const signal = new AbortController();
    try {
        const first = await source.read({ sessionId: session(0) });
        const stream = source.changes({ sessionId: session(0), epoch: first.epoch, version: first.version }, signal.signal);
        await stream.next();
        try {
            for (let i = 1; i <= 24; i++) { now++; await source.read({ sessionId: session(i) }); }
            now++; await source.read({ sessionId: session(1) });
            t.mock.timers.tick(1000);
            assert.deepEqual(closed, []);
            now += 31_000; t.mock.timers.tick(1000);
            assert.deepEqual(closed, ['idle-2']);
            now += 600_000; t.mock.timers.tick(1000);
            assert.equal(closed.length, 24);
            assert.ok(!closed.includes('idle-0'));
        } finally { signal.abort(); await stream.return(undefined); }
    } finally { await source.dispose(); }
});

test('a fork interrupt closes the inherited turn without moving its start past the retained messages', async t => {
    const { db, home, query } = await forkFixture(t);
    // The parent completed after the fork cutoff. The child only wrote an interrupt.
    db.exec(`DELETE FROM thread_items WHERE thread_id='leaf';
        DELETE FROM thread_turns WHERE thread_id='leaf';
        UPDATE thread_turns SET rollout_end_ordinal=120 WHERE thread_id='middle';
        INSERT INTO thread_turns VALUES('leaf','middle0','interrupted',200,NULL,101,101,NULL)`);
    const rpc = { online: true, currentGeneration: 1, connect: async () => ({ codexHome: home }), dispose: async () => {},
        onNotification: () => () => {}, onRequest: () => () => {}, onDisconnect: () => () => {},
        request: async (method: string) => {
            assert.equal(method, 'thread/read');
            return { thread: { id: 'leaf', cwd: home, createdAt: 1, updatedAt: 2, status: { type: 'idle' } } };
        } } as unknown as CodexRpc;
    const source = new DirectCodexAdapter({ machineId: 'test', id: 'codex', engine: 'codex' }, join(home, 'projection'), { rpc });
    const sessionId = sourceSessionId({ machineId: 'test', sourceId: 'codex', engine: 'codex', nativeId: 'leaf' });
    try {
        const head = await source.read({ sessionId, limit: 160 });
        const events = head.entries.map(row => row.event);
        assert.ok(events.some(e => e.type === 'turn/start' && e.seq === 6 * 8));
        assert.ok(events.some(e => e.type === 'user/message' && e.seq === 7 * 8 + 1));
        assert.ok(events.some(e => e.type === 'turn/end' && e.seq === 110 * 8 + 7 && e.data.turn === 6));
        const around = await source.read({ sessionId, around: 7 * 8 + 1, limit: 32, epoch: head.epoch });
        assert.ok(around.entries.some(row => row.event.seq === 7 * 8 + 1));
    } finally { await source.dispose(); }

    const tail = await readNativeMetadata({ ...query, limit: 1 });
    assert.deepEqual(tail.turns, [{ id: 'middle0', ordinal: 6, endOrdinal: 110, status: 'interrupted', startedAt: 200, completedAt: null }]);
    assert.equal(tail.turnDirectory?.at(-1)?.turn, 6);
    assert.equal(tail.turnDirectory?.at(-1)?.anchorSeq, 7 * 8 + 1);
    for (const window of [{ before: 9 }, { position: { turnId: 'middle0' } }, { userOnly: true }]) {
        const page = await readNativeMetadata({ ...query, ...window, limit: 1 });
        assert.deepEqual(page.turns, tail.turns);
    }
});
