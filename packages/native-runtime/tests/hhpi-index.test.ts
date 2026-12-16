import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { SourceEventIndex, type EventInput } from '../src/remote/event-index.ts';
import { CodexHistory } from '../src/remote/codex-history.ts';
import { sourcePageSchema, sourceSessionId, type SourceSession } from '../src/remote/protocol.ts';

const identity = { machineId: 'synthetic-machine', sourceId: 'synthetic-source', engine: 'codex', nativeId: 'synthetic-thread' };
const session: SourceSession = { ...identity, id: sourceSessionId(identity), title: 'Synthetic source index', cwd: '/synthetic', updatedAt: 1000,
    status: 'idle', activeTurnId: null, capabilities: { send: true, steer: true, cancel: true, approve: false, files: false }, pendingRequests: [] };
const user = (id: number, text = `readable-${id}`): EventInput => ({ type: 'user/message', time: 1000, surfaceOp: 'append',
    data: { id: `message-${id}`, role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text }] } } as EventInput);

test('source index persists stable identities, revised text, replay baseline and page reuse without renormalization', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'hhpi-index-'));
    let index = new SourceEventIndex(join(directory, 'history.sqlite'), session);
    try {
        index.edit(session, () => { for (let i = 1; i <= 1200; i++) index.put(`item-${i}`, user(i)); });
        const baseline = index.read({ sessionId: session.id });
        const version = index.version, epoch = index.epoch, original = index.sequence('item-1190');
        index.edit(session, () => { index.put('item-1190', user(1190, 'revised')); });
        assert.equal(index.sequence('item-1190'), original);
        const abort = new AbortController(), iterator = index.changes({ sessionId: session.id, epoch, version }, abort.signal)[Symbol.asyncIterator]();
        const next = await iterator.next(); assert.equal(next.value!.upserts[0]!.event.seq, original); assert.equal(next.value!.base, version);
        abort.abort(); await iterator.return?.();
        let page = baseline;
        for (let i = 0; i < 6; i++) { const before = page.before!; page = index.read({ sessionId: session.id, before, epoch }); assert.ok(page.before! < before); }
        assert.equal(index.version, version + 1, 'paging does not modify source order or its version');
        index.dispose(); index = new SourceEventIndex(join(directory, 'history.sqlite'), session);
        assert.equal(index.sequence('item-1190'), original); assert.equal(index.epoch, epoch); assert.equal(index.version, version + 1);
        assert.ok(original);
        const revised = index.read({ sessionId: session.id, around: original });
        assert.ok(JSON.stringify(revised.entries).includes('revised'));
    } finally { index.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('a tool crossing a page carries its original turn, step and call dependencies before its body', () => {
    const index = new SourceEventIndex(':memory:', session), history = new CodexHistory(index);
    try {
        history.beginTurn(session, { id: 'turn-a', status: 'inProgress' });
        history.acceptItem(session, 'turn-a', { id: 'command-a', type: 'commandExecution', command: 'echo synthetic', cwd: '/synthetic', aggregatedOutput: 'synthetic\n', status: 'completed' }, true);
        const all = index.read({ sessionId: session.id });
        const result = all.entries.find(entry => entry.event.type === 'tool/result')!;
        const page = index.read({ sessionId: session.id, around: result.event.seq, limit: 1 });
        assert.equal(page.entries.at(-1)!.event.type, 'tool/result');
        assert.deepEqual(page.entries.slice(0, -1).map(entry => entry.event.type), ['turn/start', 'step/start', 'assistant/message', 'tool/call']);
        assert.equal(page.before, result.event.seq); assert.equal(page.after, result.event.seq);
        assert.equal(page.context.length, 4);
    } finally { index.dispose(); }
});

test('stream completion revises the same official message and native rollback revokes obsolete cursors', () => {
    const index = new SourceEventIndex(':memory:', session), history = new CodexHistory(index);
    try {
        history.beginTurn(session, { id: 'turn-a', status: 'inProgress' });
        history.acceptItem(session, 'turn-a', { id: 'answer-a', type: 'agentMessage', text: 'partial' }, false);
        const first = index.read({ sessionId: session.id }), message = first.entries.find(entry => entry.event.type === 'assistant/message')!;
        history.acceptItem(session, 'turn-a', { id: 'answer-a', type: 'agentMessage', text: 'complete' }, true);
        const final = index.read({ sessionId: session.id }).entries.find(entry => entry.event.type === 'assistant/message')!;
        assert.equal(final.event.seq, message.event.seq);
        assert.equal((final.event.data as { message: { id: string } }).message.id, (message.event.data as { message: { id: string } }).message.id);
        history.acceptItem(session, 'turn-a', { id: 'answer-a', type: 'agentMessage', text: 'late-partial' }, false);
        assert.ok(!JSON.stringify(index.read({ sessionId: session.id })).includes('late-partial'));
        history.invalidateSuffix(session, ['turn-a']);
        assert.throws(() => index.read({ sessionId: session.id, epoch: first.epoch }), { code: 'STALE_VERSION' });
        assert.equal(index.count, 0);
        history.beginTurn(session, { id: 'turn-b', status: 'inProgress' });
        history.acceptItem(session, 'turn-b', { id: 'answer-b', type: 'agentMessage', text: 'new source history' }, true);
        assert.ok(index.read({ sessionId: session.id }).entries[0]!.event.seq > final.event.seq, 'a rewrite never reuses a removed source sequence');
    } finally { index.dispose(); }
});

test('foreign identities and failed source transactions leave accepted history unchanged', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => index.put('one', user(1)));
        const baseline = index.read({ sessionId: session.id });
        assert.throws(() => index.read({ sessionId: sourceSessionId({ ...identity, machineId: 'another-machine' }) }), { code: 'INVALID_REQUEST' });
        assert.throws(() => index.edit(session, () => { index.put('two', user(2)); index.put('three', user(3), ['unknown']); }), { code: 'INVALID_REQUEST' });
        assert.deepEqual(index.read({ sessionId: session.id }), baseline);
    } finally { index.dispose(); }
});

test('page byte budget includes complete shared dependency context before choosing body cursors', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        const large = 'x'.repeat(3 * 1024 * 1024);
        index.edit(session, () => {
            index.put('context', user(1, large));
            index.put('earlier-body', user(2, large), ['context']);
            index.put('later-body', user(3, large), ['context']);
            index.put('tail', user(4));
        });
        const page = index.read({ sessionId: session.id, limit: 3 });
        assert.equal(page.before, index.sequence('later-body'), 'an oversized closure trims the earlier body and keeps contiguous latest content');
        assert.equal(page.after, index.sequence('tail'));
        assert.deepEqual(page.context, [index.sequence('context')]);
        assert.ok(Buffer.byteLength(JSON.stringify(page.entries)) <= 8 * 1024 * 1024, 'dependencies cannot silently exceed the page budget');
        assert.equal(index.count, 4, 'page trimming never deletes accepted source history');
    } finally { index.dispose(); }
});

function projectToolTurn(index: SourceEventIndex, turnId: string, count: number, startedAt: number) {
    const history = new CodexHistory(index);
    const items = [
        { id: 'question', type: 'userMessage', content: [{ type: 'text', text: 'Check\n' + turnId }] },
        ...Array.from({ length: count }, (_, i) => ({ id: 'cmd-' + i, type: 'commandExecution', command: 'true', status: 'completed' })),
        { id: 'answer', type: 'agentMessage', text: 'Finished ' + turnId },
    ];
    history.acceptTurn(session, { id: turnId, status: 'completed', startedAt, items }, true);
}

test('whole 80-tool turn and its short predecessor share one page and body-anchored keyframes', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => index.cache('native-source-coordinates', 'fixture'));
        projectToolTurn(index, 'earlier', 0, 1);
        projectToolTurn(index, 'long', 80, 2);
        const latest = index.read({ sessionId: session.id, limit: 160 });
        assert.deepEqual(sourcePageSchema.parse(latest).turns, latest.turns);
        assert.equal(latest.hasBefore, false);
        assert.equal(latest.entries.length, index.count);
        assert.ok(latest.entries.length > 400);
        assert.deepEqual(latest.turns, latest.entries.filter(row => row.event.type === 'user/message').map((row, i) => ({
            turn: i + 1, anchorSeq: row.event.seq, title: i ? 'Check long' : 'Check earlier', toolCount: i ? 80 : 0, time: (i + 1) * 1000,
        })));
        assert.deepEqual(index.read({ sessionId: session.id, before: latest.after! + 1 }).entries, latest.entries);
        const anchor = latest.turns![1]!.anchorSeq;
        const around = index.read({ sessionId: session.id, around: anchor });
        assert.equal(around.entries.filter(row => row.event.type === 'tool/call').length, 80);
    } finally { index.dispose(); }
});

test('oversized sparse turn pages partition the body in either direction within the closed entry limit', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => index.cache('native-source-coordinates', 'fixture'));
        projectToolTurn(index, 'giant', 220, 1);
        const expected = Array.from({ length: index.count - 1 }, (_, i) => i + 2);
        for (const older of [true, false]) {
            let page = index.read({ sessionId: session.id, ...(older ? {} : { after: 0 }) });
            const seen: number[] = [];
            for (;;) {
                const body = page.entries.filter(row => !page.context.includes(row.event.seq)).map(row => row.event.seq);
                assert.ok(body.length && page.entries.length <= 500);
                assert.equal(page.before, body[0]); assert.equal(page.after, body.at(-1));
                if (older) seen.unshift(...body); else seen.push(...body);
                if (!(older ? page.hasBefore : page.hasAfter)) break;
                assert.ok(seen.length < expected.length);
                page = index.read({ sessionId: session.id, ...(older ? { before: page.before! } : { after: page.after! }) });
            }
            assert.deepEqual(seen, expected);
        }
    } finally { index.dispose(); }
});

test('around shrink keeps the exact anchor between multi-megabyte events', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => {
            index.put('start', { type: 'turn/start', data: { turn: 1 }, time: 1 });
            for (let i = 1; i <= 7; i++) index.put(String(i), user(i, 'x'.repeat(2 * 1024 * 1024)), ['start']);
        });
        const anchor = index.sequence('4')!;
        for (const limit of [7, 160]) {
            const page = index.read({ sessionId: session.id, around: anchor, limit });
            assert.ok(page.entries.some(row => row.event.seq === anchor) && !page.context.includes(anchor));
            assert.ok(page.before! <= anchor && anchor <= page.after!);
            assert.ok(page.entries.reduce((sum, row) => sum + Buffer.byteLength(JSON.stringify(row.event)), 0) <= 8 * 1024 * 1024);
        }
    } finally { index.dispose(); }
});

test('defer the entire adjacent turn when its closure cannot fit, including on an outbound sparse range', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => index.cache('native-source-coordinates', 'fixture'));
        projectToolTurn(index, 'older', 95, 1);
        projectToolTurn(index, 'newer', 10, 2);
        const latest = index.read({ sessionId: session.id });
        assert.equal(latest.entries.filter(row => row.event.type === 'tool/call').length, 10);
        assert.equal(latest.hasBefore, true);
        const older = index.read({ sessionId: session.id, before: latest.before! });
        assert.equal(older.entries.filter(row => row.event.type === 'tool/call').length, 95);
        const clipped = index.read({ sessionId: session.id }, { from: older.after! - 10, through: latest.after!, clippedBefore: true });
        assert.deepEqual(clipped.entries, latest.entries);
        assert.deepEqual(latest.turns, older.turns);
    } finally { index.dispose(); }
});

test('interleaved turn hulls retain both roots and their contents in one around window', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => {
            index.put('outer', { type: 'turn/start', data: { turn: 1 }, time: 1 });
            index.put('outer-question', user(1), ['outer']);
            index.put('inner', { type: 'turn/start', data: { turn: 2 }, time: 2 });
            for (let i = 0; i < 200; i++) index.put('inner-' + i, user(2 + i), ['inner']);
            index.put('outer-end', { type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } }, time: 3 }, ['outer']);
        });
        const page = index.read({ sessionId: session.id, around: index.sequence('inner-150')! });
        assert.equal(page.entries.length, index.count);
        assert.deepEqual(page.turns?.map(turn => turn.anchorSeq), [index.sequence('outer-question'), index.sequence('inner-0')]);
    } finally { index.dispose(); }
});

test('opening an existing index backfills turn summaries and tracks revisions and suffix rewrites', async () => {
    const directory = await mkdtemp(join(tmpdir(), 'hhpi-page-index-'));
    const path = join(directory, 'history.sqlite');
    let index = new SourceEventIndex(path, session);
    try {
        projectToolTurn(index, 'one', 2, 1);
        const baseline = index.read({ sessionId: session.id });
        index.dispose();
        const db = new DatabaseSync(path);
        try { db.exec('DROP TRIGGER invalidate_page_row; DROP TABLE page_rows'); } finally { db.close(); }
        index = new SourceEventIndex(path, session);
        assert.deepEqual(index.read({ sessionId: session.id }), baseline);
        const history = new CodexHistory(index);
        history.acceptItem(session, 'one', { id: 'question', type: 'userMessage', content: [{ type: 'text', text: 'Revised\nquestion' }] }, true);
        assert.deepEqual(index.read({ sessionId: session.id }).turns, [{ ...baseline.turns![0], title: 'Revised question' }]);
        history.invalidateSuffix(session, ['one']);
        assert.deepEqual(index.read({ sessionId: session.id }).turns, []);
    } finally { index.dispose(); await rm(directory, { recursive: true, force: true }); }
});

test('locatePosition enforces strict (turnId, itemId) pair matching without cross-turn bleed or turn fallback', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => {
            index.put('t1-start', { type: 'turn/start', data: { turn: 1 }, time: 1 });
            index.put('t1-u', { type: 'user/message', surfaceOp: 'append', data: { id: 'shared-id', role: 'user', content: [{ type: 'text', text: 't1 user' }], source: { kind: 'user' } }, time: 2 }, ['t1-start']);
            index.put('t1-a', { type: 'assistant/message', surfaceOp: 'append', data: { turn: 1, step: 1, message: { id: 'only-in-t1', role: 'assistant', content: [{ type: 'text', text: 't1 reply' }], source: { kind: 'model', provider: 'test', model: 'm' } }, stream: [] }, time: 3 }, ['t1-start']);
            index.put('t1-end', { type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } }, time: 4 }, ['t1-start']);
            index.put('t2-start', { type: 'turn/start', data: { turn: 2 }, time: 5 });
            index.put('t2-u', { type: 'user/message', surfaceOp: 'append', data: { id: 'shared-id', role: 'user', content: [{ type: 'text', text: 't2 user' }], source: { kind: 'user' } }, time: 6 }, ['t2-start']);
            index.put('t2-a', { type: 'assistant/message', surfaceOp: 'append', data: { turn: 2, step: 1, message: { id: 'only-in-t2', role: 'assistant', content: [{ type: 'text', text: 't2 reply' }], source: { kind: 'model', provider: 'test', model: 'm' } }, stream: [] }, time: 7 }, ['t2-start']);
            index.put('t2-end', { type: 'turn/end', data: { turn: 2, reason: { kind: 'completed' } }, time: 8 }, ['t2-start']);
        });
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'shared-id' }), index.sequence('t1-u'));
        assert.equal(index.locatePosition({ turnId: 'turn:2', itemId: 'shared-id' }), index.sequence('t2-u'));
        assert.equal(index.locatePosition({ turnId: 'turn:2', itemId: 'only-in-t2' }), index.sequence('t2-a'));
        // Item exists only in turn 1 -> querying under turn 2 MUST return undefined!
        assert.equal(index.locatePosition({ turnId: 'turn:2', itemId: 'only-in-t1' }), undefined);
        // Non-existent item in an existing turn MUST return undefined (never fall back to turn's first message)!
        assert.equal(index.locatePosition({ turnId: 'turn:2', itemId: 'nonexistent-item' }), undefined);
        // Turn-only lookup (without itemId) resolves to the canonical renderable turn anchor (user/message),
        // matching pagingIndex.turns even when user/message omits data.turn.
        assert.equal(index.locatePosition({ turnId: 'turn:2' }), index.sequence('t2-u'));
        // Turn-only lookup after user prompt arrives and before assistant replies must NOT degrade to turn/start.
        index.edit(session, () => {
            index.put('t3-start', { type: 'turn/start', data: { turn: 3 }, time: 9 });
            index.put('t3-u', { type: 'user/message', surfaceOp: 'append', data: { id: 'u3', role: 'user', content: [{ type: 'text', text: 't3 user pending reply' }], source: { kind: 'user' } }, time: 10 }, ['t3-start']);
        });
        assert.equal(index.locatePosition({ turnId: 'turn:3' }), index.sequence('t3-u'));
    } finally { index.dispose(); }
});

test('locatePosition requires exact seq match, matching turn, and no conflicting explicit item ID for synthetic item:<N>', () => {
    const index = new SourceEventIndex(':memory:', session);
    try {
        index.edit(session, () => {
            index.put('1', { type: 'turn/start', data: { turn: 1 }, time: 1 }); // seq 1
            index.put('2', { type: 'user/message', surfaceOp: 'append', data: { role: 'user', content: [{ type: 'text', text: 'no explicit id' }], source: { kind: 'user' } }, time: 2 }, ['1']); // seq 2 (no explicit id)
            index.put('3', { type: 'assistant/message', surfaceOp: 'append', data: { turn: 1, step: 1, message: { id: 'explicit-msg-3', role: 'assistant', content: [{ type: 'text', text: 'has explicit msg id' }], source: { kind: 'model', provider: 'test', model: 'm' } }, stream: [] }, time: 3 }, ['1']); // seq 3 (explicit message.id)
            index.put('4', { type: 'tool/call', data: { turn: 1, step: 1, callId: 'call-4', name: 'bash', arguments: '{}' }, time: 4 }, ['1']); // seq 4 (explicit callId)
            index.put('5', { type: 'user/message', surfaceOp: 'append', data: { id: 'explicit-user-5', role: 'user', content: [{ type: 'text', text: 'explicit data.id' }], source: { kind: 'user' } }, time: 5 }, ['1']); // seq 5 (explicit data.id)
            index.put('6', { type: 'assistant/message', surfaceOp: 'append', data: { turn: 1, step: 1, message: { id: 'explicit-msg-6', role: 'assistant', content: [{ type: 'text', text: 'seq 6' }], source: { kind: 'model', provider: 'test', model: 'm' } }, stream: [] }, time: 6 }, ['1']); // seq 6
            index.put('7', { type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } }, time: 7 }, ['1']); // seq 7
            index.put('8', { type: 'turn/start', data: { turn: 2 }, time: 8 }); // seq 8
            index.put('9', { type: 'user/message', surfaceOp: 'append', data: { role: 'user', content: [{ type: 'text', text: 'turn 2 no id' }], source: { kind: 'user' } }, time: 9 }, ['8']); // seq 9 (turn 2, no explicit id)
        });
        // Valid synthetic match: row at seq 2 has no explicit item ID and belongs to turn:1
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'item:2' }), 2);
        // Wrong turn for synthetic item:2 MUST return undefined
        assert.equal(index.locatePosition({ turnId: 'turn:2', itemId: 'item:2' }), undefined);
        // Valid synthetic match in turn:2
        assert.equal(index.locatePosition({ turnId: 'turn:2', itemId: 'item:9' }), 9);
        // Conflicting explicit IDs at seq 3 (message.id), seq 4 (callId), seq 5 (data.id) MUST NOT match synthetic item:<N>
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'item:3' }), undefined);
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'item:4' }), undefined);
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'item:5' }), undefined);
        // NEVER return seq 6 for item:5 even when seq 6 has no conflicting ID (test with seq 9 vs item:8 too)
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'item:5' }), undefined);
        assert.equal(index.locatePosition({ turnId: 'turn:1', itemId: 'item:8' }), undefined);
    } finally { index.dispose(); }
});

test('DirectAcpAdapter indexes 0-based ID-less replays at 1-based seq so synthetic item:<index+1> locates the exact row', async () => {
    const { DirectAcpAdapter } = await import('../src/remote/acp-adapter.ts');
    const directory = await mkdtemp(join(tmpdir(), 'hhpi-acp-zero-seq-'));
    const zeroBasedEntries = [
        { type: 'event' as const, event: { seq: 0, type: 'turn/start' as const, time: 1, data: { turn: 1 } } },
        { type: 'event' as const, event: { seq: 1, type: 'user/message' as const, surfaceOp: 'append' as const, time: 2, data: { role: 'user', content: [{ type: 'text', text: 'first id-less hit' }], source: { kind: 'user' } } } },
        { type: 'event' as const, event: { seq: 2, type: 'assistant/message' as const, surfaceOp: 'append' as const, time: 3, data: { turn: 1, step: 1, message: { role: 'assistant', content: [{ type: 'text', text: 'second id-less hit' }], source: { kind: 'model', provider: 'claude', model: '' } }, stream: [] } } },
        { type: 'event' as const, event: { seq: 3, type: 'turn/end' as const, time: 4, data: { turn: 1, reason: { kind: 'completed' } } } },
    ];
    const snapshot = {
        nativeId: 'claude-z1',
        title: 'Zero-based replay',
        cwd: '/synthetic',
        updatedAt: 1000,
        running: false,
        activeTurnId: null,
        pendingRequests: [],
        entries: zeroBasedEntries,
    };
    const adapter = new DirectAcpAdapter(
        { id: 'claude', machineId: 'synthetic-machine', engine: 'claude', label: 'Claude', command: 'claude' },
        directory,
        () => ({
            list: async () => [snapshot],
            read: async () => snapshot,
            create: async () => snapshot,
            call: async () => ({}),
            close: async () => {},
        }),
        false,
    );
    try {
        const sid = sourceSessionId({ machineId: 'synthetic-machine', sourceId: 'claude', engine: 'claude', nativeId: 'claude-z1' });
        const signal = new AbortController().signal;
        // Search emits 1-based item:<index+1>: index 1 -> item:2 (user/message), index 2 -> item:3 (assistant/message)
        const locUser = await adapter.locatePosition(sid, { turnId: 'turn:1', itemId: 'item:2' }, signal);
        const locAsst = await adapter.locatePosition(sid, { turnId: 'turn:1', itemId: 'item:3' }, signal);
        assert.equal(locUser.seq, 2);
        assert.equal(locAsst.seq, 3);
        const page = await adapter.read({ sessionId: sid }, signal);
        const row2 = page.entries.find(e => e.event.seq === 2)!;
        const row3 = page.entries.find(e => e.event.seq === 3)!;
        assert.equal(row2.event.type, 'user/message');
        assert.ok(JSON.stringify(row2.event.data).includes('first id-less hit'));
        assert.equal(row3.event.type, 'assistant/message');
        assert.ok(JSON.stringify(row3.event.data).includes('second id-less hit'));
    } finally {
        await adapter.dispose();
        await rm(directory, { recursive: true, force: true });
    }
});
