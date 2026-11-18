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
