import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { appendFile, mkdir, mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test, mock } from 'node:test';
import { DirectAcpAdapter, type AcpSourcePort, type AcpSourceSnapshot } from '../src/remote/acp-adapter.ts';
import { SourceEventIndex, type EventInput } from '../src/remote/event-index.ts';
import { sourceSessionId, type SourceSession } from '../src/remote/protocol.ts';

const tmpRoot = process.env.TMPDIR ?? '/mnt/cache/data-cache';

function makeTestSession(nativeId: string, engine: 'codex' | 'antigravity' = 'codex'): SourceSession {
    const id = sourceSessionId({ machineId: 'm1', sourceId: 'src', engine, nativeId });
    return {
        id,
        machineId: 'm1',
        sourceId: 'src',
        engine,
        nativeId,
        title: `Session ${nativeId}`,
        cwd: '/repo',
        updatedAt: 1_700_000_000_000,
        status: 'idle',
        activeTurnId: null,
        pendingRequests: [],
        capabilities: { send: true, steer: true, cancel: true, approve: false, files: true, images: true },
    };
}

function userMsg(id: string, text: string, time: number): EventInput {
    return {
        type: 'user/message',
        time,
        surfaceOp: 'append',
        data: { id, role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text }] },
    } as EventInput;
}

function asstMsg(turn: number, step: number, id: string, text: string, time: number): EventInput {
    return {
        type: 'assistant/message',
        time,
        surfaceOp: 'append',
        data: {
            turn,
            step,
            message: {
                id,
                role: 'assistant',
                source: { kind: 'model', provider: 'test', model: 'm' },
                content: [{ type: 'text', text }],
            },
            stream: [],
        },
    } as EventInput;
}

function toolCall(turn: number, step: number, callId: string, time: number): EventInput {
    return {
        type: 'tool/call',
        time,
        data: { turn, step, callId, name: 'bash', arguments: '{"cmd":"ls"}' },
    } as EventInput;
}

function toolResult(turn: number, step: number, callId: string, text: string, time: number): EventInput {
    return {
        type: 'tool/result',
        time,
        surfaceOp: 'append',
        data: {
            turn,
            step,
            message: {
                id: `${callId}:res`,
                role: 'tool',
                toolCallId: callId,
                source: { kind: 'tool', callId },
                content: [{ type: 'text', text }],
            },
        },
    } as EventInput;
}

function assertIndexesByteIdentical(live: SourceEventIndex, dbPath: string, session: SourceSession): void {
    const fresh = new SourceEventIndex(dbPath, session);
    try {
        const tailLive = live.read({ sessionId: session.id, limit: 160 });
        const tailFresh = fresh.read({ sessionId: session.id, limit: 160 });
        assert.deepEqual(tailLive, tailFresh);

        const smallLive = live.read({ sessionId: session.id, limit: 7 });
        const smallFresh = fresh.read({ sessionId: session.id, limit: 7 });
        assert.deepEqual(smallLive, smallFresh);

        if (smallLive.before !== null && smallLive.hasBefore) {
            assert.deepEqual(
                live.read({ sessionId: session.id, before: smallLive.before, limit: 9 }),
                fresh.read({ sessionId: session.id, before: smallLive.before, limit: 9 }),
            );
            assert.deepEqual(
                live.read({ sessionId: session.id, before: smallLive.before }),
                fresh.read({ sessionId: session.id, before: smallLive.before }),
            );
        }

        const headLive = live.read({ sessionId: session.id, after: 0, limit: 11 });
        const headFresh = fresh.read({ sessionId: session.id, after: 0, limit: 11 });
        assert.deepEqual(headLive, headFresh);

        if (headLive.after !== null && headLive.hasAfter) {
            assert.deepEqual(
                live.read({ sessionId: session.id, after: headLive.after }),
                fresh.read({ sessionId: session.id, after: headLive.after }),
            );
        }

        for (const turn of tailLive.turns ?? []) {
            assert.deepEqual(
                live.read({ sessionId: session.id, around: turn.anchorSeq }),
                fresh.read({ sessionId: session.id, around: turn.anchorSeq }),
            );
            assert.equal(
                live.locatePosition({ turnId: `turn:${turn.turn}` }),
                fresh.locatePosition({ turnId: `turn:${turn.turn}` }),
            );
        }
    } finally {
        fresh.dispose();
    }
}

for (const sparse of [false, true]) {
    test(`Incremental EventPagingIndex (sparse=${sparse}) matches full rebuild byte-for-byte with at most 1 stmtSelectPageRows scan across append, update, trimFrom, and removeFrom`, async () => {
        const dir = await mkdtemp(join(tmpRoot, `shard4a-paging-${sparse}-`));
        const dbPath = join(dir, 'history.sqlite');
        const session = makeTestSession(`paging-${sparse}`);
        const index = new SourceEventIndex(dbPath, session);
        try {
            index.edit(session, () => {
                if (sparse) index.cache('native-source-coordinates', true);
                for (let t = 1; t <= 12; t++) {
                    const ts = `t${t}:start`;
                    const ss = `t${t}:step1`;
                    index.put(ts, { type: 'turn/start', time: t * 100, data: { turn: t } });
                    index.put(ss, { type: 'step/start', time: t * 100 + 1, data: { turn: t, step: 1 } }, [ts]);
                    index.put(`t${t}:u`, userMsg(`u-${t}`, `Question for turn ${t}`, t * 100 + 2), [ts, ss]);
                    index.put(`t${t}:a1`, asstMsg(t, 1, `a1-${t}`, `Thinking ${t}`, t * 100 + 3), [ts, ss]);
                    for (let c = 1; c <= 4; c++) {
                        const callKey = `t${t}:c${c}`;
                        index.put(callKey, toolCall(t, 1, `call-${t}-${c}`, t * 100 + 3 + c), [ts, ss, `t${t}:a1`]);
                        index.put(`t${t}:r${c}`, toolResult(t, 1, `call-${t}-${c}`, `out-${t}-${c}`, t * 100 + 10 + c), [ts, ss, `t${t}:a1`, callKey]);
                    }
                    index.put(`t${t}:end`, { type: 'turn/end', time: t * 100 + 50, data: { turn: t, reason: { kind: 'completed' } } }, [ts]);
                }
            });

            const stmt = (index as unknown as { stmtSelectPageRows: { all: (...args: unknown[]) => unknown[] } }).stmtSelectPageRows;
            const origAll = stmt.all.bind(stmt);
            let fullPageRowScans = 0;
            stmt.all = (...args: unknown[]) => {
                fullPageRowScans += 1;
                return origAll(...args);
            };

            // 1. Initial read loads page_rows from SQLite exactly ONCE
            assertIndexesByteIdentical(index, dbPath, session);
            assert.equal(fullPageRowScans, 1);

            // 2. Incremental append of new turn + streaming tool calls + in-place message revision
            index.edit(session, () => {
                index.put('t13:start', { type: 'turn/start', time: 1300, data: { turn: 13 } });
                index.put('t13:step1', { type: 'step/start', time: 1301, data: { turn: 13, step: 1 } }, ['t13:start']);
                index.put('t13:u', userMsg('u-13', 'Live turn 13 prompt', 1302), ['t13:start', 't13:step1']);
                index.put('t13:a1', asstMsg(13, 1, 'a1-13', 'Partial stream...', 1303), ['t13:start', 't13:step1']);
            });
            assertIndexesByteIdentical(index, dbPath, session);
            assert.equal(fullPageRowScans, 1, 'append must update EventPagingIndex incrementally without stmtSelectPageRows.all()');

            // In-place tail update + interior title revision
            index.edit(session, () => {
                index.put('t13:a1', asstMsg(13, 1, 'a1-13', 'Completed stream!', 1304), ['t13:start', 't13:step1']);
                index.put('t5:u', userMsg('u-5', 'Revised question 5', 502), ['t5:start', 't5:step1']);
            });
            assertIndexesByteIdentical(index, dbPath, session);
            assert.equal(fullPageRowScans, 1, 'in-place update must not re-scan page_rows');

            // 3. Same-epoch trimFrom + high-water sequence allocation (omitting nativeSequence)
            const trimSeq = index.sequence('t13:start')!;
            const maxBeforeTrim = index.sequence('t13:a1')!;
            index.edit(session, () => {
                index.trimFrom(trimSeq);
                index.put('t13b:start', { type: 'turn/start', time: 1350, data: { turn: 13 } });
                index.put('t13b:step1', { type: 'step/start', time: 1351, data: { turn: 13, step: 1 } }, ['t13b:start']);
                index.put('t13b:u', userMsg('u-13b', 'Settled disk turn 13', 1352), ['t13b:start', 't13b:step1']);
                index.put('t13b:c1', toolCall(13, 1, 'call-13b-1', 1353), ['t13b:start', 't13b:step1']);
                index.put('t13b:r1', toolResult(13, 1, 'call-13b-1', 'settled', 1354), ['t13b:start', 't13b:step1', 't13b:c1']);
            });
            assert.ok(index.sequence('t13b:start')! > maxBeforeTrim, 'high-water seq must exceed trimmed seq');
            assertIndexesByteIdentical(index, dbPath, session);
            assert.equal(fullPageRowScans, 1, 'trimFrom + high-water append must not re-scan page_rows');

            // 4. Epoch-rotating removeFrom across multiple turns + replacement turns
            const epochBefore = index.epoch;
            const removeSeq = index.sequence('t10:start')!;
            index.edit(session, () => {
                index.removeFrom(removeSeq);
                index.put('t10new:start', { type: 'turn/start', time: 2000, data: { turn: 10 } });
                index.put('t10new:u', userMsg('u-10new', 'Rewritten turn 10', 2001), ['t10new:start']);
            });
            assert.notEqual(index.epoch, epochBefore);
            assertIndexesByteIdentical(index, dbPath, session);
            assert.equal(fullPageRowScans, 1, 'removeFrom + rewrite must not re-scan page_rows');
        } finally {
            index.dispose();
            await rm(dir, { recursive: true, force: true });
        }
    });
}

test('Batched cold import (checkpoint-only) keeps journal compact and delivers clean reset:true + subsequent incremental changes', async () => {
    const dir = await mkdtemp(join(tmpRoot, 'shard4a-checkpoint-journal-'));
    const config = { id: 'agy', machineId: 'm1', engine: 'antigravity' as const };
    const nativeId = 'cold-2500';
    const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId });
    const pad = 'payload-'.repeat(200); // ~1.6 KB per event => ~4 MB total across 2,500 events
    const entries: NonNullable<AcpSourceSnapshot['entries']> = [];
    for (let i = 0; i < 2500; i++) {
        if (i % 5 === 0) {
            entries.push({
                type: 'event',
                event: Object.freeze({ seq: i + 1, type: 'turn/start', time: 1000 + i, data: Object.freeze({ turn: Math.floor(i / 5) + 1 }) }),
            });
        } else {
            entries.push({
                type: 'event',
                event: Object.freeze({
                    seq: i + 1,
                    type: 'user/message',
                    time: 1000 + i,
                    surfaceOp: 'append' as const,
                    data: Object.freeze({
                        id: `m-${i}`,
                        role: 'user',
                        source: Object.freeze({ kind: 'user' }),
                        content: Object.freeze([Object.freeze({ type: 'text', text: `msg-${i} ${pad}` })]),
                    }),
                }),
            });
        }
    }

    const snap: AcpSourceSnapshot = {
        nativeId,
        cwd: dir,
        title: 'Large Cold Import',
        updatedAt: 5000,
        running: false,
        entries,
    };
    const port: AcpSourcePort = {
        list: async () => [snap],
        resolve: async () => ({ ...snap, entries: undefined }),
        read: async () => snap,
        create: async () => snap,
        call: async () => ({}),
        close: async () => {},
    };
    const adapter = new DirectAcpAdapter(config, dir, () => port, true);
    try {
        const tailPage = await adapter.read({ sessionId, limit: 25 });
        assert.equal(tailPage.entries.length, 25);
        assert.equal(tailPage.hasBefore, true);
        assert.equal(tailPage.turns?.length, 500);

        const olderPage = await adapter.read({ sessionId, before: tailPage.before!, limit: 25 });
        assert.equal(olderPage.entries.length, 25);
        assert.ok(olderPage.after! < tailPage.before!);

        const aroundMid = await adapter.read({ sessionId, around: 1250, limit: 15 });
        assert.ok(aroundMid.entries.some(e => e.event.seq === 1250));

        // Inspect SQLite journal size directly: must NOT contain 4 MB of serialized upserts!
        const dbPath = join(dir, 'history', `${createHash('sha256').update(nativeId).digest('hex')}.sqlite`);
        const db = new DatabaseSync(dbPath, { readOnly: true });
        try {
            const journalStats = db.prepare('SELECT COUNT(*) AS cnt, COALESCE(SUM(bytes), 0) AS totalBytes FROM journal').get() as { cnt: number; totalBytes: number };
            assert.equal(Number(journalStats.cnt), 1, 'prior checkpoint-only reset frames must be pruned to a single latest checkpoint');
            assert.ok(Number(journalStats.totalBytes) < 4096, `expected compact checkpoint journal (<4KB), got ${journalStats.totalBytes} bytes`);
        } finally {
            db.close();
        }

        // Verify fallen-behind changes(version: 0) reader gets ONE reset:true frame and then live incremental frames
        const store = adapter['indexes'].get(nativeId)!;
        const abort = new AbortController();
        const stream = store.changes({ sessionId, epoch: tailPage.epoch, version: 0 }, abort.signal)[Symbol.asyncIterator]();
        try {
            const resetFrame = (await stream.next()).value!;
            assert.equal(resetFrame.reset, true);
            assert.deepEqual(resetFrame.upserts, []);
            assert.deepEqual(resetFrame.removed, []);
            assert.equal(resetFrame.version, tailPage.version);

            // Subsequent incremental edit publishes normal reset:false delta
            snap.entries = [
                ...entries,
                {
                    type: 'event',
                    event: Object.freeze({
                        seq: 2501,
                        type: 'user/message',
                        time: 9999,
                        surfaceOp: 'append' as const,
                        data: Object.freeze({
                            id: 'm-2501',
                            role: 'user',
                            source: Object.freeze({ kind: 'user' }),
                            content: Object.freeze([Object.freeze({ type: 'text', text: 'live-delta' })]),
                        }),
                    }),
                },
            ];
            await adapter.read({ sessionId, limit: 5 });
            const deltaFrame = (await stream.next()).value!;
            assert.equal(deltaFrame.reset, false);
            assert.equal(deltaFrame.upserts.length, 1);
            assert.equal(deltaFrame.upserts[0]!.event.seq, 2501);
        } finally {
            abort.abort();
            await stream.return?.();
        }
    } finally {
        await adapter.dispose();
        await rm(dir, { recursive: true, force: true });
    }
});

test('DirectAcpAdapter retains zero committed event strings/objects in this.snapshots and never calls storedEventBodies()', async () => {
    const dir = await mkdtemp(join(tmpRoot, 'shard4a-zero-resident-'));
    const home = process.env.HOME, profile = process.env.USERPROFILE;
    process.env.HOME = process.env.USERPROFILE = dir;
    const forbidFullBodies = mock.method(SourceEventIndex.prototype, 'storedEventBodies', () => {
        throw new Error('storedEventBodies() full-table load is forbidden in production adapter paths');
    });
    try {
        const nativeId = 'zero-resident-sess';
        const logs = join(dir, '.gemini/antigravity-cli/brain', nativeId, '.system_generated/logs');
        await mkdir(logs, { recursive: true });
        const transcriptFile = join(logs, 'transcript.jsonl');
        await appendFile(transcriptFile, '{"type":"USER_INPUT"}\n');

        const config = { id: 'agy', machineId: 'm1', engine: 'antigravity' as const };
        const sessionId = sourceSessionId({ ...config, sourceId: config.id, nativeId });
        const makeFrozenTurnStart = (seq: number, turn: number) => ({
            type: 'event' as const,
            event: Object.freeze({ seq, type: 'turn/start' as const, time: 1000 + seq, data: Object.freeze({ turn }) }),
        });

        let currentEntries = Array.from({ length: 1200 }, (_, i) => makeFrozenTurnStart(i + 1, i + 1));
        let running = false;
        let diskAuthoritative = true;
        let committedCount = 1200;
        let historyRevision = 0;
        const committedRevision = 0;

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
            return {
                nativeId,
                cwd: dir,
                title: 'Zero Resident Test',
                updatedAt: running ? 3000 : 2000,
                running,
                diskAuthoritative,
                historyRevision,
                committedRevision,
                committedCount,
                ...(baseOffset > 0 ? { baseOffset } : {}),
                entries: baseOffset > 0 ? currentEntries.slice(baseOffset) : currentEntries,
            };
        };

        const createAdapter = () => new DirectAcpAdapter(config, dir, () => ({
            list: async () => [makeSnap()],
            resolve: async () => ({ ...makeSnap(), entries: undefined }),
            read: async (_id, opts) => makeSnap(opts),
            create: async () => makeSnap(),
            call: async () => ({}),
            close: async () => {},
        }), true);

        let adapter = createAdapter();
        try {
            // 1. Committed 1,200-event session: zero committed strings/objects in this.snapshots
            const p1 = await adapter.read({ sessionId, limit: 10 });
            assert.equal(p1.entries.length, 10);
            const snap1 = adapter['snapshots'].get(nativeId)! as Record<string, unknown>;
            assert.ok(snap1);
            assert.equal('json' in snap1, false);
            assert.equal('immutable' in snap1, false);
            assert.equal('rawImmutable' in snap1, false);
            assert.equal(snap1.committedCount, 1200);
            assert.equal(snap1.totalLength, 1200);
            assert.equal(snap1.tailOffset, 1200);
            assert.deepEqual(snap1.tailJson, []);
            assert.deepEqual(snap1.tailImmutable, []);
            assert.deepEqual(snap1.tailRawImmutable, []);

            // 2. Live uncommitted turn appends 3 uncommitted events: ONLY those 3 sit in tail caches
            running = true;
            diskAuthoritative = false;
            currentEntries = [
                ...currentEntries,
                makeFrozenTurnStart(1201, 9001),
                makeFrozenTurnStart(1202, 9002),
                makeFrozenTurnStart(1203, 9003),
            ];
            await adapter.read({ sessionId, limit: 10 });
            const snapLive = adapter['snapshots'].get(nativeId)!;
            assert.equal(snapLive.committedCount, 1200);
            assert.equal(snapLive.totalLength, 1203);
            assert.equal(snapLive.tailOffset, 1200);
            assert.equal(snapLive.tailJson.length, 3);
            assert.equal(snapLive.tailImmutable.length, 3);
            assert.equal(snapLive.tailRawImmutable.length, 3);

            // 3. Turn settles to disk with 4 authoritative events: same-epoch trimFrom + tail caches empty again
            running = false;
            diskAuthoritative = true;
            historyRevision = 1;
            currentEntries = [
                ...currentEntries.slice(0, 1200),
                makeFrozenTurnStart(1201, 1201),
                makeFrozenTurnStart(1202, 1202),
                makeFrozenTurnStart(1203, 1203),
                makeFrozenTurnStart(1204, 1204),
            ];
            committedCount = 1204;
            const settled = await adapter.read({ sessionId, limit: 6 });
            assert.equal(settled.epoch, p1.epoch);
            assert.deepEqual(settled.entries.map(e => e.event.seq), [1199, 1200, 1204, 1205, 1206, 1207]);
            const snapSettled = adapter['snapshots'].get(nativeId)!;
            assert.equal(snapSettled.committedCount, 1204);
            assert.equal(snapSettled.totalLength, 1204);
            assert.equal(snapSettled.tailOffset, 1204);
            assert.deepEqual(snapSettled.tailJson, []);
            assert.deepEqual(snapSettled.tailImmutable, []);
            assert.deepEqual(snapSettled.tailRawImmutable, []);
        } finally {
            await adapter.dispose();
        }

        // 4. Cold restart with changed transcript stamp streams 500-row slices without storedEventBodies()
        currentEntries = [...currentEntries, makeFrozenTurnStart(1205, 1205)];
        committedCount = 1205;
        await appendFile(transcriptFile, '{"type":"PLANNER_RESPONSE"}\n');
        adapter = createAdapter();
        try {
            const coldUpdated = await adapter.read({ sessionId, limit: 5 });
            assert.equal(coldUpdated.entries.at(-1)?.event.seq, 1208);
            const coldSnap = adapter['snapshots'].get(nativeId)!;
            assert.deepEqual(coldSnap.tailJson, []);
            assert.equal(forbidFullBodies.mock.callCount(), 0);
        } finally {
            await adapter.dispose();
        }
    } finally {
        forbidFullBodies.mock.restore();
        if (home === undefined) delete process.env.HOME; else process.env.HOME = home;
        if (profile === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = profile;
        await rm(dir, { recursive: true, force: true });
    }
});
