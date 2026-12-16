/**
 * Layer 2 Dev-Path Empirical O(1) / O(Delta) Scaling & Event-Loop Blocking Gate (`ds-harness-remote`).
 *
 * Enforces human-facing interactive critical-path bounds offline during development (zero online overhead):
 *  1. Dual-scale read & scroll-up pagination on SQLite `SourceEventIndex` (N1=50 vs N2=2,500):
 *     - Interactive read stays < 50ms at both scales (human <100ms perceptual budget)
 *     - Empirical scaling exponent beta_hat = log(T2/T1) / log(N2/N1) < 0.30 (rejects O(N) regression)
 *  2. Incremental O(Delta) tail append onto a 2,500-event session:
 *     - Median per-append edit latency < 16ms (60fps frame budget)
 *     - Node event-loop max delay (`monitorEventLoopDelay`) < 50ms (zero main-thread blocking stalls)
 *  3. `DirectAcpAdapter` warm read over a 2,500-entry skewed snapshot avoids full-history JSON.stringify
 *     and stays < 50ms with event-loop max delay < 50ms.
 */
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { monitorEventLoopDelay, performance } from 'node:perf_hooks';
import { before, test } from 'node:test';
import { MessageId } from '@deepseek-ai/dsh-llm';
import type { AcpSourceSnapshot } from '../src/remote/acp-adapter.ts';
import { SourceEventIndex, type EventInput } from '../src/remote/event-index.ts';
import { sourceSessionId, type SourceSession } from '../src/remote/protocol.ts';

let DirectAcpAdapter: typeof import('../src/remote/acp-adapter.ts').DirectAcpAdapter;

before(async () => {
    const { tsImport } = await import('tsx/esm/api');
    ({ DirectAcpAdapter } = await tsImport('../src/remote/acp-adapter.ts', import.meta.url));
});

function makeSession(nativeId: string): SourceSession {
    const id = sourceSessionId({ machineId: 'dev-gate', sourceId: 'codex', engine: 'codex', nativeId });
    return {
        id,
        machineId: 'dev-gate',
        sourceId: 'codex',
        engine: 'codex',
        nativeId,
        title: `Perf gate ${nativeId}`,
        cwd: '/dev-gate',
        updatedAt: 1_700_000_000_000,
        status: 'idle',
        activeTurnId: null,
        pendingRequests: [],
        capabilities: { send: true, steer: true, cancel: true, approve: false, files: false },
    };
}

function makeMessageEvent(index: number, payloadPad: string): EventInput {
    return {
        type: 'user/message',
        time: 1_700_000_000_000 + index,
        surfaceOp: 'append',
        data: {
            id: MessageId(`msg-${index}`),
            role: 'user',
            source: { kind: 'user' },
            content: [{ type: 'text', text: `turn-${index} ${payloadPad}` }],
        },
    };
}

function median(values: number[]): number {
    const sorted = [...values].sort((a, b) => a - b);
    return sorted[Math.floor(sorted.length / 2)] ?? 0;
}

test('Layer 2a: SourceEventIndex viewport read and upward pagination stay O(1) across 50x scale', async t => {
    const pad = 'x'.repeat(1500);
    const smallSession = makeSession('small-50');
    const largeSession = makeSession('large-2500');
    const small = new SourceEventIndex(':memory:', smallSession);
    const large = new SourceEventIndex(':memory:', largeSession);
    t.after(() => { small.dispose(); large.dispose(); });

    const N1 = 50;
    const N2 = 2500;
    small.batch(smallSession, () => {
        for (let i = 1; i <= N1; i++) small.put(`ev-${i}`, makeMessageEvent(i, pad));
    });
    large.batch(largeSession, () => {
        for (let i = 1; i <= N2; i++) large.put(`ev-${i}`, makeMessageEvent(i, pad));
    });

    // Warm caches once (steady-state interactive viewport reads)
    const sFirst = small.read({ sessionId: smallSession.id, limit: 25 });
    const lFirst = large.read({ sessionId: largeSession.id, limit: 25 });
    assert.equal(sFirst.entries.length, 25);
    assert.equal(lFirst.entries.length, 25);

    const measureReads = (idx: SourceEventIndex, sessionId: string, beforeSeq: number) => {
        const samples: number[] = [];
        for (let i = 0; i < 15; i++) {
            const t0 = performance.now();
            const head = idx.read({ sessionId, limit: 25 });
            const older = idx.read({ sessionId, before: beforeSeq, limit: 25 });
            samples.push(performance.now() - t0);
            assert.equal(head.entries.length, 25);
            assert.equal(older.entries.length, 25);
        }
        return median(samples);
    };

    const tSmall = measureReads(small, smallSession.id, sFirst.before!);
    const tLarge = measureReads(large, largeSession.id, lFirst.before!);
    // Floor at 0.25ms so sub-millisecond timer jitter does not create bogus slopes
    const beta = Math.log(Math.max(tLarge, 0.25) / Math.max(tSmall, 0.25)) / Math.log(N2 / N1);

    t.diagnostic(`SourceEventIndex dual-scale read+scroll: N1=${N1} (${tSmall.toFixed(2)}ms), N2=${N2} (${tLarge.toFixed(2)}ms), beta=${beta.toFixed(3)}`);
    assert.ok(tSmall < 50, `N1 viewport read+scroll exceeded 50ms human budget: ${tSmall.toFixed(2)}ms`);
    assert.ok(tLarge < 50, `N2 viewport read+scroll exceeded 50ms human budget: ${tLarge.toFixed(2)}ms`);
    assert.ok(beta < 0.30, `Empirical scaling slope beta=${beta.toFixed(3)} indicates O(N) regression on interactive read path`);
});

test('Layer 2b: SourceEventIndex incremental tail append stays O(Delta) (<16ms) without blocking event loop', async t => {
    const pad = 'y'.repeat(1200);
    const session = makeSession('stream-2500');
    const index = new SourceEventIndex(':memory:', session);
    t.after(() => index.dispose());

    index.batch(session, () => {
        for (let i = 1; i <= 2500; i++) index.put(`ev-${i}`, makeMessageEvent(i, pad));
    });

    const el = monitorEventLoopDelay({ resolution: 10 });
    el.enable();
    t.after(() => el.disable());

    const appendSamples: number[] = [];
    for (let step = 1; step <= 40; step++) {
        const seqKey = `ev-${2500 + step}`;
        const t0 = performance.now();
        index.edit(session, () => {
            index.put(seqKey, makeMessageEvent(2500 + step, pad));
        });
        appendSamples.push(performance.now() - t0);
        // Yield to let event-loop delay histogram sample realistically between streaming frames
        await new Promise<void>(resolve => setImmediate(resolve));
    }

    const medAppend = median(appendSamples);
    const maxLoopLagMs = el.max / 1e6;
    t.diagnostic(`Incremental append median=${medAppend.toFixed(2)}ms, eventLoopMaxLag=${maxLoopLagMs.toFixed(2)}ms`);
    assert.ok(medAppend < 16, `Incremental tail append exceeded 16ms frame budget: ${medAppend.toFixed(2)}ms`);
    assert.ok(maxLoopLagMs < 50, `Event loop blocked for ${maxLoopLagMs.toFixed(2)}ms (>50ms threshold) during streaming appends`);
});

test('Layer 2c: DirectAcpAdapter warm viewport read avoids full-history serialization and event-loop stalls', async t => {
    const dir = await mkdtemp(join(tmpdir(), 'dev-perf-gate-acp-'));
    const config = { id: 'agy', machineId: 'dev-gate', engine: 'antigravity' as const };
    const sessionId = sourceSessionId({ machineId: config.machineId, sourceId: config.id, engine: config.engine, nativeId: 'skewed-2500' });
    const entries = Array.from({ length: 2500 }, (_, i) => ({
        type: 'event' as const,
        event: Object.freeze({ type: 'turn/start' as const, seq: i, time: 1_700_000_000_000 + i, data: Object.freeze({ turn: i + 1 }) }),
    }));
    const snap: AcpSourceSnapshot = {
        nativeId: 'skewed-2500',
        cwd: dir,
        updatedAt: 1_700_000_002_500,
        title: 'Skewed 2500-event session',
        running: false,
        entries,
    };

    const adapter = new DirectAcpAdapter(config, dir, () => ({
        list: async () => [snap],
        read: async () => snap,
        call: async () => undefined,
        close: async () => {},
        create: async () => snap,
    }), true);
    t.after(async () => {
        await adapter.dispose();
        await rm(dir, { recursive: true, force: true });
    });

    // Warm once
    await adapter.read({ sessionId, limit: 20 });

    const el = monitorEventLoopDelay({ resolution: 10 });
    el.enable();
    t.after(() => el.disable());
    const stringifyMock = t.mock.method(JSON, 'stringify');

    const samples: number[] = [];
    for (let i = 0; i < 10; i++) {
        const t0 = performance.now();
        const page = await adapter.read({ sessionId, limit: 20 });
        samples.push(performance.now() - t0);
        assert.equal(page.entries.length, 20);
        await new Promise<void>(resolve => setImmediate(resolve));
    }

    const eventStringifyCalls = stringifyMock.mock.calls.filter(c => c.arguments[0]?.type === 'turn/start').length;
    const medRead = median(samples);
    const maxLoopLagMs = el.max / 1e6;
    t.diagnostic(`DirectAcpAdapter warm read (N=2500): median=${medRead.toFixed(2)}ms, eventStringifies=${eventStringifyCalls}, maxLoopLag=${maxLoopLagMs.toFixed(2)}ms`);

    assert.equal(eventStringifyCalls, 0, 'Warm ACP viewport read must not re-serialize history events');
    assert.ok(medRead < 50, `Warm ACP viewport read exceeded 50ms budget: ${medRead.toFixed(2)}ms`);
    assert.ok(maxLoopLagMs < 50, `Event loop blocked for ${maxLoopLagMs.toFixed(2)}ms during ACP reads`);
});
