import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { OperationLedger, CreationLedger } from '../src/remote/operation-ledger.ts';
import { SourceError } from '../src/remote/errors.ts';
import { sourceSessionId, parseSourceSessionId, type SourceOperation, type SourceReceipt, type SourceSession } from '../src/remote/protocol.ts';

const identity = { machineId: 'synthetic', sourceId: 'codex', engine: 'codex', nativeId: 'native:thread/%' };
const operation: SourceOperation = { sessionId: sourceSessionId(identity), operationId: 'one-write', kind: 'send', text: 'synthetic private prompt not stored in receipts' };
const accepted: SourceReceipt = { sessionId: operation.sessionId, operationId: operation.operationId, status: 'accepted', message: 'Native engine acknowledged.' };
async function directory(run: (path: string) => Promise<void>): Promise<void> {
    const path = await mkdtemp(join(tmpdir(), 'hhpi-ledger-')); try { await run(path); } finally { await rm(path, { recursive: true, force: true }); }
}
test('concurrent duplicate writes and a restarted ledger invoke the source exactly once', () => directory(async path => {
    let calls = 0; const gate = Promise.withResolvers<void>();
    const execute = async (): Promise<SourceReceipt> => { calls++; await gate.promise; return accepted; };
    const ledger = new OperationLedger(path);
    const a = ledger.run(operation, execute), b = ledger.run(operation, execute);
    assert.equal(a, b); gate.resolve(); assert.deepEqual(await a, accepted);
    assert.deepEqual(await new OperationLedger(path).run(operation, execute), accepted); assert.equal(calls, 1);
    const contents = await Promise.all((await readdir(path)).filter(name => name.endsWith('.json')).map(name => readFile(join(path, name), 'utf8')));
    assert.ok(contents.length > 0); assert.ok(contents.every(text => !text.includes(operation.text!)), 'receipts do not preserve raw prompt bodies');
}));
test('two independent ledger owners serialize the same source write', () => directory(async path => {
    let calls = 0;
    const execute = async (): Promise<SourceReceipt> => { calls++; return accepted; };
    const [a,b] = await Promise.all([new OperationLedger(path).run(operation, execute), new OperationLedger(path).run(operation, execute)]);
    assert.deepEqual(a,b); assert.equal(calls, 1);
}));
test('lost acknowledgement remains indeterminate after restart and is never resent', () => directory(async path => {
    let calls = 0;
    const uncertain = await new OperationLedger(path).run(operation, async () => { calls++; throw new SourceError('OUTCOME_UNKNOWN', 'Synthetic connection loss'); });
    assert.equal(uncertain.status, 'indeterminate');
    assert.deepEqual(await new OperationLedger(path).run(operation, async () => { calls++; return accepted; }), uncertain);
    assert.equal(calls, 1);
}));
test('read-only receipt lookup checks the same immutable payload and never creates a missing operation', () => directory(async path => {
    const ledger = new OperationLedger(path);
    assert.equal(await ledger.lookup(operation), null);
    assert.deepEqual(await readdir(path), [], 'a query cannot install a write-ahead marker');
    await ledger.run(operation, async () => accepted);
    assert.deepEqual(await ledger.lookup(operation), accepted);
    await assert.rejects(ledger.lookup({ ...operation, text: 'different text' }), { code: 'INVALID_REQUEST' });
}));
test('stored receipt proof never joins its own in-flight operation or reconciles an unknown write', () => directory(async path => {
    const ledger = new OperationLedger(path);
    assert.equal(await ledger.stored(operation), null);
    const receipt = await ledger.run(operation, async () => {
        assert.equal((await ledger.stored(operation))?.status, 'indeterminate', 'a nested read cannot await this execute callback');
        await assert.rejects(ledger.stored({ ...operation, text: 'different payload' }), { code: 'INVALID_REQUEST' });
        return accepted;
    });
    assert.deepEqual(receipt, accepted);
    assert.deepEqual(await new OperationLedger(path).stored(operation), accepted);
    assert.equal(await ledger.stored({ ...operation, sessionId: sourceSessionId({ ...identity, machineId: 'other' }) }), null);
}));
test('only proven not-dispatched operations may retry the same ID, while unknown ones reconcile read-only', () => directory(async path => {
    let calls = 0;
    const ledger = new OperationLedger(path);
    const rejected = await ledger.run(operation, async () => { calls++; throw new SourceError('TARGET_UNAVAILABLE', 'No transport write occurred', 'not-dispatched'); });
    assert.equal(rejected.status, 'rejected'); assert.equal(rejected.retryable, true);
    assert.deepEqual(await new OperationLedger(path).lookup(operation), rejected, 'a receipt query itself never performs the allowed retry');
    assert.deepEqual(await new OperationLedger(path).run(operation, async () => { calls++; return accepted; }), accepted);
    assert.equal(calls, 2);
    const unknown = { ...operation, operationId: 'unknown' };
    await ledger.run(unknown, async () => { calls++; throw new SourceError('OUTCOME_UNKNOWN', 'Acknowledgement lost'); });
    let reconciliations = 0;
    const found = { ...accepted, operationId: unknown.operationId, observed: { epoch: 'native-epoch', seq: 42 } };
    assert.deepEqual(await new OperationLedger(path).lookup(unknown, async () => { reconciliations++; return found; }), found);
    assert.equal(calls, 3, 'correlation cannot run the native mutation again');
    assert.deepEqual(await ledger.lookup(unknown, async () => { throw new Error('accepted receipt must not wait on native reconnection'); }), found);
    assert.equal(reconciliations, 1);
}));
test('operation retry metadata never changes the strict native creation receipt or permits creation replay', () => directory(async path => {
    const request = { sourceId: 'codex', operationId: 'create-before-connect' };
    let calls = 0;
    const run = async (): Promise<never> => { calls++; throw new SourceError('TARGET_UNAVAILABLE', 'Not sent', 'not-dispatched'); };
    const ledger = new CreationLedger(path, 'source');
    const receipt = await ledger.run(request, run);
    assert.equal(receipt.status, 'rejected'); assert.equal('retryable' in receipt, false);
    assert.deepEqual(await new CreationLedger(path, 'source').run(request, run), receipt); assert.equal(calls, 1);
}));
test('a durable pre-dispatch uncertainty marker prevents replay after a process crash', () => directory(async path => {
    const gate = Promise.withResolvers<void>(); const entered = Promise.withResolvers<void>();
    const pending = new OperationLedger(path).run(operation, async () => { entered.resolve(); await gate.promise; return accepted; });
    await entered.promise;
    const files = (await readdir(path)).filter(name => name.endsWith('.json'));
    assert.equal(files.length,1);
    const journal = JSON.parse(await readFile(join(path, files[0]!), 'utf8')) as { receipt: SourceReceipt };
    assert.equal(journal.receipt.status, 'indeterminate');
    gate.resolve(); await pending;
    // Restore the exact durable marker representing termination before final acknowledgement persistence.
    await writeFile(join(path, files[0]!), JSON.stringify(journal));
    let calls = 0;
    const recovered = await new OperationLedger(path).run(operation, async () => { calls++; return accepted; });
    assert.equal(recovered.status, 'indeterminate'); assert.equal(calls, 0);
}));
test('operation identity collisions reject changed payloads without dispatch', () => directory(async path => {
    const ledger = new OperationLedger(path); await ledger.run(operation, async () => accepted);
    await assert.rejects(ledger.run({ ...operation, text: 'changed' }, async () => { throw new Error('must not execute'); }), { code: 'INVALID_REQUEST' });
}));
test('foreign acknowledgements preserve uncertainty and malformed receipts fail closed', () => directory(async path => {
    const ledger = new OperationLedger(path);
    await assert.rejects(ledger.run(operation, async () => ({ ...accepted, sessionId: 'another-session' })), { code: 'OUTCOME_UNKNOWN' });
    assert.equal((await ledger.run(operation, async () => accepted)).status, 'indeterminate');
    const file = (await readdir(path)).find(name => name.endsWith('.json'))!;
    for (const invalid of ['{bad', JSON.stringify({ fingerprint: '', receipt: accepted }),
        JSON.stringify({ fingerprint: 'a'.repeat(64), receipt: { ...accepted, sessionId: 'another-session' } })]) {
        await writeFile(join(path, file), invalid);
        const restarted = new OperationLedger(path);
        await assert.rejects(restarted.lookupById(operation, async () => accepted), { code: 'TARGET_UNAVAILABLE' });
        await assert.rejects(restarted.lookup(operation), { code: 'TARGET_UNAVAILABLE' });
        await assert.rejects(restarted.run(operation, async () => accepted), { code: 'TARGET_UNAVAILABLE' });
    }
}));
test('native creation is deduplicated across owners and source scope separates equal request IDs', () => directory(async path => {
    const request = { sourceId: 'codex', operationId: 'create', cwd: '/synthetic' };
    const session = { ...identity, id: operation.sessionId } as SourceSession;
    let calls = 0;
    const run = async () => { calls++; return { sourceId: 'codex', operationId: 'create', status: 'accepted' as const, message: 'created', session }; };
    const a = await new CreationLedger(path,'machine-a').run(request,run);
    assert.deepEqual(await new CreationLedger(path,'machine-a').run(request,run),a); assert.equal(calls,1);
    await new CreationLedger(path,'machine-b').run(request,run); assert.equal(calls,2);
}));
test('by-ID recovery after a process dies inside execute preserves identity and the original payload guard', () => directory(async path => {
    const id = { sessionId: operation.sessionId, operationId: operation.operationId };
    const child = spawnSync(process.execPath, ['--import', 'tsx', '--input-type=module', '-e', `
        import { OperationLedger } from ${JSON.stringify(new URL('../src/remote/operation-ledger.ts', import.meta.url).href)};
        await new OperationLedger(${JSON.stringify(path)}).run(${JSON.stringify(operation)}, async () => process.exit(73));
    `], { encoding: 'utf8' });
    assert.equal(child.status, 73, child.stderr);
    const restarted = new OperationLedger(path);
    const offline = async () => { throw new Error('unreachable'); };
    assert.equal(await restarted.lookupById({ ...id, sessionId: 'other' }, offline), null);
    assert.equal((await restarted.lookupById(id, offline))?.status, 'indeterminate');
    await assert.rejects(restarted.lookupById(id, async () => ({ ...accepted, operationId: 'foreign' })), { code: 'OUTCOME_UNKNOWN' });
    let checks = 0;
    const confirm = async () => { checks++; return accepted; };
    const [one, two] = await Promise.all([restarted.lookupById(id, confirm), new OperationLedger(path).lookupById(id, confirm)]);
    assert.deepEqual(one, accepted);
    assert.deepEqual(two, accepted);
    assert.equal(checks, 1);
    const next = new OperationLedger(path);
    assert.deepEqual(await next.lookupById(id, confirm), accepted);
    assert.equal(checks, 1);
    let sends = 0;
    const send = async () => { sends++; return accepted; };
    assert.deepEqual(await next.run(operation, send), accepted);
    await assert.rejects(next.run({ ...operation, text: 'different' }, send), { code: 'INVALID_REQUEST' });
    assert.equal(sends, 0);
}));
