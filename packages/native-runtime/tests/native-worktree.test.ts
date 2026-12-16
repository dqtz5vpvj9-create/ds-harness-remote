import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, mkdir, realpath, rm, writeFile, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { DirectAcpAdapter, type AcpSourcePort } from '../src/remote/acp-adapter.ts';
import { SourceGateway } from '../src/remote/gateway.ts';
import { createNativeWorktree, isCheckoutRoot } from '../src/workspace/native-worktree.ts';

test('native creation owns a separate checkout, fences retries and never touches the initial draft', async t => {
    const root = await realpath(await mkdtemp(join(tmpdir(), 'hhpi-wt-')));
    t.after(() => rm(root, { recursive: true, force: true }));
    const cwd = join(root, 'test repo');
    await mkdir(cwd);
    const git = (path: string, ...args: string[]) => execFileSync('git', ['-C', path, ...args], { encoding: 'utf8' }).trim();
    const config = { id: 'agy', machineId: 'local', engine: 'antigravity' as const };
    let starts = 0;
    const snapshot = { nativeId: 'fixture', cwd, title: 'Test', running: false, updatedAt: 1 };
    const port: AcpSourcePort = { list: async () => [snapshot], read: async () => snapshot, resolve: async () => snapshot,
        async create(folder) { starts++; snapshot.cwd = folder; return snapshot; },
        call: async () => assert.fail('Unexpected dispatch'), close: async () => {} };
    const adapter = new DirectAcpAdapter(config, root, () => port, false);
    const gateway = new SourceGateway([adapter]);
    t.after(() => gateway.dispose());
    const request = { sourceId: config.id, operationId: 'first', cwd, worktree: true as const };
    assert.equal((await gateway.create({ ...request, operationId: 'unconfigured' }, () => true)).status, 'rejected');
    gateway.registerWorkspace({
        source: { ...config, sourceId: config.id }, workspaceId: 'fixture', pathStyle: 'posix', signal: new AbortController().signal,
        createWorktree: createNativeWorktree, create: () => assert.fail('Unexpected file operation'),
    });
    assert.equal(await isCheckoutRoot(cwd), false);
    assert.equal((await gateway.create({ ...request, operationId: 'no-repo' }, () => true)).status, 'rejected');
    git(cwd, 'init', '-q', '-b', 'main');
    await writeFile(join(cwd, 'file'), 'committed');
    git(cwd, 'add', 'file');
    git(cwd, '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', '-c', 'commit.gpgsign=false', 'commit', '-qm', 'test');
    await writeFile(join(cwd, 'file'), 'local draft');
    assert.equal(await isCheckoutRoot(cwd), true);
    await assert.rejects(gateway.create(request, () => false));
    assert.equal(starts, 0);
    const [a, b] = await Promise.all([gateway.create(request, () => true), gateway.create(request, () => true)]);
    assert.equal(a.status, 'accepted');
    assert.equal(a.session?.id, b.session?.id);
    assert.equal(a.session?.cwd, snapshot.cwd);
    assert.match(git(snapshot.cwd, 'branch', '--show-current'), /^hhpi-[a-f0-9]{12}$/);
    assert.equal(git(cwd, 'branch', '--show-current'), 'main');
    assert.equal(await readFile(join(cwd, 'file'), 'utf8'), 'local draft');
    assert.equal(await readFile(join(snapshot.cwd, 'file'), 'utf8'), 'committed');
    assert.equal((await gateway.create(request, () => true)).session?.id, a.session?.id);
    await assert.rejects(gateway.create({ sourceId: config.id, operationId: 'first', cwd }, () => true));
    assert.equal(starts, 1);
    assert.equal(git(cwd, 'worktree', 'list', '--porcelain').match(/^worktree /gm)?.length, 2);
});

test('isolated native Codex opens the new checkout once without sending a turn', {
    skip: !process.env.HHPI_CODEX_TEST_COMMAND, timeout: 45000,
}, async () => {
    const { DirectCodexAdapter } = await import('../src/remote/codex-adapter.ts');
    const root = await realpath(await mkdtemp(join(tmpdir(), 'hhpi-codex-wt-')));
    const cwd = join(root, 'project');
    const config = { id: 'codex-test', engine: 'codex' as const, machineId: 'test-machine', command: process.env.HHPI_CODEX_TEST_COMMAND!,
        args: ['app-server'], codexHome: root, cwd: root, ownership: 'exclusive' as const };
    const adapter = new DirectCodexAdapter(config, join(root, 'source-index'));
    const gateway = new SourceGateway([adapter]);
    try {
        await writeFile(join(root, 'config.toml'), '[features]\nplugins = false\n');
        await mkdir(cwd);
        execFileSync('git', ['-C', cwd, 'init', '-q', '-b', 'main']);
        execFileSync('git', ['-C', cwd, '-c', 'user.name=Test', '-c', 'user.email=test@example.invalid', '-c', 'commit.gpgsign=false', 'commit', '--allow-empty', '-qm', 'test']);
        gateway.registerWorkspace({
            source: { ...config, sourceId: config.id }, workspaceId: 'fixture', pathStyle: 'posix', signal: new AbortController().signal,
            createWorktree: createNativeWorktree, create: () => assert.fail('Unexpected file operation'),
        });
        const request = { sourceId: config.id, operationId: 'native-test', cwd, worktree: true as const };
        const first = await gateway.create(request, () => true);
        assert.equal(first.status, 'accepted');
        assert.ok(first.session?.cwd?.startsWith(cwd + '-hhpi-'));
        assert.equal((await gateway.create(request, () => true)).session?.id, first.session!.id);
        assert.equal((await adapter.read({ sessionId: first.session!.id })).entries.length, 0);
        assert.equal((await adapter.list()).length, 1);
    } finally {
        await gateway.dispose();
        await rm(root, { recursive: true, force: true });
    }
});
