import { createHash } from 'node:crypto';
import { execFile } from 'node:child_process';
import { lstat, realpath } from 'node:fs/promises';
import { join } from 'node:path';
import { promisify } from 'node:util';
import { readForge, submitForge } from './native-forge.ts';
import type { WorkspaceAccess } from './service-types.ts';
import type { WorkspaceGitOperation, WorkspaceGitQuery, WorkspaceGitResult } from '../workbench-types.ts';

const exec = promisify(execFile);
function git(root: string, signal: AbortSignal, args: string[]) {
    const env = { ...process.env, GIT_TERMINAL_PROMPT: '0' };
    for (const key of ['GIT_DIR', 'GIT_WORK_TREE', 'GIT_COMMON_DIR', 'GIT_INDEX_FILE', 'GIT_OBJECT_DIRECTORY'])
        Reflect.deleteProperty(env, key);
    return exec('git', ['--no-pager', '--no-optional-locks', '--literal-pathspecs', '-c', 'core.fsmonitor=false', ...args], {
        cwd: root,
        signal,
        env,
        windowsHide: true,
        timeout: 30000,
        maxBuffer: 2 * 1024 * 1024,
    });
}
const status = ['status', '--porcelain=v2', '--branch', '--untracked-files=all', '--no-renames'];
const safePath = (file: string) =>
    file.split('/').every((part) => !!part && !['.', '..', '.git'].includes(part.toLowerCase()) && !/[\\:\0]/.test(part));

/** Bind a human action to the displayed HEAD, exact staged objects and (for a file) working bytes. */
async function version(root: string, path: string | undefined, signal: AbortSignal): Promise<string | undefined> {
    const run = (...args: string[]) => git(root, signal, args).then((result) => result.stdout);
    if ((await realpath((await run('rev-parse', '--show-toplevel')).replace(/\r?\n$/, ''))) !== (await realpath(root)))
        return;
    const hash = createHash('sha256');
    hash.update(await run(...status, '--untracked-files=no')).update('\0');
    hash.update(
        await run('diff', '--cached', '--raw', '--no-abbrev', '--no-renames', '--no-ext-diff', '--no-textconv', '-z'),
    );
    if (path !== undefined) {
        if (!safePath(path)) return;
        const info = await lstat(join(root, path)).catch((error) => {
            if (error.code !== 'ENOENT') throw error;
            return null;
        });
        if (info && !info.isFile()) return;
        hash.update(
            '\0' +
                path +
                '\0' +
                (info ? info.mode + ':' + (await run('hash-object', '--no-filters', '--', path)) : 'deleted'),
        );
    }
    return hash.digest('hex');
}

type Run = (...args: string[]) => Promise<string>;
const fail = (stderr: string): WorkspaceGitResult => ({ stdout: '', stderr, exitCode: 1 });
const ok = { stdout: '', stderr: '', exitCode: 0 };
async function optional(run: Run, ...args: string[]) {
    try {
        return (await run(...args)).trimEnd();
    } catch (e) {
        if (typeof (e as { code: unknown }).code === 'number') return '';
        throw e;
    }
}
// The client chooses neither an URL nor a refspec. Bind its confirmation to origin's one push destination.
async function pushTarget(run: Run) {
    const raw = await optional(run, 'remote', 'get-url', '--push', '--all', 'origin');
    if (!raw || /[\r\n?#\0]/.test(raw)) return;
    let label = raw;
    if (/^[a-z]+:\/\//i.test(raw)) {
        const url = new URL(raw);
        if (!['https:', 'ssh:', 'file:'].includes(url.protocol)) return;
        url.username = '';
        url.password = '';
        label = url.href;
    } else if (raw.includes('::')) return;
    else label = raw.replace(/^[^/@]+@/, '');
    return label.length <= 2048 ? label : undefined;
}

async function diff(root: string, request: WorkspaceGitQuery, signal: AbortSignal, run: Run) {
    const flags = ['--no-renames', '--no-ext-diff', '--no-textconv'];
    const args = [
        'diff',
        ...flags,
        ...(request.staged ? ['--cached'] : []),
        ...(request.kind === 'numstat' ? ['--numstat'] : []),
    ];
    if (request.path) args.push('--', request.path);
    const text = await run(...args);
    if (text || request.kind !== 'diff' || request.staged || !request.path) return text;
    const untracked = await run('ls-files', '--others', '--exclude-standard', '-z', '--', request.path);
    if (untracked !== request.path + '\0' || !(await lstat(join(root, request.path))).isFile()) return '';
    try {
        return await run('diff', '--no-index', ...flags, '--', '/dev/null', request.path);
    } catch (e) {
        const result = e as { code: unknown; stdout: string };
        if (result.code === 1) return result.stdout;
        throw e;
    }
}

export async function readGit(
    root: string,
    request: WorkspaceGitQuery,
    signal: AbortSignal,
    access: WorkspaceAccess,
): Promise<WorkspaceGitResult> {
    const run: Run = (...args) => git(root, signal, args).then((r) => r.stdout);
    const revision = () =>
        version(root, request.path, signal).catch(() => {
            signal.throwIfAborted();
            return undefined;
        });
    try {
        if (request.kind === 'branches' || request.kind === 'pulls' || request.kind === 'review') {
            if (request.path || !access.gitOwner) return fail('denied');
            const before = await revision();
            if (!before) return fail('root-required');
            const current = await optional(run, 'symbolic-ref', '--quiet', '--short', 'HEAD');
            if (request.kind === 'branches') {
                const raw = await run('for-each-ref', '--format=%(refname:strip=2)%00%(objectname)', 'refs/heads/');
                const branches = raw
                    .split('\n')
                    .filter(Boolean)
                    .map((row) => {
                        const [name, head] = row.trimEnd().split('\0');
                        return { name: name!, head: head! };
                    });
                const destination = current && branches.some((b) => b.name === current) ? await pushTarget(run) : undefined;
                return { ...ok, current, branches, destination, revision: before };
            }
            const origin = await optional(run, 'remote', 'get-url', 'origin');
            if (!origin) return fail('no-origin');
            const result = await readForge(access.forge, origin, current, request, signal);
            if (before !== (await revision()) || origin !== (await optional(run, 'remote', 'get-url', 'origin')))
                return fail('stale');
            return { ...result, revision: before };
        }
        if (request.path && !safePath(request.path)) return fail('invalid');
        const before = request.kind === 'numstat' ? undefined : await revision();
        const stdout =
            request.kind === 'status'
                ? await run(...status, ...(request.path ? ['--', request.path] : []))
                : await diff(root, request, signal, run);
        return { ...ok, stdout, ...(before && before === (await revision()) ? { revision: before } : {}) };
    } catch (e) {
        signal.throwIfAborted();
        const failure = e as { code?: unknown; stdout?: string };
        if (failure.code === 'ERR_CHILD_PROCESS_STDIO_MAXBUFFER') {
            if (request.kind === 'diff' || request.kind === 'numstat')
                return {
                    ...ok,
                    stdout: request.kind === 'diff' ? (failure.stdout ?? '').slice(0, 240000) : '',
                    limited: true,
                };
            return fail('too-large');
        }
        if (request.kind === 'pulls' || request.kind === 'review') return fail('unavailable');
        if (typeof failure.code === 'number') return fail('not-repository');
        throw e;
    }
}

export async function writeGit(
    root: string,
    op: WorkspaceGitOperation,
    signal: AbortSignal,
    authorize: () => Promise<void>,
    touched: () => void,
    access: WorkspaceAccess,
) {
    const file = op.command === 'stage' || op.command === 'unstage' || op.command === 'restore';
    const run: Run = (...args) => git(root, signal, args).then((r) => r.stdout);
    if (!op.revision || (file ? !safePath(op.path) : op.path !== '.')) return 'invalid';
    if (op.revision !== (await version(root, file ? op.path : undefined, signal))) return 'conflict';
    let args: string[];
    switch (op.command) {
        case 'stage':
            args = ['add', '--', op.path];
            break;
        case 'unstage':
            args = ['reset', '-q', 'HEAD', '--', op.path];
            break;
        case 'restore':
            if (
                (await run(
                    'diff',
                    '--no-ext-diff',
                    '--no-renames',
                    '--name-only',
                    '-z',
                    '--diff-filter=MD',
                    '--',
                    op.path,
                )) !==
                op.path + '\0'
            )
                return 'invalid';
            args = ['restore', '--worktree', '--', op.path];
            break;
        case 'commit':
            args = ['commit', '-m', op.message];
            break;
        case 'branch':
            await run('check-ref-format', 'refs/heads/' + op.name);
            args = ['switch', '-c', op.name];
            break;
        case 'switch':
            if (!access.gitOwner || (await optional(run, 'rev-parse', '--verify', 'refs/heads/' + op.name)) !== op.head)
                return 'conflict';
            await run('check-ref-format', 'refs/heads/' + op.name);
            args = ['switch', '--no-guess', '--no-overwrite-ignore', '--', op.name];
            break;
        case 'push': {
            if (
                !access.gitOwner ||
                (await optional(run, 'symbolic-ref', '--quiet', '--short', 'HEAD')) !== op.name ||
                (await pushTarget(run)) !== op.destination ||
                (await optional(run, 'config', '--bool', 'remote.origin.mirror')) === 'true'
            )
                return 'conflict';
            const head = await optional(run, 'rev-parse', '--verify', 'HEAD');
            if (!head) return 'invalid';
            if (op.revision !== (await version(root, undefined, signal))) return 'conflict';
            args = [
                'push',
                '--porcelain',
                '--no-follow-tags',
                '--recurse-submodules=no',
                'origin',
                head + ':refs/heads/' + op.name,
            ];
            break;
        }
        case 'review':
            if (!access.gitOwner) return 'invalid';
            return submitForge(
                access.forge,
                await optional(run, 'remote', 'get-url', 'origin'),
                op,
                signal,
                authorize,
                touched,
            );
    }
    await authorize();
    touched();
    await git(root, signal, args);
    return 'applied';
}
