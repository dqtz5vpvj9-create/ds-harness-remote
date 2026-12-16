import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { lstat, realpath } from 'node:fs/promises';
import { isAbsolute, join } from 'node:path';
import { promisify } from 'node:util';
import { SourceError } from '../remote/errors.ts';

const run = promisify(execFile);

/** Directory browsing never runs Git or executes project configuration. */
export async function isCheckoutRoot(path: string): Promise<boolean> {
    const marker = await lstat(join(path, '.git')).catch(() => null);
    return !!marker && (marker.isFile() || marker.isDirectory());
}

/** Only called inside CreationLedger, on the explicitly registered source OS.
 * A sibling checkout survives a failed thread/start. Never reset, delete or
 * reuse an existing checkout when a different operation collides with it. */
export async function createNativeWorktree(cwd: string, sourceId: string, operationId: string, signal: AbortSignal): Promise<string> {
    const reject = () => new SourceError('INVALID_REQUEST', 'Could not create the Git worktree. Check the repository, HEAD and parent directory permissions.', 'not-dispatched');
    if (!isAbsolute(cwd)) throw reject();
    const root = await realpath(cwd).catch(() => { throw reject(); });
    if (!await isCheckoutRoot(root)) throw reject();
    const branch = 'hhpi-' + createHash('sha256').update(JSON.stringify([sourceId, operationId])).digest('hex').slice(0, 12);
    const target = root + '-' + branch;
    const env = { ...process.env, GIT_TERMINAL_PROMPT: '0' };
    for (const key of ['GIT_DIR', 'GIT_WORK_TREE', 'GIT_COMMON_DIR', 'GIT_INDEX_FILE', 'GIT_OBJECT_DIRECTORY']) Reflect.deleteProperty(env, key);
    const git = (...args: string[]) => run('git', args, { cwd: root, env, signal, windowsHide: true, timeout: 120000 });
    try {
        const { stdout } = await git('rev-parse', '--show-toplevel');
        if (await realpath(stdout.replace(/\r?\n$/, '')) !== root) throw reject();
        if (await lstat(target).catch(error => { if (error.code !== 'ENOENT') throw error; return null; })) throw reject();
        await git('worktree', 'add', '-b', branch, '--', target, 'HEAD');
        return target;
    } catch (error) {
        signal.throwIfAborted();
        if (error && typeof error === 'object' && 'killed' in error && error.killed) {
            throw new SourceError('OUTCOME_UNKNOWN', 'Check git worktree list before starting another conversation.');
        }
        throw reject();
    }
}
