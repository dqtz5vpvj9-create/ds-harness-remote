import type { WorkspaceGitOperation, WorkspaceGitQuery, WorkspaceGitResult } from '../workbench-types.ts';

type Repository = { forge: string; host: string; owner: string; name: string };
type Ref = { repository: Repository; number: number };
type Failure = { code: string };
type Brief = { ref: Ref; title: string; checksRollup: string; headSha: string };
type Write = Extract<WorkspaceGitOperation, { command: 'review' }>;
type Reviews = {
    headSha: string;
    viewerCanReview: boolean;
    reviewEvents: readonly string[];
    truncated: boolean;
    threads: readonly { path: string; comments: readonly { body: string; author: { login: string } | null }[] }[];
};

/** The subset of RC2 ctx.forge used by a checkout. No DSH Session or provider credentials on the wire. */
export interface NativeForge {
    repositoryFromRemote(url: string): Repository | undefined;
    readiness(repo: Repository, signal: AbortSignal): Promise<{ state: string }>;
    findByHead(repo: Repository, branch: string, signal: AbortSignal): Promise<readonly Ref[]>;
    listForViewer(
        forge: string,
        query: {
            host: string;
            repository: Pick<Repository, 'name' | 'owner'>;
            filter: 'authored' | 'involved' | 'review-requested';
            limit: number;
            order: 'updated';
            state: 'open';
            author: null;
        },
        signal: AbortSignal,
    ): Promise<{ items: readonly Brief[]; total: number } | Failure>;
    fetchChecks(ref: Ref, signal: AbortSignal): Promise<Brief | Failure>;
    readDescription(ref: Ref, signal: AbortSignal): Promise<{ body: string } | Failure>;
    readReview(ref: Ref, headSha: string, signal: AbortSignal): Promise<Reviews | Failure>;
    diff(ref: Ref, headSha: string, signal: AbortSignal): Promise<string | Failure>;
    submitReview(
        ref: Ref,
        review: { kind: 'review'; event: Write['event']; headSha: string; body: string; comments: readonly [] },
        signal: AbortSignal,
    ): Promise<{ ok: true } | { ok: false; code: string }>;
}

const label = (r: Repository) => [r.host, r.owner, r.name].join('/');
const brief = (s: Brief) => ({
    number: s.ref.number,
    title: s.title.slice(0, 512),
    checks: s.checksRollup,
    head: s.headSha,
});
const failed = (stderr: string): WorkspaceGitResult => ({ exitCode: 1, stdout: '', stderr });
const isSame = (a: Repository, b: Repository) => a.forge === b.forge && label(a) === label(b);

export async function readForge(
    forge: NativeForge | undefined,
    remote: string,
    current: string,
    request: WorkspaceGitQuery,
    signal: AbortSignal,
): Promise<WorkspaceGitResult> {
    if (!forge) return failed('forge-unavailable');
    const repository = forge.repositoryFromRemote(remote);
    if (!repository) return failed('unsupported-remote');
    const ok = { exitCode: 0, stdout: '', stderr: '', repository: label(repository) };
    const { state } = await forge.readiness(repository, signal);
    if (state !== 'ready') return failed(state);
    if (request.kind === 'pulls') {
        if (!request.filter || request.filter === 'branch') {
            if (!current) return failed('no-branch');
            const refs = (await forge.findByHead(repository, current, signal)).filter((r) =>
                isSame(r.repository, repository),
            );
            const pulls = [];
            for (const ref of refs.slice(0, 10)) {
                const value = await forge.fetchChecks(ref, signal);
                if ('code' in value) return failed(value.code);
                pulls.push(brief(value));
            }
            return { ...ok, pulls, limited: refs.length > 10 };
        }
        const list = await forge.listForViewer(
            repository.forge,
            {
                host: repository.host,
                repository: { name: repository.name, owner: repository.owner },
                filter: request.filter,
                limit: 30,
                state: 'open',
                order: 'updated',
                author: null,
            },
            signal,
        );
        if ('code' in list) return failed(list.code);
        return {
            ...ok,
            pulls: list.items
                .filter((p) => isSame(p.ref.repository, repository))
                .slice(0, 30)
                .map(brief),
            limited: list.total > 30,
        };
    }
    if (!request.number) return failed('not-found');
    const ref = { repository, number: request.number };
    const snapshot = await forge.fetchChecks(ref, signal);
    if ('code' in snapshot) return failed(snapshot.code);
    const [description, reviews, diff] = await Promise.all([
        forge.readDescription(ref, signal),
        forge.readReview(ref, snapshot.headSha, signal),
        forge.diff(ref, snapshot.headSha, signal),
    ]);
    if ('code' in description && description.code !== 'unsupported') return failed(description.code);
    if (typeof diff !== 'string') return failed(diff.code);
    if ('code' in reviews && reviews.code !== 'unsupported') return failed(reviews.code);
    if ('headSha' in reviews && reviews.headSha !== snapshot.headSha) return failed('stale');
    const data = 'threads' in reviews ? reviews : null;
    const threads =
        data?.threads
            .slice(0, 50)
            .flatMap((t) =>
                t.comments
                    .slice(0, 10)
                    .map((c) => t.path.slice(0, 240) + ' · ' + (c.author?.login ?? '') + '\n' + c.body.slice(0, 1200)),
            ) ?? [];
    const limited = diff.length > 300000;
    return {
        ...ok,
        stdout: diff.slice(0, 300000),
        limited:
            limited ||
            !!data?.truncated ||
            (data?.threads.length ?? 0) > 50 ||
            !!data?.threads.some((t) => t.comments.length > 10 || t.comments.some((c) => c.body.length > 1200)) ||
            ('body' in description && description.body.length > 16000),
        review: {
            ...brief(snapshot),
            body: 'body' in description ? description.body.slice(0, 16000) : '',
            threads,
            decisions: !limited && data?.viewerCanReview ? [...data.reviewEvents] : [],
        },
    };
}

export async function submitForge(
    forge: NativeForge | undefined,
    remote: string,
    op: Write,
    signal: AbortSignal,
    authorize: () => Promise<void>,
    touched: () => void,
) {
    const repository = forge?.repositoryFromRemote(remote);
    if (!forge || !repository || label(repository) !== op.repository) return 'conflict';
    const ref = { repository, number: op.number };
    const snapshot = await forge.fetchChecks(ref, signal);
    if ('code' in snapshot || snapshot.headSha !== op.head) return 'conflict';
    const reviews = await forge.readReview(ref, op.head, signal);
    if (
        'code' in reviews ||
        !reviews.viewerCanReview ||
        reviews.headSha !== op.head ||
        !reviews.reviewEvents.includes(op.event)
    )
        return 'invalid';
    await authorize();
    touched();
    const result = await forge.submitReview(
        ref,
        { kind: 'review', event: op.event, headSha: op.head, body: op.body, comments: [] },
        signal,
    );
    if (result.ok) return 'applied';
    if (result.code === 'unknown') throw new Error('Unconfirmed review');
    return result.code === 'stale' ? 'conflict' : 'invalid';
}
