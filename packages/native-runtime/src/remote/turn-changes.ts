import type { SourceEntry, SourceSession } from './protocol.ts';

/** A Host plugin owns snapshots. Native indexes and incremental cursors never store plugin data. */
export interface NativeTurnRecorder {
    ready(): Promise<void>;
    finish(turn: number, resultSeq: number): Promise<{ seq: number; total: number; added: number; deleted: number } | undefined>;
    dispose(): void;
}
export type NativeTurnFactory = (session: SourceSession) => NativeTurnRecorder | undefined;
interface Capture {
    recorder: NativeTurnRecorder;
    id: string; key: string;
    cwd: string;
    resultSeq?: number;
    result?: ReturnType<NativeTurnRecorder['finish']>;
    binding?: { epoch: string; end: number; turn: number };
}

export class NativeTurnChanges {
    // Bound private Git object directories, including turns abandoned during a disconnect.
    private static readonly retention = 32;
    private readonly retained = new Set<Capture>();
    private readonly sessions = new Map<string, Map<string, Capture>>();
    constructor(private readonly create: NativeTurnFactory) {}

    has(id: string, key?: string): boolean {
        return key === undefined ? this.sessions.has(id) : this.sessions.get(id)?.has(key) === true;
    }
    forget(id: string): void {
        const turns = this.sessions.get(id);
        if (turns) for (const key of turns.keys()) this.discard(id, key);
    }
    start(session: SourceSession, key: string): NativeTurnRecorder | undefined {
        if (!session.capabilities.files || session.codex?.parentThreadId || session.agent?.parentNativeId || !session.cwd) return;
        const turns = this.sessions.get(session.id) ?? new Map<string, Capture>();
        if (turns.has(key)) return;
        const recorder = this.create(session);
        if (!recorder) return;
        const capture = { recorder, id: session.id, key, cwd: session.cwd };
        turns.set(key, capture);
        this.retained.add(capture);
        if (this.retained.size > NativeTurnChanges.retention) {
            const oldest = this.retained.values().next().value!;
            this.discard(oldest.id, oldest.key);
        }
        this.sessions.set(session.id, turns);
        return recorder;
    }
    discard(id: string, key: string): void {
        const turns = this.sessions.get(id);
        const capture = turns?.get(key);
        if (capture) {
            this.retained.delete(capture);
            capture.recorder.dispose();
        }
        turns?.delete(key);
        if (!turns?.size) this.sessions.delete(id);
    }
    tool(id: string, key: string, seq: number): void {
        const entry = this.sessions.get(id)?.get(key);
        if (entry) entry.resultSeq = seq;
    }
    private finish(id: string, key: string, turn: number): void {
        const entry = this.sessions.get(id)?.get(key);
        if (!entry || entry.result) return;
        if (entry.resultSeq === undefined) { this.discard(id, key); return; }
        entry.result = entry.recorder.finish(turn, entry.resultSeq).catch(() => undefined).then(result => {
            if (!result && this.sessions.get(id)?.get(key) === entry) this.discard(id, key);
            return result;
        });
    }
    bind(id: string, key: string, epoch: string, end: number | undefined, turn: number): void {
        const entry = this.sessions.get(id)?.get(key);
        if (!entry || end === undefined) return;
        this.finish(id, key, turn);
        entry.binding ??= { epoch, end, turn };
    }
    /** Only annotate a verified terminal boundary. Never change shared history rows or paging coordinates. */
    async project(session: SourceSession, epoch: string, entries: SourceEntry[]): Promise<SourceEntry[]> {
        const turns = this.sessions.get(session.id);
        if (!turns?.size) return entries;
        let output: SourceEntry[] | undefined;
        const boundaries = new Map<number, number>();
        for (let i = 0; i < entries.length; i++) {
            const { event } = entries[i]!;
            if (event.type === 'turn/end') boundaries.set(event.seq, i);
        }
        if (!boundaries.size) return entries;
        for (const entry of turns.values()) {
            const binding = entry.binding;
            if (!binding || epoch !== binding.epoch || session.cwd !== entry.cwd) continue;
            const at = boundaries.get(binding.end);
            if (at === undefined) continue;
            const { event } = entries[at]!;
            if (event.type !== 'turn/end' || event.data.turn !== binding.turn) continue;
            const changes = await entry.result;
            if (!changes || turns.get(entry.key) !== entry) continue;
            const annotated = { ...event, workspaceChanges: changes };
            (output ??= entries.slice())[at] = { type: 'event', event: annotated };
        }
        return output ?? entries;
    }
    dispose(): void {
        for (const id of this.sessions.keys()) this.forget(id);
    }
}
