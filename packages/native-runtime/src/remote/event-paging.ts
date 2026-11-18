import type { SourceReadRequest, SourceTurnSummary } from './protocol.ts';
import { SOURCE_PAGE_MAX_BYTES } from '../shared/native-tool-detail.ts';
import { SourceError } from './errors.ts';

export interface PageRow {
    seq: number; kind: string; turn: number | null; time: number; title: string; bytes: number; deps: number[];
}
interface Block { first: number; end: number }
export interface BodyRange { from: number; through: number; clippedBefore?: boolean; clippedAfter?: boolean }

const SOFT = 160, HARD = 500;

/** Rank in the ordered body, including the insertion point for a sparse key. */
function lowerBound(body: PageRow[], seq: number): number {
    let lo = 0, hi = body.length;
    while (lo < hi) {
        const mid = lo + Math.floor((hi - lo) / 2);
        if (body[mid]!.seq < seq) lo = mid + 1; else hi = mid;
    }
    return lo;
}

/** Compact row facts only. Large payloads are fetched after page admission. */
export class EventPagingIndex {
    private readonly rows: Map<number, PageRow>;
    private readonly body: PageRow[];
    private readonly blocks: Block[] = [];
    readonly turns: SourceTurnSummary[];

    constructor(rows: PageRow[], sparse: boolean) {
        this.rows = new Map(rows.map(row => [row.seq, row]));
        this.body = sparse ? rows.filter(row => row.kind !== 'turn/start') : rows;
        const summaries = new Map<number, { summary: SourceTurnSummary; priority: number; titlePriority: number }>();
        const last = new Map<number, number>();
        const owners = this.body.map((row, i) => {
            const root = row.kind === 'turn/start' ? row : this.rows.get(row.deps[0]!);
            if (root?.kind !== 'turn/start') return row.seq;
            const priority = row.kind === 'user/message' ? 0 : row.kind === 'assistant/message' ? 1
                : row.kind === 'turn/start' ? 3 : 2;
            let info = summaries.get(root.seq);
            if (!info) {
                info = { summary: { turn: root.turn!, anchorSeq: row.seq, time: root.time, title: '', toolCount: 0 },
                    priority, titlePriority: Infinity };
                summaries.set(root.seq, info);
            }
            if (priority < info.priority) { info.priority = priority; info.summary.anchorSeq = row.seq; }
            if (row.title && priority < info.titlePriority) { info.titlePriority = priority; info.summary.title = row.title; }
            if (row.kind === 'tool/call') info.summary.toolCount++;
            last.set(root.seq, i);
            return root.seq;
        });
        this.turns = [...summaries].sort(([a], [b]) => a - b).map(([, info]) => info.summary);
        for (let first = 0; first < owners.length;) {
            let end = first + 1;
            for (let i = first; i < end; i++) end = Math.max(end, (last.get(owners[i]!) ?? i) + 1);
            const block = { first, end };
            for (let i = first; i < end; i++) this.blocks.push(block);
            first = end;
        }
    }

    private closure(first: number, end: number, ceiling: number): Set<number> | undefined {
        if (end - first > ceiling) return undefined;
        const seqs = new Set(this.body.slice(first, end).map(row => row.seq));
        let bytes = 0;
        // Set iteration also visits newly inserted dependencies exactly once.
        for (const seq of seqs) {
            const row = this.rows.get(seq);
            if (!row) throw new SourceError('STALE_VERSION', 'A source dependency was removed; this window needs recovery.');
            bytes += row.bytes;
            for (const dep of row.deps) seqs.add(dep);
            if (bytes > SOURCE_PAGE_MAX_BYTES || seqs.size > ceiling) return undefined;
        }
        return seqs;
    }

    select(request: SourceReadRequest, range?: BodyRange) {
        const limit = request.limit ?? SOFT, aligned = limit === SOFT;
        const body = this.body;
        const lo = range ? lowerBound(body, range.from) : 0;
        const hi = range ? lowerBound(body, range.through + 1) : body.length;
        const left = request.after === undefined ? lo : Math.max(lo, lowerBound(body, request.after + 1));
        const right = request.before === undefined ? hi : Math.min(hi, lowerBound(body, request.before));
        const empty = { seqs: [], context: [], before: null, after: null, hasBefore: false, hasAfter: false };
        if (left >= right) return empty;

        const around = request.around;
        let anchor = request.after === undefined ? right - 1 : left;
        let first = left, end = right;
        if (around !== undefined) {
            const insertion = Math.max(left, Math.min(right, lowerBound(body, around)));
            anchor = insertion === right || insertion > left && around - body[insertion - 1]!.seq < body[insertion]!.seq - around
                ? insertion - 1 : insertion;
            first = Math.max(left, Math.min(right - limit, (aligned ? anchor : insertion) - Math.floor(limit / 2)));
            end = Math.min(right, first + limit);
        } else if (request.after !== undefined) end = Math.min(right, left + limit);
        else first = Math.max(left, right - limit);

        if (first === end) return empty;
        const ceiling = aligned ? HARD : Infinity;
        let seqs: Set<number> | undefined;
        if (aligned) {
            const block = this.blocks[anchor]!;
            const blockFirst = Math.max(left, block.first), blockEnd = Math.min(right, block.end);
            seqs = this.closure(blockFirst, blockEnd, HARD);
            if (seqs) { first = blockFirst; end = blockEnd; }
        }
        if (!seqs) {
            seqs = this.closure(first, end, ceiling);
            // Preserve the mandatory near edge (or closest selected anchor).
            anchor = Math.max(first, Math.min(end - 1, anchor));
            while (!seqs && end - first > 1) {
                if (around !== undefined ? end - anchor - 1 >= anchor - first : request.after !== undefined) end--;
                else first++;
                seqs = this.closure(first, end, ceiling);
            }
            if (!seqs) throw new SourceError('CAPACITY_EXCEEDED', 'This source item and its required display context exceed the page budget.');
        } else if (aligned) {
            let older = request.after === undefined, newer = request.after !== undefined || around !== undefined;
            const extend = (back: boolean, maxBlock: number) => {
                if (back ? first <= left : end >= right) return false;
                const block = this.blocks[back ? first - 1 : end]!;
                const a = back ? Math.max(left, block.first) : first;
                const b = back ? end : Math.min(right, block.end);
                if (b - a - (end - first) > maxBlock || (back ? a === lo && range?.clippedBefore : b === hi && range?.clippedAfter)) return false;
                const next = this.closure(a, b, HARD);
                if (!next) return false;
                first = a; end = b; seqs = next;
                return true;
            };
            while (end - first < SOFT && (older || newer)) {
                const back = older && (!newer || anchor - first <= end - 1 - anchor);
                if (!extend(back, HARD)) { if (back) older = false; else newer = false; }
            }
            if (around === undefined && request.after === undefined && first > left) {
                const prev = body[first - 1]!;
                if (prev.kind === 'turn/start' || this.rows.get(prev.deps[0]!)?.kind === 'turn/start') extend(true, 32);
            }
        }
        const keys = [...seqs].sort((a, b) => a - b);
        const selected = new Set(body.slice(first, end).map(row => row.seq));
        return { seqs: keys, context: keys.filter(key => !selected.has(key)), before: body[first]!.seq,
            after: body[end - 1]!.seq, hasBefore: first > lo, hasAfter: end < hi };
    }
}
