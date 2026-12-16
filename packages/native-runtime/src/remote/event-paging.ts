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
function lowerBound(body: readonly PageRow[], seq: number): number {
    let lo = 0, hi = body.length;
    while (lo < hi) {
        const mid = lo + Math.floor((hi - lo) / 2);
        if (body[mid]!.seq < seq) lo = mid + 1; else hi = mid;
    }
    return lo;
}

function lowerBoundNumbers(values: readonly number[], target: number): number {
    let lo = 0, hi = values.length;
    while (lo < hi) {
        const mid = lo + Math.floor((hi - lo) / 2);
        if (values[mid]! < target) lo = mid + 1; else hi = mid;
    }
    return lo;
}

/** Compact row facts only. Large payloads are fetched after page admission. */
export class EventPagingIndex {
    private sparse: boolean;
    private allRows: PageRow[];
    private rows: Map<number, PageRow>;
    private body: PageRow[];
    private owners: number[] = [];
    private firstBodyPosByOwner = new Map<number, number>();
    private blocks: Block[] = [];
    private turnSummariesByRoot = new Map<number, SourceTurnSummary>();
    private turnRoots: number[] = [];
    turns: SourceTurnSummary[] = [];

    constructor(rows: PageRow[], sparse: boolean) {
        this.sparse = sparse;
        this.allRows = rows.slice();
        this.rows = new Map();
        this.body = [];
        this.rebuildBodyFromRows();
    }

    get isSparse(): boolean {
        return this.sparse;
    }

    clone(): EventPagingIndex {
        const copy = Object.create(EventPagingIndex.prototype) as EventPagingIndex;
        copy.sparse = this.sparse;
        copy.allRows = this.allRows.slice();
        copy.rows = new Map(this.rows);
        copy.body = this.body.slice();
        copy.owners = this.owners.slice();
        copy.firstBodyPosByOwner = new Map(this.firstBodyPosByOwner);
        copy.blocks = this.blocks.slice();
        copy.turnSummariesByRoot = new Map(
            [...this.turnSummariesByRoot].map(([k, v]) => [k, { ...v }]),
        );
        copy.turnRoots = this.turnRoots.slice();
        copy.turns = copy.turnRoots.map(r => copy.turnSummariesByRoot.get(r)!);
        return copy;
    }

    private rebuildBodyFromRows(): void {
        this.rows.clear();
        this.body.length = 0;
        for (const row of this.allRows) {
            this.rows.set(row.seq, row);
            if (!this.sparse || row.kind !== 'turn/start') this.body.push(row);
        }
        this.owners.length = 0;
        this.firstBodyPosByOwner.clear();
        this.blocks.length = 0;
        this.turnSummariesByRoot.clear();
        this.turnRoots.length = 0;
        this.turns.length = 0;
        this.recomputeSuffixFrom(0, new Set(), Infinity);
    }

    private recomputeSuffixFrom(rewindIdx: number, removedTurnRoots: ReadonlySet<number>, minRemovedRootSeq: number): void {
        const suffixSummaries = new Map<number, { summary: SourceTurnSummary; priority: number; titlePriority: number }>();
        const suffixLast = new Map<number, number>();
        let minChangedTurnRoot = minRemovedRootSeq;

        for (let i = rewindIdx; i < this.body.length; i++) {
            const row = this.body[i]!;
            const root = row.kind === 'turn/start' ? row : this.rows.get(row.deps[0]!);
            let owner: number;
            if (root?.kind !== 'turn/start') {
                owner = row.seq;
            } else {
                owner = root.seq;
                const priority = row.kind === 'user/message' ? 0 : row.kind === 'assistant/message' ? 1
                    : row.kind === 'turn/start' ? 3 : 2;
                let info = suffixSummaries.get(root.seq);
                if (!info) {
                    info = {
                        summary: { turn: root.turn!, anchorSeq: row.seq, time: root.time, title: '', toolCount: 0 },
                        priority,
                        titlePriority: Infinity,
                    };
                    suffixSummaries.set(root.seq, info);
                    if (root.seq < minChangedTurnRoot) minChangedTurnRoot = root.seq;
                }
                if (priority < info.priority) { info.priority = priority; info.summary.anchorSeq = row.seq; }
                if (row.title && priority < info.titlePriority) { info.titlePriority = priority; info.summary.title = row.title; }
                if (row.kind === 'tool/call') info.summary.toolCount++;
            }
            this.owners.push(owner);
            if (!this.firstBodyPosByOwner.has(owner)) this.firstBodyPosByOwner.set(owner, i);
            suffixLast.set(owner, i);
        }

        for (let first = rewindIdx; first < this.owners.length;) {
            let end = first + 1;
            for (let i = first; i < end; i++) end = Math.max(end, (suffixLast.get(this.owners[i]!) ?? i) + 1);
            const block = { first, end };
            for (let i = first; i < end; i++) this.blocks.push(block);
            first = end;
        }

        for (const [rootSeq, info] of suffixSummaries) {
            this.turnSummariesByRoot.set(rootSeq, info.summary);
        }

        if (minChangedTurnRoot < Infinity) {
            const cut = lowerBoundNumbers(this.turnRoots, minChangedTurnRoot);
            const mergedRoots: number[] = [];
            for (let k = cut; k < this.turnRoots.length; k++) {
                const existingRoot = this.turnRoots[k]!;
                if (!removedTurnRoots.has(existingRoot) && !suffixSummaries.has(existingRoot)) {
                    mergedRoots.push(existingRoot);
                }
            }
            for (const rootSeq of suffixSummaries.keys()) {
                mergedRoots.push(rootSeq);
            }
            mergedRoots.sort((a, b) => a - b);
            this.turnRoots.length = cut;
            this.turns.length = cut;
            for (const rootSeq of mergedRoots) {
                this.turnRoots.push(rootSeq);
                this.turns.push(this.turnSummariesByRoot.get(rootSeq)!);
            }
        }
    }

    /** Incrementally update paging structures in O(Δ) without re-scanning unaffected history prefix. */
    applyMutations(trimFromSeq: number | undefined, upserts: ReadonlyMap<number, PageRow>, sparse: boolean): void {
        let minChangedSeq = trimFromSeq ?? Infinity;
        for (const seq of upserts.keys()) {
            if (seq < minChangedSeq) minChangedSeq = seq;
        }
        if (minChangedSeq < Infinity) {
            const firstAllIdx = lowerBound(this.allRows, minChangedSeq);
            if (firstAllIdx < this.allRows.length || upserts.size > 0) {
                const surviving: PageRow[] = [];
                for (let k = firstAllIdx; k < this.allRows.length; k++) {
                    const oldRow = this.allRows[k]!;
                    if (trimFromSeq !== undefined && oldRow.seq >= trimFromSeq) {
                        if (!upserts.has(oldRow.seq)) this.rows.delete(oldRow.seq);
                    } else if (!upserts.has(oldRow.seq)) {
                        surviving.push(oldRow);
                    }
                }
                const sortedUpserts = upserts.size === 0
                    ? []
                    : upserts.size === 1
                        ? [upserts.values().next().value!]
                        : [...upserts.values()].sort((a, b) => a.seq - b.seq);
                for (const row of sortedUpserts) this.rows.set(row.seq, row);

                let newAllSuffix: PageRow[];
                if (surviving.length === 0) {
                    newAllSuffix = sortedUpserts;
                } else if (sortedUpserts.length === 0) {
                    newAllSuffix = surviving;
                } else {
                    newAllSuffix = [];
                    let i = 0, j = 0;
                    while (i < surviving.length && j < sortedUpserts.length) {
                        if (surviving[i]!.seq < sortedUpserts[j]!.seq) newAllSuffix.push(surviving[i++]!);
                        else newAllSuffix.push(sortedUpserts[j++]!);
                    }
                    while (i < surviving.length) newAllSuffix.push(surviving[i++]!);
                    while (j < sortedUpserts.length) newAllSuffix.push(sortedUpserts[j++]!);
                }

                this.allRows.length = firstAllIdx;
                for (const row of newAllSuffix) this.allRows.push(row);

                if (sparse !== this.sparse) {
                    this.sparse = sparse;
                    this.rebuildBodyFromRows();
                    return;
                }

                const newBodySuffix = sparse ? newAllSuffix.filter(r => r.kind !== 'turn/start') : newAllSuffix;
                const dirtyBodyIdx = lowerBound(this.body, minChangedSeq);
                let r = dirtyBodyIdx;
                for (let i = dirtyBodyIdx; i < this.owners.length; i++) {
                    const f = this.firstBodyPosByOwner.get(this.owners[i]!);
                    if (f !== undefined && f < r) r = f;
                }
                for (const row of newBodySuffix) {
                    const root = row.kind === 'turn/start' ? row : this.rows.get(row.deps[0]!);
                    const owner = root?.kind === 'turn/start' ? root.seq : row.seq;
                    const f = this.firstBodyPosByOwner.get(owner);
                    if (f !== undefined && f < r) r = f;
                }
                const rewindIdx = r < this.blocks.length ? this.blocks[r]!.first : this.body.length;

                let minRemovedRootSeq = Infinity;
                const removedTurnRoots = new Set<number>();
                for (let i = rewindIdx; i < this.owners.length; i++) {
                    const owner = this.owners[i]!;
                    this.firstBodyPosByOwner.delete(owner);
                    if (this.turnSummariesByRoot.delete(owner)) {
                        removedTurnRoots.add(owner);
                        if (owner < minRemovedRootSeq) minRemovedRootSeq = owner;
                    }
                }

                this.body.length = dirtyBodyIdx;
                for (const row of newBodySuffix) this.body.push(row);
                this.owners.length = rewindIdx;
                this.blocks.length = rewindIdx;
                this.recomputeSuffixFrom(rewindIdx, removedTurnRoots, minRemovedRootSeq);
                return;
            }
        }
        if (sparse !== this.sparse) {
            this.sparse = sparse;
            this.rebuildBodyFromRows();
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
