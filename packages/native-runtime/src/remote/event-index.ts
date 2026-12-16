/** Source-owned, versioned display index. No DSH execution Session is created. */
import { randomUUID } from 'node:crypto';
import { chmodSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { performance } from 'node:perf_hooks';
import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { recordWideDb } from './wide-trace.ts';
import { adoptSessionEvent, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { SOURCE_EVENT_MAX_BYTES } from '../shared/native-tool-detail.ts';
import { EventPagingIndex, type PageRow, type BodyRange } from './event-paging.ts';
import { SourceError } from './errors.ts';
import type { SourceChanges, SourceChangesRequest, SourceEntry, SourcePage, SourceReadRequest, SourceSession } from './protocol.ts';

interface EventRow { seq: number; source_key: string; event: string; dependencies: string }
interface StoredBodyRow { seq: number; source_key: string; event: string }
interface MetaRow { value: string }
export type EventInput = Omit<SessionEvent, 'seq'>;
export interface SourceEditOptions {
    journalMode?: 'full' | 'checkpoint-only';
}
const MAX_ENTRY_BYTES = SOURCE_EVENT_MAX_BYTES;

const JOURNAL_BYTES = 16 * 1024 * 1024;
const JOURNAL_VERSIONS = 256;

/** IDs, chronological sequence, source version and a reader's cursor are separate facts. */
export class SourceEventIndex {
    private readonly db: DatabaseSync;
    private readonly listeners = new Set<() => void>();
    private readonly journalRing = new Map<number, SourceChanges>();
    private readonly lifetime = new AbortController();
    private directory?: { version: number; sparse: boolean; index: EventPagingIndex };
    private editing = false;
    private batchDepth = 0;
    private checkpointOnlyEdit = false;
    private mutatedEvents = false;
    private pendingSessionJson?: string | undefined;
    private readonly upserts = new Map<number, SourceEntry>();
    private readonly removed = new Set<number>();
    private readonly stagedPageUpserts = new Map<number, PageRow>();
    private stagedPageTrimFrom?: number | undefined;
    private reset = false;
    private epochValue!: string;
    private versionValue!: number;
    private sessionJson!: string;
    private sessionValue!: SourceSession;
    private readonly stmtGetMeta: StatementSync;
    private readonly stmtSetMeta: StatementSync;
    private readonly stmtCountEvents: StatementSync;
    private readonly stmtHasCache: StatementSync;
    private readonly stmtGetCache: StatementSync;
    private readonly stmtSetCache: StatementSync;
    private readonly stmtForgetCache: StatementSync;
    private readonly stmtGetCoord: StatementSync;
    private readonly stmtMaxCoord: StatementSync;
    private readonly stmtInsertCoord: StatementSync;
    private readonly stmtGetSeq: StatementSync;
    private readonly stmtGetEntry: StatementSync;
    private readonly stmtGetEventRow: StatementSync;
    private readonly stmtMaxEventSeq: StatementSync;
    private readonly stmtUpdateEvent: StatementSync;
    private readonly stmtInsertEvent: StatementSync;
    private readonly stmtUpsertPageRow: StatementSync;
    private readonly stmtSelectPageRows: StatementSync;
    private readonly stmtSelectEventBySeq: StatementSync;
    private readonly stmtSelectStoredBodyBySeq: StatementSync;
    private readonly stmtSelectStoredBodyByKey: StatementSync;
    private readonly stmtSelectStoredBodiesSlice: StatementSync;
    private readonly stmtSelectStoredBodiesAfter: StatementSync;
    private readonly stmtInsertJournal: StatementSync;
    private readonly stmtTrimJournalCount: StatementSync;
    private readonly stmtSumJournalBytes: StatementSync;
    private readonly stmtListJournalBytes: StatementSync;
    private readonly stmtDeleteJournalVersion: StatementSync;
    private readonly stmtSelectNextJournal: StatementSync;

    constructor(path: string, session: SourceSession) {
        if (path !== ':memory:') mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
        this.db = new DatabaseSync(path);
        if (path !== ':memory:') chmodSync(path, 0o600);
        this.db.exec(`PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, source_key TEXT UNIQUE NOT NULL,
                event TEXT NOT NULL, dependencies TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS coordinates (
                kind TEXT NOT NULL, parent TEXT NOT NULL, native_key TEXT NOT NULL, ordinal INTEGER NOT NULL,
                PRIMARY KEY(kind,parent,native_key), UNIQUE(kind,parent,ordinal));
            CREATE TABLE IF NOT EXISTS native_cache (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS source_details (id TEXT PRIMARY KEY, scope TEXT UNIQUE NOT NULL, epoch TEXT NOT NULL,
                revision INTEGER NOT NULL, payload BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS journal (version INTEGER PRIMARY KEY, frame TEXT NOT NULL, bytes INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS page_rows (
                seq INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE, kind TEXT NOT NULL, turn INTEGER,
                time REAL NOT NULL, title TEXT NOT NULL, bytes INTEGER NOT NULL, dependencies TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS invalidate_page_row AFTER UPDATE ON events
                BEGIN DELETE FROM page_rows WHERE seq=NEW.seq; END;`);
        this.stmtGetMeta = this.db.prepare('SELECT value FROM metadata WHERE key=?');
        this.stmtSetMeta = this.db.prepare('INSERT INTO metadata VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE metadata.value<>excluded.value');
        this.stmtCountEvents = this.db.prepare('SELECT COUNT(*) AS n FROM events');
        this.stmtHasCache = this.db.prepare('SELECT 1 FROM native_cache WHERE key=?');
        this.stmtGetCache = this.db.prepare('SELECT value FROM native_cache WHERE key=?');
        this.stmtSetCache = this.db.prepare('INSERT INTO native_cache VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE native_cache.value<>excluded.value');
        this.stmtForgetCache = this.db.prepare('DELETE FROM native_cache WHERE substr(key,1,?)=?');
        this.stmtGetCoord = this.db.prepare('SELECT ordinal FROM coordinates WHERE kind=? AND parent=? AND native_key=?');
        this.stmtMaxCoord = this.db.prepare('SELECT COALESCE(MAX(ordinal),0)+1 AS n FROM coordinates WHERE kind=? AND parent=?');
        this.stmtInsertCoord = this.db.prepare('INSERT INTO coordinates VALUES (?,?,?,?)');
        this.stmtGetSeq = this.db.prepare('SELECT seq FROM events WHERE source_key=?');
        this.stmtGetEntry = this.db.prepare('SELECT event FROM events WHERE source_key=?');
        this.stmtGetEventRow = this.db.prepare('SELECT seq,event,dependencies FROM events WHERE source_key=?');
        this.stmtMaxEventSeq = this.db.prepare("SELECT COALESCE(MAX(seq),0)+1 AS n FROM sqlite_sequence WHERE name='events'");
        this.stmtUpdateEvent = this.db.prepare('UPDATE events SET event=?,dependencies=? WHERE seq=?');
        this.stmtInsertEvent = this.db.prepare('INSERT INTO events(seq,source_key,event,dependencies) VALUES (?,?,?,?)');
        this.stmtUpsertPageRow = this.db.prepare('INSERT OR REPLACE INTO page_rows VALUES(?,?,?,?,?,?,?)');
        this.stmtSelectPageRows = this.db.prepare('SELECT * FROM page_rows ORDER BY seq');
        this.stmtSelectEventBySeq = this.db.prepare('SELECT event FROM events WHERE seq=?');
        this.stmtSelectStoredBodyBySeq = this.db.prepare('SELECT seq, source_key, event FROM events WHERE seq=?');
        this.stmtSelectStoredBodyByKey = this.db.prepare('SELECT seq, source_key, event FROM events WHERE source_key=?');
        this.stmtSelectStoredBodiesSlice = this.db.prepare('SELECT seq, source_key, event FROM events ORDER BY seq LIMIT ? OFFSET ?');
        this.stmtSelectStoredBodiesAfter = this.db.prepare('SELECT seq, source_key, event FROM events WHERE seq>? ORDER BY seq LIMIT ?');
        this.stmtInsertJournal = this.db.prepare('INSERT INTO journal VALUES (?,?,?)');
        this.stmtTrimJournalCount = this.db.prepare('DELETE FROM journal WHERE version<=?');
        this.stmtSumJournalBytes = this.db.prepare('SELECT COALESCE(SUM(bytes),0) AS n FROM journal');
        this.stmtListJournalBytes = this.db.prepare('SELECT version,bytes FROM journal ORDER BY version');
        this.stmtDeleteJournalVersion = this.db.prepare('DELETE FROM journal WHERE version=?');
        this.stmtSelectNextJournal = this.db.prepare('SELECT frame FROM journal WHERE version=?');

        const prior = this.meta('session');
        if (prior) {
            const parsedPrior = JSON.parse(prior) as SourceSession;
            if (parsedPrior.id !== session.id) {
                this.db.close();
                throw new SourceError('INVALID_REQUEST', 'This history index belongs to another source session.');
            }
            this.sessionJson = prior;
            this.sessionValue = parsedPrior;
            this.epochValue = this.meta('epoch')!;
            this.versionValue = Number(this.meta('version'));
        } else {
            const initialJson = JSON.stringify(session);
            const initialEpoch = randomUUID();
            this.db.exec('BEGIN IMMEDIATE');
            try {
                this.setMeta('session', initialJson); this.setMeta('epoch', initialEpoch); this.setMeta('version', '0');
                this.db.exec('COMMIT');
            } catch (error) { this.rollback(); try { this.db.close(); } catch {} throw error; }
            this.sessionJson = initialJson;
            this.sessionValue = JSON.parse(initialJson) as SourceSession;
            this.epochValue = initialEpoch;
            this.versionValue = 0;
        }
        // Existing indexes (including ones subsequently written by an older runtime).
        const hasMissingPageRows = this.db.prepare('SELECT 1 FROM events WHERE seq NOT IN (SELECT seq FROM page_rows) LIMIT 1').get();
        if (hasMissingPageRows) {
            this.db.exec('BEGIN IMMEDIATE');
            try {
                const missing = this.db.prepare('SELECT seq,event,dependencies FROM events WHERE seq NOT IN (SELECT seq FROM page_rows) ORDER BY seq');
                for (const row of missing.iterate()) {
                    const encoded = String(row.event);
                    const encodedDeps = String(row.dependencies);
                    this.writePageRow(JSON.parse(encoded) as SessionEvent, JSON.parse(encodedDeps) as number[], encodedDeps, Buffer.byteLength(encoded));
                }
                this.db.exec('COMMIT');
            } catch (error) { this.rollback(); try { this.db.close(); } catch {} throw error; }
        }
    }
    /** Persist compact navigation facts alongside each accepted event, so opening
     * or paging old windows never loads tool payloads to measure candidates. */
    private writePageRow(event: SessionEvent, deps: number[], encodedDependencies: string, bytes: number): PageRow {
        const message = event.type === 'user/message' ? event.data : event.type === 'assistant/message' ? event.data.message : undefined;
        const title = message?.content.flatMap(block => block.type === 'text' ? [block.text] : [])
            .join(' ').replace(/\s+/gu, ' ').trim().slice(0, 80).replace(/[\uD800-\uDBFF]$/, '') ?? '';
        const turn = event.type === 'turn/start' ? event.data.turn : null;
        this.stmtUpsertPageRow.run(event.seq, event.type, turn, event.time, title, bytes, encodedDependencies);
        return {
            seq: Number(event.seq),
            kind: String(event.type),
            turn: turn === null ? null : Number(turn),
            time: Number(event.time),
            title,
            bytes,
            deps,
        };
    }

    private pagingIndex(version: number): EventPagingIndex {
        const sparse = this.hasCached('native-source-coordinates');
        if (!this.editing && this.directory) {
            if (this.directory.sparse !== sparse) {
                this.directory.index.applyMutations(undefined, new Map(), sparse);
                this.directory.sparse = sparse;
            }
            this.directory.version = version;
            return this.directory.index;
        }
        if (this.editing && this.directory) {
            if (this.stagedPageTrimFrom === undefined && this.stagedPageUpserts.size === 0 && this.directory.sparse === sparse) {
                return this.directory.index;
            }
            const transient = this.directory.index.clone();
            transient.applyMutations(this.stagedPageTrimFrom, this.stagedPageUpserts, sparse);
            return transient;
        }
        const dbStart = performance.now();
        const facts = this.stmtSelectPageRows.all();
        recordWideDb(performance.now() - dbStart, false);
        const index = new EventPagingIndex(facts.map(row => ({
            seq: Number(row.seq), kind: String(row.kind), turn: row.turn === null ? null : Number(row.turn),
            time: Number(row.time), title: String(row.title), bytes: Number(row.bytes), deps: JSON.parse(String(row.dependencies)) as number[],
        } satisfies PageRow)), sparse);
        if (!this.editing) this.directory = { version, sparse, index };
        return index;
    }
    private rollback(): void {
        try { if (this.db.isTransaction) this.db.exec('ROLLBACK'); } catch { /* Preserve the original database error. */ }
    }
    private meta(key: string): string | undefined { return (this.stmtGetMeta.get(key) as MetaRow | undefined)?.value; }
    private setMeta(key: string, value: string): void { this.stmtSetMeta.run(key, value); }
    get epoch(): string { return this.epochValue; }
    get version(): number { return this.versionValue; }
    get disposed(): boolean { return this.lifetime.signal.aborted; }
    get session(): SourceSession { return structuredClone(this.sessionValue); }
    sessionChanged(session: SourceSession): boolean { return JSON.stringify(session) !== this.sessionJson; }
    get count(): number { return Number(this.stmtCountEvents.get()!.n); }
    hasCached(key: string): boolean { return this.stmtHasCache.get(key) !== undefined; }
    cached<T>(key: string): T | undefined {
        const row = this.stmtGetCache.get(key) as MetaRow | undefined;
        return row ? JSON.parse(row.value) as T : undefined;
    }
    cache(key: string, value: unknown): void {
        this.assertEditing();
        this.stmtSetCache.run(key, JSON.stringify(value));
    }
    /** Persist non-event source checkpoints (e.g. stat stamps) without bumping history version. */
    putCacheDirect(key: string, value: unknown): void {
        this.lifetime.signal.throwIfAborted();
        if (this.editing) {
            this.stmtSetCache.run(key, JSON.stringify(value));
            return;
        }
        const txStart = performance.now();
        this.stmtSetCache.run(key, JSON.stringify(value));
        recordWideDb(performance.now() - txStart, true);
    }
    forget(prefix: string): void {
        this.assertEditing();
        this.stmtForgetCache.run(prefix.length, prefix);
    }
    /** Allocate once in source chronology; never an offset selected by a browser page. */
    coordinate(kind: string, parent: string, nativeKey: string, nativeOrdinal?: number): number {
        this.assertEditing();
        const row = this.stmtGetCoord.get(kind, parent, nativeKey);
        if (row) return Number(row.ordinal);
        const next = nativeOrdinal ?? Number(this.stmtMaxCoord.get(kind, parent)!.n);
        this.stmtInsertCoord.run(kind, parent, nativeKey, next);
        return next;
    }
    sequence(key: string): number | undefined {
        const row = this.stmtGetSeq.get(key);
        return row ? Number(row.seq) : undefined;
    }
    entry(key: string): SourceEntry | undefined {
        const row = this.stmtGetEntry.get(key);
        return row ? { type: 'event', event: JSON.parse(String(row.event)) as SessionEvent } : undefined;
    }
    private static stripStoredSeq(seq: number, encoded: string): string {
        const suffix = `,"seq":${seq}}`;
        if (encoded.endsWith(suffix)) return `${encoded.slice(0, -suffix.length)}}`;
        const { seq: _seq, ...rest } = JSON.parse(encoded) as Record<string, unknown>;
        return JSON.stringify(rest);
    }
    storedEventCount(): number {
        return this.count;
    }
    storedEventBodyAt(seqOrSourceKey: number | string): { seq: number; sourceKey: string; body: string } | undefined {
        const row = (typeof seqOrSourceKey === 'number'
            ? this.stmtSelectStoredBodyBySeq.get(seqOrSourceKey)
            : this.stmtSelectStoredBodyByKey.get(seqOrSourceKey)) as StoredBodyRow | undefined;
        if (!row) return undefined;
        const seq = Number(row.seq);
        return { seq, sourceKey: String(row.source_key), body: SourceEventIndex.stripStoredSeq(seq, String(row.event)) };
    }
    storedEventBodiesSlice(offset: number, limit: number, afterSeq?: number): Array<{ seq: number; sourceKey: string; body: string }> {
        if (limit <= 0 || offset < 0) return [];
        const rows = (afterSeq !== undefined
            ? this.stmtSelectStoredBodiesAfter.all(afterSeq, limit)
            : this.stmtSelectStoredBodiesSlice.all(limit, offset)) as unknown as StoredBodyRow[];
        return rows.map(row => {
            const seq = Number(row.seq);
            return { seq, sourceKey: String(row.source_key), body: SourceEventIndex.stripStoredSeq(seq, String(row.event)) };
        });
    }
    /** Recover accepted event body fingerprints from SQLite without duplicating a monolithic JSON snapshot. */
    storedEventBodies(): string[] {
        const rows = this.db.prepare('SELECT seq, event FROM events ORDER BY seq').all() as Array<{ seq: number; event: string }>;
        return rows.map(row => SourceEventIndex.stripStoredSeq(Number(row.seq), String(row.event)));
    }
    /** Source-owned immutable bytes; replacing a head creates a new opaque ref. */
    putDetail(scope: string, revision: number, payload: Uint8Array): { ref: string; revision: number; bytes: number } {
        this.assertEditing();
        const same = this.db.prepare('SELECT id FROM source_details WHERE scope=? AND epoch=? AND revision=? AND payload=?')
            .get(scope, this.epoch, revision, payload);
        if (same) return { ref: String(same.id), revision, bytes: payload.byteLength };
        const ref = randomUUID();
        this.db.prepare(`INSERT INTO source_details VALUES(?,?,?,?,?) ON CONFLICT(scope) DO UPDATE SET
            id=excluded.id,epoch=excluded.epoch,revision=excluded.revision,payload=excluded.payload`).run(ref, scope, this.epoch, revision, payload);
        return { ref, revision, bytes: payload.byteLength };
    }
    clearDetail(scope: string): void { this.assertEditing(); this.db.prepare('DELETE FROM source_details WHERE scope=?').run(scope); }
    readDetail(ref: string, revision: number, offset: number, length: number): { bytes: Uint8Array; total: number; scope: string } {
        this.lifetime.signal.throwIfAborted();
        const record = this.db.prepare('SELECT scope,epoch,revision,length(payload) AS total FROM source_details WHERE id=?').get(ref);
        if (!record) throw new SourceError('INVALID_REQUEST', 'This source did not grant the requested tool detail.');
        if (record.epoch !== this.epoch || Number(record.revision) !== revision) throw new SourceError('STALE_VERSION', 'This tool detail belongs to another accepted revision.');
        const total = Number(record.total);
        if (!Number.isSafeInteger(offset) || offset < 0 || offset > total || !Number.isSafeInteger(length) || length < 1) throw new SourceError('INVALID_REQUEST', 'Invalid tool detail range.');
        const row = this.db.prepare('SELECT substr(payload,?,?) AS bytes FROM source_details WHERE id=?').get(offset + 1, length, ref)!;
        return { bytes: row.bytes as Uint8Array, total, scope: String(record.scope) };
    }

    /** Exact native client identity only; matching text or turn status is never delivery evidence. */
    userMessageSequence(rpcId: string): number | undefined {
        const row = this.db.prepare("SELECT seq FROM events WHERE json_extract(event,'$.type')='user/message' AND json_extract(event,'$.data.source.rpcId')=? ORDER BY seq LIMIT 1").get(rpcId);
        return row ? Number(row.seq) : undefined;
    }
    private eventTurnMatches(seq: number, event: Record<string, unknown>, turnId: string): boolean {
        const data = (event.data && typeof event.data === 'object' ? event.data : {}) as Record<string, unknown>;
        const turnMatch = /^turn:(\d+)$/.exec(turnId);
        const targetTurnNum = turnMatch ? Number(turnMatch[1]) : undefined;
        if (typeof data.turnId === 'string') {
            if (data.turnId === turnId) return true;
            if (targetTurnNum === undefined || typeof data.turn !== 'number') return false;
        }
        if (typeof data.turn === 'number' && data.turn > 0) {
            return targetTurnNum !== undefined && data.turn === targetTurnNum;
        }
        const enclosing = this.db.prepare(`
            SELECT json_extract(event,'$.data.turn') AS turn, json_extract(event,'$.data.turnId') AS turnId
            FROM events
            WHERE seq <= ?
              AND (json_extract(event,'$.data.turn') IS NOT NULL OR json_extract(event,'$.data.turnId') IS NOT NULL)
            ORDER BY seq DESC
            LIMIT 1
        `).get(seq) as { turn: number | null; turnId: string | null } | undefined;
        if (enclosing) {
            if (typeof enclosing.turnId === 'string' && enclosing.turnId === turnId) return true;
            if (targetTurnNum !== undefined && typeof enclosing.turn === 'number') return enclosing.turn === targetTurnNum;
            return false;
        }
        return targetTurnNum === 1;
    }
    private explicitItemIds(event: Record<string, unknown>): string[] {
        const data = (event.data && typeof event.data === 'object' ? event.data : {}) as Record<string, unknown>;
        const message = (data.message && typeof data.message === 'object' ? data.message : {}) as Record<string, unknown>;
        const ids: string[] = [];
        for (const candidate of [data.id, data.itemId, data.callId, message.id]) {
            if (typeof candidate === 'string' && candidate.length > 0) ids.push(candidate);
        }
        return ids;
    }
    /** Locate the accepted index sequence matching a native turn/item coordinate. */
    locatePosition(position: { turnId: string; itemId?: string }): number | undefined {
        this.lifetime.signal.throwIfAborted();
        if (position.itemId !== undefined) {
            const byIdRows = this.db.prepare(`
                SELECT seq, event FROM events
                WHERE json_extract(event,'$.data.id') = ?
                   OR json_extract(event,'$.data.itemId') = ?
                   OR json_extract(event,'$.data.message.id') = ?
                   OR json_extract(event,'$.data.callId') = ?
                ORDER BY seq
            `).all(position.itemId, position.itemId, position.itemId, position.itemId) as Array<{ seq: number; event: string }>;
            for (const row of byIdRows) {
                const parsed = JSON.parse(String(row.event)) as Record<string, unknown>;
                if (this.eventTurnMatches(Number(row.seq), parsed, position.turnId)) {
                    return Number(row.seq);
                }
            }
            const syntheticMatch = /^(?:item|tool|result):(\d+)$/.exec(position.itemId);
            if (syntheticMatch) {
                const targetSeq = Number(syntheticMatch[1]);
                const row = this.db.prepare('SELECT seq, event FROM events WHERE seq = ?')
                    .get(targetSeq) as { seq: number; event: string } | undefined;
                if (row && Number(row.seq) === targetSeq) {
                    const parsed = JSON.parse(String(row.event)) as Record<string, unknown>;
                    const explicitIds = this.explicitItemIds(parsed);
                    const hasConflictingExplicitId = explicitIds.some(id => id !== position.itemId);
                    if (!hasConflictingExplicitId && this.eventTurnMatches(Number(row.seq), parsed, position.turnId)) {
                        return Number(row.seq);
                    }
                }
            }
            // Exact (turnId, itemId) pair requested — never return a different turn's item or fall back to another message.
            return undefined;
        }
        const turnMatch = /^turn:(\d+)$/.exec(position.turnId);
        const turnNum = turnMatch ? Number(turnMatch[1]) : undefined;
        if (turnNum !== undefined) {
            // Share the canonical renderable turn anchor with the paging directory so
            // turn-only links (e.g., ACP user-before-reply where user/message lacks data.turn)
            // never degrade to non-renderable turn/start boundaries when a body node exists.
            const directoryTurn = this.pagingIndex(this.versionValue).turns.find(t => t.turn === turnNum);
            if (directoryTurn !== undefined) return directoryTurn.anchorSeq;
            const byTurn = this.db.prepare(`
                SELECT seq FROM events
                WHERE json_extract(event,'$.data.turn') = ?
                  AND json_extract(event,'$.type') IN ('user/message','assistant/message','turn/start')
                ORDER BY CASE json_extract(event,'$.type') WHEN 'user/message' THEN 0 WHEN 'assistant/message' THEN 1 ELSE 2 END, seq
                LIMIT 1
            `).get(turnNum);
            if (byTurn) return Number(byTurn.seq);
        }
        const byTurnId = this.db.prepare(`
            SELECT seq FROM events
            WHERE json_extract(event,'$.data.turnId') = ?
            ORDER BY seq LIMIT 1
        `).get(position.turnId);
        return byTurnId ? Number(byTurnId.seq) : undefined;
    }
    private assertEditing(): void { if (!this.editing) throw new Error('Source index changes require an atomic edit'); }

    /** Group synchronous projector edits into one durable page publication.
     * Native IO must finish before entering this transaction. */
    batch(session: SourceSession, update: () => void, options?: SourceEditOptions): void {
        this.edit(session, () => {
            this.batchDepth++;
            try { update(); } finally { this.batchDepth--; }
        }, options);
    }

    /** Atomically publish one accepted source revision, including metadata and the replay journal. */
    edit(session: SourceSession, update: () => void, options?: SourceEditOptions): void {
        this.lifetime.signal.throwIfAborted();
        if (session.id !== this.sessionValue.id) throw new SourceError('INVALID_REQUEST', 'Source metadata crossed session scope.');
        if (this.editing) {
            if (this.batchDepth === 0) throw new Error('Source index edits cannot nest');
            if (options?.journalMode === 'checkpoint-only') this.checkpointOnlyEdit = true;
            this.pendingSessionJson = JSON.stringify(session);
            update(); return;
        }
        const prevEpoch = this.epochValue;
        const prevVersion = this.versionValue;
        const prevSessionJson = this.sessionJson;
        const prevSessionValue = this.sessionValue;
        const txStart = performance.now();
        this.db.exec('BEGIN IMMEDIATE');
        this.editing = true;
        this.checkpointOnlyEdit = options?.journalMode === 'checkpoint-only';
        this.mutatedEvents = false;
        this.reset = false;
        this.upserts.clear();
        this.removed.clear();
        this.stagedPageUpserts.clear();
        this.stagedPageTrimFrom = undefined;
        let published = false;
        let committedFrame: SourceChanges | undefined;
        try {
            const base = this.versionValue, before = this.sessionJson;
            this.pendingSessionJson = JSON.stringify(session);
            update();
            const next = this.pendingSessionJson;
            if (before !== next) {
                this.setMeta('session', next);
                this.sessionJson = next;
                this.sessionValue = JSON.parse(next) as SourceSession;
            }
            if (before !== next || this.mutatedEvents || this.upserts.size || this.removed.size || this.reset) {
                const version = base + 1;
                const checkpointOnly = this.checkpointOnlyEdit;
                const frame: SourceChanges = checkpointOnly
                    ? { session: structuredClone(this.sessionValue), epoch: this.epochValue, base, version, reset: true, upserts: [], removed: [] }
                    : {
                        session: structuredClone(this.sessionValue),
                        epoch: this.epochValue,
                        base,
                        version,
                        reset: this.reset,
                        upserts: [...this.upserts.values()].sort((a, b) => a.event.seq - b.event.seq),
                        removed: [...this.removed].sort((a, b) => a - b),
                    };
                const serialized = JSON.stringify(frame);
                this.setMeta('version', String(version));
                this.versionValue = version;
                if (frame.reset) {
                    this.stmtTrimJournalCount.run(version - 1);
                }
                this.stmtInsertJournal.run(version, serialized, Buffer.byteLength(serialized));
                this.stmtTrimJournalCount.run(version - JOURNAL_VERSIONS);
                let bytes = Number(this.stmtSumJournalBytes.get()!.n);
                if (bytes > JOURNAL_BYTES) {
                    for (const row of this.stmtListJournalBytes.all()) {
                        if (bytes <= JOURNAL_BYTES) break;
                        // Even an oversized revision has a latest checkpoint. A fallen-behind reader explicitly recovers.
                        this.stmtDeleteJournalVersion.run(row.version!);
                        bytes -= Number(row.bytes);
                    }
                }
                committedFrame = frame;
                published = true;
            }
            const nextSparse = this.directory ? this.hasCached('native-source-coordinates') : false;
            this.db.exec('COMMIT');
            if (this.directory) {
                this.directory.index.applyMutations(this.stagedPageTrimFrom, this.stagedPageUpserts, nextSparse);
                this.directory.sparse = nextSparse;
                this.directory.version = this.versionValue;
            }
            if (committedFrame) {
                if (committedFrame.reset) this.journalRing.clear();
                this.journalRing.set(committedFrame.version, committedFrame);
                while (this.journalRing.size > JOURNAL_VERSIONS) {
                    this.journalRing.delete(this.journalRing.keys().next().value!);
                }
            }
            recordWideDb(performance.now() - txStart, true);
        } catch (error) {
            this.epochValue = prevEpoch;
            this.versionValue = prevVersion;
            this.sessionJson = prevSessionJson;
            this.sessionValue = prevSessionValue;
            this.rollback();
            throw error;
        }
        finally {
            this.editing = false;
            this.checkpointOnlyEdit = false;
            this.mutatedEvents = false;
            this.pendingSessionJson = undefined;
            this.upserts.clear();
            this.removed.clear();
            this.stagedPageUpserts.clear();
            this.stagedPageTrimFrom = undefined;
        }
        if (published) for (const listener of [...this.listeners]) listener();
    }

    put(key: string, input: EventInput, dependencyKeys: readonly string[] = [], nativeSequence?: number): number {
        this.assertEditing();
        const old = this.stmtGetEventRow.get(key) as EventRow | undefined;
        const seq = old?.seq ?? nativeSequence ?? Number(this.stmtMaxEventSeq.get()?.n ?? 1);
        // Validate against the pinned public DSH vocabulary at the source boundary.
        const event = { ...input, seq: SessionSeq(seq) } as SessionEvent;
        adoptSessionEvent(event);
        const encoded = JSON.stringify(event);
        const byteLength = Buffer.byteLength(encoded);
        if (byteLength > MAX_ENTRY_BYTES) throw new SourceError('CAPACITY_EXCEEDED', 'A source event exceeds the 4 MiB display limit. Existing history is unchanged.');
        const dependencies = dependencyKeys.map(dependency => {
            const value = this.sequence(dependency);
            if (value === undefined || value >= seq) throw new SourceError('INVALID_REQUEST', 'A source dependency must precede its content.');
            return value;
        });
        const uniqueDeps = [...new Set(dependencies)];
        const encodedDependencies = JSON.stringify(uniqueDeps);
        if (old?.event === encoded && old.dependencies === encodedDependencies) return seq;
        if (old) this.stmtUpdateEvent.run(encoded, encodedDependencies, seq);
        else this.stmtInsertEvent.run(seq, key, encoded, encodedDependencies);
        const pageRow = this.writePageRow(event, uniqueDeps, encodedDependencies, byteLength);
        this.mutatedEvents = true;
        if (this.directory) this.stagedPageUpserts.set(seq, pageRow);
        if (!this.checkpointOnlyEdit) {
            this.upserts.set(seq, { type: 'event', event });
            this.removed.delete(seq);
        }
        return seq;
    }

    private stagePageTrimFrom(seq: number): void {
        if (!this.directory) return;
        for (const k of this.stagedPageUpserts.keys()) {
            if (k >= seq) this.stagedPageUpserts.delete(k);
        }
        this.stagedPageTrimFrom = this.stagedPageTrimFrom === undefined ? seq : Math.min(this.stagedPageTrimFrom, seq);
    }

    /** Remove trailing events beyond the current transcript length without rotating the source epoch. */
    trimFrom(seq: number): void {
        this.assertEditing();
        if (this.checkpointOnlyEdit) {
            const exists = this.db.prepare('SELECT 1 FROM events WHERE seq>=? LIMIT 1').get(seq);
            if (!exists) return;
        } else {
            const rows = this.db.prepare('SELECT seq FROM events WHERE seq>=? ORDER BY seq').all(seq);
            if (!rows.length) return;
            for (const row of rows) { const id = Number(row.seq); this.removed.add(id); this.upserts.delete(id); }
        }
        this.mutatedEvents = true;
        this.stagePageTrimFrom(seq);
        this.db.prepare('DELETE FROM events WHERE seq>=?').run(seq);
    }

    /** An authoritative history rewrite revokes cursors and in-flight older reads. */
    removeFrom(seq: number): void {
        this.assertEditing();
        if (this.checkpointOnlyEdit) {
            const exists = this.db.prepare('SELECT 1 FROM events WHERE seq>=? LIMIT 1').get(seq);
            if (!exists) return;
        } else {
            const rows = this.db.prepare('SELECT seq FROM events WHERE seq>=? ORDER BY seq').all(seq);
            if (!rows.length) return;
            for (const row of rows) { const id = Number(row.seq); this.removed.add(id); this.upserts.delete(id); }
        }
        this.mutatedEvents = true;
        this.stagePageTrimFrom(seq);
        this.db.prepare('DELETE FROM events WHERE seq>=?').run(seq);
        const nextEpoch = randomUUID();
        this.setMeta('epoch', nextEpoch); this.epochValue = nextEpoch;
        this.db.prepare('DELETE FROM source_details').run(); this.reset = true;
    }

    read(request: SourceReadRequest, range?: BodyRange): SourcePage {
        this.lifetime.signal.throwIfAborted();
        if (this.editing) return this.readSnapshot(request, range);
        this.db.exec('BEGIN');
        try {
            const page = this.readSnapshot(request, range);
            this.db.exec('COMMIT');
            return page;
        } catch (error) { this.rollback(); throw error; }
    }

    private readSnapshot(request: SourceReadRequest, range?: BodyRange): SourcePage {
        const session = this.session, epoch = this.epochValue;
        if (request.sessionId !== session.id) throw new SourceError('INVALID_REQUEST', 'A history request belongs to another source.');
        if (request.epoch !== undefined && request.epoch !== epoch) throw new SourceError('STALE_VERSION', 'The source replaced this history cursor.');
        const limit = request.limit ?? 160;
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) throw new SourceError('INVALID_REQUEST', 'History page limit must be between 1 and 500.');
        if (range && (!Number.isSafeInteger(range.from) || !Number.isSafeInteger(range.through))) throw new SourceError('INVALID_REQUEST', 'Invalid source-native page bounds.');
        const version = this.versionValue, directory = this.pagingIndex(version);
        const { seqs, ...bounds } = directory.select(request, range);
        const entries = seqs.map(seq => ({ type: 'event' as const, event: JSON.parse(String(this.stmtSelectEventBySeq.get(seq)!.event)) as SessionEvent }));
        return { session, epoch, version, entries, ...bounds, turns: directory.turns.map(turn => ({ ...turn })) };
    }

    async *changes(request: SourceChangesRequest, signal?: AbortSignal): AsyncIterable<SourceChanges> {
        const lifetime = AbortSignal.any([this.lifetime.signal, ...(signal ? [signal] : [])]);
        if (request.sessionId !== this.sessionValue.id) throw new SourceError('INVALID_REQUEST', 'A subscription belongs to another source.');
        let epoch = request.epoch, version = request.version;
        while (!lifetime.aborted) {
            const actual = this.versionValue;
            const ringFrame = epoch === this.epochValue && version < actual ? this.journalRing.get(version + 1) : undefined;
            const next = ringFrame ? undefined : this.stmtSelectNextJournal.get(version + 1);
            if (epoch !== this.epochValue || version > actual || (version < actual && !ringFrame && !next)) {
                epoch = this.epochValue; version = actual;
                yield { session: this.session, epoch, base: request.version, version, reset: true, upserts: [], removed: [] };
                continue;
            }
            if (ringFrame) {
                epoch = ringFrame.epoch; version = ringFrame.version;
                yield structuredClone(ringFrame);
                continue;
            }
            if (next) { const frame = JSON.parse(String(next.frame)) as SourceChanges; epoch = frame.epoch; version = frame.version; yield frame; continue; }
            await new Promise<void>((resolve, reject) => {
                const cleanup = (): void => { this.listeners.delete(wake); lifetime.removeEventListener('abort', stop); };
                const wake = (): void => { cleanup(); resolve(); };
                const stop = (): void => { cleanup(); reject(lifetime.reason); };
                this.listeners.add(wake); lifetime.addEventListener('abort', stop, { once: true });
                if (lifetime.aborted) stop(); else if (this.versionValue !== version || this.epochValue !== epoch) wake();
            });
        }
        lifetime.throwIfAborted();
    }
    dispose(): void {
        if (this.lifetime.signal.aborted) return;
        this.lifetime.abort(new SourceError('DISPOSED', 'The source index was closed.'));
        this.listeners.clear(); this.journalRing.clear(); this.db.close();
    }
}
