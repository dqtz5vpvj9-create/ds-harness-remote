/** Source-owned, versioned display index. No DSH execution Session is created. */
import { randomUUID } from 'node:crypto';
import { chmodSync, mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { validateSessionEventData, validateSurfaceMetadata } from '@deepseek-ai/dsh-session/surface';
import { SOURCE_EVENT_MAX_BYTES } from '../shared/native-tool-detail.ts';
import { EventPagingIndex, type PageRow, type BodyRange } from './event-paging.ts';
import { SourceError } from './errors.ts';
import type { SourceChanges, SourceChangesRequest, SourceEntry, SourcePage, SourceReadRequest, SourceSession } from './protocol.ts';

interface EventRow { seq: number; source_key: string; event: string; dependencies: string }
interface MetaRow { value: string }
export type EventInput = Omit<SessionEvent, 'seq'>;
const MAX_ENTRY_BYTES = SOURCE_EVENT_MAX_BYTES;

const JOURNAL_BYTES = 16 * 1024 * 1024;
const JOURNAL_VERSIONS = 256;

/** IDs, chronological sequence, source version and a reader's cursor are separate facts. */
export class SourceEventIndex {
    private readonly db: DatabaseSync;
    private readonly listeners = new Set<() => void>();
    private readonly lifetime = new AbortController();
    private directory?: { version: number; sparse: boolean; index: EventPagingIndex };
    private editing = false;
    private batchDepth = 0;
    private readonly upserts = new Map<number, SourceEntry>();
    private readonly removed = new Set<number>();
    private reset = false;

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
            CREATE TABLE IF NOT EXISTS journal (version INTEGER PRIMARY KEY, frame TEXT NOT NULL, bytes INTEGER NOT NULL);`);
        const prior = this.meta('session');
        if (prior && (JSON.parse(prior) as SourceSession).id !== session.id) {
            this.db.close();
            throw new SourceError('INVALID_REQUEST', 'This history index belongs to another source session.');
        }
        if (!prior) {
            this.db.exec('BEGIN IMMEDIATE');
            try {
                this.setMeta('session', JSON.stringify(session)); this.setMeta('epoch', randomUUID()); this.setMeta('version', '0');
                this.db.exec('COMMIT');
            } catch (error) { this.db.exec('ROLLBACK'); this.db.close(); throw error; }
        }
        this.db.exec(`CREATE TABLE IF NOT EXISTS page_rows (
            seq INTEGER PRIMARY KEY REFERENCES events(seq) ON DELETE CASCADE, kind TEXT NOT NULL, turn INTEGER,
            time REAL NOT NULL, title TEXT NOT NULL, bytes INTEGER NOT NULL, dependencies TEXT NOT NULL);
            CREATE TRIGGER IF NOT EXISTS invalidate_page_row AFTER UPDATE ON events
            BEGIN DELETE FROM page_rows WHERE seq=NEW.seq; END;`);
        // Existing indexes (including ones subsequently written by an older runtime).
        this.db.exec('BEGIN IMMEDIATE');
        try {
            const missing = this.db.prepare('SELECT seq,event,dependencies FROM events WHERE seq NOT IN (SELECT seq FROM page_rows) ORDER BY seq');
            for (const row of missing.iterate()) {
                const encoded = String(row.event);
                this.writePageRow(JSON.parse(encoded) as SessionEvent, String(row.dependencies), Buffer.byteLength(encoded));
            }
            this.db.exec('COMMIT');
        } catch (error) { this.db.exec('ROLLBACK'); this.db.close(); throw error; }
    }
    /** Persist compact navigation facts alongside each accepted event, so opening
     * or paging old windows never loads tool payloads to measure candidates. */
    private writePageRow(event: SessionEvent, dependencies: string, bytes: number): void {
        const message = event.type === 'user/message' ? event.data : event.type === 'assistant/message' ? event.data.message : undefined;
        const title = message?.content.flatMap(block => block.type === 'text' ? [block.text] : [])
            .join(' ').replace(/\s+/gu, ' ').trim().slice(0, 80).replace(/[\uD800-\uDBFF]$/, '') ?? '';
        this.db.prepare('INSERT OR REPLACE INTO page_rows VALUES(?,?,?,?,?,?,?)').run(event.seq, event.type,
            event.type === 'turn/start' ? event.data.turn : null, event.time, title, bytes, dependencies);
    }

    private pagingIndex(version: number): EventPagingIndex {
        const sparse = this.hasCached('native-source-coordinates');
        if (!this.editing && this.directory?.version === version && this.directory.sparse === sparse) return this.directory.index;
        const facts = this.db.prepare('SELECT * FROM page_rows ORDER BY seq').all();
        const index = new EventPagingIndex(facts.map(row => ({
            seq: Number(row.seq), kind: String(row.kind), turn: row.turn === null ? null : Number(row.turn),
            time: Number(row.time), title: String(row.title), bytes: Number(row.bytes), deps: JSON.parse(String(row.dependencies)) as number[],
        } satisfies PageRow)), sparse);
        if (!this.editing) this.directory = { version, sparse, index };
        return index;
    }
    private meta(key: string): string | undefined { return (this.db.prepare('SELECT value FROM metadata WHERE key=?').get(key) as MetaRow | undefined)?.value; }
    private setMeta(key: string, value: string): void { this.db.prepare('INSERT INTO metadata VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE metadata.value<>excluded.value').run(key, value); }
    get epoch(): string { return this.meta('epoch')!; }
    get version(): number { return Number(this.meta('version')); }
    get session(): SourceSession { return JSON.parse(this.meta('session')!) as SourceSession; }
    get count(): number { return Number(this.db.prepare('SELECT COUNT(*) AS n FROM events').get()!.n); }
    hasCached(key: string): boolean { return this.db.prepare('SELECT 1 FROM native_cache WHERE key=?').get(key) !== undefined; }
    cached<T>(key: string): T | undefined {
        const row = this.db.prepare('SELECT value FROM native_cache WHERE key=?').get(key) as MetaRow | undefined;
        return row ? JSON.parse(row.value) as T : undefined;
    }
    cache(key: string, value: unknown): void {
        this.assertEditing();
        this.db.prepare('INSERT INTO native_cache VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE native_cache.value<>excluded.value').run(key, JSON.stringify(value));
    }
    forget(prefix: string): void {
        this.assertEditing();
        this.db.prepare('DELETE FROM native_cache WHERE substr(key,1,?)=?').run(prefix.length, prefix);
    }
    /** Allocate once in source chronology; never an offset selected by a browser page. */
    coordinate(kind: string, parent: string, nativeKey: string, nativeOrdinal?: number): number {
        this.assertEditing();
        const row = this.db.prepare('SELECT ordinal FROM coordinates WHERE kind=? AND parent=? AND native_key=?').get(kind, parent, nativeKey);
        if (row) return Number(row.ordinal);
        const next = nativeOrdinal ?? Number(this.db.prepare('SELECT COALESCE(MAX(ordinal),0)+1 AS n FROM coordinates WHERE kind=? AND parent=?').get(kind, parent)!.n);
        this.db.prepare('INSERT INTO coordinates VALUES (?,?,?,?)').run(kind, parent, nativeKey, next);
        return next;
    }
    sequence(key: string): number | undefined {
        const row = this.db.prepare('SELECT seq FROM events WHERE source_key=?').get(key);
        return row ? Number(row.seq) : undefined;
    }
    entry(key: string): SourceEntry | undefined {
        const row = this.db.prepare('SELECT event FROM events WHERE source_key=?').get(key);
        return row ? { type: 'event', event: JSON.parse(String(row.event)) as SessionEvent } : undefined;
    }
    /** Recover accepted event body fingerprints from SQLite without duplicating a monolithic JSON snapshot. */
    storedEventBodies(): string[] {
        const rows = this.db.prepare('SELECT seq, event FROM events ORDER BY seq').all() as Array<{ seq: number; event: string }>;
        return rows.map(row => {
            const encoded = String(row.event), suffix = `,"seq":${row.seq}}`;
            if (encoded.endsWith(suffix)) return `${encoded.slice(0, -suffix.length)}}`;
            const { seq: _seq, ...rest } = JSON.parse(encoded) as Record<string, unknown>;
            return JSON.stringify(rest);
        });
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
    private assertEditing(): void { if (!this.editing) throw new Error('Source index changes require an atomic edit'); }

    /** Group synchronous projector edits into one durable page publication.
     * Native IO must finish before entering this transaction. */
    batch(session: SourceSession, update: () => void): void {
        this.edit(session, () => {
            this.batchDepth++;
            try { update(); } finally { this.batchDepth--; }
        });
    }

    /** Atomically publish one accepted source revision, including metadata and the replay journal. */
    edit(session: SourceSession, update: () => void): void {
        this.lifetime.signal.throwIfAborted();
        if (session.id !== this.session.id) throw new SourceError('INVALID_REQUEST', 'Source metadata crossed session scope.');
        if (this.editing) {
            if (this.batchDepth === 0) throw new Error('Source index edits cannot nest');
            update(); return;
        }
        this.db.exec('BEGIN IMMEDIATE'); this.editing = true; this.reset = false;
        this.upserts.clear(); this.removed.clear();
        let published = false;
        try {
            const base = this.version, before = this.meta('session'), next = JSON.stringify(session);
            update();
            this.setMeta('session', next);
            if (before !== next || this.upserts.size || this.removed.size || this.reset) {
                const version = base + 1;
                const frame: SourceChanges = { session, epoch: this.epoch, base, version, reset: this.reset,
                    upserts: [...this.upserts.values()].sort((a, b) => a.event.seq - b.event.seq), removed: [...this.removed].sort((a, b) => a - b) };
                const serialized = JSON.stringify(frame);
                this.setMeta('version', String(version));
                this.db.prepare('INSERT INTO journal VALUES (?,?,?)').run(version, serialized, Buffer.byteLength(serialized));
                this.db.prepare('DELETE FROM journal WHERE version<=?').run(version - JOURNAL_VERSIONS);
                let bytes = Number(this.db.prepare('SELECT COALESCE(SUM(bytes),0) AS n FROM journal').get()!.n);
                for (const row of this.db.prepare('SELECT version,bytes FROM journal ORDER BY version').all()) {
                    if (bytes <= JOURNAL_BYTES) break;
                    // Even an oversized revision has a latest checkpoint. A fallen-behind reader explicitly recovers.
                    this.db.prepare('DELETE FROM journal WHERE version=?').run(row.version!);
                    bytes -= Number(row.bytes);
                }
                published = true;
            }
            this.db.exec('COMMIT');
        } catch (error) { this.db.exec('ROLLBACK'); throw error; }
        finally { this.editing = false; this.upserts.clear(); this.removed.clear(); }
        if (published) for (const listener of [...this.listeners]) listener();
    }

    put(key: string, input: EventInput, dependencyKeys: readonly string[] = [], nativeSequence?: number): number {
        this.assertEditing();
        const old = this.db.prepare('SELECT seq,event,dependencies FROM events WHERE source_key=?').get(key) as EventRow | undefined;
        const seq = old?.seq ?? nativeSequence ?? Number(this.db.prepare('SELECT COALESCE(MAX(seq),0)+1 AS n FROM sqlite_sequence WHERE name=\'events\'').get()?.n ?? 1);
        // Validate against the pinned public DSH vocabulary at the source boundary.
        const event = { ...input, seq: SessionSeq(seq) } as SessionEvent;
        validateSessionEventData(event, 'HHPI source event'); validateSurfaceMetadata(event);
        const encoded = JSON.stringify(event);
        if (Buffer.byteLength(encoded) > MAX_ENTRY_BYTES) throw new SourceError('CAPACITY_EXCEEDED', 'A source event exceeds the 4 MiB display limit. Existing history is unchanged.');
        const dependencies = dependencyKeys.map(dependency => {
            const value = this.sequence(dependency);
            if (value === undefined || value >= seq) throw new SourceError('INVALID_REQUEST', 'A source dependency must precede its content.');
            return value;
        });
        const encodedDependencies = JSON.stringify([...new Set(dependencies)]);
        if (old?.event === encoded && old.dependencies === encodedDependencies) return seq;
        if (old) this.db.prepare('UPDATE events SET event=?,dependencies=? WHERE seq=?').run(encoded, encodedDependencies, seq);
        else this.db.prepare('INSERT INTO events(seq,source_key,event,dependencies) VALUES (?,?,?,?)').run(seq, key, encoded, encodedDependencies);
        this.writePageRow(event, encodedDependencies, Buffer.byteLength(encoded));
        this.upserts.set(seq, { type: 'event', event }); this.removed.delete(seq);
        return seq;
    }

    /** Remove trailing events beyond the current transcript length without rotating the source epoch. */
    trimFrom(seq: number): void {
        this.assertEditing();
        const rows = this.db.prepare('SELECT seq FROM events WHERE seq>=? ORDER BY seq').all(seq);
        if (!rows.length) return;
        for (const row of rows) { const id = Number(row.seq); this.removed.add(id); this.upserts.delete(id); }
        this.db.prepare('DELETE FROM events WHERE seq>=?').run(seq);
    }

    /** An authoritative history rewrite revokes cursors and in-flight older reads. */
    removeFrom(seq: number): void {
        this.assertEditing();
        const rows = this.db.prepare('SELECT seq FROM events WHERE seq>=? ORDER BY seq').all(seq);
        if (!rows.length) return;
        for (const row of rows) { const id = Number(row.seq); this.removed.add(id); this.upserts.delete(id); }
        this.db.prepare('DELETE FROM events WHERE seq>=?').run(seq);
        this.setMeta('epoch', randomUUID()); this.db.prepare('DELETE FROM source_details').run(); this.reset = true;
    }

    read(request: SourceReadRequest, range?: BodyRange): SourcePage {
        this.lifetime.signal.throwIfAborted();
        if (this.editing) return this.readSnapshot(request, range);
        this.db.exec('BEGIN');
        try {
            const page = this.readSnapshot(request, range);
            this.db.exec('COMMIT');
            return page;
        } catch (error) { this.db.exec('ROLLBACK'); throw error; }
    }

    private readSnapshot(request: SourceReadRequest, range?: BodyRange): SourcePage {
        const session = this.session, epoch = this.epoch;
        if (request.sessionId !== session.id) throw new SourceError('INVALID_REQUEST', 'A history request belongs to another source.');
        if (request.epoch !== undefined && request.epoch !== epoch) throw new SourceError('STALE_VERSION', 'The source replaced this history cursor.');
        const limit = request.limit ?? 160;
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > 500) throw new SourceError('INVALID_REQUEST', 'History page limit must be between 1 and 500.');
        if (range && (!Number.isSafeInteger(range.from) || !Number.isSafeInteger(range.through))) throw new SourceError('INVALID_REQUEST', 'Invalid source-native page bounds.');
        const version = this.version, directory = this.pagingIndex(version);
        const { seqs, ...bounds } = directory.select(request, range);
        const payload = this.db.prepare('SELECT event FROM events WHERE seq=?');
        const entries = seqs.map(seq => ({ type: 'event' as const, event: JSON.parse(String(payload.get(seq)!.event)) as SessionEvent }));
        return { session, epoch, version, entries, ...bounds, turns: directory.turns.map(turn => ({ ...turn })) };
    }

    async *changes(request: SourceChangesRequest, signal?: AbortSignal): AsyncIterable<SourceChanges> {
        const lifetime = AbortSignal.any([this.lifetime.signal, ...(signal ? [signal] : [])]);
        if (request.sessionId !== this.session.id) throw new SourceError('INVALID_REQUEST', 'A subscription belongs to another source.');
        let epoch = request.epoch, version = request.version;
        while (!lifetime.aborted) {
            const actual = this.version;
            const next = this.db.prepare('SELECT frame FROM journal WHERE version=?').get(version + 1);
            if (epoch !== this.epoch || version > actual || version < actual && !next) {
                epoch = this.epoch; version = actual;
                yield { session: this.session, epoch, base: request.version, version, reset: true, upserts: [], removed: [] };
                continue;
            }
            if (next) { const frame = JSON.parse(String(next.frame)) as SourceChanges; epoch = frame.epoch; version = frame.version; yield frame; continue; }
            await new Promise<void>((resolve, reject) => {
                const cleanup = (): void => { this.listeners.delete(wake); lifetime.removeEventListener('abort', stop); };
                const wake = (): void => { cleanup(); resolve(); };
                const stop = (): void => { cleanup(); reject(lifetime.reason); };
                this.listeners.add(wake); lifetime.addEventListener('abort', stop, { once: true });
                if (lifetime.aborted) stop(); else if (this.version !== version || this.epoch !== epoch) wake();
            });
        }
        lifetime.throwIfAborted();
    }
    dispose(): void {
        if (this.lifetime.signal.aborted) return;
        this.lifetime.abort(new SourceError('DISPOSED', 'The source index was closed.'));
        this.listeners.clear(); this.db.close();
    }
}
