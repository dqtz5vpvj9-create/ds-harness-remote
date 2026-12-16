/** Native sparse metadata queries, adapted from HAPI nativeHistoryMetadata.ts (AGPL-3.0-only).
 * Source: hapi commit 55166cf8d87814ccfb383b538a8e8c55283bed81.
 * This file runs unchanged on the native machine; selected item bodies may be returned within a per-page byte budget. */
import { DatabaseSync } from 'node:sqlite';
import { globSync, readdirSync, statSync, opendirSync } from 'node:fs';
import { readRolloutHeader, resolveRolloutPath } from './codex-rollout.mjs';
import { basename, join } from 'node:path';
export class NativeMetadataUnavailable extends Error {
    retryable = true;
    constructor() { super('Native Codex history metadata is unavailable or not yet synchronized; retry the history read'); }
}
/** Distinct from an existing, unreadable or corrupt sparse index. Only a
 * source-confirmed, unmaterialized native thread may accept this absence. */
export class NativeMetadataIndexMissing extends NativeMetadataUnavailable {}

/** Private, bounded proof for already-unloaded catalog candidates. No bodies,
 * recursive home scan, or missing database is interpreted as an empty thread. */
export function readNativeLifecycles({ home, candidates }) {
    if (typeof home !== 'string' || !Array.isArray(candidates) || candidates.length > 32) throw new Error('Invalid lifecycle request');
    let db;
    try {
        db = new DatabaseSync(join(home, 'state_5.sqlite'), { readOnly: true });
        db.exec('PRAGMA busy_timeout = 5000');
        const query = db.prepare('SELECT id FROM threads WHERE id = ?');
        const eligible = new Map(), folders = new Set([join(home, 'archived_sessions')]);
        for (const candidate of candidates) {
            const { threadId, createdAt } = candidate;
            if (typeof threadId !== 'string' || !/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(threadId)
                || !Number.isSafeInteger(createdAt) || Math.abs(parseInt(threadId.replaceAll('-', '').slice(0, 12), 16) - createdAt * 1000) > 60_000) continue;
            if (query.get(threadId)) continue;
            eligible.set(threadId.toLowerCase(), threadId);
            // The native v7 creation clock bounds its dated rollout directory.
            // Include adjacent UTC days; unfamiliar layouts remain unknown.
            for (const offset of [-86400, 0, 86400]) {
                const day = new Date((createdAt + offset) * 1000).toISOString().slice(0, 10).split('-');
                folders.add(join(home, 'sessions', ...day));
            }
        }
        if (!eligible.size || folders.size > 16) return { absent: [] };
        let seen = 0;
        for (const path of folders) {
            let folder;
            try { folder = opendirSync(path); }
            catch (error) { if (error.code === 'ENOENT') continue; throw error; }
            try {
                let entry;
                while ((entry = folder.readSync())) {
                    if (++seen > 20_000 || entry.isDirectory() || entry.isSymbolicLink()) return { absent: [] };
                    for (const [id] of eligible) if (entry.name.toLowerCase().includes(id)) eligible.delete(id);
                }
            } finally { folder.closeSync(); }
        }
        // A concurrent first input may have persisted while directories were read.
        return { absent: [...eligible.values()].filter(id => !query.get(id)) };
    } catch { return { absent: [] }; }
    finally { db?.close(); }
}
const persistentDbPool = new Map();
const PERSISTENT_SERVE_MODE = typeof process !== 'undefined' && Array.isArray(process.argv) && process.argv.includes('--serve');

/** Read-only sparse index. Body lookups are limited to selected items.
 * In `--serve` mode, keeps a persistent read-only connection + O(1) prepared statement cache per home. */
export function openNativeMetadata(home) {
    const path = join(home, 'thread_history_1.sqlite');
    const st = statSync(path, { throwIfNoEntry: false });
    if (st === undefined) {
        const stale = persistentDbPool.get(home);
        if (stale) { persistentDbPool.delete(home); try { stale.raw.close(); } catch {} }
        throw new NativeMetadataIndexMissing();
    }
    if (PERSISTENT_SERVE_MODE) {
        const fileId = `${st.dev}:${st.ino}:${st.birthtimeMs}`;
        let pooled = persistentDbPool.get(home);
        if (pooled && pooled.fileId !== fileId) {
            persistentDbPool.delete(home);
            try { pooled.raw.close(); } catch {}
            pooled = undefined;
        }
        if (!pooled) {
            const database = new DatabaseSync(path, { readOnly: true });
            database.exec('PRAGMA busy_timeout = 5000; PRAGMA cache_size = -65536; PRAGMA temp_store = MEMORY');
            const stmts = new Map();
            const query = sql => {
                if (sql === 'BEGIN') pooled.inTx = true;
                else if (sql === 'COMMIT' || sql === 'ROLLBACK') pooled.inTx = false;
                let stmt = stmts.get(sql);
                if (!stmt) {
                    stmt = database.prepare(sql);
                    if (stmts.size >= 256) stmts.delete(stmts.keys().next().value);
                    stmts.set(sql, stmt);
                }
                return stmt;
            };
            const resetTx = () => {
                if (pooled.inTx) {
                    pooled.inTx = false;
                    try { database.exec('ROLLBACK'); } catch {}
                }
            };
            pooled = { raw: database, fileId, inTx: false, handle: { home, query, close: resetTx } };
            if (persistentDbPool.size >= 8) {
                const oldestKey = persistentDbPool.keys().next().value;
                const oldest = persistentDbPool.get(oldestKey);
                persistentDbPool.delete(oldestKey);
                try { oldest?.raw.close(); } catch {}
            }
            persistentDbPool.set(home, pooled);
        }
        return pooled.handle;
    }
    const database = new DatabaseSync(path, { readOnly: true });
    database.exec('PRAGMA busy_timeout = 5000');
    const stmts = new Map();
    return {
        home,
        query: sql => {
            let stmt = stmts.get(sql);
            if (!stmt) { stmt = database.prepare(sql); stmts.set(sql, stmt); }
            return stmt;
        },
        close: () => database.close(),
    };
}
const TURN_COLUMNS = 'turn_id, status, started_at, completed_at, rollout_ordinal, rollout_end_ordinal';
const ITEM_COLUMNS = 'turn_id, item_id, rollout_ordinal, created_at_ms, started_at_ms, completed_at_ms, updated_at_ordinal';
/** Native execution replacement retains the public thread ID but stores the
 * current rollout projection under the execution suffix in its official path. */
export function nativeMetadataThreadId(threadId, rolloutPath) {
    const suffix = rolloutPath && basename(rolloutPath).match(/_([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.jsonl(?:\.zst)?$/i);
    return suffix ? suffix[1] : threadId;
}
const headerCache = new Map();
const generationsCache = new Map();
const turnDirectoryCache = new Map();
const turnDirectoryGenCache = new Map();
const turnDirectoryHeadPrefixCache = new Map();
function cacheBounded(cache, key, value, limit) {
    cache.set(key, value);
    if (cache.size > limit) cache.delete(cache.keys().next().value);
}
async function sessionHeader(path, threadId, options) {
    options?.signal?.throwIfAborted();
    const { mtimeMs, size } = statSync(path);
    const key = JSON.stringify([path, mtimeMs, size, Boolean(options?.allowLegacy)]);
    let cached = headerCache.get(key);
    if (!cached) {
        const raw = await readRolloutHeader(path, options);
        const metadata = JSON.parse(raw);
        if (options?.allowLegacy && metadata.ordinal == null) metadata.ordinal = 0;
        if (metadata.type !== 'session_meta' || !Number.isSafeInteger(metadata.ordinal) || metadata.payload?.id !== threadId)
            throw new NativeMetadataUnavailable();
        cached = { metadata, bytes: Buffer.byteLength(raw) };
        cacheBounded(headerCache, key, cached, 512);
    }
    if (cached.metadata.payload?.id !== threadId || cached.bytes > (options?.maxBytes ?? Infinity)) throw new NativeMetadataUnavailable();
    return cached.metadata;
}
const rolloutScanCache = new Map();
function safeReadEntries(dir) {
    try { return readdirSync(dir, { withFileTypes: true }); }
    catch (error) { if (error?.code === 'ENOENT' || error?.code === 'ENOTDIR') return []; throw error; }
}
function scanHomeRollouts(home) {
    const files = [];
    const pushRollout = (dir, name) => {
        if (!name.startsWith('rollout-')) return;
        const zst = name.endsWith('.jsonl.zst');
        if (!zst && !name.endsWith('.jsonl')) return;
        files.push({ logical: join(dir, zst ? name.slice(0, -4) : name), stem: zst ? name.slice(0, -10) : name.slice(0, -6) });
    };
    const sessionsRoot = join(home, 'sessions');
    for (const year of safeReadEntries(sessionsRoot)) {
        if (!year.isDirectory()) continue;
        const yearPath = join(sessionsRoot, year.name);
        for (const month of safeReadEntries(yearPath)) {
            if (!month.isDirectory()) continue;
            const monthPath = join(yearPath, month.name);
            for (const day of safeReadEntries(monthPath)) {
                if (!day.isDirectory()) continue;
                const dayPath = join(monthPath, day.name);
                for (const entry of safeReadEntries(dayPath)) {
                    if (!entry.isDirectory()) pushRollout(dayPath, entry.name);
                }
            }
        }
    }
    const walkArchive = (dir, depth) => {
        if (depth > 8) return;
        for (const entry of safeReadEntries(dir)) {
            if (entry.isDirectory()) walkArchive(join(dir, entry.name), depth + 1);
            else pushRollout(dir, entry.name);
        }
    };
    walkArchive(join(home, 'archived_sessions'), 0);
    return files;
}
function findRolloutLogicalPaths(home, id) {
    const now = Date.now(), needle = `-${id}`;
    let cached = rolloutScanCache.get(home);
    if (!cached || now - cached.at > 15_000) {
        const files = scanHomeRollouts(home);
        if (files.length >= 32) {
            rolloutScanCache.delete(home);
            rolloutScanCache.set(home, cached = { at: now, files });
            if (rolloutScanCache.size > 8) rolloutScanCache.delete(rolloutScanCache.keys().next().value);
        } else {
            rolloutScanCache.delete(home);
            cached = { at: now, files };
        }
    }
    const match = list => {
        const out = new Set();
        for (const item of list) if (item.stem.indexOf(needle, 8) >= 0) out.add(item.logical);
        return out;
    };
    let result = match(cached.files);
    if (!result.size && now > cached.at) {
        const files = scanHomeRollouts(home);
        if (files.length >= 32) rolloutScanCache.set(home, { at: now, files });
        result = match(files);
    }
    return result;
}
/** Session headers define replacement cutovers and inherited fork ranges.
 * Read only these headers, never transcript lines or SQLite item bodies. */
export async function nativeMetadataGenerations(home, threadId, options = {}) {
    const canCacheGen = PERSISTENT_SERVE_MODE && !options.allowLegacy && options.maxBytes === undefined;
    const genKey = canCacheGen ? `${home}\0${threadId}` : undefined;
    if (genKey) {
        const hit = generationsCache.get(genKey);
        if (hit && Date.now() - hit.at <= 2_000) {
            options.signal?.throwIfAborted();
            return { ids: [...hit.ids], cutovers: new Map(hit.cutovers), paths: new Map(hit.paths) };
        }
    }
    const ids = [];
    const cutovers = new Map();
    const paths = new Map();
    const ancestry = new Set();
    const visit = async (id, inheritedCutoff) => {
        options.signal?.throwIfAborted();
        if (ancestry.has(id))
            throw new NativeMetadataUnavailable();
        if (ancestry.size >= 128) throw new NativeMetadataUnavailable();
        ancestry.add(id);
        const logicalPaths = findRolloutLogicalPaths(home, id);
        if (logicalPaths.size > 128) throw new NativeMetadataUnavailable();
        const headers = [];
        for (const path of [...logicalPaths].sort((a, b) => basename(a).localeCompare(basename(b)) || a.localeCompare(b))) {
            const actual = resolveRolloutPath(path) ?? path;
            const generationId = nativeMetadataThreadId(id, actual);
            headers.push({ id: generationId, header: await sessionHeader(actual, id, options) });
            paths.set(generationId, actual);
        }
        headers.sort((a, b) => (a.id === id ? 0 : 1) - (b.id === id ? 0 : 1) || a.header.ordinal - b.header.ordinal);
        // A revert creates a replacement execution header with the reduced
        // inherited cutoff. The original fork header describes its old branch;
        // using it would expose parent items the native API no longer accepts.
        const parent = headers.at(-1)?.header.payload;
        // Older forks copied their inherited history into the child's rollout.
        // Only sparse forks with an explicit cutoff read the parent index; a
        // legacy fork must use its own index to avoid adding the parent's later branch.
        if (parent?.forked_from_id && parent.forked_from_ordinal_exclusive != null) {
            if (!Number.isSafeInteger(parent.forked_from_ordinal_exclusive))
                throw new NativeMetadataUnavailable();
            await visit(parent.forked_from_id, inheritedCutoff === undefined ? parent.forked_from_ordinal_exclusive : Math.min(parent.forked_from_ordinal_exclusive, inheritedCutoff));
        }
        const generations = [{ id, ordinal: 0 }, ...headers.filter(value => value.id !== id).map(value => ({ id: value.id, ordinal: value.header.ordinal }))];
        for (const [index, generation] of generations.entries()) {
            if (inheritedCutoff !== undefined && generation.ordinal >= inheritedCutoff)
                break;
            const next = generations[index + 1]?.ordinal;
            const cutoff = next === undefined ? inheritedCutoff : inheritedCutoff === undefined ? next : Math.min(next, inheritedCutoff);
            ids.push(generation.id);
            if (cutoff !== undefined)
                cutovers.set(generation.id, cutoff);
        }
        ancestry.delete(id);
    };
    await visit(threadId);
    if (genKey) {
        cacheBounded(generationsCache, genKey, { at: Date.now(), ids: [...ids], cutovers: new Map(cutovers), paths: new Map(paths) }, 128);
    }
    return { ids, cutovers, paths };
}
export async function nativeMetadataThreadIds(home, threadId) {
    return (await nativeMetadataGenerations(home, threadId)).ids;
}
export async function nativeMetadataCutovers(home, threadId) {
    return (await nativeMetadataGenerations(home, threadId)).cutovers;
}
// A sparse fork can close a turn with a single terminal record. It owns
// the outcome, but the retained parent header still owns the start.
function terminalMarker(row) {
    return row.rollout_ordinal != null && row.rollout_ordinal === row.rollout_end_ordinal;
}
export class NativeHistoryMetadata {
    database;
    threadId;
    generations = [];
    interruptedWithoutEnd = new Set();
    /** The native API marks stale open turns interrupted without writing an end
     * event. Preserve that status without inventing a timestamp or ordinal. */
    setInterruptedWithoutEnd(turnIds) { this.interruptedWithoutEnd = turnIds; }
    get coordinates() { return this.generations.map(generation => `${generation.id}:${generation.offset}:${generation.cutoff ?? 'head'}`).join('|'); }
    get hasItemJson() {
        return this._hasItemJson ??= this.database.query("SELECT 1 FROM pragma_table_info('thread_items') WHERE name = 'item_json'").get() != null;
    }
    constructor(database, threadId, aliases = [threadId], cutovers = new Map()) {
        this.database = database;
        this.threadId = threadId;
        let offset = 0;
        for (const id of aliases) {
            const generation = { id, offset, cutoff: cutovers.get(id) };
            this.generations.push(generation);
            const max = database.query(`SELECT MAX(value) AS ordinal FROM (
                SELECT MAX(rollout_ordinal) AS value FROM thread_items WHERE thread_id = ? ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`}
                UNION ALL SELECT MAX(rollout_end_ordinal) FROM thread_turns WHERE thread_id = ? ${generation.cutoff === undefined ? '' : `AND rollout_end_ordinal < ${generation.cutoff}`}
                UNION ALL SELECT MAX(rollout_ordinal) FROM thread_turns WHERE thread_id = ? ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`})`)
                .get(id, id, id);
            offset += (max.ordinal ?? 0) + 1;
        }
    }
    /** A newly created paginated thread is visible in state_5.sqlite before it
     * has a rollout file or sparse-history rows. That is a valid empty history. */
    isEmpty() {
        return this.generations.every(generation => {
            const row = this.database.query(`SELECT 1 AS present FROM thread_items WHERE thread_id = ?
                UNION ALL SELECT 1 FROM thread_turns WHERE thread_id = ? LIMIT 1`).get(generation.id, generation.id);
            return row == null;
        });
    }
    latest(table, key, values) {
        for (const generation of [...this.generations].reverse()) {
            const row = this.database.query(`SELECT ${table === 'thread_items' ? ITEM_COLUMNS : TURN_COLUMNS}
                FROM ${table} WHERE thread_id = ? AND ${key} ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`}`).get(generation.id, ...values);
            if (row)
                return this.shift(row, generation.offset);
        }
        return undefined;
    }
    shift(row, offset) {
        return { ...row, rollout_ordinal: row.rollout_ordinal + offset,
            ...('rollout_end_ordinal' in row ? { rollout_end_ordinal: row.rollout_end_ordinal == null ? null : row.rollout_end_ordinal + offset } : {}) };
    }
    positionAt(ordinal) {
        for (const generation of [...this.generations].reverse()) {
            if (ordinal < generation.offset)
                continue;
            const row = this.database.query(`SELECT started_at, completed_at FROM thread_turns WHERE thread_id = ?
                AND rollout_ordinal <= ? ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`} ORDER BY rollout_ordinal DESC LIMIT 1`).get(generation.id, ordinal - generation.offset);
            if (row && (row.started_at != null || row.completed_at != null))
                return (row.started_at ?? row.completed_at) * 1000;
        }
        throw new NativeMetadataUnavailable();
    }
    turn(turnId) {
        let row = this.latest('thread_turns', 'turn_id = ?', [turnId]);
        if (row && this.generations.length > 1 && terminalMarker(row)) {
            const start = this.latest('thread_turns',
                'turn_id = ? AND rollout_ordinal IS NOT rollout_end_ordinal', [turnId]);
            if (start) row = { ...row, rollout_ordinal: start.rollout_ordinal, started_at: start.started_at ?? row.started_at };
        }
        if (!row || !['inProgress', 'completed', 'interrupted', 'failed'].includes(row.status)
            || (row.started_at == null && row.completed_at == null) || !Number.isSafeInteger(row.rollout_ordinal)
            || (row.status !== 'inProgress' && !Number.isSafeInteger(row.rollout_end_ordinal)))
            throw new NativeMetadataUnavailable();
        return this.interruptedWithoutEnd.has(turnId) && row.status === 'inProgress'
            && row.completed_at === null && row.rollout_end_ordinal === null
            ? { ...row, status: 'interrupted' } : row;
    }
    /** Error metadata is read only for the failed turn currently being paged. */
    failure(turnId) {
        for (const generation of [...this.generations].reverse()) {
            const row = this.database.query(`SELECT error_json FROM thread_turns WHERE thread_id = ? AND turn_id = ?
                ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`}`)
                .get(generation.id, turnId);
            if (row)
                return row.error_json == null ? null : JSON.parse(row.error_json);
        }
        throw new NativeMetadataUnavailable();
    }
    item(turnId, itemId) {
        const row = this.latest('thread_items', 'turn_id = ? AND item_id = ?', [turnId, itemId]);
        if (!row || !Number.isSafeInteger(row.rollout_ordinal))
            throw new NativeMetadataUnavailable();
        return row;
    }
    /** One turn-prefix lookup per native generation; never enumerate thread bodies or earlier turns. */
    firstItem(turnId) {
        const rows = [];
        for (const [generationIndex, generation] of this.generations.entries()) {
            const newer = this.generations.slice(generationIndex + 1);
            const shadow = newer.length ? `AND NOT EXISTS (SELECT 1 FROM thread_items newer WHERE (${newer.map(value => `(newer.thread_id = ? ${value.cutoff === undefined ? '' : `AND newer.rollout_ordinal < ${value.cutoff}`})`).join(' OR ')}) AND newer.turn_id = thread_items.turn_id AND newer.item_id = thread_items.item_id)` : '';
            const row = this.database.query(`SELECT ${ITEM_COLUMNS} FROM thread_items WHERE thread_id = ? AND turn_id = ?
                ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`} ${shadow} ORDER BY rollout_ordinal ASC LIMIT 1`)
                .get(generation.id, turnId, ...newer.map(value => value.id));
            if (row) rows.push(this.shift(row, generation.offset));
        }
        return rows.sort((a, b) => a.rollout_ordinal - b.rollout_ordinal)[0];
    }
    /** Aggregate only indexed coordinates. Item revisions in later generations
     * shadow the same native item, while distinct inherited items still count. */
    turnDirectory(maxTurns = 1000) {
        const head = this.generations.at(-1).id;
        const itemsStamp = this.database.query(`SELECT COUNT(*) AS count, MAX(rollout_ordinal) AS ordinal,
            MAX(updated_at_ordinal) AS revision FROM thread_items WHERE thread_id = ?`).get(head);
        const turnsStamp = this.database.query(`SELECT COUNT(*) AS count, MAX(rollout_ordinal) AS ordinal,
            COALESCE(MAX(rollout_end_ordinal), -1) AS end FROM thread_turns WHERE thread_id = ?`).get(head);
        const headStamp = JSON.stringify([itemsStamp, turnsStamp, this.hasItemJson, [...this.interruptedWithoutEnd].sort()]);
        const key = `${this.database.home}\0${this.coordinates}\0${maxTurns}\0${headStamp}`;
        const cached = turnDirectoryCache.get(key);
        if (cached) return cached.map(turn => ({ ...turn }));
        const turns = new Map();
        const hasItemJson = this.hasItemJson;
        const latestHeadTurn = this.database.query(`SELECT turn_id, rollout_ordinal FROM thread_turns WHERE thread_id = ? ORDER BY rollout_ordinal DESC LIMIT 1`).get(head);
        const activeHeadTurnId = latestHeadTurn?.turn_id;
        for (const [i, generation] of this.generations.entries()) {
            const newer = this.generations.slice(i + 1);
            const genCacheKey = generation.cutoff !== undefined
                ? `${this.database.home}\0${generation.id}\0${generation.cutoff}\0${newer.map(g => `${g.id}:${g.cutoff ?? 'h'}`).join('|')}\0${hasItemJson}`
                : undefined;
            let cachedGen = genCacheKey ? turnDirectoryGenCache.get(genCacheKey) : undefined;
            if (cachedGen && activeHeadTurnId && cachedGen.turnIds.has(activeHeadTurnId)) {
                cachedGen = undefined;
            }
            let rows = cachedGen?.rows;
            if (!rows && generation.cutoff === undefined && newer.length === 0 && activeHeadTurnId) {
                const priorItemsStamp = this.database.query(`SELECT COUNT(*) AS c, COALESCE(MAX(updated_at_ordinal), -1) AS rev FROM thread_items WHERE thread_id = ? AND turn_id != ?`).get(generation.id, activeHeadTurnId);
                const priorTurnsStamp = this.database.query(`SELECT COUNT(*) AS c, COALESCE(MAX(rollout_end_ordinal), -1) AS end FROM thread_turns WHERE thread_id = ? AND turn_id != ?`).get(generation.id, activeHeadTurnId);
                const prefixKey = `${this.database.home}\0${generation.id}\0${hasItemJson}\0${priorItemsStamp?.c}:${priorItemsStamp?.rev}:${priorTurnsStamp?.c}:${priorTurnsStamp?.end}`;
                let priorRows = turnDirectoryHeadPrefixCache.get(prefixKey);
                const titleSelect = hasItemJson
                    ? `, (SELECT substr(coalesce(json_extract(u.item_json, '$.content[0].text'), json_extract(u.item_json, '$.content[1].text'), ''), 1, 160)
                        FROM thread_items u WHERE u.thread_id = ? AND u.turn_id = items.turn_id AND u.rollout_ordinal = items.first_user AND json_valid(u.item_json) LIMIT 1) AS user_title`
                    : '';
                if (!priorRows) {
                    priorRows = this.database.query(`WITH items AS (
                        SELECT turn_id, MIN(rollout_ordinal) AS first_item,
                            MIN(CASE WHEN item_type = 'userMessage' THEN rollout_ordinal END) AS first_user,
                            MIN(CASE WHEN item_type = 'enteredReviewMode' THEN rollout_ordinal END) AS first_review,
                            SUM(item_type NOT IN ('userMessage','agentMessage','reasoning')) AS tools
                        FROM thread_items WHERE thread_id = ? AND turn_id != ? GROUP BY turn_id
                    ), headers AS (
                        SELECT turn_id, rollout_ordinal, rollout_end_ordinal, started_at, completed_at FROM thread_turns
                        WHERE thread_id = ? AND turn_id != ?
                    )
                    SELECT items.*, headers.rollout_ordinal, headers.rollout_end_ordinal, headers.started_at, headers.completed_at,
                        coalesce(items.turn_id, headers.turn_id) AS merged_turn_id${titleSelect}
                    FROM items FULL OUTER JOIN headers USING (turn_id)`)
                        .all(generation.id, activeHeadTurnId, generation.id, activeHeadTurnId, ...(hasItemJson ? [generation.id] : []));
                    cacheBounded(turnDirectoryHeadPrefixCache, prefixKey, priorRows, 64);
                }
                const tailRows = this.database.query(`WITH items AS (
                    SELECT turn_id, MIN(rollout_ordinal) AS first_item,
                        MIN(CASE WHEN item_type = 'userMessage' THEN rollout_ordinal END) AS first_user,
                        MIN(CASE WHEN item_type = 'enteredReviewMode' THEN rollout_ordinal END) AS first_review,
                        SUM(item_type NOT IN ('userMessage','agentMessage','reasoning')) AS tools
                    FROM thread_items WHERE thread_id = ? AND turn_id = ? GROUP BY turn_id
                ), headers AS (
                    SELECT turn_id, rollout_ordinal, rollout_end_ordinal, started_at, completed_at FROM thread_turns
                    WHERE thread_id = ? AND turn_id = ?
                )
                SELECT items.*, headers.rollout_ordinal, headers.rollout_end_ordinal, headers.started_at, headers.completed_at,
                    coalesce(items.turn_id, headers.turn_id) AS merged_turn_id${titleSelect}
                FROM items FULL OUTER JOIN headers USING (turn_id)`)
                    .all(generation.id, activeHeadTurnId, generation.id, activeHeadTurnId, ...(hasItemJson ? [generation.id] : []));
                rows = [...priorRows, ...tailRows];
            }
            if (!rows) {
                const visible = newer.map(g => `(n.thread_id = ? ${g.cutoff === undefined ? '' : `AND n.rollout_ordinal < ${g.cutoff}`})`).join(' OR ');
                const cutoff = generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`;
                const shadow = visible ? `AND NOT EXISTS (SELECT 1 FROM thread_items n WHERE (${visible})
                    AND n.turn_id = thread_items.turn_id AND n.item_id = thread_items.item_id)` : '';
                const titleSelect = hasItemJson
                    ? `, (SELECT substr(coalesce(json_extract(u.item_json, '$.content[0].text'), json_extract(u.item_json, '$.content[1].text'), ''), 1, 160)
                        FROM thread_items u WHERE u.thread_id = ? AND u.turn_id = items.turn_id AND u.rollout_ordinal = items.first_user AND json_valid(u.item_json) LIMIT 1) AS user_title`
                    : '';
                rows = this.database.query(`WITH items AS (
                    SELECT turn_id, MIN(rollout_ordinal) AS first_item,
                        MIN(CASE WHEN item_type = 'userMessage' THEN rollout_ordinal END) AS first_user,
                        MIN(CASE WHEN item_type = 'enteredReviewMode' THEN rollout_ordinal END) AS first_review,
                        SUM(item_type NOT IN ('userMessage','agentMessage','reasoning')) AS tools
                    FROM thread_items WHERE thread_id = ? ${cutoff} ${shadow} GROUP BY turn_id
                ), headers AS (
                    SELECT turn_id, rollout_ordinal, rollout_end_ordinal, started_at, completed_at FROM thread_turns
                    WHERE thread_id = ? ${cutoff}
                )
                SELECT items.*, headers.rollout_ordinal, headers.rollout_end_ordinal, headers.started_at, headers.completed_at,
                    coalesce(items.turn_id, headers.turn_id) AS merged_turn_id${titleSelect}
                FROM items FULL OUTER JOIN headers USING (turn_id)`)
                    .all(generation.id, ...newer.map(g => g.id), generation.id, ...(hasItemJson ? [generation.id] : []));
                if (genCacheKey) {
                    const turnIds = new Set(rows.map(r => r.merged_turn_id ?? r.turn_id));
                    const shadowedByActive = activeHeadTurnId && this.database.query(`SELECT 1 FROM thread_items WHERE thread_id = ? AND turn_id = ? LIMIT 1`).get(head, activeHeadTurnId) && turnIds.has(activeHeadTurnId);
                    if (!shadowedByActive) {
                        cacheBounded(turnDirectoryGenCache, genCacheKey, { rows, turnIds }, 256);
                    }
                }
            }
            for (const row of rows) {
                const turnId = row.merged_turn_id ?? row.turn_id;
                const turn = turns.get(turnId) ?? { tools: 0 };
                if (row.first_item != null && turn.first === undefined) {
                    turn.first = row.first_item + generation.offset;
                    turn.review = row.first_item === row.first_review;
                }
                if (row.first_user != null && turn.user === undefined) {
                    turn.user = row.first_user + generation.offset;
                    if (typeof row.user_title === 'string') turn.title = row.user_title.replace(/\s+/g, ' ').trim().slice(0, 120);
                }
                turn.tools += row.tools ?? 0;
                if (row.rollout_ordinal != null) {
                    if (!terminalMarker(row) || turn.ordinal === undefined || turn.marker) {
                        turn.ordinal = row.rollout_ordinal + generation.offset;
                        turn.started = row.started_at;
                        turn.marker = terminalMarker(row);
                    }
                    turn.end = row.rollout_end_ordinal == null || (generation.cutoff !== undefined && row.rollout_end_ordinal >= generation.cutoff)
                        ? undefined : row.rollout_end_ordinal + generation.offset;
                    turn.time = Math.round((turn.started ?? row.started_at ?? row.completed_at ?? 0) * 1000);
                }
                turns.set(turnId, turn);
            }
        }
        const directory = [];
        const chronological = [...turns.values()].sort((a, b) =>
            Math.min(a.first ?? Infinity, a.ordinal ?? Infinity) - Math.min(b.first ?? Infinity, b.ordinal ?? Infinity));
        for (const row of chronological) {
            if (directory.length >= maxTurns) break;
            if (row.first === undefined && row.end === undefined) continue;
            const derived = row.ordinal === undefined || (row.review && row.ordinal === row.end && row.first <= row.ordinal);
            const anchorSeq = row.user !== undefined ? row.user * 8 + 1 : row.first !== undefined
                ? row.first * 8 + (derived ? 2 : 1) : row.end * 8 + 7;
            directory.push({ turn: row.ordinal ?? row.first, anchorSeq, toolCount: row.tools, time: row.time ?? 0,
                ...(row.title ? { title: row.title } : {}) });
        }
        cacheBounded(turnDirectoryCache, key, directory, 64);
        return directory.map(turn => ({ ...turn }));
    }
    generationForItem(item) {
        return this.generations.findLast(g => item.rollout_ordinal >= g.offset);
    }
    predecessor(item) {
        // Scope to the selected execution; an old projection must not anchor a
        // body read into a different execution's duplicate item.
        const generation = this.generationForItem(item);
        const row = this.database.query(`SELECT ${ITEM_COLUMNS} FROM thread_items WHERE thread_id = ? AND turn_id = ?
            AND rollout_ordinal < ? ${generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`} ORDER BY rollout_ordinal DESC LIMIT 1`).get(generation.id, item.turn_id, item.rollout_ordinal - generation.offset);
        return row && this.shift(row, generation.offset);
    }
    page(table, boundary, direction, limit, userOnly = false) {
        const column = table === 'thread_items' ? 'rollout_ordinal' : 'rollout_end_ordinal';
        const rows = [];
        for (const [generationIndex, generation] of this.generations.entries()) {
            const newer = this.generations.slice(generationIndex + 1);
            const shadow = newer.length ? `AND NOT EXISTS (SELECT 1 FROM ${table} newer WHERE (${newer.map(value => `(newer.thread_id = ? ${value.cutoff === undefined ? '' : `AND newer.${column} < ${value.cutoff}`})`).join(' OR ')}) AND newer.turn_id = ${table}.turn_id ${table === 'thread_items' ? `AND newer.item_id = ${table}.item_id` : ''})` : '';
            const local = boundary - generation.offset;
            if (direction === 'desc' && local < 0)
                continue;
            const candidates = this.database.query(`SELECT ${table === 'thread_items' ? ITEM_COLUMNS : TURN_COLUMNS}
                FROM ${table} WHERE thread_id = ? AND ${column} ${direction === 'asc' ? '>=' : '<='} ?
                ${generation.cutoff === undefined ? '' : `AND ${column} < ${generation.cutoff}`} ${shadow} ${userOnly ? "AND item_type = 'userMessage'" : ''} ORDER BY ${column} ${direction} LIMIT ?`)
                .all(generation.id, local, ...newer.map(value => value.id), limit);
            for (const raw of candidates) {
                const row = this.shift(raw, generation.offset);
                rows.push(row);
            }
        }
        return rows.sort((a, b) => ((column === 'rollout_ordinal' ? a.rollout_ordinal : a.rollout_end_ordinal) - (column === 'rollout_ordinal' ? b.rollout_ordinal : b.rollout_end_ordinal)) * (direction === 'asc' ? 1 : -1)).slice(0, limit);
    }
    items(boundary, direction, limit = 33, userOnly = false) {
        return this.page('thread_items', boundary, direction, limit, userOnly);
    }
    turns(boundary, direction, limit = 33) {
        return this.page('thread_turns', boundary, direction, limit);
    }
}

/** Bounded keyset lookup in source-native order. Cursors are native ordinals. */
export async function readNativeMetadata(request) {
    const { home, threadId, before, after, around, limit = 160, userOnly = false, position, unmaterialized } = request;
    if (typeof home !== 'string' || typeof threadId !== 'string' || !threadId || threadId.includes('\0')
        || !Number.isSafeInteger(limit) || limit < 1 || limit > 500
        || request.includeItems !== undefined && typeof request.includeItems !== 'boolean'
        || request.includeTurnDirectory !== undefined && typeof request.includeTurnDirectory !== 'boolean'
        || unmaterialized !== undefined && unmaterialized !== true
        || position !== undefined && (!position || typeof position.turnId !== 'string' || !position.turnId || position.turnId.includes('\0')
            || position.itemId !== undefined && (typeof position.itemId !== 'string' || !position.itemId || position.itemId.includes('\0')))
        || [before, after, around].some(value => value !== undefined && (!Number.isSafeInteger(value) || value < 0))) {
        throw new Error('Invalid native metadata request');
    }
    let db;
    try { db = openNativeMetadata(home); }
    catch (error) {
        // The adapter obtained the exact native "not materialized yet" reply.
        // Reopen first: a concurrent first turn may already have made its real
        // index available. An existing rollout without an index is not empty.
        if (!(error instanceof NativeMetadataIndexMissing) || unmaterialized !== true) throw error;
        for (const directory of ['sessions', 'archived_sessions']) {
            if (globSync(`**/rollout-*-${threadId}*.jsonl{,.zst}`, { cwd: join(home, directory) }).length) throw error;
        }
        return { items: [], turns: [], coordinates: `${threadId}:0:head`, first: null, last: null,
            hasBefore: false, hasAfter: false, ...(!position && !userOnly ? { turnDirectory: [] } : {}), ...(position ? { positionMissing: true } : {}) };
    }
    try {
        const generations = await nativeMetadataGenerations(home, threadId);
        db.query('BEGIN').get();
        const index = new NativeHistoryMetadata(db, threadId, generations.ids, generations.cutovers);
        const direction = after === undefined ? 'desc' : 'asc';
        const boundary = around ?? before ?? after ?? Number.MAX_SAFE_INTEGER;
        let positionMissing = false;
        let sources;
        if (position) {
            try {
                if (position.itemId !== undefined) {
                    const item = index.item(position.turnId, position.itemId);
                    sources = [{ kind: 'item', ordinal: item.rollout_ordinal, item }];
                } else {
                    const turn = index.turn(position.turnId);
                    const item = index.firstItem(position.turnId);
                    sources = item ? [{ kind: 'item', ordinal: item.rollout_ordinal, item }]
                        : [{ kind: 'turn', ordinal: turn.rollout_ordinal, turn }];
                }
            } catch (error) {
                if (!(error instanceof NativeMetadataUnavailable)) throw error;
                sources = []; positionMissing = true;
            }
        } else sources = [
            ...index.items(boundary, direction, limit + 1, userOnly).map(item => ({ kind: 'item', ordinal: item.rollout_ordinal, item })),
            ...(userOnly ? [] : index.turns(boundary, direction, limit + 1).map(turn => ({ kind: 'turn', ordinal: turn.rollout_end_ordinal, turn }))),
        ].sort((a, b) => (a.ordinal - b.ordinal) * (direction === 'asc' ? 1 : -1)).slice(0, limit);
        const bodyQuery = request.includeItems && index.hasItemJson
            ? db.query(`SELECT item_json FROM thread_items WHERE thread_id = ? AND turn_id = ? AND item_id = ?
                AND length(CAST(item_json AS BLOB)) <= ?`) : undefined;
        let remainingBytes = 1_200_000;
        const items = sources.filter(source => source.kind === 'item').map(({ item }) => {
            const entry = { turnId: item.turn_id, itemId: item.item_id, ordinal: item.rollout_ordinal,
                startedAtMs: item.started_at_ms ?? item.created_at_ms, completedAtMs: item.completed_at_ms,
                revision: item.updated_at_ordinal, predecessorId: index.predecessor(item)?.item_id ?? null };
            if (!bodyQuery || remainingBytes === 0) return entry;
            const raw = bodyQuery.get(index.generationForItem(item).id, entry.turnId, entry.itemId, remainingBytes)?.item_json;
            if (typeof raw !== 'string' || !raw.length) return entry;
            const bytes = Buffer.byteLength(raw);
            if (bytes > remainingBytes) return entry;
            try {
                const body = JSON.parse(raw);
                if (body && typeof body === 'object' && !Array.isArray(body)) {
                    entry.item = body;
                    remainingBytes -= bytes;
                }
            } catch { /* The native RPC can supply an unreadable indexed body. */ }
            return entry;
        });
        const turnIds = [...new Set([...items.map(item => item.turnId), ...sources.filter(source => source.kind === 'turn').map(source => source.turn.turn_id)])];
        const turns = turnIds.map(turnId => {
            const turn = index.turn(turnId);
            return { id: turn.turn_id, status: turn.status, startedAt: turn.started_at, completedAt: turn.completed_at,
                ordinal: turn.rollout_ordinal, endOrdinal: turn.rollout_end_ordinal,
                ...(turn.status === 'failed' ? { error: index.failure(turnId) } : {}) };
        });
        const first = sources.length ? Math.min(...sources.map(source => source.ordinal)) : null;
        const last = sources.length ? Math.max(...sources.map(source => source.ordinal)) : null;
        const result = { items, turns, coordinates: index.coordinates, first, last,
            ...(!position && !userOnly && before === undefined && request.includeTurnDirectory !== false ? { turnDirectory: index.turnDirectory() } : {}), ...(position ? { positionMissing } : {}),
            hasBefore: first !== null && (index.items(first - 1, 'desc', 1).length > 0 || index.turns(first - 1, 'desc', 1).length > 0),
            hasAfter: last !== null && (index.items(last + 1, 'asc', 1).length > 0 || index.turns(last + 1, 'asc', 1).length > 0) };
        db.query('COMMIT').get();
        return result;
    } finally { db.close(); }
}

/** Only typed async questions and explicit question replies, in indexed update
 * order. The source retains the cursor; ordinary refreshes never replay bodies
 * or scan every page of a long conversation. Generation cutovers are the same
 * ones used by the native history reader. */
export async function readNativeQuestions({ home, threadId, after = -1, coordinates, known = [] }) {
    if (typeof home !== 'string' || typeof threadId !== 'string' || !threadId || threadId.includes('\0')
        || !Number.isSafeInteger(after) || after < -1 || coordinates !== undefined && typeof coordinates !== 'string'
        || !Array.isArray(known) || known.length > 500 || known.some(id => typeof id !== 'string' || id.length > 256)) throw new Error('Invalid native question lookup');
    const db = openNativeMetadata(home);
    try {
        const generations = await nativeMetadataGenerations(home, threadId);
        db.query('BEGIN').get();
        const index = new NativeHistoryMetadata(db, threadId, generations.ids, generations.cutovers);
        const reset = coordinates !== index.coordinates;
        if (reset) after = -1;
        const rows = [];
        let through = after;
        for (const [generationIndex, generation] of index.generations.entries()) {
            const newer = index.generations.slice(generationIndex + 1);
            const shadow = newer.length ? `AND NOT EXISTS (SELECT 1 FROM thread_items newer WHERE (${newer.map(value => `(newer.thread_id = ? ${value.cutoff === undefined ? '' : `AND newer.rollout_ordinal < ${value.cutoff}`})`).join(' OR ')}) AND newer.turn_id = thread_items.turn_id AND newer.item_id = thread_items.item_id)` : '';
            const cutoff = generation.cutoff === undefined ? '' : `AND rollout_ordinal < ${generation.cutoff}`;
            const max = db.query(`SELECT
                (SELECT MAX(rollout_ordinal) FROM thread_items WHERE thread_id = ? ${cutoff}) AS original,
                (SELECT MAX(updated_at_ordinal) FROM thread_items WHERE thread_id = ? ${cutoff}) AS updated`).get(generation.id, generation.id);
            const last = Math.max(max?.original ?? -1, max?.updated ?? -1) + generation.offset;
            through = Math.max(through, last);
            if (last <= after) continue;
            // Both predicates use native page indexes. Bodies are selected only
            // after the native typed discriminator or exact reply wrapper matches.
            const candidates = db.query(`SELECT turn_id, item_id, rollout_ordinal, MAX(rollout_ordinal, updated_at_ordinal) AS revision, item_json
                FROM thread_items WHERE thread_id = ? AND (updated_at_ordinal > ? OR rollout_ordinal > ?) ${cutoff} ${shadow}
                AND ((item_type = 'agentMessage' AND instr(item_json, '"async"') > 0 AND ((json_extract(item_json, '$.delivery') = 'async'
                    AND json_type(item_json, '$.questions') = 'array') ${known.length ? `OR item_id IN (${known.map(() => '?').join(',')})` : ''}))
                  OR (item_type = 'userMessage' AND instr(item_json, '<send_user_message_question_reply>') > 0 AND EXISTS (SELECT 1 FROM json_each(item_json, '$.content')
                    WHERE json_extract(value, '$.type') = 'text' AND instr(json_extract(value, '$.text'), '<send_user_message_question_reply>') > 0)))
                ORDER BY revision, rollout_ordinal LIMIT 501`).all(generation.id, after - generation.offset, after - generation.offset, ...newer.map(value => value.id), ...known);
            for (const row of candidates) rows.push({ turnId: row.turn_id, itemId: row.item_id,
                ordinal: row.rollout_ordinal + generation.offset, revision: row.revision + generation.offset, item: JSON.parse(row.item_json) });
        }
        rows.sort((a, b) => a.revision - b.revision || a.ordinal - b.ordinal);
        const items = rows.slice(0, 500), more = rows.length > 500;
        const result = { items, coordinates: index.coordinates, reset, more,
            through: more ? items.at(-1).revision : through };
        if (Buffer.byteLength(JSON.stringify(result)) > 1024 * 1024) throw new Error('Native question page exceeds its source budget');
        db.query('COMMIT').get();
        return result;
    } finally { db.close(); }
}
