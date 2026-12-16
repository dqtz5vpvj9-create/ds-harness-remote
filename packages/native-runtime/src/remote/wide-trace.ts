import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { monitorEventLoopDelay, performance, type EventLoopUtilization } from 'node:perf_hooks';
import {
    EmpiricalComplexityTracker,
    OnlineTailDetector,
    formatServerTiming,
    formatTraceparent,
    parseServerTiming,
    parseTraceparent,
    simplexAttribution,
    type ServerTimingPayload,
    type SimplexAttribution,
} from '../shared/gradient-telemetry.ts';

export interface WideRequestScope {
    readonly traceId: string;
    readonly spanId: string;
    readonly route: string;
    readonly startedAt: number;
    readonly eluStart: EventLoopUtilization;
    readonly entryLagMs: number;
    dbQueries: number;
    dbWriteTx: number;
    dbMs: number;
    rpcCount: number;
    rpcMs: number;
    activeRpcs: number;
    lastSerialMethod: string;
    currentSerialRun: number;
    maxSerialRun: number;
    topRpcMethod: string;
    cardinality: number;
    finalized?: WideSummary | undefined;
}

export interface WideSummary {
    traceId: string;
    durationMs: number;
    timing: ServerTimingPayload;
    attribution: SimplexAttribution;
}

const WIDE_SINGLETON = Symbol.for('hhpi.wide-trace.v1');
interface WideGlobalRegistry {
    storage: AsyncLocalStorage<WideRequestScope>;
    tailDetector: OnlineTailDetector;
    complexityTracker: EmpiricalComplexityTracker;
}
const globalObj = globalThis as unknown as Record<symbol, unknown>;
const registry = (globalObj[WIDE_SINGLETON] as WideGlobalRegistry | undefined) ?? (() => {
    const created: WideGlobalRegistry = {
        storage: new AsyncLocalStorage<WideRequestScope>(),
        tailDetector: new OnlineTailDetector(),
        complexityTracker: new EmpiricalComplexityTracker(),
    };
    globalObj[WIDE_SINGLETON] = created;
    return created;
})();
const { storage, tailDetector, complexityTracker } = registry;

let loopHistogram: ReturnType<typeof monitorEventLoopDelay> | undefined;
function currentLoopLagMs(): number {
    if (!loopHistogram) {
        loopHistogram = monitorEventLoopDelay({ resolution: 10 });
        loopHistogram.enable();
    }
    const meanNs = loopHistogram.mean;
    // Reset interval accumulator periodically to track instantaneous lag rather than process-lifetime mean
    if (loopHistogram.count > 256) loopHistogram.reset();
    return Number.isFinite(meanNs) ? Math.max(0, meanNs / 1e6 - 10) : 0;
}

export function activeWideScope(): WideRequestScope | undefined {
    return storage.getStore();
}

export function createWideScope(route: string, traceparentHeader?: string): WideRequestScope {
    const parsed = parseTraceparent(traceparentHeader);
    const traceId = parsed?.traceId ?? randomBytes(16).toString('hex');
    const spanId = randomBytes(8).toString('hex');
    return {
        traceId,
        spanId,
        route,
        startedAt: performance.now(),
        eluStart: performance.eventLoopUtilization(),
        entryLagMs: currentLoopLagMs(),
        dbQueries: 0,
        dbWriteTx: 0,
        dbMs: 0,
        rpcCount: 0,
        rpcMs: 0,
        activeRpcs: 0,
        lastSerialMethod: '',
        currentSerialRun: 0,
        maxSerialRun: 0,
        topRpcMethod: '',
        cardinality: 0,
    };
}

export function runWithWideScope<T>(scope: WideRequestScope, fn: () => T): T {
    return storage.run(scope, fn);
}

export function currentTraceparent(): string | undefined {
    const scope = storage.getStore();
    return scope ? formatTraceparent(scope.traceId, scope.spanId) : undefined;
}

export function recordWideDb(durationMs: number, writeTx = false): void {
    const scope = storage.getStore();
    if (!scope) return;
    scope.dbQueries++;
    if (writeTx) scope.dbWriteTx++;
    scope.dbMs += Math.max(0, durationMs);
}
globalObj[Symbol.for('hhpi.wide-trace.db')] = recordWideDb;

export function recordWideRpcStart(method: string): (endNow?: number) => void {
    const scope = storage.getStore();
    if (!scope) return () => {};
    const started = performance.now();
    const wasIdle = scope.activeRpcs === 0;
    scope.activeRpcs++;
    scope.rpcCount++;
    if (wasIdle) {
        if (scope.lastSerialMethod === method) scope.currentSerialRun++;
        else {
            scope.lastSerialMethod = method;
            scope.currentSerialRun = 1;
        }
        if (scope.currentSerialRun >= scope.maxSerialRun) {
            scope.maxSerialRun = scope.currentSerialRun;
            scope.topRpcMethod = method;
        }
    } else if (!scope.topRpcMethod) {
        scope.topRpcMethod = method;
    }
    let done = false;
    return (endNow = performance.now()) => {
        if (done) return;
        done = true;
        scope.activeRpcs = Math.max(0, scope.activeRpcs - 1);
        scope.rpcMs += Math.max(0, endNow - started);
    };
}
globalObj[Symbol.for('hhpi.wide-trace.rpcStart')] = recordWideRpcStart;

export function recordWideCardinality(n: number): void {
    const scope = storage.getStore();
    if (scope && Number.isFinite(n) && n > scope.cardinality) {
        scope.cardinality = n;
    }
}

export function finalizeWideScope(scope: WideRequestScope): WideSummary {
    if (scope.finalized) return scope.finalized;
    const durationMs = Math.max(0, performance.now() - scope.startedAt);
    const elu = performance.eventLoopUtilization(scope.eluStart);
    const rawActiveMs = Math.min(durationMs, Math.max(0, elu.active));
    const dbMs = Math.min(durationMs, Math.max(0, scope.dbMs));
    // Subtract synchronous SQLite wall time from ELU.active so cpuSelf and dbIo are strictly disjoint on the simplex
    const cpuMs = Math.max(0, rawActiveMs - dbMs);
    const eluRatio = Math.max(0, Math.min(1, elu.utilization));
    const subcalls = scope.dbQueries + scope.rpcCount;

    const tail = tailDetector.observe(scope.route, durationMs);
    const comp = complexityTracker.observe(scope.route, scope.cardinality, subcalls, scope.maxSerialRun, cpuMs + dbMs + scope.rpcMs);
    const outlier = tail.outlier || comp.scalingAnomaly;

    const timing: ServerTimingPayload = {
        totalMs: durationMs,
        lagMs: scope.entryLagMs,
        cpuMs,
        eluRatio,
        dbMs,
        dbQueries: scope.dbQueries,
        dbWriteTx: scope.dbWriteTx,
        rpcMs: scope.rpcMs,
        rpcCount: scope.rpcCount,
        maxSerialRpc: scope.maxSerialRun,
        ...(scope.topRpcMethod ? { topRpcMethod: scope.topRpcMethod } : {}),
        slope: comp.slope,
        surprisal: Math.max(tail.surprisal, comp.serialSurprisal),
        outlier,
    };
    const attribution = simplexAttribution({
        loopLag: scope.entryLagMs,
        cpuSelf: cpuMs,
        dbIo: dbMs,
        childRpc: scope.rpcMs,
    }, durationMs);

    const summary: WideSummary = { traceId: scope.traceId, durationMs, timing, attribution };
    scope.finalized = summary;
    return summary;
}

type HttpHandler = (req: IncomingMessage, res: ServerResponse, peer?: unknown) => unknown;
type WideHttpRoute = { path: string; handler: HttpHandler; [key: string]: unknown } | { path: string; resource: unknown; [key: string]: unknown };
export interface WideTraceServer {
    register(route: never): () => void;
}
type ServerTable = WideTraceServer & {
    exact?: Map<string, WideHttpRoute>;
    prefixes?: Map<string, WideHttpRoute>;
};

const WIDE_INSTALLED = Symbol('hhpi.wide-server-timing');

function safePathname(url: string | undefined, fallback: string): string {
    try { return url ? new URL(url, 'http://local.invalid').pathname : fallback; }
    catch { return fallback; }
}

function isSkippedAsset(path: string): boolean {
    return path.includes('/assets/') || /\.(?:js|css|woff2|svg|png|ico)$/i.test(path) || path.endsWith('/recordTraces');
}

/**
 * Installs W3C traceparent extraction + W3C Server-Timing header injection on any DSH WebServer
 * (both Linux Host and Windows/Remote Runner).
 */
export function installWideServerTiming(webServer: WideTraceServer): () => void {
    const target = webServer as ServerTable & { [WIDE_INSTALLED]?: true };
    if (target[WIDE_INSTALLED]) return () => {};
    Object.defineProperty(target, WIDE_INSTALLED, { value: true, configurable: true });

    const originals = new WeakMap<object, object>();
    const restore: Array<() => void> = [];
    let active = true;

    function wrapHttp(handler: HttpHandler, fallbackPath: string): HttpHandler {
        return function (this: unknown, req: IncomingMessage, res: ServerResponse, peer?: unknown) {
            const path = safePathname(req.url, fallbackPath);
            if (!active || isSkippedAsset(path)) return Reflect.apply(handler, this, [req, res, peer]);
            const rawTp = req.headers?.traceparent;
            const tp = Array.isArray(rawTp) ? rawTp[0] : rawTp;
            const scope = createWideScope(`${req.method ?? 'GET'} ${path}`, tp);

            if (typeof res.setHeader === 'function' && typeof res.writeHead === 'function') {
                const origWriteHead = res.writeHead;
                let attached = false;
                const attachHeader = () => {
                    if (attached || res.headersSent) return;
                    attached = true;
                    try {
                        const existing = typeof res.getHeader === 'function' ? res.getHeader('server-timing') : undefined;
                        // If proxying an upstream Runner that already emitted cpu/db/rpc Server-Timing, preserve upstream internal spans!
                        const parsedExisting = existing ? parseServerTiming(existing as string | string[]) : {};
                        if (parsedExisting.cpuMs === undefined) {
                            const { timing } = finalizeWideScope(scope);
                            const encoded = formatServerTiming(timing);
                            if (encoded) {
                                const merged = existing ? `${String(existing)}, ${encoded}` : encoded;
                                res.setHeader('Server-Timing', merged);
                            }
                        }
                        if (typeof res.getHeader === 'function' && !res.getHeader('timing-allow-origin')) {
                            res.setHeader('Timing-Allow-Origin', '*');
                        }
                    } catch { /* Never interfere with HTTP response writing. */ }
                };
                res.writeHead = (function (this: typeof res, ...args: Parameters<typeof origWriteHead>) {
                    attachHeader();
                    return Reflect.apply(origWriteHead, this, args);
                }) as typeof origWriteHead;
                if (typeof res.end === 'function') {
                    const origEnd = res.end;
                    res.end = (function (this: typeof res, ...args: Parameters<typeof origEnd>) {
                        attachHeader();
                        return Reflect.apply(origEnd, this, args);
                    }) as typeof origEnd;
                }
            }

            return runWithWideScope(scope, () => Reflect.apply(handler, this, [req, res, peer]));
        };
    }

    function wrapRoute<R extends WideHttpRoute>(route: R): R {
        if (!('handler' in route) || typeof route.handler !== 'function' || isSkippedAsset(route.path)) return route;
        const wrapped = { ...route, handler: wrapHttp(route.handler as HttpHandler, route.path) } as R;
        originals.set(wrapped, route);
        return wrapped;
    }

    const origRegister = target.register as unknown as (this: ServerTable, route: WideHttpRoute) => () => void;
    const wrappedRegister = function (this: ServerTable, route: WideHttpRoute) {
        return origRegister.call(this, wrapRoute(route));
    };
    const desc = Object.getOwnPropertyDescriptor(target, 'register');
    Object.defineProperty(target, 'register', { configurable: true, writable: true, enumerable: desc?.enumerable ?? false, value: wrappedRegister });
    restore.push(() => {
        if (Object.getOwnPropertyDescriptor(target, 'register')?.value !== wrappedRegister) return;
        if (desc) Object.defineProperty(target, 'register', desc);
        else Reflect.deleteProperty(target, 'register');
    });

    for (const table of [target.exact, target.prefixes]) {
        if (!(table instanceof Map)) continue;
        for (const [k, r] of table) table.set(k, wrapRoute(r));
        restore.push(() => {
            for (const [k, r] of table) {
                const orig = originals.get(r) as WideHttpRoute | undefined;
                if (orig) table.set(k, orig);
            }
        });
    }

    return () => {
        if (!active) return;
        active = false;
        for (const undo of restore.reverse()) undo();
        Reflect.deleteProperty(target, WIDE_INSTALLED);
    };
}
