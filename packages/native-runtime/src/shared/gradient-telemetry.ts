/**
 * Parameter-free, gradient & differential telemetry primitives:
 * 1. OnlineTailDetector: Online Pinball Subgradient Quantile + Conjugate Sub-Gaussian Surprisal in SI log-seconds.
 * 2. simplexAttribution: Exact log-derivative elasticity vector on probability simplex (sum w_k = 1).
 * 3. EmpiricalComplexityTracker: Online Welford log-log derivative d(log C)/d(log N) + serial repetition tail scoring.
 * 4. HawkesSelfExcitationTracker: Self-exciting point process branching ratio (eta -> 1 criticality).
 * 5. W3C traceparent & Server-Timing wire helpers (zero node:* imports; shared by Browser & Node).
 */

export const TELEMETRY_ALPHA = 0.002; // Dimensionless statistical significance (p < 0.002)
const SURPRISAL_BOUND = -Math.log(TELEMETRY_ALPHA); // ~6.2146 nats
const UNIT_PRIOR_VARIANCE = 0.25; // Prior scale in SI log-seconds (cold 0.2% bound = 4.83s; adapts per route)
const PRIOR_PSEUDOCOUNTS = 1; // Unit Laplace pseudocount (n_0 = 1)

export type BottleneckComponent =
    | 'browserQueue'
    | 'netProxy'
    | 'loopLag'
    | 'cpuSelf'
    | 'dbIo'
    | 'childRpc'
    | 'unaccounted';

export interface LatencyParts {
    browserQueue?: number | undefined;
    netProxy?: number | undefined;
    loopLag?: number | undefined;
    cpuSelf?: number | undefined;
    dbIo?: number | undefined;
    childRpc?: number | undefined;
}

export interface SimplexAttribution {
    dominant: BottleneckComponent;
    dominantShare: number;
    concentration: number;
    shares: Partial<Record<BottleneckComponent, number>>;
}

export interface TailObservation {
    outlier: boolean;
    surprisal: number;
    thresholdSurprisal: number;
    quantileMs: number;
}

interface RouteMoments {
    count: number;
    mean: number;
    m2: number;
    delta: number; // Residual conformal offset learned via Pinball subgradient descent
}

function toLogSeconds(durationMs: number): number {
    return Math.log1p(Math.max(0, Number.isFinite(durationMs) ? durationMs : 0) / 1000);
}

function fromLogSeconds(u: number): number {
    return Math.max(0, Math.expm1(Math.max(0, u)) * 1000);
}

function round4(value: number): number {
    return Number.isFinite(value) ? Math.round(value * 10_000) / 10_000 : 0;
}

function round2(value: number): number {
    return Number.isFinite(value) ? Math.round(value * 100) / 100 : 0;
}

/**
 * Online Subgradient Descent on Pinball Loss + Empirical-Bayes Sub-Gaussian Posterior Surprisal.
 */
export class OnlineTailDetector {
    private readonly routes = new Map<string, RouteMoments>();
    private readonly alpha: number;
    private readonly bound: number;

    constructor(alpha = TELEMETRY_ALPHA) {
        this.alpha = alpha;
        this.bound = -Math.log(alpha);
    }

    observe(key: string, durationMs: number): TailObservation {
        const u = toLogSeconds(durationMs);
        let state = this.routes.get(key);
        if (!state) {
            if (this.routes.size >= 512) this.routes.delete(this.routes.keys().next().value!);
            state = { count: 0, mean: 0, m2: 0, delta: 0 };
            this.routes.set(key, state);
        }

        // Per-route Empirical Bayes moments (never pool fast local routes into cross-machine WebRTC routes)
        const n = state.count;
        const df = Math.max(0, n - 1);
        const postMean = (n * state.mean) / (PRIOR_PSEUDOCOUNTS + n);
        const routeVar = df > 0 ? state.m2 / df : UNIT_PRIOR_VARIANCE;
        const minVar = UNIT_PRIOR_VARIANCE * Math.sqrt(this.alpha);
        const postVar = Math.max(minVar, (PRIOR_PSEUDOCOUNTS * UNIT_PRIOR_VARIANCE + df * routeVar)
            / (PRIOR_PSEUDOCOUNTS + df));

        // Residual-parametrized conformal quantile: q_t = mu_post + sqrt(2 * v_post * ln(1/alpha)) + delta_t
        const bayesMargin = Math.sqrt(2 * postVar * this.bound);
        const effectiveQuantile = Math.max(0, postMean + bayesMargin + state.delta);
        const excess = Math.max(0, u - postMean);
        const surprisal = (excess * excess) / (2 * postVar);
        const outlier = u > effectiveQuantile && surprisal > this.bound;

        // Pinball subgradient step on residual offset delta_t: stationary iff P(U > q_t) = alpha
        const stepCount = n + 1;
        const eta = Math.sqrt(postVar / stepCount);
        const indicator = u > effectiveQuantile ? 1 : 0;
        state.delta += eta * (indicator - this.alpha);

        // Huber-clamped Welford moment update so extreme outages do not poison baseline location
        const clampedU = u > postMean + bayesMargin ? postMean + bayesMargin : u;

        state.count = stepCount;
        const diff = clampedU - state.mean;
        state.mean += diff / stepCount;
        state.m2 += diff * (clampedU - state.mean);

        return {
            outlier,
            surprisal: round2(surprisal),
            thresholdSurprisal: round2(this.bound),
            quantileMs: round2(fromLogSeconds(effectiveQuantile)),
        };
    }
}

/**
 * First-order log-derivative elasticity shares w_k = d(log T)/d(log T_k) = T_k / T on probability simplex.
 */
export function simplexAttribution(parts: LatencyParts, totalMs: number): SimplexAttribution {
    const entries: Array<[BottleneckComponent, number]> = [
        ['browserQueue', Math.max(0, parts.browserQueue ?? 0)],
        ['netProxy', Math.max(0, parts.netProxy ?? 0)],
        ['loopLag', Math.max(0, parts.loopLag ?? 0)],
        ['cpuSelf', Math.max(0, parts.cpuSelf ?? 0)],
        ['dbIo', Math.max(0, parts.dbIo ?? 0)],
        ['childRpc', Math.max(0, parts.childRpc ?? 0)],
    ];
    const knownSum = entries.reduce((acc, [, v]) => acc + v, 0);
    const effectiveTotal = Math.max(totalMs, knownSum);
    if (effectiveTotal > knownSum) {
        entries.push(['unaccounted', effectiveTotal - knownSum]);
    }
    const denom = entries.reduce((acc, [, v]) => acc + v, 0);
    if (denom <= 0) {
        return { dominant: 'unaccounted', dominantShare: 0, concentration: 0, shares: {} };
    }
    const shares: Partial<Record<BottleneckComponent, number>> = {};
    let dominant: BottleneckComponent = 'unaccounted';
    let dominantShare = -1;
    let entropy = 0;
    for (const [name, value] of entries) {
        const w = value / denom;
        if (w > 0) {
            shares[name] = round4(w);
            entropy -= w * Math.log(w);
        }
        if (w > dominantShare) {
            dominantShare = w;
            dominant = name;
        }
    }
    const maxEntropy = Math.log(entries.length);
    const concentration = maxEntropy > 0 ? Math.max(0, Math.min(1, 1 - entropy / maxEntropy)) : 1;
    return {
        dominant,
        dominantShare: round4(Math.max(0, dominantShare)),
        concentration: round4(concentration),
        shares,
    };
}

interface RegressionMoments {
    n: number;
    meanX: number;
    meanY: number;
    m2X: number;
    covXY: number;
}

export interface ComplexityObservation {
    slope: number;
    latencySlope?: number | undefined;
    serialSurprisal: number;
    scalingAnomaly: boolean;
}

/**
 * Goldsmith-Aiken-Wilkerson Empirical Computational Complexity d(log C)/d(log N) via online Welford covariance,
 * tracking both subcall fanout scaling and active compute/IO latency scaling, paired with serial repetition tail scoring.
 */
export class EmpiricalComplexityTracker {
    private readonly routes = new Map<string, RegressionMoments>();
    private readonly latencyRoutes = new Map<string, RegressionMoments>();
    private readonly serialDetector = new OnlineTailDetector();

    observe(route: string, cardinalityN: number, subcallCount: number, maxSerialRun: number, workMs?: number): ComplexityObservation {
        // Map serial run R >= 1 into synthetic seconds (R - 1) so R = 1 -> 0, R = 32 -> ln(32) = 3.46 >> prior bound
        const serialExcessEquivalentMs = Math.max(0, maxSerialRun - 1) * 1000;
        const serialObs = this.serialDetector.observe(route, serialExcessEquivalentMs);

        let slope = 0;
        let latencySlope = 0;
        if (cardinalityN > 0) {
            const x = Math.log1p(cardinalityN);
            const y = Math.log1p(Math.max(0, subcallCount));
            let reg = this.routes.get(route);
            if (!reg) {
                if (this.routes.size >= 512) this.routes.delete(this.routes.keys().next().value!);
                reg = { n: 0, meanX: 0, meanY: 0, m2X: 0, covXY: 0 };
                this.routes.set(route, reg);
            }
            reg.n++;
            const dx = x - reg.meanX;
            reg.meanX += dx / reg.n;
            const dy = y - reg.meanY;
            reg.meanY += dy / reg.n;
            reg.m2X += dx * (x - reg.meanX);
            reg.covXY += dx * (y - reg.meanY);
            if (reg.n >= 4 && reg.m2X > 0.25) {
                slope = reg.covXY / reg.m2X;
            }

            if (workMs !== undefined && Number.isFinite(workMs)) {
                const yLat = Math.log1p(Math.max(0, workMs));
                let latReg = this.latencyRoutes.get(route);
                if (!latReg) {
                    if (this.latencyRoutes.size >= 512) this.latencyRoutes.delete(this.latencyRoutes.keys().next().value!);
                    latReg = { n: 0, meanX: 0, meanY: 0, m2X: 0, covXY: 0 };
                    this.latencyRoutes.set(route, latReg);
                }
                latReg.n++;
                const ldx = x - latReg.meanX;
                latReg.meanX += ldx / latReg.n;
                const ldy = yLat - latReg.meanY;
                latReg.meanY += ldy / latReg.n;
                latReg.m2X += ldx * (x - latReg.meanX);
                latReg.covXY += ldx * (yLat - latReg.meanY);
                if (latReg.n >= 4 && latReg.m2X > 0.5) {
                    latencySlope = latReg.covXY / latReg.m2X;
                }
            }
        }
        // Linear or superlinear scaling exponent beta >= 1 (exact O(N) phase boundary) or serial repetition tail outlier
        const effectiveSlope = Math.max(slope, latencySlope);
        const scalingAnomaly = serialObs.outlier || (slope >= 0.9 && subcallCount > 1) || (latencySlope >= 0.9 && (workMs ?? 0) > 50);
        return {
            slope: round2(effectiveSlope),
            ...(workMs !== undefined ? { latencySlope: round2(latencySlope) } : {}),
            serialSurprisal: serialObs.surprisal,
            scalingAnomaly,
        };
    }
}

export type HawkesStormKind =
    | 'SELF_EXCITING_POLL_LOOP'
    | 'SELF_EXCITING_RETRY_STORM'
    | 'CONCURRENT_FANOUT_STORM';

export interface HawkesAlert {
    kind: HawkesStormKind;
    branchingRatio: number;
    meanDurationMs: number;
    inFlightPeak: number;
    errorShare: number;
}

interface EndpointHawkesState {
    calls: number;
    transitions: number;
    inFlight: number;
    inFlightPeak: number;
    concurrentStarts: number;
    lastStartAt: number;
    lastEndAt: number;
    meanDurMs: number;
    eta: number;
    errorEma: number;
    lastAlertAt: number;
}

/**
 * Self-Exciting Hawkes Point Process Branching Ratio Estimator (eta in [0, 1]).
 * Distinguishes exogenous user-gesture-driven traffic (eta -> 0) from endogenous feedback loops (eta -> 1).
 */
export class HawkesSelfExcitationTracker {
    private readonly endpoints = new Map<string, EndpointHawkesState>();
    private lastGestureAt = 0;
    private meanExogIntervalMs = 1000; // 1 SI second unit prior before exogenous human gestures
    private gestureCount = 0;
    private readonly alpha: number;
    private readonly criticalEta: number;
    private readonly minSamples: number;

    constructor(alpha = TELEMETRY_ALPHA) {
        this.alpha = alpha;
        const gammaInf = Math.sqrt(alpha);
        this.criticalEta = 1 - 2 * gammaInf; // ~0.9106 (near Hawkes unit criticality eta = 1)
        this.minSamples = Math.ceil(1 / (2 * gammaInf)); // 12 endogenous transitions
    }

    noteGesture(nowMs: number): void {
        if (this.lastGestureAt > 0 && nowMs > this.lastGestureAt) {
            const gap = Math.min(10_000, nowMs - this.lastGestureAt);
            this.gestureCount++;
            this.meanExogIntervalMs += Math.max(1 / this.gestureCount, 0.1) * (Math.max(100, gap) - this.meanExogIntervalMs);
        }
        if (nowMs > this.lastGestureAt) this.lastGestureAt = nowMs;
    }

    onStart(endpoint: string, nowMs: number, targetSignature?: string): (endMs?: number, ok?: boolean) => HawkesAlert | undefined {
        const getOrCreate = (key: string): EndpointHawkesState => {
            let s = this.endpoints.get(key);
            if (!s) {
                if (this.endpoints.size >= 512) this.endpoints.delete(this.endpoints.keys().next().value!);
                s = {
                    calls: 0,
                    transitions: 0,
                    inFlight: 0,
                    inFlightPeak: 0,
                    concurrentStarts: 0,
                    lastStartAt: 0,
                    lastEndAt: 0,
                    meanDurMs: 1,
                    eta: 0,
                    errorEma: 0,
                    lastAlertAt: 0,
                };
                this.endpoints.set(key, s);
            }
            return s;
        };

        const epState = getOrCreate(endpoint);
        const shardKey = targetSignature ? `${endpoint}::${targetSignature}` : endpoint;
        const state = shardKey === endpoint ? epState : getOrCreate(shardKey);
        const decay = 2 * Math.sqrt(this.alpha);

        // Endpoint-wide concurrency tracking (catches fanout storms across distinct sessionIds)
        const epConcurrentAtStart = epState.inFlight > 0;
        if (state !== epState) {
            epState.calls++;
            const epExog = this.lastGestureAt > epState.lastStartAt;
            if (epConcurrentAtStart && !epExog) {
                epState.concurrentStarts++;
                epState.transitions++;
                const epStep = Math.max(1 / epState.transitions, decay);
                epState.eta += epStep * (1 - epState.eta);
            } else if (epExog) {
                epState.transitions = 0;
                epState.concurrentStarts = 0;
                epState.eta += decay * (0 - epState.eta);
            }
            epState.inFlight++;
            if (epState.inFlight > epState.inFlightPeak) epState.inFlightPeak = epState.inFlight;
            epState.lastStartAt = nowMs;
        }

        state.calls++;
        const hasPrior = state.calls > 1;
        const exogenous = this.lastGestureAt > state.lastStartAt;
        const concurrent = state.inFlight > 0;
        if (concurrent && !exogenous) state.concurrentStarts++;

        if (exogenous) {
            state.transitions = 0;
            state.eta += decay * (0 - state.eta);
            state.concurrentStarts = 0;
        } else if (hasPrior) {
            state.transitions++;
            let coupling = 1;
            if (!concurrent) {
                const idleGap = Math.max(0, nowMs - state.lastEndAt);
                const scale = Math.max(1, state.meanDurMs) / Math.max(1e-6, -Math.log(this.criticalEta));
                coupling = Math.exp(-idleGap / scale);
            }
            const stepGamma = Math.max(1 / state.transitions, decay);
            state.eta += stepGamma * (coupling - state.eta);
        }

        state.inFlight++;
        if (state.inFlight > state.inFlightPeak) state.inFlightPeak = state.inFlight;
        state.lastStartAt = nowMs;

        let finished = false;
        return (endMs = nowMs, ok = true): HawkesAlert | undefined => {
            if (finished) return undefined;
            finished = true;
            const dur = Math.max(0, endMs - nowMs);
            if (state !== epState) {
                epState.inFlight = Math.max(0, epState.inFlight - 1);
                epState.meanDurMs += Math.max(1 / epState.calls, 0.1) * (Math.max(1, dur) - epState.meanDurMs);
                if (endMs > epState.lastEndAt) epState.lastEndAt = endMs;
            }
            state.inFlight = Math.max(0, state.inFlight - 1);
            state.meanDurMs += Math.max(1 / state.calls, 0.1) * (Math.max(1, dur) - state.meanDurMs);
            const errStep = Math.max(1 / Math.max(1, state.transitions), decay);
            state.errorEma += errStep * ((ok ? 0 : 1) - state.errorEma);
            if (endMs > state.lastEndAt) state.lastEndAt = endMs;

            // Check endpoint-wide concurrent fanout storm first (only when this call actually overlapped in-flight peers)
            if (epConcurrentAtStart && epState.concurrentStarts >= this.minSamples && epState.inFlightPeak >= 4 && epState.eta >= this.criticalEta) {
                const epCooldown = Math.max(epState.meanDurMs * this.minSamples, 1000);
                if (epState.lastAlertAt === 0 || endMs - epState.lastAlertAt >= epCooldown) {
                    epState.lastAlertAt = endMs;
                    const peak = epState.inFlightPeak;
                    epState.concurrentStarts = 0;
                    epState.inFlightPeak = epState.inFlight;
                    return {
                        kind: 'CONCURRENT_FANOUT_STORM',
                        branchingRatio: round4(epState.eta),
                        meanDurationMs: round2(epState.meanDurMs),
                        inFlightPeak: peak,
                        errorShare: round4(state.errorEma),
                    };
                }
            }

            if (state.transitions < this.minSamples || state.eta < this.criticalEta) return undefined;
            const cooldownMs = Math.max(state.meanDurMs * this.minSamples, 1000);
            if (state.lastAlertAt > 0 && endMs - state.lastAlertAt < cooldownMs) return undefined;
            state.lastAlertAt = endMs;

            const kind: HawkesStormKind = state.concurrentStarts >= this.minSamples / 2 && state.inFlightPeak >= 4
                ? 'CONCURRENT_FANOUT_STORM'
                : state.errorEma >= 0.5
                    ? 'SELF_EXCITING_RETRY_STORM'
                    : 'SELF_EXCITING_POLL_LOOP';
            const alert: HawkesAlert = {
                kind,
                branchingRatio: round4(state.eta),
                meanDurationMs: round2(state.meanDurMs),
                inFlightPeak: state.inFlightPeak,
                errorShare: round4(state.errorEma),
            };
            state.inFlightPeak = state.inFlight;
            return alert;
        };
    }
}

export interface ServerTimingPayload {
    totalMs?: number | undefined;
    lagMs?: number | undefined;
    proxyMs?: number | undefined;
    cpuMs?: number | undefined;
    eluRatio?: number | undefined;
    dbMs?: number | undefined;
    dbQueries?: number | undefined;
    dbWriteTx?: number | undefined;
    rpcMs?: number | undefined;
    rpcCount?: number | undefined;
    maxSerialRpc?: number | undefined;
    topRpcMethod?: string | undefined;
    slope?: number | undefined;
    surprisal?: number | undefined;
    outlier?: boolean | undefined;
}

function sanitizeToken(raw: string): string {
    return raw.replace(/[^A-Za-z0-9_./:-]/g, '_').slice(0, 80);
}

export function formatServerTiming(payload: ServerTimingPayload): string {
    const parts: string[] = [];
    if (payload.totalMs !== undefined) parts.push(`total;dur=${round2(payload.totalMs)}`);
    if (payload.lagMs !== undefined) parts.push(`lag;dur=${round2(payload.lagMs)}`);
    if (payload.proxyMs !== undefined) parts.push(`proxy;dur=${round2(payload.proxyMs)}`);
    if (payload.cpuMs !== undefined) {
        const desc = payload.eluRatio !== undefined ? `;desc="elu=${round4(payload.eluRatio)}"` : '';
        parts.push(`cpu;dur=${round2(payload.cpuMs)}${desc}`);
    }
    if (payload.dbMs !== undefined || payload.dbQueries) {
        parts.push(`db;dur=${round2(payload.dbMs ?? 0)};desc="q=${payload.dbQueries ?? 0};w=${payload.dbWriteTx ?? 0}"`);
    }
    if (payload.rpcMs !== undefined || payload.rpcCount) {
        const m = payload.topRpcMethod ? `;m=${sanitizeToken(payload.topRpcMethod)}` : '';
        parts.push(`rpc;dur=${round2(payload.rpcMs ?? 0)};desc="n=${payload.rpcCount ?? 0};r=${payload.maxSerialRpc ?? 0}${m}"`);
    }
    if (payload.slope !== undefined || payload.surprisal !== undefined || payload.outlier) {
        parts.push(`grad;dur=0;desc="b=${round2(payload.slope ?? 0)};s=${round2(payload.surprisal ?? 0)};o=${payload.outlier ? 1 : 0}"`);
    }
    return parts.join(', ');
}

export function parseServerTiming(headerValue: string | readonly string[] | undefined): ServerTimingPayload {
    if (!headerValue) return {};
    const raw = Array.isArray(headerValue) ? headerValue.join(', ') : String(headerValue);
    const result: ServerTimingPayload = {};
    for (const entry of raw.split(',')) {
        const segments = entry.trim().split(';').map(s => s.trim());
        const name = segments[0]?.toLowerCase();
        if (!name) continue;
        let dur: number | undefined;
        let desc = '';
        for (let i = 1; i < segments.length; i++) {
            const seg = segments[i]!;
            if (seg.startsWith('dur=')) {
                const n = Number(seg.slice(4));
                if (Number.isFinite(n)) dur = n;
            } else if (seg.startsWith('desc=')) {
                desc = seg.slice(5).replace(/^"|"$/g, '');
            }
        }
        const kv = new Map<string, string>();
        for (const pair of desc.split(';')) {
            const eq = pair.indexOf('=');
            if (eq > 0) kv.set(pair.slice(0, eq), pair.slice(eq + 1));
        }
        if (name === 'total' && dur !== undefined) result.totalMs = dur;
        else if (name === 'lag' && dur !== undefined) result.lagMs = dur;
        else if (name === 'proxy' && dur !== undefined) result.proxyMs = dur;
        else if (name === 'cpu') {
            if (dur !== undefined) result.cpuMs = dur;
            if (kv.has('elu')) result.eluRatio = Number(kv.get('elu'));
        } else if (name === 'db') {
            if (dur !== undefined) result.dbMs = dur;
            if (kv.has('q')) result.dbQueries = Number(kv.get('q'));
            if (kv.has('w')) result.dbWriteTx = Number(kv.get('w'));
        } else if (name === 'rpc') {
            if (dur !== undefined) result.rpcMs = dur;
            if (kv.has('n')) result.rpcCount = Number(kv.get('n'));
            if (kv.has('r')) result.maxSerialRpc = Number(kv.get('r'));
            if (kv.has('m')) result.topRpcMethod = kv.get('m');
        } else if (name === 'grad') {
            if (kv.has('b')) result.slope = Number(kv.get('b'));
            if (kv.has('s')) result.surprisal = Number(kv.get('s'));
            if (kv.has('o')) result.outlier = kv.get('o') === '1';
        }
    }
    return result;
}

const TRACEPARENT_RE = /^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/i;

export function parseTraceparent(header: string | undefined): { traceId: string; spanId: string } | undefined {
    if (!header) return undefined;
    const m = TRACEPARENT_RE.exec(header.trim());
    if (!m || /^0+$/.test(m[1]!) || /^0+$/.test(m[2]!)) return undefined;
    return { traceId: m[1]!.toLowerCase(), spanId: m[2]!.toLowerCase() };
}

export function formatTraceparent(traceHex32: string, spanHex16: string): string {
    return `00-${traceHex32.toLowerCase()}-${spanHex16.toLowerCase()}-01`;
}
