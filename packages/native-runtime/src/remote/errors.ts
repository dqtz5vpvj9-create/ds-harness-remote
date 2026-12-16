export type SourceErrorCode = 'INVALID_REQUEST' | 'TARGET_UNAVAILABLE' | 'HISTORY_UNAVAILABLE' | 'STALE_VERSION' | 'CAPACITY_EXCEEDED' | 'OUTCOME_UNKNOWN' | 'UNSUPPORTED' | 'DISPOSED' | 'INTERNAL_ERROR';
export class SourceError extends Error {
    override readonly name = 'SourceError';
    constructor(readonly code: SourceErrorCode, message: string, readonly delivery?: 'not-dispatched', options?: ErrorOptions) { super(message, options); }
}
const PROGRAMMING_CRASH_NAMES = /^(?:ReferenceError|TypeError|SyntaxError|RangeError|EvalError|URIError)$/;
/** Distinguish deterministic programming/runtime crashes from transient I/O or availability faults. */
export function isProgrammingCrash(value: unknown, depth = 0): boolean {
    if (depth > 4 || value === null || value === undefined) return false;
    if (value instanceof ReferenceError || value instanceof TypeError || value instanceof SyntaxError
        || value instanceof RangeError || value instanceof EvalError || value instanceof URIError) {
        return true;
    }
    if (typeof value !== 'object') return false;
    const error = value as { name?: unknown; code?: unknown; cause?: unknown; details?: { sourceCode?: unknown; causeName?: unknown } };
    if (typeof error.name === 'string' && PROGRAMMING_CRASH_NAMES.test(error.name)) return true;
    if (typeof error.code === 'string' && error.code.toUpperCase() === 'INTERNAL_ERROR') return true;
    if (typeof error.details?.sourceCode === 'string' && error.details.sourceCode.toUpperCase() === 'INTERNAL_ERROR') return true;
    if (typeof error.details?.causeName === 'string' && PROGRAMMING_CRASH_NAMES.test(error.details.causeName)) return true;
    if (error.cause !== undefined && error.cause !== value) return isProgrammingCrash(error.cause, depth + 1);
    return false;
}
export interface SourceRecoveryDescriptor {
    readonly retryable: boolean;
    readonly recoveryAction: 'retry' | 'resync' | 'reload_host' | 'check_access' | 'reopen_session';
    readonly recoveryHint: string;
}
export function describeSourceRecovery(code: SourceErrorCode, causeName?: string): SourceRecoveryDescriptor {
    switch (code) {
        case 'INTERNAL_ERROR':
            return {
                retryable: false,
                recoveryAction: 'reload_host',
                recoveryHint: `Host encountered an internal ${causeName ?? 'runtime'} fault while serving this request. Cached messages remain readable; reload the host service or inspect host diagnostics.`,
            };
        case 'HISTORY_UNAVAILABLE':
        case 'TARGET_UNAVAILABLE':
            return {
                retryable: true,
                recoveryAction: 'resync',
                recoveryHint: 'Source history is temporarily unreachable. Retry or trigger a resync once the host connection stabilizes.',
            };
        case 'STALE_VERSION':
            return {
                retryable: true,
                recoveryAction: 'resync',
                recoveryHint: 'Conversation history advanced; resyncing from the authoritative baseline.',
            };
        case 'UNSUPPORTED':
            return {
                retryable: false,
                recoveryAction: 'check_access',
                recoveryHint: 'This operation is not supported or access was denied on the target host.',
            };
        default:
            return {
                retryable: false,
                recoveryAction: 'reopen_session',
                recoveryHint: 'Reopen the conversation or refresh the session list to recover.',
            };
    }
}
/** Bounded diagnostics for the authenticated carrier and in-process trace sinks. */
export function describeSourceError(value: unknown): { name?: string; code?: string; message: string; cause?: unknown } {
    try {
        const error = typeof value === 'object' && value !== null
            ? value as { name?: unknown; code?: unknown; message?: unknown; cause?: unknown } : undefined;
        const name = typeof error?.name === 'string' ? error.name.slice(0, 512) : undefined;
        const code = typeof error?.code === 'string' || typeof error?.code === 'number' ? String(error.code).slice(0, 512) : undefined;
        const message = (typeof error?.message === 'string' ? error.message : String(value)).slice(0, 512);
        return { ...(name === undefined ? {} : { name }), ...(code === undefined ? {} : { code }), message, cause: error?.cause };
    } catch { return { message: 'Source error details unavailable.' }; }
}
/** Internal distinction carried over the existing authenticated denial error. */
export class SourceAccessDenied extends SourceError {
    constructor() { super('UNSUPPORTED', 'Access to this source resource was not granted.'); }
}
export function abortError(): DOMException { return new DOMException('The source read was cancelled.', 'AbortError'); }
/** A cancelled reader cannot cancel another reader's shared source work. */
export function waitFor<T>(work: Promise<T>, signal?: AbortSignal): Promise<T> {
    if (!signal) return work;
    if (signal.aborted) {
        // Absorb any later rejection on the detached shared promise so an already-aborted
        // caller signal can never surface as a process-fatal unhandledRejection.
        void work.catch(() => {});
        return Promise.reject(signal.reason ?? abortError());
    }
    return new Promise((resolve, reject) => {
        const abort = (): void => { cleanup(); reject(signal.reason ?? abortError()); };
        const cleanup = (): void => { signal.removeEventListener('abort', abort); };
        signal.addEventListener('abort', abort, { once: true });
        work.then(value => { cleanup(); resolve(value); }, error => { cleanup(); reject(error); });
    });
}
