import type { Context } from '@deepseek-ai/cordis';
import type {} from '@deepseek-ai/dsh-client-connection';
import { createReadStream } from 'node:fs';
import { stat as fsStat } from 'node:fs/promises';
import { basename } from 'node:path';
import { SOURCE_DOWNLOAD_PATH } from '../shared/source-upload.ts';
import type { WorkspaceAccess, WorkspaceServices } from './service-types.ts';

type Resolve = (sessionId: string, signal: AbortSignal) => Promise<{ services: WorkspaceServices; access: WorkspaceAccess }>;

function contentDisposition(fileName: string): string {
    const clean = fileName.replace(/[\r\n"]/g, '_') || 'download';
    const ascii = clean.replace(/[^\x20-\x7E]/g, '_') || 'download';
    const encoded = encodeURIComponent(clean).replace(/[!'()*]/g, ch => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`);
    return `attachment; filename="${ascii}"; filename*=UTF-8''${encoded}`;
}

/**
 * Stream a source workspace file as raw binary HTTP bytes with Content-Length.
 * Avoids Base64/JSON serialization overhead and enables live client download progress.
 */
export async function streamSourceDownload(request: Request, resolve: Resolve): Promise<Response> {
    const query = new URL(request.url).searchParams;
    const sessionId = query.get('sessionId')?.trim() ?? '';
    const filePath = query.get('path') ?? '';
    if (!sessionId || !filePath) return Response.json({ error: 'Invalid download request.' }, { status: 400 });
    try {
        const { services, access } = await resolve(sessionId, request.signal);
        const meta = await services.files.stat(filePath, access);
        request.signal.throwIfAborted();
        const absolutePath = meta.absolutePath;
        const diskStat = await fsStat(absolutePath);
        request.signal.throwIfAborted();
        if (!diskStat.isFile()) return Response.json({ error: 'Only regular files can be downloaded.' }, { status: 400 });
        const size = typeof meta.bytes === 'number' && Number.isFinite(meta.bytes) ? meta.bytes : diskStat.size;
        const fileName = basename(absolutePath) || filePath.split(/[\\/]/).at(-1) || 'download';
        const headers = new Headers({
            'content-type': 'application/octet-stream',
            'content-length': String(size),
            'content-disposition': contentDisposition(fileName),
            'cache-control': 'no-store',
            ...(meta.version ? { 'x-hapi-file-version': meta.version } : {}),
            'x-hapi-file-name': encodeURIComponent(fileName),
        });
        if (request.method === 'HEAD') return new Response(null, { status: 200, headers });

        const nodeStream = createReadStream(absolutePath, { highWaterMark: 256 * 1024 });
        const onAbort = (): void => { nodeStream.destroy(); };
        request.signal.addEventListener('abort', onAbort, { once: true });

        const webStream = new ReadableStream<Uint8Array>({
            start(controller) {
                nodeStream.on('data', (chunk: string | Buffer) => {
                    const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
                    controller.enqueue(new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength));
                    if (controller.desiredSize !== null && controller.desiredSize <= 0) nodeStream.pause();
                });
                nodeStream.on('end', () => {
                    request.signal.removeEventListener('abort', onAbort);
                    try { controller.close(); } catch { /* already closed */ }
                });
                nodeStream.on('error', error => {
                    request.signal.removeEventListener('abort', onAbort);
                    try { controller.error(error); } catch { /* already errored */ }
                });
            },
            pull() {
                if (nodeStream.isPaused()) nodeStream.resume();
            },
            cancel() {
                request.signal.removeEventListener('abort', onAbort);
                nodeStream.destroy();
            },
        });
        return new Response(webStream, { status: 200, headers });
    } catch (error) {
        if (request.signal.aborted) return new Response(null, { status: 499 });
        const code = error && typeof error === 'object' && 'code' in error ? String(Reflect.get(error, 'code')) : '';
        if (code === 'ENOENT' || /not-found/i.test(code)) return Response.json({ error: 'File not found.' }, { status: 404 });
        if (/denied|not-allowed/i.test(code)) return Response.json({ error: 'Access denied.' }, { status: 403 });
        return Response.json({ error: error instanceof Error ? error.message : 'Download failed.' }, { status: 500 });
    }
}

export function installSourceDownloadRoute(ctx: Context, resolve: Resolve): void {
    ctx.inject(['connection'], owner => {
        owner.effect(() => owner.connection.fetch.register({
            path: SOURCE_DOWNLOAD_PATH,
            methods: ['GET', 'HEAD'],
            requestBody: 'buffered',
            fetch: request => streamSourceDownload(request, resolve),
        }), 'hhpi: source download bytes');
    });
}
