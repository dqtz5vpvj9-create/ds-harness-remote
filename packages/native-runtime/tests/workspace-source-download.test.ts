import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SOURCE_DOWNLOAD_PATH } from '../src/shared/source-upload.ts';
import { LocalSourceFileOwner } from '../src/workspace/source-files.ts';
import { streamSourceDownload } from '../src/workspace/source-download-route.ts';

test('streamSourceDownload streams raw binary bytes with Content-Length, Content-Disposition, and HEAD support', async () => {
    const dir = await mkdtemp(join(tmpdir(), 'hhpi-source-download-'));
    const controller = new AbortController();
    const owner = new LocalSourceFileOwner({ database: ':memory:', signal: controller.signal });
    try {
        const payload = Buffer.alloc(600 * 1024, 0x41);
        payload.write('HELLO-LOG-HEADER\n', 0, 'utf8');
        await writeFile(join(dir, '中文日志.log'), payload);
        const sessionId = 'hhpi:m1:s1:antigravity:sess-dl-1';
        const target = { hostId: 'local', sessionId };
        const services = owner.workspace({
            target,
            machineId: 'm1',
            workspaceId: 'w1',
            root: dir,
            pathStyle: process.platform === 'win32' ? 'win32' : 'posix',
        });
        const resolve = async (id: string, signal: AbortSignal) => {
            assert.equal(id, sessionId);
            return {
                services,
                access: { scope: 'acc:1', signal, assertAllowed() {} },
            };
        };

        const url = `http://dsh.local${SOURCE_DOWNLOAD_PATH}?sessionId=${encodeURIComponent(sessionId)}&path=${encodeURIComponent('中文日志.log')}`;
        const headResp = await streamSourceDownload(new Request(url, { method: 'HEAD' }), resolve);
        assert.equal(headResp.status, 200);
        assert.equal(headResp.headers.get('content-length'), String(payload.byteLength));
        assert.match(headResp.headers.get('content-disposition') ?? '', /filename\*=UTF-8''/);
        assert.equal((await headResp.arrayBuffer()).byteLength, 0);

        const getResp = await streamSourceDownload(new Request(url, { method: 'GET' }), resolve);
        assert.equal(getResp.status, 200);
        assert.equal(getResp.headers.get('content-length'), String(payload.byteLength));
        const received = Buffer.from(await getResp.arrayBuffer());
        assert.equal(received.byteLength, payload.byteLength);
        assert.equal(received.equals(payload), true);
    } finally {
        controller.abort();
        owner.close?.();
        await rm(dir, { recursive: true, force: true });
    }
});
