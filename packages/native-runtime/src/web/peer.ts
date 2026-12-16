// SPDX-License-Identifier: AGPL-3.0-only
import { randomUUID } from 'node:crypto';
import { MAX_FRAME_BYTES, encodeDataFrame, parseDataFrame, parseFrame, type DataLane, type FederationFrame } from './protocol.ts';
import type { WebTransport } from './source.ts';

/** Fragment the opaque Web frames below the encrypted Remote message limit.
 * Sequence numbers belong to this connection only. No input is replayed. */
export interface WebPacket { sequence: number; data: string; final: boolean }
export const WEB_PACKET_BYTES = 128 * 1024;
const BATCH_MAGIC = 0xf0;
const MAX_BATCH_FRAMES = 64;
export class WebPeer implements WebTransport {
    private closed = false;
    private output: Buffer[] = [];
    private outputBytes = 0;
    private offset = 0;
    private outgoing = 0;
    private incoming = 0;
    private input: Buffer[] = [];
    private inputBytes = 0;
    private readerScheduled = false;
    private reader?: { resolve(value: WebPacket): void; reject(error: Error): void; timer: ReturnType<typeof setTimeout> };
    private pending = new Map<string, { resolve(): void; reject(error: Error): void; timer: ReturnType<typeof setTimeout> }>();
    private receiveChains = new Map<string, Promise<void>>();
    constructor(private readonly receive: (frame: FederationFrame) => Promise<void> | void, private readonly ended: () => void) {}
    get isOpen(): boolean { return !this.closed; }

    private flushReader(): void {
        this.readerScheduled = false;
        if (this.closed || !this.reader || !this.output.length) return;
        const reader = this.reader;
        delete this.reader;
        clearTimeout(reader.timer);
        reader.resolve(this.take()!);
    }

    private enqueueBytes(bytes: Buffer): void {
        if (bytes.length > MAX_FRAME_BYTES || this.outputBytes + bytes.length > MAX_FRAME_BYTES) {
            this.close(); throw new Error('Web transport buffer limit exceeded');
        }
        this.output.push(bytes); this.outputBytes += bytes.length;
        if (this.reader && !this.readerScheduled) {
            this.readerScheduled = true;
            queueMicrotask(() => this.flushReader());
        }
    }

    async send(frame: FederationFrame): Promise<void> {
        if (this.closed) throw new Error('Web connection closed');
        this.enqueueBytes(frame.type === 'data' ? encodeDataFrame(frame) : Buffer.from(JSON.stringify(frame)));
    }

    async sendData(id: string, lane: DataLane, data: Buffer, binary?: boolean): Promise<void> {
        const ticket = randomUUID();
        let resolve!: () => void, reject!: (error: Error) => void;
        const acknowledged = new Promise<void>((done, fail) => { resolve = done; reject = fail; });
        const timer = setTimeout(() => { this.pending.delete(ticket); reject(new Error('Web chunk acknowledgement timed out')); }, 60_000);
        timer.unref();
        this.pending.set(ticket, { resolve, reject, timer });
        try {
            await Promise.all([acknowledged, this.send({ type: 'data', id, lane, data, ticket,
                ...(binary === undefined ? {} : { binary }) })]);
        } finally { clearTimeout(timer); this.pending.delete(ticket); }
    }

    /** At most one long poll; a heartbeat is an empty, final packet. */
    async read(): Promise<WebPacket> {
        if (this.closed) throw new Error('Web connection closed');
        if (this.reader) throw new Error('Web connection already has a reader');
        const packet = this.take();
        if (packet) return packet;
        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                delete this.reader;
                resolve({ sequence: ++this.outgoing, data: '', final: true });
            }, 15_000);
            timer.unref();
            this.reader = { resolve, reject, timer };
        });
    }

    private take(): WebPacket | undefined {
        const first = this.output[0];
        if (!first) return undefined;
        // Coalesce multiple complete small frames (e.g. http-open + data + http-end + acks)
        // into a single 128 KiB WebPacket so N frames do not require N sequential RPC round-trips.
        if (this.offset === 0 && this.output.length > 1 && 3 + 4 + first.length + 4 + this.output[1]!.length <= WEB_PACKET_BYTES) {
            let count = 0;
            let totalBytes = 3;
            while (count < this.output.length && count < MAX_BATCH_FRAMES) {
                const candidate = this.output[count]!;
                if (totalBytes + 4 + candidate.length > WEB_PACKET_BYTES) break;
                totalBytes += 4 + candidate.length;
                count++;
            }
            if (count >= 2) {
                const batch = Buffer.allocUnsafe(totalBytes);
                batch[0] = BATCH_MAGIC;
                batch.writeUInt16BE(count, 1);
                let pos = 3;
                for (let i = 0; i < count; i++) {
                    const frame = this.output.shift()!;
                    this.outputBytes -= frame.length;
                    batch.writeUInt32BE(frame.length, pos);
                    pos += 4;
                    frame.copy(batch, pos);
                    pos += frame.length;
                }
                return { sequence: ++this.outgoing, data: batch.toString('base64'), final: true };
            }
        }
        const end = Math.min(first.length, this.offset + WEB_PACKET_BYTES);
        const chunk = first.subarray(this.offset, end);
        this.offset = end;
        const final = end === first.length;
        if (final) { this.output.shift(); this.offset = 0; this.outputBytes -= first.length; }
        return { sequence: ++this.outgoing, data: chunk.toString('base64'), final };
    }

    private dispatchFrame(raw: Buffer): void {
        if (!raw.length || this.closed) return;
        let frame: FederationFrame;
        try { frame = (raw[0]! & 0x80) !== 0 ? parseDataFrame(raw) : parseFrame(raw.toString('utf8')); }
        catch (error) { this.close(); throw error; }
        if (frame.type === 'ack') {
            const pending = this.pending.get(frame.ticket);
            if (pending) { clearTimeout(pending.timer); this.pending.delete(frame.ticket); pending.resolve(); }
            return;
        }
        // The carrier acknowledges delivery before awaiting the handler, which
        // may itself wait for a data acknowledgement from the opposite lane.
        const channelKey = 'id' in frame ? frame.id : '';
        const previous = this.receiveChains.get(channelKey) ?? Promise.resolve();
        const next = previous.then(() => {
            if (this.closed) return;
            return this.receive(frame);
        }).then(async () => {
            if (!this.closed && frame.type === 'data') await this.send({ type: 'ack', ticket: frame.ticket });
        }).catch(async () => {
            if (this.closed) return;
            if ((frame.type === 'data' && frame.lane === 'socket') || frame.type === 'ws-open' || frame.type === 'ws-close') {
                await this.send({ type: 'ws-close', id: frame.id, code: 1011, reason: 'WebSocket channel failed' }).catch(() => {});
                if (frame.type === 'data') await this.send({ type: 'ack', ticket: frame.ticket }).catch(() => {});
            } else this.close();
        }).finally(() => {
            if (this.receiveChains.get(channelKey) === next) this.receiveChains.delete(channelKey);
        });
        this.receiveChains.set(channelKey, next);
    }

    async write(value: unknown): Promise<void> {
        if (this.closed) throw new Error('Web connection closed');
        const packet = value as Partial<WebPacket> | null;
        if (!packet || packet.sequence !== this.incoming + 1 || typeof packet.final !== 'boolean'
            || typeof packet.data !== 'string' || packet.data.length > Math.ceil(WEB_PACKET_BYTES / 3) * 4
            || packet.data.length % 4 !== 0 || !/^[A-Za-z0-9+/]*={0,2}$/.test(packet.data)) {
            this.close(); throw new Error('Invalid Web packet');
        }
        this.incoming++;
        const bytes = Buffer.from(packet.data, 'base64');
        this.inputBytes += bytes.length;
        if (this.inputBytes > MAX_FRAME_BYTES) { this.close(); throw new Error('Web frame exceeds its limit'); }
        if (bytes.length) this.input.push(bytes);
        if (!packet.final) return;
        const assembled = Buffer.concat(this.input);
        this.input = []; this.inputBytes = 0;
        if (!assembled.length) return;
        if (assembled[0] === BATCH_MAGIC) {
            if (assembled.length < 3) { this.close(); throw new Error('Invalid Web batch packet'); }
            const count = assembled.readUInt16BE(1);
            if (count < 2 || count > MAX_BATCH_FRAMES) { this.close(); throw new Error('Invalid Web batch count'); }
            let pos = 3;
            for (let i = 0; i < count; i++) {
                if (pos + 4 > assembled.length) { this.close(); throw new Error('Truncated Web batch header'); }
                const len = assembled.readUInt32BE(pos);
                pos += 4;
                if (len < 1 || pos + len > assembled.length) { this.close(); throw new Error('Truncated Web batch frame'); }
                this.dispatchFrame(assembled.subarray(pos, pos + len));
                pos += len;
            }
            if (pos !== assembled.length) { this.close(); throw new Error('Trailing Web batch bytes'); }
            return;
        }
        this.dispatchFrame(assembled);
    }

    close(): void {
        if (this.closed) return;
        this.closed = true;
        this.receiveChains.clear();
        const error = new Error('Web connection closed; operation delivery is not retried');
        if (this.reader) { clearTimeout(this.reader.timer); this.reader.reject(error); delete this.reader; }
        for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(error); }
        this.pending.clear(); this.output = []; this.input = []; this.outputBytes = 0; this.inputBytes = 0;
        this.ended();
    }
}
